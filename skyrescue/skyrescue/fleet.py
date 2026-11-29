"""
fleet.py - the server's world model.

Everything the server knows lives here behind ONE lock: drones, missions, network statistics, logs.
The TCP threads, the UDP thread, the HTTP threads and the agent thread all go through this object.
"""
import itertools
import math
import random
import threading
import time
from collections import deque

from protocol import (DRAIN_PER_UNIT, DWELL_SECONDS, HQ, LOW_BATTERY, MAP_SIZE, TELEMETRY_SIZE, UDP_PORT)


def dist(a, b):
    return math.hypot(a[0] - b[0], a[1] - b[1])


class Mission:
    def __init__(self, mid, x, y, priority, kind):
        self.id, self.x, self.y = mid, x, y
        self.priority = priority          # 1 routine, 2 urgent, 3 EMERGENCY
        self.kind = kind
        self.created = time.monotonic()
        self.status = "PENDING"           # PENDING | ASSIGNED | DONE
        self.drone_id = None
        self.assigned_at = None
        self.done_at = None
        self.moves = 0                    # how many times it has been reassigned
        self.last_moved = 0.0
        self.est_eta = None


class DroneRec:
    def __init__(self, drone_id, name, cruise):
        self.id, self.name, self.cruise = drone_id, name, cruise
        self.x, self.y, self.battery = HQ[0], HQ[1], 100.0
        self.reset_link(None, None)

    def reset_link(self, conn, addr):
        self.conn, self.addr = conn, addr
        self.tcp_alive = conn is not None
        self.last_seq = None
        self.last_udp = None                     # monotonic time of last datagram
        self.recv_times = deque(maxlen=200)
        self.ribbon = deque(maxlen=60)           # 1 = received, 0 = sequence gap (lost)
        self.jitter = 0.0
        self.prev_transit = None
        self.latency_ms = 0.0
        self.udp_rx = self.udp_lost = self.udp_ooo = self.udp_dup = 0
        self.speed, self.state, self.qlen = 0.0, "PATROL", 0
        self.route = []                          # mission ids; the server is the authority on this
        self.health = "OK"                       # OK | SLOW | STALLED | LINK_LOST | LOW_BATTERY | DOWN
        self.enroute_since = None
        self.enroute_speed = None
        self.still_since = None


class Fleet:
    def __init__(self):
        self.lock = threading.RLock()
        self.drones = {}
        self.missions = {}
        self._mission_ids = itertools.count(1)
        self._drone_ids = itertools.count(1)
        self._msg_ids = itertools.count(1)
        self.pending_acks = {}                   # msg_id -> (drone_id, t_sent, type)
        self.logs = deque(maxlen=400)
        self._log_id = itertools.count(1)
        self.t0 = time.time()
        self.agents_enabled = True
        self.brain = "rules"
        self.netem = {"loss": 0.0, "jitter_ms": 0.0}
        self.storm = None
        self.rtt_ms = 0.0
        self.stats = {"udp_rx": 0, "udp_lost": 0, "udp_ooo": 0, "udp_dup": 0, "udp_bytes": 0, "udp_bad": 0,
                      "tcp_sent": 0, "tcp_acked": 0, "tcp_aborted": 0, "tcp_recv": 0,
                      "missions_done": 0}
        self.history = deque(maxlen=120)
        self._prev = {"t": time.monotonic(), "rx": 0, "lost": 0}

    # ------------------------------------------------------------------ logging
    def log(self, src, text, level="info"):
        entry = {"id": next(self._log_id), "t": round(time.time() - self.t0, 1), "src": src,
                 "level": level, "text": text}
        self.logs.append(entry)
        print(f"[{entry['t']:7.1f}s] {src:<9} {text}", flush=True)

    # ------------------------------------------------------------------ TCP side
    def register(self, conn, addr, msg):
        """Handle a REGISTER message. Returns the DroneRec, or None if the name is taken."""
        with self.lock:
            name = str(msg.get("name", "drone"))[:24]
            existing = next((d for d in self.drones.values() if d.name == name), None)
            if existing and existing.tcp_alive:
                return None
            if existing:                          # a crashed drone came back: revive its record
                d = existing
                d.cruise = float(msg.get("cruise", d.cruise))
                d.reset_link(conn, addr)
            else:
                d = DroneRec(next(self._drone_ids), name, float(msg.get("cruise", 100.0)))
                d.reset_link(conn, addr)
                self.drones[d.id] = d
            d.x, d.y = float(msg.get("x", HQ[0])), float(msg.get("y", HQ[1]))
            d.battery = float(msg.get("battery", 100.0))
            self.log("TCP", f"{name} registered as drone #{d.id} from {addr[0]}:{addr[1]}")
            return d

    def send_initial_state(self, d):
        """Called right after WELCOME: bring a new drone up to date with the current network settings and weather."""
        with self.lock:
            self.send(d, "NETEM", loss=self.netem["loss"], jitter_ms=self.netem["jitter_ms"])
            if self.storm:
                self.send(d, "STORM", storm=self.storm)

    def send(self, d, msg_type, **fields):
        """Send a TCP command to a drone. Every command carries a msg_id and expects an ACK."""
        msg_id = next(self._msg_ids)
        try:
            d.conn.send({"type": msg_type, "msg_id": msg_id, **fields})
        except (OSError, AttributeError):
            if d.conn is not None:
                d.conn.close()                    # wakes the reader thread, which then reports the closure
            return None
        self.pending_acks[msg_id] = (d.id, time.monotonic(), msg_type)
        self.stats["tcp_sent"] += 1
        return msg_id

    def on_tcp_message(self, d, msg):
        kind = msg.get("type")
        with self.lock:
            self.stats["tcp_recv"] += 1
            if kind == "ACK":
                info = self.pending_acks.pop(msg.get("ref"), None)
                if info:
                    rtt = (time.monotonic() - info[1]) * 1000.0
                    self.rtt_ms = rtt if self.rtt_ms == 0 else 0.8 * self.rtt_ms + 0.2 * rtt
                    self.stats["tcp_acked"] += 1
            elif kind == "MISSION_DONE":
                self._mission_done(d, msg.get("mission_id"))
            elif kind == "EVENT" and msg.get("kind") == "AUTO_RTB":
                self.log(d.name.upper(), f"battery critical ({msg.get('battery')}%), drone returned to base on its own", "warn")
                d.health = "LOW_BATTERY"
                self.release_drone(d, "drone auto-RTB")

    def on_tcp_closed(self, d, conn):
        with self.lock:
            if d.conn is not conn or not d.tcp_alive:     # stale thread from before a re-registration
                return
            d.tcp_alive = False
            aborted = [k for k, v in self.pending_acks.items() if v[0] == d.id]
            for k in aborted:
                del self.pending_acks[k]
            self.stats["tcp_aborted"] += len(aborted)
            self.log("TCP", f"connection to {d.name} closed", "warn")

    # ------------------------------------------------------------------ UDP side
    def on_telemetry(self, pkt):
        now, wall = time.monotonic(), time.time()
        with self.lock:
            d = self.drones.get(pkt["drone_id"])
            if d is None:
                return
            st = self.stats
            st["udp_rx"] += 1
            st["udp_bytes"] += TELEMETRY_SIZE
            d.udp_rx += 1
            seq = pkt["seq"]
            if d.last_seq is not None:
                if seq == d.last_seq:                 # the network can duplicate datagrams, too
                    d.udp_dup += 1
                    st["udp_dup"] += 1
                    return
                if seq < d.last_seq:                  # arrived late: it was already counted as lost
                    d.udp_ooo += 1
                    st["udp_ooo"] += 1
                    if d.udp_lost > 0:
                        d.udp_lost -= 1
                        st["udp_lost"] -= 1
                    return                            # stale position: never move the dot backwards
                gap = seq - d.last_seq - 1            # sequence numbers reveal what UDP silently dropped
                if gap > 0:
                    d.udp_lost += gap
                    st["udp_lost"] += gap
                    d.ribbon.extend([0] * min(gap, 60))
            d.last_seq = seq
            d.ribbon.append(1)
            d.x, d.y, d.battery = pkt["x"], pkt["y"], pkt["battery"]
            d.speed, d.state, d.qlen = pkt["speed"], pkt["state"], pkt["queue_len"]
            d.last_udp = now
            d.recv_times.append(now)
            # RFC 3550 style interarrival jitter (needs no synchronised clocks)
            transit = wall - pkt["ts"]
            if d.prev_transit is not None:
                d.jitter += (abs(transit - d.prev_transit) - d.jitter) / 16.0
            d.prev_transit = transit
            d.latency_ms = transit * 1000.0
            # derived signals the problem-detection agent uses
            if d.state == "ENROUTE":
                d.enroute_since = d.enroute_since or now
                if now - d.enroute_since > 1.0:       # ignore the acceleration phase
                    d.enroute_speed = d.speed if d.enroute_speed is None else 0.8 * d.enroute_speed + 0.2 * d.speed
            else:
                d.enroute_since = d.enroute_speed = None
            if d.state in ("PATROL", "ENROUTE", "RTB") and d.speed < 3.0:
                d.still_since = d.still_since or now
            else:
                d.still_since = None

    # ------------------------------------------------------------------ missions
    def random_point(self, margin=90):
        return (random.uniform(margin, MAP_SIZE - margin), random.uniform(margin, MAP_SIZE - margin))

    def create_mission(self, x, y, priority=1, kind=None):
        with self.lock:
            priority = max(1, min(3, int(priority)))
            kind = kind or {1: random.choice(["Supplies", "Survey"]), 2: "Medical", 3: "EMERGENCY"}[priority]
            m = Mission(next(self._mission_ids), min(MAP_SIZE, max(0, x)), min(MAP_SIZE, max(0, y)), priority, kind)
            self.missions[m.id] = m
            label = "EMERGENCY" if priority == 3 else f"priority {priority}"
            self.log("SYSTEM", f"new mission M{m.id}: {kind} ({label}) at ({m.x:.0f}, {m.y:.0f})",
                     "alert" if priority == 3 else "info")
            return m

    def pending(self):
        with self.lock:
            return sorted((m for m in self.missions.values() if m.status == "PENDING"),
                          key=lambda m: (-m.priority, m.created))

    def _mission_done(self, d, mid):
        m = self.missions.get(mid)
        if m is None or m.status == "DONE":
            return
        self._remove_from_route(m)
        m.status, m.done_at, m.drone_id = "DONE", time.monotonic(), d.id
        self.stats["missions_done"] += 1
        self.log(d.name.upper(), f"completed M{m.id} ({m.kind}) {m.done_at - m.created:.1f}s after it was reported")

    def _remove_from_route(self, m):
        for d in self.drones.values():
            if m.id in d.route:
                d.route.remove(m.id)
                if d.tcp_alive and d.health != "DOWN":
                    self.push_route(d)

    def push_route(self, d):
        queue = [{"id": mm.id, "x": mm.x, "y": mm.y, "priority": mm.priority, "kind": mm.kind}
                 for mm in (self.missions[i] for i in d.route)]
        self.send(d, "ASSIGN", queue=queue)

    # ------------------------------------------------------------------ planning helpers
    def is_available(self, d):
        return (d.tcp_alive and d.health in ("OK", "SLOW") and d.state in ("PATROL", "ENROUTE", "ONSITE")
                and d.battery >= LOW_BATTERY + 5)

    def eff_speed(self, d):
        """Speed we expect from this drone: observed speed while flying a mission, else its cruise speed."""
        if d.state == "ENROUTE" and d.enroute_speed:
            return max(d.enroute_speed, 5.0)
        return d.cruise

    def completion_times(self, d, route):
        pos, t, out, spd = (d.x, d.y), 0.0, [], self.eff_speed(d)
        for mid in route:
            m = self.missions[mid]
            t += dist(pos, (m.x, m.y)) / spd
            out.append(t)
            t += DWELL_SECONDS
            pos = (m.x, m.y)
        return out

    def battery_after(self, d, route):
        pos, total = (d.x, d.y), 0.0
        for mid in route:
            m = self.missions[mid]
            total += dist(pos, (m.x, m.y))
            pos = (m.x, m.y)
        total += dist(pos, HQ)                    # must still be able to fly home
        return d.battery - total * DRAIN_PER_UNIT

    def plan(self, d, m, preempt=False):
        """Route of drone d if mission m were added. Returns (route, index_of_m, displaced_mission_id)."""
        route = [i for i in d.route if i != m.id]
        displaced = None
        if preempt and route and self.missions[route[0]].priority < m.priority:
            displaced = route.pop(0)               # the mission in progress is dropped and re-dispatched
            idx = 0
        else:
            idx = len(route)
            for i, mid in enumerate(route):
                if i > 0 and self.missions[mid].priority < m.priority:
                    idx = i
                    break
        route.insert(idx, m.id)
        return route, idx, displaced

    def estimate(self, d, m, preempt=False):
        with self.lock:
            route, idx, displaced = self.plan(d, m, preempt)
            times = self.completion_times(d, route)
            bat = self.battery_after(d, route)
            return {"drone_id": d.id, "drone": d.name, "eta_s": round(times[idx], 1),
                    "workload_before": len(d.route), "route_after": route,
                    "battery_after_pct": round(bat, 1), "displaces": displaced,
                    "displaces_priority": self.missions[displaced].priority if displaced else None,
                    "feasible": bool(self.is_available(d) and bat >= 10.0)}

    # ------------------------------------------------------------------ actions used by the agents
    def assign(self, mission_id, drone_id, preempt=False):
        with self.lock:
            m, d = self.missions.get(mission_id), self.drones.get(drone_id)
            if m is None or d is None:
                return False, "unknown mission or drone"
            if m.status == "DONE":
                return False, "mission already done"
            if not (d.tcp_alive and d.health != "DOWN"):
                return False, "drone is not connected"
            if m.drone_id is not None and m.drone_id != drone_id:
                self._remove_from_route(m)
                m.moves += 1
                m.last_moved = time.monotonic()
            route, idx, displaced = self.plan(d, m, preempt)
            if displaced is not None:
                dm = self.missions[displaced]
                dm.status, dm.drone_id, dm.est_eta = "PENDING", None, None
                self.log("SYSTEM", f"M{dm.id} was pulled off {d.name} to make room for M{m.id}", "warn")
            d.route = route
            m.status, m.drone_id, m.assigned_at = "ASSIGNED", d.id, time.monotonic()
            m.est_eta = self.completion_times(d, route)[idx]
            self.push_route(d)
            return True, ""

    def unassign(self, mission_id):
        with self.lock:
            m = self.missions.get(mission_id)
            if m and m.status == "ASSIGNED":
                self._remove_from_route(m)
                m.status, m.drone_id, m.est_eta = "PENDING", None, None

    def release_drone(self, d, reason=""):
        """Put every mission of a drone back in the pending pool so the dispatcher re-assigns them."""
        with self.lock:
            ids = list(d.route)
            d.route = []
            for mid in ids:
                m = self.missions[mid]
                if m.status == "ASSIGNED":
                    m.status, m.drone_id, m.est_eta = "PENDING", None, None
                    m.moves += 1
                    m.last_moved = time.monotonic()
            if ids and d.tcp_alive and d.health != "DOWN":
                self.push_route(d)
            return ids

    def recall(self, d):
        with self.lock:
            self.release_drone(d)
            if d.tcp_alive:
                self.send(d, "RTB")

    def set_netem(self, loss, jitter_ms):
        with self.lock:
            self.netem = {"loss": max(0.0, min(0.95, loss)), "jitter_ms": max(0.0, min(500.0, jitter_ms))}
            for d in self.drones.values():
                if d.tcp_alive:
                    self.send(d, "NETEM", **self.netem)
            self.log("NETEM", f"injected UDP loss={self.netem['loss']:.0%} jitter={self.netem['jitter_ms']:.0f}ms "
                              f"(sent to all drones over TCP)")

    def set_storm(self, storm):
        with self.lock:
            self.storm = storm
            for d in self.drones.values():
                if d.tcp_alive:
                    self.send(d, "STORM", storm=storm)
            if storm:
                self.log("WEATHER", f"storm cell at ({storm['x']:.0f}, {storm['y']:.0f}) r={storm['r']:.0f}, "
                                    f"drones inside fly at {storm['factor']:.0%} speed", "warn")
            else:
                self.log("WEATHER", "storm cleared")

    def inject_fault(self, drone_id, kind):
        with self.lock:
            d = self.drones.get(drone_id)
            if d is None or not d.tcp_alive:
                return False
            self.log("FAULT", f"injecting '{kind}' into {d.name}", "warn")
            self.send(d, "FAULT", kind=kind)
            return True

    # ------------------------------------------------------------------ stats + snapshot
    def sample(self):
        with self.lock:
            now = time.monotonic()
            dt = max(now - self._prev["t"], 1e-6)
            rx, lost = self.stats["udp_rx"], self.stats["udp_lost"]
            self.history.append({"t": round(time.time() - self.t0, 1),
                                 "rx": round((rx - self._prev["rx"]) / dt, 1),
                                 "lost": round(max(0, lost - self._prev["lost"]) / dt, 1)})
            self._prev = {"t": now, "rx": rx, "lost": lost}

    def snapshot(self):
        with self.lock:
            now = time.monotonic()
            drones = []
            for d in sorted(self.drones.values(), key=lambda x: x.id):
                etas = self.completion_times(d, d.route) if d.route else []
                ribbon = list(d.ribbon)
                window_loss = (100.0 * ribbon.count(0) / len(ribbon)) if len(ribbon) >= 10 else 0.0
                drones.append({
                    "id": d.id, "name": d.name, "x": round(d.x, 1), "y": round(d.y, 1),
                    "battery": round(d.battery, 1), "speed": round(d.speed, 1), "cruise": round(d.cruise),
                    "state": d.state, "health": d.health if d.tcp_alive or d.health == "DOWN" else "DOWN",
                    "available": self.is_available(d),
                    "route": [{"mission": mid, "eta": round(t, 1)} for mid, t in zip(d.route, etas)],
                    "tcp": "ESTABLISHED" if d.tcp_alive else "CLOSED",
                    "udp_age": None if d.last_udp is None else round(now - d.last_udp, 1),
                    "pps": sum(1 for t in d.recv_times if now - t <= 1.0),
                    "rx": d.udp_rx, "lost": d.udp_lost, "ooo": d.udp_ooo,
                    "loss_pct": round(window_loss, 1), "jitter_ms": round(d.jitter * 1000.0, 1),
                    "latency_ms": round(d.latency_ms, 1), "ribbon": ribbon,
                    "enroute_speed": None if d.enroute_speed is None else round(d.enroute_speed, 1),
                })
            missions = [{"id": m.id, "x": round(m.x, 1), "y": round(m.y, 1), "priority": m.priority,
                         "kind": m.kind, "status": m.status, "drone_id": m.drone_id, "moves": m.moves,
                         "age": round(now - m.created, 1)}
                        for m in self.missions.values()
                        if m.status != "DONE" or (m.done_at and now - m.done_at < 4)]
            st = self.stats
            total = st["udp_rx"] + st["udp_lost"]
            recent = list(self.history)[-8:]
            r_rx, r_lost = sum(h["rx"] for h in recent), sum(h["lost"] for h in recent)
            return {
                "t": round(time.time() - self.t0, 1), "hq": HQ, "map": MAP_SIZE, "drones": drones,
                "missions": missions, "storm": self.storm, "netem": self.netem,
                "agents": {"enabled": self.agents_enabled, "brain": self.brain},
                "udp": {"rx": st["udp_rx"], "lost": st["udp_lost"], "ooo": st["udp_ooo"], "dup": st["udp_dup"],
                        "bad": st["udp_bad"], "bytes": st["udp_bytes"], "port": UDP_PORT,
                        "loss_pct": round(100.0 * st["udp_lost"] / total, 1) if total else 0.0,
                        "recent_loss_pct": round(100.0 * r_lost / (r_rx + r_lost), 1) if (r_rx + r_lost) else 0.0,
                        "pps": round(self.history[-1]["rx"], 1) if self.history else 0.0},
                "tcp": {"sent": st["tcp_sent"], "acked": st["tcp_acked"], "aborted": st["tcp_aborted"],
                        "outstanding": len(self.pending_acks), "recv": st["tcp_recv"],
                        "rtt_ms": round(self.rtt_ms, 2),
                        "conns": sum(1 for d in self.drones.values() if d.tcp_alive)},
                "stats": {"missions_done": st["missions_done"]},
                "history": list(self.history)[-90:],
                "logs": list(self.logs)[-120:],
            }
