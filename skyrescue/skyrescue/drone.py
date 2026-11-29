#!/usr/bin/env python3
"""
drone.py - ONE simulated rescue drone = ONE process = one TCP connection + one UDP stream.

    TCP  (reliable)  : REGISTER -> WELCOME, receives ASSIGN / RTB / NETEM / STORM / FAULT,
                       answers every command with ACK, reports MISSION_DONE.
    UDP  (best effort): 10 telemetry datagrams per second, each with a sequence number.

Run several of these (different --name) against one server. Examples:
    python3 drone.py --name Alpha
    python3 drone.py --name Bravo --server 192.168.1.20      # drone on another machine
"""
import argparse
import math
import os
import random
import socket
import threading
import time

from protocol import (ARRIVE_RADIUS, CHARGE_RATE, DRAIN_PER_UNIT, DWELL_SECONDS, HQ, MAP_SIZE,
                      TCP_PORT, TELEMETRY_HZ, JsonLines, pack_telemetry)


class Drone:
    def __init__(self, args):
        self.args = args
        self.name = args.name
        self.cruise = args.speed or random.uniform(95.0, 125.0)
        if args.start == "hq":
            self.x, self.y = HQ[0] + random.uniform(-20, 20), HQ[1] + random.uniform(-20, 20)
            self.battery = 100.0
        else:
            self.x, self.y = random.uniform(80, MAP_SIZE - 80), random.uniform(80, MAP_SIZE - 80)
            self.battery = random.uniform(70, 100)

        self.state = "PATROL"          # PATROL | ENROUTE | ONSITE | RTB | CHARGING
        self.speed = 0.0
        self.queue = []                # missions to fly, in order (server is the authority)
        self.patrol_target = None
        self.onsite_until = 0.0
        self.onsite_mission = None

        # "network emulation" + fault injection, all controlled by the server over TCP
        self.loss = 0.0                # probability that an outgoing UDP datagram is dropped
        self.jitter_ms = 0.0           # random extra delay (also causes re-ordering)
        self.radio_down = False        # telemetry blackout: UDP stops, TCP stays up
        self.storm = None              # {"x","y","r","factor"}: slows us inside the circle
        self.fault = None              # "stall" | "drain"

        self.lock = threading.RLock()
        self.running = True
        self.seq = 0
        self.drone_id = None
        self.tcp = None
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_addr = None
        self.pkts_sent = 0
        self.pkts_dropped = 0

    # ---------------------------------------------------------------- helpers
    def say(self, text):
        if not self.args.quiet:
            print(f"[{self.name}] {text}", flush=True)

    def send_tcp(self, msg):
        try:
            self.tcp.send(msg)
        except OSError:
            self.running = False

    # ---------------------------------------------------------------- TCP: register + commands
    def connect(self):
        while True:
            try:
                sock = socket.create_connection((self.args.server, self.args.tcp_port), timeout=5)
                break
            except OSError:
                self.say("server not reachable, retrying...")
                time.sleep(1.0)
        sock.settimeout(None)
        # Commands are tiny and latency matters: disable Nagle's algorithm so they go out immediately.
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.tcp = JsonLines(sock)
        self.tcp.send({"type": "REGISTER", "name": self.name, "cruise": round(self.cruise, 1),
                       "x": self.x, "y": self.y, "battery": self.battery})
        welcome = self.tcp.recv()
        if not welcome or welcome.get("type") != "WELCOME":
            raise SystemExit(f"registration refused: {welcome}")
        self.drone_id = welcome["drone_id"]
        self.udp_addr = (self.args.server, welcome["udp_port"])
        self.say(f"registered over TCP as drone #{self.drone_id}; telemetry -> UDP {self.udp_addr[0]}:{self.udp_addr[1]}")

    def tcp_loop(self):
        while self.running:
            try:
                msg = self.tcp.recv()
            except (OSError, ValueError):
                msg = None
            if msg is None:
                self.say("TCP connection closed by server")
                self.running = False
                return
            self.handle(msg)

    def handle(self, msg):
        kind = msg.get("type")
        ack = True
        with self.lock:
            if kind == "ASSIGN":
                self.queue = msg["queue"]
                ids = ", ".join(f"M{m['id']}" for m in self.queue) or "-"
                self.say(f"ASSIGN #{msg['msg_id']}: route = [{ids}]")
                if self.state == "ONSITE" and (not self.queue or self.queue[0]["id"] != self.onsite_mission):
                    self.state = "ENROUTE" if self.queue else "PATROL"   # our target was taken away
            elif kind == "RTB":
                self.queue = []
                if self.state != "CHARGING":
                    self.state = "RTB"
                self.say(f"RTB #{msg['msg_id']}: returning to base")
            elif kind == "NETEM":
                self.loss = float(msg.get("loss", 0.0))
                self.jitter_ms = float(msg.get("jitter_ms", 0.0))
                self.say(f"NETEM: simulated UDP loss={self.loss:.0%} jitter={self.jitter_ms:.0f}ms")
            elif kind == "STORM":
                self.storm = msg.get("storm")
            elif kind == "FAULT":
                fault = msg.get("kind")
                self.say(f"FAULT injected: {fault}")
                if fault == "crash":
                    ack = False
                    os._exit(3)                      # no goodbye: sockets are closed by the OS
                elif fault in ("stall", "drain"):
                    self.fault = fault
                elif fault == "radio":
                    self.radio_down = True
                elif fault == "clear":
                    self.fault = None
                    self.radio_down = False
            elif kind == "SHUTDOWN":
                self.running = False
                ack = False
        if ack and "msg_id" in msg:
            self.send_tcp({"type": "ACK", "ref": msg["msg_id"]})

    # ---------------------------------------------------------------- UDP: telemetry stream
    def udp_loop(self):
        period = 1.0 / TELEMETRY_HZ
        next_t = time.monotonic()
        while self.running:
            next_t += period
            with self.lock:
                if not self.radio_down:
                    self.seq += 1
                    pkt = pack_telemetry(self.drone_id, self.seq, time.time(), self.x, self.y,
                                         self.battery, self.speed, self.state, len(self.queue))
                else:
                    pkt = None
                loss, jitter = self.loss, self.jitter_ms
            if pkt is not None:
                self.pkts_sent += 1
                if random.random() < loss:
                    self.pkts_dropped += 1          # "lost in the network": the seq number is burned
                elif jitter > 0:
                    threading.Timer(random.uniform(0, jitter) / 1000.0, self.send_udp, (pkt,)).start()
                else:
                    self.send_udp(pkt)
            time.sleep(max(0.0, next_t - time.monotonic()))

    def send_udp(self, pkt):
        try:
            self.udp.sendto(pkt, self.udp_addr)
        except OSError:
            pass

    # ---------------------------------------------------------------- physics
    def sim_loop(self):
        last = time.monotonic()
        while self.running:
            time.sleep(0.05)
            now = time.monotonic()
            dt, last = now - last, now
            with self.lock:
                self.step(dt, now)
            if int(now) % 5 == 0 and int(now - dt) % 5 != 0:
                self.say(f"status: {self.state:<8} pos=({self.x:5.0f},{self.y:5.0f}) bat={self.battery:4.0f}% "
                         f"udp sent={self.pkts_sent} dropped={self.pkts_dropped}")

    def move_toward(self, target, cap, dt):
        dx, dy = target[0] - self.x, target[1] - self.y
        dist = math.hypot(dx, dy)
        step = cap * dt
        if dist <= step:
            moved = dist
            self.x, self.y = target
        else:
            moved = step
            self.x += dx / dist * step
            self.y += dy / dist * step
        self.speed = 0.7 * self.speed + 0.3 * (moved / dt if dt > 0 else 0.0)
        return moved, dist - moved

    def step(self, dt, now):
        moved = 0.0
        cap = self.cruise
        if self.storm and math.hypot(self.x - self.storm["x"], self.y - self.storm["y"]) <= self.storm["r"]:
            cap *= self.storm["factor"]

        if self.fault == "stall" and self.state in ("PATROL", "ENROUTE", "RTB"):
            self.speed = 0.0                 # stuck in mid-air, and the drone does not know it
            return

        if self.state == "CHARGING":
            self.speed = 0.0
            self.battery = min(100.0, self.battery + CHARGE_RATE * dt)
            if self.battery >= 99.9:
                self.state = "PATROL"
        elif self.state == "RTB":
            moved, remaining = self.move_toward(HQ, cap, dt)
            if remaining <= ARRIVE_RADIUS:
                self.state = "CHARGING"
        elif self.state == "ONSITE":
            self.speed = 0.0
            self.battery -= 0.2 * dt
            if now >= self.onsite_until:
                mid = self.onsite_mission
                if self.queue and self.queue[0]["id"] == mid:
                    self.queue.pop(0)
                self.onsite_mission = None
                self.state = "ENROUTE" if self.queue else "PATROL"
                self.say(f"mission M{mid} complete")
                self.send_tcp({"type": "MISSION_DONE", "mission_id": mid})
        else:  # PATROL or ENROUTE
            if self.queue:
                self.state = "ENROUTE"
                tgt = self.queue[0]
                moved, remaining = self.move_toward((tgt["x"], tgt["y"]), cap, dt)
                if remaining <= ARRIVE_RADIUS:
                    self.state = "ONSITE"
                    self.onsite_mission = tgt["id"]
                    self.onsite_until = now + DWELL_SECONDS
                    self.speed = 0.0
            else:
                self.state = "PATROL"        # idle drones wander and search
                if self.patrol_target is None or math.hypot(self.patrol_target[0] - self.x,
                                                            self.patrol_target[1] - self.y) < 15:
                    ang, rad = random.uniform(0, 2 * math.pi), random.uniform(100, 260)
                    self.patrol_target = (min(MAP_SIZE - 40, max(40, self.x + math.cos(ang) * rad)),
                                          min(MAP_SIZE - 40, max(40, self.y + math.sin(ang) * rad)))
                moved, _ = self.move_toward(self.patrol_target, cap * 0.4, dt)

        self.battery -= moved * DRAIN_PER_UNIT * (8.0 if self.fault == "drain" else 1.0)
        if self.battery <= 0:
            self.battery = 0.0
            self.fault = "stall"             # out of power: falls out of the sky
        elif self.battery < 12.0 and self.state not in ("RTB", "CHARGING"):
            # last-resort self protection if the server (or its agents) did not recall us in time
            self.queue, self.state = [], "RTB"
            self.say("battery critical: auto return-to-base")
            self.send_tcp({"type": "EVENT", "kind": "AUTO_RTB", "battery": round(self.battery, 1)})

    # ---------------------------------------------------------------- main
    def run(self):
        self.connect()
        threading.Thread(target=self.udp_loop, daemon=True).start()
        threading.Thread(target=self.sim_loop, daemon=True).start()
        try:
            self.tcp_loop()
        except KeyboardInterrupt:
            self.send_tcp({"type": "BYE"})
        self.running = False


def main():
    p = argparse.ArgumentParser(description="SkyRescue drone client")
    p.add_argument("--name", default=f"drone-{os.getpid()}")
    p.add_argument("--server", default="127.0.0.1")
    p.add_argument("--tcp-port", type=int, default=TCP_PORT)
    p.add_argument("--speed", type=float, default=0.0, help="cruise speed in map units/s (default: random 95-125)")
    p.add_argument("--start", choices=["random", "hq"], default="random")
    p.add_argument("--quiet", action="store_true")
    Drone(p.parse_args()).run()


if __name__ == "__main__":
    main()
