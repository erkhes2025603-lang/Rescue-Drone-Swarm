"""
agents.py - three cooperating agents that run the rescue fleet.

    DETECTOR   watches telemetry, finds problems (crash, radio fault, stall, delay, low battery)
    DISPATCH   assigns pending missions to the best drone and approves/rejects proposals
    OPTIMIZER  keeps looking for better assignments and PROPOSES them to the dispatcher

Agent architecture = perceive -> reason -> act, with a clean split:

    Tools   the ONLY way an agent senses or changes the world (get_fleet_state, estimate_eta,
            assign_mission, ...). Each tool also has a JSON schema, so an LLM can call it.
    Brain   decides which tools to call. Two interchangeable brains:
              * rules : deterministic scoring, works offline, no API key (default)
              * llm   : Claude drives the same tools through tool-use (needs ANTHROPIC_API_KEY)

The agents talk to each other through a small message bus (OPTIMIZER -> DISPATCH proposals).
"""
import json
import os
import threading
import time
import traceback
import urllib.request
from collections import deque

from fleet import dist
from protocol import LOW_BATTERY

HEALTH_KINDS = {"OK", "SLOW", "STALLED", "LINK_LOST", "LOW_BATTERY", "DOWN"}


# ====================================================================================== TOOLS
class Tools:
    def __init__(self, fleet, bus):
        self.f = fleet
        self.bus = bus
        self.wake = threading.Event()        # lets the detector wake the optimizer early

    # ---- perception
    def get_fleet_state(self):
        f = self.f
        with f.lock:
            now = time.monotonic()
            out = []
            for d in sorted(f.drones.values(), key=lambda x: x.id):
                etas = f.completion_times(d, d.route) if d.route else []
                ribbon = list(d.ribbon)
                out.append({
                    "id": d.id, "name": d.name, "x": round(d.x), "y": round(d.y), "battery": round(d.battery),
                    "state": d.state, "health": d.health, "tcp": "ESTABLISHED" if d.tcp_alive else "CLOSED",
                    "available": f.is_available(d), "cruise": round(d.cruise), "speed": round(d.speed),
                    "enroute_speed": None if d.enroute_speed is None else round(d.enroute_speed),
                    "udp_silent_s": None if d.last_udp is None else round(now - d.last_udp, 1),
                    "still_s": round(now - d.still_since, 1) if d.still_since else 0.0,
                    "udp_loss_pct": round(100.0 * ribbon.count(0) / len(ribbon)) if len(ribbon) >= 20 else 0,
                    "route": [{"mission": m, "eta_s": round(t, 1)} for m, t in zip(d.route, etas)],
                })
            return out

    def get_missions(self, status=None):
        f = self.f
        with f.lock:
            now = time.monotonic()
            ms = [m for m in f.missions.values() if status is None or m.status == status]
            ms.sort(key=lambda m: (-m.priority, m.created))
            return [{"id": m.id, "x": round(m.x), "y": round(m.y), "priority": m.priority, "kind": m.kind,
                     "status": m.status, "drone_id": m.drone_id, "age_s": round(now - m.created, 1),
                     "since_moved_s": round(now - m.last_moved, 1) if m.last_moved else 999.0}
                    for m in ms]

    def estimate_eta(self, drone_id, mission_id, preempt=False):
        f = self.f
        with f.lock:
            d, m = f.drones.get(int(drone_id)), f.missions.get(int(mission_id))
            if not d or not m:
                return {"error": "unknown drone or mission"}
            return f.estimate(d, m, bool(preempt))

    # ---- actions
    def assign_mission(self, mission_id, drone_id, preempt=False, reason=""):
        ok, why = self.f.assign(int(mission_id), int(drone_id), bool(preempt))
        return {"ok": ok, "error": why}

    def reassign_mission(self, mission_id, new_drone_id, reason=""):
        return self.assign_mission(mission_id, new_drone_id, False, reason)

    def propose_reassignment(self, mission_id, to_drone_id, rationale=""):
        self.bus.append({"type": "PROPOSAL", "mission": int(mission_id), "to": int(to_drone_id)})
        return {"ok": True, "note": "proposal sent to DISPATCH for approval"}

    def flag_problem(self, drone_id, kind, detail=""):
        f = self.f
        with f.lock:
            d = f.drones.get(int(drone_id))
            if not d:
                return {"ok": False}
            kind = str(kind).upper()
            if kind in HEALTH_KINDS:
                d.health = kind
            level = "info" if kind == "OK" else ("alert" if kind == "DOWN" else "warn")
            f.log("DETECTOR", f"{d.name}: {kind} - {detail}", level)
        return {"ok": True}

    def release_drone_missions(self, drone_id):
        d = self.f.drones.get(int(drone_id))
        ids = self.f.release_drone(d, "released by detector") if d else []
        return {"released": [f"M{i}" for i in ids]}

    def recall_drone(self, drone_id):
        d = self.f.drones.get(int(drone_id))
        if d:
            self.f.recall(d)
        return {"ok": bool(d)}

    def wake_optimizer(self):
        self.wake.set()
        return {"ok": True}

    def call(self, name, args):
        fn = getattr(self, name, None)
        if name.startswith("_") or not callable(fn) or name not in TOOL_SCHEMAS:
            return {"error": f"unknown tool {name}"}
        try:
            return fn(**args)
        except Exception as exc:                      # a bad LLM call must never crash the server
            return {"error": f"{type(exc).__name__}: {exc}"}


def _schema(desc, props=None, required=None):
    return {"description": desc, "input_schema": {"type": "object", "properties": props or {},
                                                  "required": required or []}}


_INT = {"type": "integer"}
TOOL_SCHEMAS = {
    "get_fleet_state": _schema("List every drone: position, battery, state, health, availability, route with ETAs, "
                               "UDP silence and loss, TCP connection state."),
    "get_missions": _schema("List missions, optionally filtered by status (PENDING, ASSIGNED, DONE).",
                            {"status": {"type": "string"}}),
    "estimate_eta": _schema("Predict what happens if a mission were given to a drone: ETA in seconds, queue length, "
                            "battery left, whether it is feasible. preempt=true means the drone drops the mission "
                            "it is currently flying (only allowed for a higher-priority mission).",
                            {"drone_id": _INT, "mission_id": _INT, "preempt": {"type": "boolean"}},
                            ["drone_id", "mission_id"]),
    "assign_mission": _schema("Assign a PENDING mission to a drone (TCP ASSIGN is sent to it).",
                              {"mission_id": _INT, "drone_id": _INT, "preempt": {"type": "boolean"},
                               "reason": {"type": "string"}}, ["mission_id", "drone_id"]),
    "reassign_mission": _schema("Move an already-assigned mission to a different drone.",
                                {"mission_id": _INT, "new_drone_id": _INT, "reason": {"type": "string"}},
                                ["mission_id", "new_drone_id"]),
    "propose_reassignment": _schema("OPTIMIZER only: recommend moving a mission to another drone; DISPATCH decides.",
                                    {"mission_id": _INT, "to_drone_id": _INT, "rationale": {"type": "string"}},
                                    ["mission_id", "to_drone_id"]),
    "flag_problem": _schema("DETECTOR: record a health state for a drone. kind is one of OK, SLOW, STALLED, "
                            "LINK_LOST, LOW_BATTERY, DOWN.",
                            {"drone_id": _INT, "kind": {"type": "string"}, "detail": {"type": "string"}},
                            ["drone_id", "kind"]),
    "release_drone_missions": _schema("Take all missions away from a drone so DISPATCH can re-assign them.",
                                      {"drone_id": _INT}, ["drone_id"]),
    "recall_drone": _schema("Order a drone to return to base to recharge (releases its missions).",
                            {"drone_id": _INT}, ["drone_id"]),
    "wake_optimizer": _schema("Ask the OPTIMIZER to re-examine assignments right now."),
}


# ====================================================================================== LLM BRAIN
class LLMRunner:
    """Minimal tool-use loop against the Anthropic Messages API (plain HTTPS, no SDK needed)."""

    def __init__(self, tools, fleet):
        self.tools, self.f = tools, fleet
        self.key = os.environ.get("ANTHROPIC_API_KEY", "")
        self.model = os.environ.get("SKYRESCUE_MODEL", "claude-sonnet-5-5")
        self.base = os.environ.get("ANTHROPIC_BASE_URL", "https://api.anthropic.com").rstrip("/")

    @property
    def available(self):
        return bool(self.key)

    def _post(self, system, messages, tool_names):
        body = {"model": self.model, "max_tokens": 1024, "system": system, "messages": messages,
                "tools": [{"name": n, **TOOL_SCHEMAS[n]} for n in tool_names]}
        req = urllib.request.Request(self.base + "/v1/messages", data=json.dumps(body).encode(), method="POST",
                                     headers={"content-type": "application/json", "x-api-key": self.key,
                                              "anthropic-version": "2023-06-01"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.load(resp)

    def run(self, agent, system, user, tool_names, max_steps=6):
        """Returns True on success, False if the API failed (caller falls back to rules)."""
        messages = [{"role": "user", "content": user}]
        try:
            for _ in range(max_steps):
                resp = self._post(system, messages, tool_names)
                messages.append({"role": "assistant", "content": resp["content"]})
                results = []
                for block in resp["content"]:
                    if block["type"] == "text" and block["text"].strip():
                        self.f.log(agent, block["text"].strip()[:500])
                    elif block["type"] == "tool_use":
                        out = self.tools.call(block["name"], block["input"])
                        args = ", ".join(f"{k}={v}" for k, v in block["input"].items() if k not in ("reason", "rationale", "detail"))
                        self.f.log(agent, f"tool: {block['name']}({args}) -> {json.dumps(out)[:120]}", "tool")
                        results.append({"type": "tool_result", "tool_use_id": block["id"], "content": json.dumps(out)})
                if resp.get("stop_reason") != "tool_use" or not results:
                    return True
                messages.append({"role": "user", "content": results})
            return True
        except Exception as exc:
            self.f.log(agent, f"LLM unavailable ({type(exc).__name__}: {exc}); falling back to rule-based brain", "warn")
            return False


SYSTEM_PROMPTS = {
    "DISPATCH": ("You are DISPATCH, the dispatcher agent of a drone search-and-rescue fleet. For every PENDING mission "
                 "choose the drone that will reach it soonest, also considering queue length and battery. Always call "
                 "estimate_eta for candidate drones before assign_mission. EMERGENCY missions (priority 3) may use "
                 "preempt=true on a drone busy with a lower-priority mission if that is clearly fastest; the displaced "
                 "mission will come back as PENDING. Explain each decision in one or two short sentences."),
    "OPTIMIZER": ("You are OPTIMIZER, a planning agent for a drone rescue fleet. Look for assigned missions that another "
                  "available drone could reach much sooner (use estimate_eta). For clear wins (saves at least 3 seconds "
                  "and 30 percent) call propose_reassignment. Never move priority-3 missions. If nothing is worth "
                  "changing, say so in one sentence."),
    "DETECTOR": ("You are DETECTOR, the incident-response agent of a drone rescue fleet. You get a list of anomalies found "
                 "by the telemetry sensors (already recorded as health flags). Decide the response: DOWN, LINK_LOST and "
                 "STALLED drones must have their missions released (release_drone_missions); LOW_BATTERY drones must be "
                 "recalled (recall_drone); SLOW drones should trigger wake_optimizer. Explain in one sentence."),
}


# ====================================================================================== AGENTS
class DispatchAgent:
    name = "DISPATCH"

    def __init__(self, tools, bus, llm):
        self.t, self.bus, self.llm = tools, bus, llm
        self.warned = {}
        self.last_llm = 0.0

    def step(self):
        self.handle_proposals()
        pending = self.t.get_missions("PENDING")
        if not pending:
            return
        if self.llm:
            urgent = any(m["priority"] >= 3 for m in pending)
            if time.monotonic() - self.last_llm < (1.5 if urgent else 4.0):
                return                                   # throttle: at most one LLM round per interval
            self.last_llm = time.monotonic()
            user = ("Current fleet:\n" + json.dumps(self.t.get_fleet_state()) +
                    "\nPending missions:\n" + json.dumps(pending) + "\nAssign them now.")
            self.llm.run(self.name, SYSTEM_PROMPTS["DISPATCH"], user,
                         ["get_fleet_state", "get_missions", "estimate_eta", "assign_mission"])
            left = self.t.get_missions("PENDING")        # safety net: a mission must never be left waiting
            if left:
                self.t.f.log(self.name, f"LLM left {len(left)} mission(s) unassigned: rule-based fallback takes over", "warn")
        for m in self.t.get_missions("PENDING"):
            self.rule_dispatch(m)

    # ---- rule brain: score every candidate drone, pick the cheapest
    def rule_dispatch(self, m):
        drones = [d for d in self.t.get_fleet_state() if d["available"]]
        emergency = m["priority"] >= 3
        opts = []
        for d in drones:
            e = self.t.estimate_eta(d["id"], m["id"])
            if e.get("feasible"):
                cost = e["eta_s"] + (0.0 if emergency else 1.5 * e["workload_before"])
                opts.append({"d": d, "e": e, "preempt": False, "cost": cost})
            if emergency and d["route"] and d["state"] != "ONSITE":
                e2 = self.t.estimate_eta(d["id"], m["id"], preempt=True)
                if e2.get("feasible") and e2.get("displaces"):
                    opts.append({"d": d, "e": e2, "preempt": True,
                                 "cost": e2["eta_s"] + 2.0 * e2["displaces_priority"]})
        if not opts:
            if time.monotonic() - self.warned.get(m["id"], 0) > 8:
                self.warned[m["id"]] = time.monotonic()
                self.t.f.log(self.name, f"M{m['id']} cannot be assigned: no available drone with enough battery. Will retry.", "warn")
            return
        opts.sort(key=lambda o: (o["cost"], o["d"]["id"]))
        best = opts[0]
        shown, seen = [], set()
        for o in opts:
            if o["d"]["id"] in seen:
                continue
            seen.add(o["d"]["id"])
            if o["preempt"]:
                shown.append(f"{o['d']['name']} {o['e']['eta_s']}s (pulls M{o['e']['displaces']} off its route)")
            else:
                shown.append(f"{o['d']['name']} {o['e']['eta_s']}s ({o['e']['workload_before']} queued)")
            if len(shown) == 3:
                break
        tag = "EMERGENCY " if emergency else ""
        why = "nearest drone wins" if emergency else "lowest ETA + workload cost"
        text = (f"{tag}M{m['id']} at ({m['x']},{m['y']}): " + " | ".join(shown) +
                f". Assigning {best['d']['name']} ({why}{', preempting' if best['preempt'] else ''}).")
        ok = self.t.assign_mission(m["id"], best["d"]["id"], best["preempt"])
        self.t.f.log(self.name, text if ok["ok"] else f"assign failed: {ok['error']}",
                     "alert" if emergency else "info")

    # ---- proposals coming from the optimizer
    def handle_proposals(self):
        while self.bus:
            p = self.bus.popleft()
            if p.get("type") != "PROPOSAL":
                continue
            ms = {m["id"]: m for m in self.t.get_missions("ASSIGNED")}
            m = ms.get(p["mission"])
            fleet = {d["id"]: d for d in self.t.get_fleet_state()}
            to = fleet.get(p["to"])
            if not m or not to:
                continue
            frm = fleet.get(m["drone_id"])
            if m["since_moved_s"] < 12 or not to["available"]:
                self.t.f.log(self.name, f"rejected proposal M{m['id']} -> {to['name']}: "
                                        f"{'recently moved' if m['since_moved_s'] < 12 else 'target not available'}")
                continue
            cur = next(r["eta_s"] for r in frm["route"] if r["mission"] == m["id"])
            e = self.t.estimate_eta(to["id"], m["id"])
            saving = cur - e["eta_s"]
            if e.get("feasible") and saving >= 2.0:
                self.t.reassign_mission(m["id"], to["id"])
                self.t.f.log(self.name, f"approved: M{m['id']} {frm['name']} -> {to['name']} "
                                        f"({cur:.1f}s -> {e['eta_s']}s, saves {saving:.1f}s)", "info")
            else:
                self.t.f.log(self.name, f"rejected proposal M{m['id']} -> {to['name']}: saving shrank to {saving:.1f}s")


class OptimizerAgent:
    name = "OPTIMIZER"

    def __init__(self, tools, bus, llm):
        self.t, self.bus, self.llm = tools, bus, llm

    def step(self):
        fleet = self.t.get_fleet_state()
        if not any(d["route"] for d in fleet):
            return
        if self.llm:
            user = ("Fleet:\n" + json.dumps(fleet) + "\nAssigned missions:\n" +
                    json.dumps(self.t.get_missions("ASSIGNED")) + "\nLook for better assignments.")
            if self.llm.run(self.name, SYSTEM_PROMPTS["OPTIMIZER"], user,
                            ["get_fleet_state", "get_missions", "estimate_eta", "propose_reassignment"]):
                return
        missions = {m["id"]: m for m in self.t.get_missions("ASSIGNED")}
        avail = [d for d in fleet if d["available"]]
        proposals = []
        for d in fleet:
            for pos, r in enumerate(d["route"]):
                m = missions.get(r["mission"])
                if not m or m["priority"] >= 3 or m["since_moved_s"] < 12:
                    continue
                if pos == 0 and d["state"] == "ONSITE":
                    continue
                cur = r["eta_s"]
                need = max(5.0, 0.5 * cur) if pos == 0 else max(3.0, 0.3 * cur)
                best = None
                for other in avail:
                    if other["id"] == d["id"]:
                        continue
                    e = self.t.estimate_eta(other["id"], m["id"])
                    if e.get("feasible") and cur - e["eta_s"] >= need and (best is None or cur - e["eta_s"] > best[0]):
                        best = (cur - e["eta_s"], other, e["eta_s"])
                if best:
                    proposals.append((best[0], d, m, r, best[1], best[2]))
        proposals.sort(key=lambda p: -p[0])
        used = set()
        for saving, d, m, r, other, new_eta in proposals[:2]:
            if other["id"] in used:
                continue
            used.add(other["id"])
            ahead = f"behind {len(d['route']) - 1} other job(s) on" if len(d["route"]) > 1 else "flown by"
            slow = " (slowed down)" if d["health"] == "SLOW" else ""
            self.t.f.log(self.name, f"M{m['id']} is {ahead} {d['name']}{slow}, ETA {r['eta_s']}s. {other['name']} could "
                                    f"reach it in {new_eta}s (saves {saving:.1f}s). Proposing reassignment.")
            self.bus.append({"type": "PROPOSAL", "mission": m["id"], "to": other["id"]})


class DetectorAgent:
    name = "DETECTOR"

    def __init__(self, tools, llm):
        self.t, self.llm = tools, llm
        self.last_warn = {}

    # ---- sensors: turn raw telemetry into anomaly events
    def sense(self):
        events = []
        missions = {m["id"]: m for m in self.t.get_missions()}

        def ev(d, kind, detail):
            events.append({"drone_id": d["id"], "name": d["name"], "kind": kind, "detail": detail})

        for d in self.t.get_fleet_state():
            h = d["health"]
            silent = d["udp_silent_s"]
            if d["tcp"] == "CLOSED":
                if h != "DOWN":
                    ev(d, "DOWN", f"TCP connection closed and no UDP for {silent}s: crash or power loss. "
                                  f"Releasing its {len(d['route'])} mission(s).")
                continue
            if silent is not None and silent > 2.0:
                if h != "LINK_LOST":
                    ev(d, "LINK_LOST", f"UDP silent for {silent}s but TCP is still ESTABLISHED: radio/telemetry fault, "
                                       f"NOT a crash. Position unknown, so its missions are taken away.")
                continue
            if h == "LINK_LOST":
                ev(d, "OK", "UDP telemetry is flowing again")
                continue
            if d["still_s"] > 2.0:
                if h != "STALLED":
                    ev(d, "STALLED", f"speed ~0 for {d['still_s']}s while {d['state']} with {len(d['route'])} mission(s): "
                                     f"drone is stuck, even though it still reports normally.")
                continue
            if h == "STALLED":
                ev(d, "OK", "moving again")
            if d["battery"] < LOW_BATTERY and d["state"] not in ("RTB", "CHARGING") and h != "LOW_BATTERY":
                ev(d, "LOW_BATTERY", f"battery at {d['battery']}% (limit {LOW_BATTERY:.0f}%): recalling to base.")
                continue
            if h == "LOW_BATTERY" and d["battery"] >= 90:
                ev(d, "OK", f"recharged to {d['battery']}%")
            sp = d["enroute_speed"]
            if d["state"] == "ENROUTE" and sp is not None and d["route"]:
                ratio = sp / d["cruise"]
                if ratio < 0.6 and h == "OK":
                    head = missions.get(d["route"][0]["mission"])
                    nominal = dist((d["x"], d["y"]), (head["x"], head["y"])) / d["cruise"] if head else 0
                    ev(d, "SLOW", f"flying at {sp} u/s, only {ratio:.0%} of cruise speed ({d['cruise']}). "
                                  f"M{d['route'][0]['mission']} ETA slipped from {nominal:.1f}s to {d['route'][0]['eta_s']}s.")
                elif ratio > 0.8 and h == "SLOW":
                    ev(d, "OK", f"speed recovered to {ratio:.0%} of cruise")
            elif h == "SLOW" and d["state"] != "ENROUTE":
                ev(d, "OK", "no longer flying a mission, slowdown cleared")
            if d["udp_loss_pct"] >= 25 and time.monotonic() - self.last_warn.get(d["id"], 0) > 15:
                self.last_warn[d["id"]] = time.monotonic()
                self.t.f.log(self.name, f"{d['name']}: UDP link degraded, {d['udp_loss_pct']}% of the last datagrams "
                                        f"missing. Telemetry is lossy but TCP commands are unaffected.", "warn")
        return events

    def step(self):
        events = self.sense()
        if not events:
            return
        for e in events:                                   # recording what the sensors saw is deterministic
            self.t.flag_problem(e["drone_id"], e["kind"], e["detail"])
        if self.llm and any(e["kind"] != "OK" for e in events):
            user = "Anomalies just detected:\n" + json.dumps(events) + "\nFleet:\n" + json.dumps(self.t.get_fleet_state())
            self.llm.run(self.name, SYSTEM_PROMPTS["DETECTOR"], user,
                         ["get_fleet_state", "release_drone_missions", "recall_drone", "wake_optimizer"])
            # safety net: a crashed/stalled/silent drone must never keep its missions, whatever the LLM did
            for e in events:
                if e["kind"] in ("DOWN", "LINK_LOST", "STALLED"):
                    self.t.release_drone_missions(e["drone_id"])
            return
        for e in events:
            k = e["kind"]
            if k in ("DOWN", "LINK_LOST", "STALLED"):
                ids = self.t.release_drone_missions(e["drone_id"])["released"]
                if ids:
                    self.t.f.log(self.name, f"{e['name']}: {', '.join(ids)} returned to DISPATCH for re-assignment.", "warn")
            elif k == "LOW_BATTERY":
                self.t.recall_drone(e["drone_id"])
            elif k == "SLOW":
                self.t.wake_optimizer()


# ====================================================================================== ORCHESTRATOR
class Orchestrator(threading.Thread):
    def __init__(self, fleet, brain="rules"):
        super().__init__(daemon=True, name="agents")
        self.f = fleet
        self.bus = deque()
        self.tools = Tools(fleet, self.bus)
        self.llm = None
        if brain == "llm":
            runner = LLMRunner(self.tools, fleet)
            if runner.available:
                self.llm, fleet.brain = runner, "llm"
                fleet.log("SYSTEM", f"agents use the LLM brain ({runner.model})")
            else:
                fleet.log("SYSTEM", "LLM brain requested but ANTHROPIC_API_KEY is not set: using the rule-based brain", "warn")
        self.detector = DetectorAgent(self.tools, self.llm)
        self.dispatch = DispatchAgent(self.tools, self.bus, self.llm)
        self.optimizer = OptimizerAgent(self.tools, self.bus, self.llm)

    def run(self):
        last_detect = last_opt = 0.0
        while True:
            time.sleep(0.25)
            if not self.f.agents_enabled:
                continue
            now = time.monotonic()
            try:
                if now - last_detect >= 1.0:
                    last_detect = now
                    self.detector.step()
                self.dispatch.step()
                if self.tools.wake.is_set() or now - last_opt >= (12.0 if self.llm else 3.0):
                    self.tools.wake.clear()
                    last_opt = now
                    self.optimizer.step()
            except Exception:
                self.f.log("SYSTEM", "agent error: " + traceback.format_exc().strip().splitlines()[-1], "warn")
                traceback.print_exc()
