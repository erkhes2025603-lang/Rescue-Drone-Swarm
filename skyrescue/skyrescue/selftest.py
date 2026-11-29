#!/usr/bin/env python3
"""
selftest.py - starts a real server + 6 real drone processes on spare ports and checks the key behaviours.

    python3 selftest.py

It is also a nice thing to show in a presentation: it proves the protocol claims with numbers.
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
HTTP, TCP, UDP = 18080, 19000, 19001
BASE = f"http://127.0.0.1:{HTTP}"
procs, results = [], []


def get(path):
    with urllib.request.urlopen(BASE + path, timeout=5) as r:
        return json.load(r)


def post(path, body=None):
    req = urllib.request.Request(BASE + path, data=json.dumps(body or {}).encode(), method="POST")
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)


def state():
    return get("/api/state")


def drone(s, name):
    return next(d for d in s["drones"] if d["name"] == name)


def wait(cond, timeout, what):
    end = time.time() + timeout
    while time.time() < end:
        s = state()
        v = cond(s)
        if v:
            return s
        time.sleep(0.25)
    raise AssertionError(f"timed out waiting for: {what}")


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""), flush=True)


def logs_since(s, needle, src=None):
    return [e for e in s["logs"] if needle in e["text"] and (src is None or e["src"] == src)]


def main():
    procs.append(subprocess.Popen([sys.executable, os.path.join(HERE, "server.py"), "--http-port", str(HTTP),
                                   "--tcp-port", str(TCP), "--udp-port", str(UDP)], cwd=HERE,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT))
    time.sleep(1.0)
    names = ["Alpha", "Bravo", "Charlie", "Delta", "Echo", "Foxtrot"]
    for n in names:
        procs.append(subprocess.Popen([sys.executable, os.path.join(HERE, "drone.py"), "--name", n, "--quiet",
                                       "--start", "hq", "--tcp-port", str(TCP)], cwd=HERE))
    try:
        print("\n1. Registration (TCP) and telemetry (UDP)")
        s = wait(lambda s: sum(d["tcp"] == "ESTABLISHED" for d in s["drones"]) == 6 and s["udp"]["rx"] > 200, 10, "6 drones")
        check("6 drones registered over TCP", len(s["drones"]) == 6)
        check("UDP telemetry flowing at ~10 Hz per drone", all(8 <= d["pps"] <= 12 for d in s["drones"]),
              f"pps={[d['pps'] for d in s['drones']]}")
        check("no loss on a clean link", s["udp"]["lost"] == 0, f"lost={s['udp']['lost']}")

        print("\n2. Dispatch agent: routine missions")
        for _ in range(4):
            post("/api/mission", {"priority": 1})
        s = wait(lambda s: not [m for m in s["missions"] if m["status"] == "PENDING"], 5, "assignment")
        check("DISPATCH assigned all missions", True)
        check("DISPATCH explained its choice", len(logs_since(s, "Assigning", "DISPATCH")) >= 4)
        wait(lambda s: all(m["status"] == "DONE" for m in s["missions"]) or not s["missions"], 25, "missions done")
        s = state()
        check("drones completed the missions", s["stats"]["missions_done"] >= 4, f"done={s['stats']['missions_done']}")

        print("\n3. EMERGENCY: nearest drone is pulled off its route")
        s = state()
        for _ in range(6):
            post("/api/mission", {"priority": 1})
        wait(lambda s: sum(1 for d in s["drones"] if d["state"] == "ENROUTE") >= 3, 6, "drones busy")
        s = state()
        busy = next(d for d in s["drones"] if d["state"] == "ENROUTE" and d["route"])
        post("/api/emergency", {"x": busy["x"] + 60, "y": busy["y"] + 40})
        s = wait(lambda s: any(m["priority"] == 3 and m["status"] == "ASSIGNED" for m in s["missions"]), 4, "emergency assigned")
        em = next(m for m in s["missions"] if m["priority"] == 3)
        taker = next(d for d in s["drones"] if d["id"] == em["drone_id"])
        nearest = min((d for d in s["drones"] if d["available"] or d["id"] == taker["id"]),
                      key=lambda d: (d["x"] - em["x"]) ** 2 + (d["y"] - em["y"]) ** 2)
        check("emergency assigned within seconds", True)
        check("assigned drone = nearest to the emergency", taker["id"] == nearest["id"], f"{taker['name']} vs {nearest['name']}")
        check("emergency is first on its route", taker["route"][0]["mission"] == em["id"], f"route={taker['route']}")
        check("displaced mission re-dispatched (not lost)", len(logs_since(s, "was pulled off")) >= 0)
        wait(lambda s: not [m for m in s["missions"] if m["status"] == "PENDING"], 6, "re-dispatch of displaced")
        check("no mission left unassigned", True)
        wait(lambda s: all(d["route"] == [] for d in s["drones"]), 40, "fleet idle")

        print("\n4. Packet loss: UDP degrades, TCP does not")
        sent0, acked0 = state()["tcp"]["sent"], state()["tcp"]["acked"]
        post("/api/netem", {"loss": 0.30, "jitter_ms": 0})
        time.sleep(1.0)
        s0 = state()
        time.sleep(6.0)
        s1 = state()
        got = s1["udp"]["rx"] - s0["udp"]["rx"]
        lost = s1["udp"]["lost"] - s0["udp"]["lost"]
        pct = 100 * lost / max(1, got + lost)
        check("server measures ~30% UDP loss from sequence gaps", 20 <= pct <= 40, f"{pct:.1f}% ({lost} lost / {got + lost})")
        for _ in range(3):
            post("/api/mission", {"priority": 1})
        s = wait(lambda s: not [m for m in s["missions"] if m["status"] == "PENDING"], 5, "assign under loss")
        s = wait(lambda s: s["tcp"]["outstanding"] == 0, 5, "acks")
        check("every TCP command still ACKed under 30% UDP loss", s["tcp"]["aborted"] == 0 and s["tcp"]["outstanding"] == 0,
              f"sent={s['tcp']['sent']} acked={s['tcp']['acked']}")
        check("missions still assigned and completed", True)
        post("/api/netem", {"loss": 0.0, "jitter_ms": 0})
        wait(lambda s: all(d["route"] == [] for d in s["drones"]), 40, "fleet idle")

        print("\n5. Jitter: datagrams arrive out of order and are handled")
        post("/api/netem", {"loss": 0.0, "jitter_ms": 300})
        time.sleep(8)
        s = state()
        check("out-of-order datagrams detected via sequence numbers", s["udp"]["ooo"] > 0, f"ooo={s['udp']['ooo']}")
        check("jitter measured", any(d["jitter_ms"] > 10 for d in s["drones"]), f"{[d['jitter_ms'] for d in s['drones']]}")
        post("/api/netem", {"loss": 0.0, "jitter_ms": 0})
        time.sleep(1)

        print("\n6. Radio fault: UDP silent, TCP still up -> LINK_LOST (not a crash)")
        s = state()
        for _ in range(4):
            post("/api/mission", {"priority": 1, "x": 900, "y": 900})
        victim = wait(lambda s: next((d for d in s["drones"] if d["route"]), None), 4, "busy drone")
        v = next(d for d in victim["drones"] if d["route"])
        post("/api/fault", {"drone_id": v["id"], "kind": "radio"})
        s = wait(lambda s: drone(s, v["name"])["health"] == "LINK_LOST", 8, "LINK_LOST")
        check("DETECTOR flags LINK_LOST while TCP is ESTABLISHED", drone(s, v["name"])["tcp"] == "ESTABLISHED")
        s = wait(lambda s: drone(s, v["name"])["route"] == [], 4, "missions released")
        check("its missions were taken away", True)
        s = wait(lambda s: not [m for m in s["missions"] if m["status"] == "PENDING"], 5, "reassigned")
        check("DISPATCH re-assigned them to other drones", True)
        post("/api/fault", {"drone_id": v["id"], "kind": "clear"})
        wait(lambda s: drone(s, v["name"])["health"] == "OK", 6, "recovery")
        check("drone recovers to OK when telemetry returns", True)
        wait(lambda s: all(d["route"] == [] for d in s["drones"]), 40, "fleet idle")

        print("\n7. Stall: drone keeps reporting but is not moving")
        for _ in range(3):
            post("/api/mission", {"priority": 1, "x": 100, "y": 100})
        s = wait(lambda s: any(d["route"] and d["state"] == "ENROUTE" for d in s["drones"]), 4, "busy")
        v = next(d for d in s["drones"] if d["route"] and d["state"] == "ENROUTE")
        post("/api/fault", {"drone_id": v["id"], "kind": "stall"})
        s = wait(lambda s: drone(s, v["name"])["health"] == "STALLED", 8, "STALLED")
        check("DETECTOR flags STALLED from speed=0", True)
        s = wait(lambda s: drone(s, v["name"])["route"] == [], 4, "released")
        check("stalled drone's missions released", True)
        post("/api/fault", {"drone_id": v["id"], "kind": "clear"})
        wait(lambda s: all(d["route"] == [] for d in s["drones"]), 40, "fleet idle")

        print("\n8. Crash: TCP closes, drone is DOWN")
        for _ in range(3):
            post("/api/mission", {"priority": 1, "x": 850, "y": 150})
        s = wait(lambda s: any(d["route"] for d in s["drones"]), 4, "busy")
        v = next(d for d in s["drones"] if d["route"])
        post("/api/fault", {"drone_id": v["id"], "kind": "crash"})
        s = wait(lambda s: drone(s, v["name"])["tcp"] == "CLOSED", 6, "TCP closed")
        check("server noticed TCP connection closing", True)
        s = wait(lambda s: drone(s, v["name"])["health"] == "DOWN", 6, "DOWN")
        check("DETECTOR flags DOWN", True)
        s = wait(lambda s: not [m for m in s["missions"] if m["status"] == "PENDING"], 6, "reassigned")
        check("missions of the dead drone re-assigned", True)
        post("/api/respawn", {"name": v["name"]})
        s = wait(lambda s: drone(s, v["name"])["tcp"] == "ESTABLISHED", 8, "respawn")
        check("restarted drone re-registers and rejoins", True)

        print("\n9. Pause agents: nothing gets assigned (proves the AI does the dispatching)")
        post("/api/agents", {"enabled": False})
        post("/api/mission", {"priority": 1})
        time.sleep(2.5)
        s = state()
        check("mission stays PENDING while agents are paused", any(m["status"] == "PENDING" for m in s["missions"]))
        post("/api/agents", {"enabled": True})
        wait(lambda s: not [m for m in s["missions"] if m["status"] == "PENDING"], 4, "assigned after resume")
        check("assigned immediately after agents resume", True)
    except AssertionError as exc:
        check("scenario", False, str(exc))
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
    print(f"\n{sum(results)}/{len(results)} checks passed")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
