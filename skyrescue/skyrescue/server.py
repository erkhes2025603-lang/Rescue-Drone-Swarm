#!/usr/bin/env python3
"""
server.py - the SkyRescue control centre.

    TCP  :9000  one thread per drone: REGISTER/WELCOME, ASSIGN, ACK, MISSION_DONE ...   (reliable)
    UDP  :9001  one thread receiving every drone's telemetry datagrams                  (best effort)
    HTTP :8080  the browser dashboard (live updates pushed with Server-Sent Events)
    agents      DETECTOR + DISPATCH + OPTIMIZER running in their own thread

    python3 server.py                 # then start drones with drone.py, or use run_demo.py
"""
import argparse
import json
import os
import random
import re
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from agents import Orchestrator
from fleet import Fleet
from protocol import (HQ, HTTP_PORT, MAP_SIZE, TCP_PORT, TELEMETRY_HZ, UDP_PORT, JsonLines, unpack_telemetry)

HERE = os.path.dirname(os.path.abspath(__file__))
fleet = Fleet()
CONFIG = {"tcp_port": TCP_PORT, "udp_port": UDP_PORT, "spawn": True}
children = []
demo_lock = threading.Lock()


# ===================================================================================== TCP
def handle_drone(conn, addr):
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)    # small commands: send immediately
    conn.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)    # detect half-open connections
    link = JsonLines(conn)
    drone = None
    try:
        msg = link.recv()
        if not msg or msg.get("type") != "REGISTER":
            return
        drone = fleet.register(link, addr, msg)
        if drone is None:
            link.send({"type": "ERROR", "reason": "a drone with this name is already connected"})
            return
        link.send({"type": "WELCOME", "drone_id": drone.id, "udp_port": CONFIG["udp_port"],
                   "hq": HQ, "map": MAP_SIZE, "telemetry_hz": TELEMETRY_HZ})
        fleet.send_initial_state(drone)
        while True:
            msg = link.recv()
            if msg is None or msg.get("type") == "BYE":
                break
            fleet.on_tcp_message(drone, msg)
    except (OSError, ValueError):
        pass
    finally:
        if drone is not None:
            fleet.on_tcp_closed(drone, link)
        link.close()


def tcp_server(host):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, CONFIG["tcp_port"]))
    srv.listen(64)
    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle_drone, args=(conn, addr), daemon=True).start()


# ===================================================================================== UDP
def udp_server(host):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
    sock.bind((host, CONFIG["udp_port"]))
    while True:
        data, _addr = sock.recvfrom(2048)       # no connection, no handshake: just datagrams
        pkt = unpack_telemetry(data)
        if pkt is None:
            fleet.stats["udp_bad"] += 1
            continue
        fleet.on_telemetry(pkt)


def sampler():
    while True:
        time.sleep(0.5)
        fleet.sample()


# ===================================================================================== scenario
def spawn_drone(name):
    cmd = [sys.executable, os.path.join(HERE, "drone.py"), "--name", name, "--server", "127.0.0.1",
           "--tcp-port", str(CONFIG["tcp_port"]), "--start", "hq", "--quiet"]
    children.append(subprocess.Popen(cmd, cwd=HERE))


def run_demo_script():
    if not demo_lock.acquire(blocking=False):
        return

    def script():
        try:
            log = fleet.log
            log("DEMO", "scenario: routine missions -> EMERGENCY -> storm -> drone crash")
            for i in range(6):
                x, y = fleet.random_point()
                fleet.create_mission(x, y, 2 if i % 3 == 0 else 1)
                time.sleep(0.6)
            time.sleep(7)
            with fleet.lock:                    # put the emergency right next to a drone that is busy flying
                busy = [d for d in fleet.drones.values() if d.tcp_alive and d.state == "ENROUTE" and d.route]
                if busy:
                    d = random.choice(busy)
                    ex, ey = d.x + random.choice([-1, 1]) * 120, d.y + random.choice([-1, 1]) * 90
                else:
                    ex, ey = fleet.random_point()
            log("DEMO", "!!! injecting an EMERGENCY next to a drone that is busy with another mission")
            fleet.create_mission(ex, ey, 3)
            time.sleep(9)
            with fleet.lock:
                alive = [d for d in fleet.drones.values() if d.tcp_alive]
                busiest = max(alive, key=lambda d: len(d.route), default=None)
            if busiest:
                log("DEMO", f"storm over {busiest.name}")
                fleet.set_storm({"x": busiest.x, "y": busiest.y, "r": 190, "factor": 0.25})
            time.sleep(11)
            fleet.set_storm(None)
            with fleet.lock:
                alive = [d for d in fleet.drones.values() if d.tcp_alive]
                victim = max(alive, key=lambda d: len(d.route), default=None)
            if victim:
                log("DEMO", f"crashing {victim.name}")
                fleet.inject_fault(victim.id, "crash")
            time.sleep(8)
            log("DEMO", "scenario finished")
        finally:
            demo_lock.release()

    threading.Thread(target=script, daemon=True).start()


# ===================================================================================== HTTP
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        if path in ("/", "/index.html"):
            with open(os.path.join(HERE, "dashboard.html"), "rb") as fh:
                body = fh.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/state":
            self.reply(fleet.snapshot())
        elif path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            try:
                while True:
                    self.wfile.write(f"data: {json.dumps(fleet.snapshot())}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(0.2)
            except OSError:
                pass
        else:
            self.reply({"error": "not found"}, 404)

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            self.reply(self.route(self.path, body))
        except (ValueError, KeyError, TypeError) as exc:
            self.reply({"error": str(exc)}, 400)

    def route(self, path, b):
        if path == "/api/mission":
            x, y = b.get("x"), b.get("y")
            if x is None or y is None:
                x, y = fleet.random_point()
            m = fleet.create_mission(float(x), float(y), int(b.get("priority", 1)), b.get("kind"))
            return {"ok": True, "mission": m.id}
        if path == "/api/emergency":
            x, y = b.get("x"), b.get("y")
            if x is None or y is None:
                x, y = fleet.random_point()
            m = fleet.create_mission(float(x), float(y), 3)
            return {"ok": True, "mission": m.id}
        if path == "/api/netem":
            fleet.set_netem(float(b.get("loss", 0)), float(b.get("jitter_ms", 0)))
            return {"ok": True}
        if path == "/api/fault":
            return {"ok": fleet.inject_fault(int(b["drone_id"]), str(b["kind"]))}
        if path == "/api/storm":
            if b.get("clear"):
                fleet.set_storm(None)
            else:
                fleet.set_storm({"x": float(b["x"]), "y": float(b["y"]), "r": float(b.get("r", 180)),
                                 "factor": float(b.get("factor", 0.25))})
            return {"ok": True}
        if path == "/api/agents":
            fleet.agents_enabled = bool(b.get("enabled", True))
            fleet.log("SYSTEM", "AI agents " + ("ENABLED" if fleet.agents_enabled else "PAUSED: missions will not be assigned"),
                      "info" if fleet.agents_enabled else "warn")
            return {"ok": True}
        if path == "/api/optimize":
            orchestrator.tools.wake_optimizer()
            return {"ok": True}
        if path == "/api/respawn":
            name = str(b.get("name", ""))
            if not CONFIG["spawn"] or not re.fullmatch(r"[A-Za-z0-9_-]{1,16}", name):
                return {"ok": False, "error": "spawning disabled or invalid name"}
            spawn_drone(name)
            return {"ok": True}
        if path == "/api/demo":
            run_demo_script()
            return {"ok": True}
        return {"error": "unknown endpoint"}


class Http(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


orchestrator = None


def main():
    global orchestrator
    p = argparse.ArgumentParser(description="SkyRescue server")
    p.add_argument("--host", default="127.0.0.1", help="use 0.0.0.0 to accept drones from other machines")
    p.add_argument("--tcp-port", type=int, default=TCP_PORT)
    p.add_argument("--udp-port", type=int, default=UDP_PORT)
    p.add_argument("--http-port", type=int, default=HTTP_PORT)
    p.add_argument("--brain", choices=["rules", "llm"], default="rules",
                   help="rules = offline scoring agents (default); llm = Claude via ANTHROPIC_API_KEY")
    p.add_argument("--no-spawn", action="store_true", help="dashboard may not start drone processes")
    args = p.parse_args()
    CONFIG.update(tcp_port=args.tcp_port, udp_port=args.udp_port, spawn=not args.no_spawn)

    threading.Thread(target=tcp_server, args=(args.host,), daemon=True).start()
    threading.Thread(target=udp_server, args=(args.host,), daemon=True).start()
    threading.Thread(target=sampler, daemon=True).start()
    orchestrator = Orchestrator(fleet, args.brain)
    orchestrator.start()

    http = Http((args.host, args.http_port), Handler)
    print(f"\n  SkyRescue control centre\n"
          f"    TCP  {args.host}:{args.tcp_port}   (registration + commands)\n"
          f"    UDP  {args.host}:{args.udp_port}   (telemetry)\n"
          f"    Dashboard  http://{'localhost' if args.host in ('127.0.0.1', '0.0.0.0') else args.host}:{args.http_port}\n",
          flush=True)
    try:
        http.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        for c in children:
            c.terminate()


if __name__ == "__main__":
    main()
