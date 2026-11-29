#!/usr/bin/env python3
"""
run_demo.py - one command to start everything: the server plus N drone processes.

    python3 run_demo.py                 # 6 drones, opens the dashboard in your browser
    python3 run_demo.py --drones 8 --brain llm

Each drone is a completely separate OS process talking to the server over real TCP and UDP sockets.
Press Ctrl+C to stop everything.
"""
import argparse
import os
import signal
import subprocess
import sys
import time
import webbrowser

from protocol import HTTP_PORT, TCP_PORT, UDP_PORT

HERE = os.path.dirname(os.path.abspath(__file__))
NAMES = ["Alpha", "Bravo", "Charlie", "Delta", "Echo", "Foxtrot", "Golf", "Hotel", "India", "Juliet"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--drones", type=int, default=6)
    p.add_argument("--brain", choices=["rules", "llm"], default="rules")
    p.add_argument("--http-port", type=int, default=HTTP_PORT)
    p.add_argument("--tcp-port", type=int, default=TCP_PORT)
    p.add_argument("--udp-port", type=int, default=UDP_PORT)
    p.add_argument("--no-browser", action="store_true")
    args = p.parse_args()

    procs = [subprocess.Popen([sys.executable, os.path.join(HERE, "server.py"), "--brain", args.brain,
                               "--http-port", str(args.http_port), "--tcp-port", str(args.tcp_port),
                               "--udp-port", str(args.udp_port)], cwd=HERE)]
    time.sleep(1.0)
    for name in NAMES[:max(1, min(args.drones, len(NAMES)))]:
        procs.append(subprocess.Popen([sys.executable, os.path.join(HERE, "drone.py"), "--name", name, "--quiet",
                                       "--tcp-port", str(args.tcp_port)], cwd=HERE))
        time.sleep(0.15)
    if not args.no_browser:
        webbrowser.open(f"http://localhost:{args.http_port}")

    def stop(*_):
        for pr in procs:
            pr.terminate()
        raise SystemExit(0)

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    while True:
        time.sleep(1)
        if procs[0].poll() is not None:        # server died: take everything down
            stop()


if __name__ == "__main__":
    main()
