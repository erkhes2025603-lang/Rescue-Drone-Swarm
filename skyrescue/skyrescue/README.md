# SkyRescue: a drone search-and-rescue swarm over TCP + UDP

A fleet of simulated rescue drones, each one a **separate OS process**, coordinated by a central server and three cooperating **AI agents**. Telemetry travels over **UDP**, commands over **TCP**, and a browser dashboard shows the map and, more importantly, what each protocol is doing in real time.

```
 drone.py  ×N                                     server.py
┌───────────────┐   TCP :9000  REGISTER / ASSIGN / ACK / FAULT   ┌─────────────────────────────┐
│ simulated     │ <────────── reliable, ordered ───────────────> │ TCP listener (thread/drone) │
│ drone physics │                                                │ UDP listener  (1 thread)    │
│ battery, wind │   UDP :9001  32-byte telemetry, 10 Hz          │ Fleet state + net statistics│
│               │ ───────── best effort, seq-numbered ─────────> │ Agents: DETECTOR · DISPATCH │
└───────────────┘                                                │         · OPTIMIZER         │
                                                                 │ HTTP :8080 → dashboard      │
                                                                 └──────────────┬──────────────┘
                                                                        browser (SSE + canvas)
```

## Run it (no installs, no API key)

Python 3.9+ only, standard library only.

```bash
python3 run_demo.py            # server + 6 drones, opens http://localhost:8080
python3 selftest.py            # automated end-to-end checks (~2 min)
```

Manual mode, one terminal each (drones can run on other computers; use `--host 0.0.0.0` on the server and `--server <ip>` on the drone):

```bash
python3 server.py
python3 drone.py --name Alpha
python3 drone.py --name Bravo
```

## What is TCP and what is UDP, and why

| | UDP (telemetry) | TCP (control) |
|---|---|---|
| Sent | position, battery, speed, state, 10×/s | REGISTER, ASSIGN, RTB, NETEM, FAULT, ACK, MISSION_DONE |
| Format | fixed 32-byte binary struct (`protocol.py`) | newline-delimited JSON |
| Loss | allowed: the next datagram (100 ms later) replaces it | never: a lost command is a lost mission |
| Ordering | not guaranteed, so each datagram has a **sequence number** | guaranteed |
| Connection | none, `sendto()` / `recvfrom()` | 1 persistent connection per drone |

How the code shows the protocol behaviour (not just uses it):

- **Loss is measured from sequence-number gaps.** The server never sees lost datagrams; it infers them from `seq` jumping (`fleet.on_telemetry`).
- **Reordering and duplicates** are detected the same way; a stale datagram never moves a dot backwards.
- **Jitter** uses the RFC 3550 interarrival-jitter estimator.
- **TCP is a byte stream, not messages**, so `JsonLines` in `protocol.py` frames messages by newline and buffers partial reads.
- **`TCP_NODELAY`** is set so tiny commands aren't held back by Nagle's algorithm; **`SO_KEEPALIVE`** detects half-open connections.
- **Every command gets an app-level ACK**, so the dashboard shows commands sent / ACKed / outstanding and a command round-trip time.
- **TCP closing is a signal.** A crashed drone's connection closing is how the server knows it is DOWN, while UDP silence with TCP still open means a radio fault. Different protocols, different diagnoses.

## The demo (about 2 minutes)

Click **▶ Run demo scenario**, or do it by hand:

1. **Emergency.** Press **⚠ EMERGENCY** (or Shift+click the map). Watch the log: DISPATCH compares ETAs, picks the nearest drone, *pulls it off its current mission* and re-dispatches the displaced one.
2. **Packet loss.** Drag the **UDP packet loss** slider to ~30%. The UDP panel shows datagrams missing and the map gets choppy, while the TCP panel still reads *N/N commands ACKed*. This is the key protocol point.
3. **Jitter.** Raise the jitter slider: out-of-order datagrams start appearing.
4. **Radio fault.** Click `radio` on a busy drone. UDP goes silent but TCP stays ESTABLISHED, so DETECTOR flags `LINK_LOST` (not a crash) and its missions are reassigned.
5. **Crash.** Click `crash`. The TCP connection closes, DETECTOR flags `DOWN`, missions are reassigned. `↻ restart drone` brings it back.
6. **Storm** (`⛈`). Drones inside slow down; DETECTOR flags `SLOW` and OPTIMIZER proposes moving work to faster drones.
7. **Pause AI agents.** New missions sit unassigned. This proves the agents are what does the dispatching.

## The agents

| Agent | Perceives | Acts via tools |
|---|---|---|
| **DETECTOR** | silence in UDP, TCP state, speed≈0, speed vs. cruise, battery | `flag_problem`, `release_drone_missions`, `recall_drone`, `wake_optimizer` |
| **DISPATCH** | pending missions, fleet state, ETA estimates | `estimate_eta`, `assign_mission`, `reassign_mission`, approves OPTIMIZER proposals |
| **OPTIMIZER** | assigned missions vs. better candidates | `propose_reassignment` (DISPATCH decides; priority-3 missions are never moved) |

All three only touch the world through the **tool layer** in `agents.py`, and each tool has a JSON schema. They write their reasoning into the log ("Foxtrot 0.4s (pulls M5 off its route) | Echo 3.1s … Assigning Foxtrot").

**Two interchangeable brains** behind the same tools:

- `rules` (default): deterministic scoring, works offline.
- `llm`: Claude drives the same tools through the Anthropic Messages API tool-use loop. If the API fails, the agents fall back to rules automatically, and the dispatcher never leaves a mission waiting.

```bash
export ANTHROPIC_API_KEY=sk-ant-...      # from console.anthropic.com (optional)
python3 run_demo.py --brain llm
```

## Agentic AI in the development process

This project was designed, written and tested with an AI coding agent (Claude): it proposed the architecture, wrote the protocol/server/drones/dashboard, then **ran the system, read the failures and fixed them** (for example, it found and fixed a detector bug where a drone stayed marked `SLOW` after a storm ended, by looking at a screenshot of the running dashboard). `selftest.py` (28 checks) is the safety net the agent used to verify each change.

## Files

| File | Role |
|---|---|
| `protocol.py` | ports, binary UDP packet, TCP JSON-lines framing |
| `drone.py` | one drone: physics, UDP telemetry, TCP commands, fault injection |
| `server.py` | TCP/UDP/HTTP servers, demo scenario |
| `fleet.py` | world state, UDP statistics (loss/jitter/reorder), route planning |
| `agents.py` | tools, three agents, rule + LLM brains |
| `dashboard.html` | live map, Network Lab, fleet table, agent log |
| `run_demo.py` / `selftest.py` | one-command launcher / end-to-end tests |

## Limitations (honest list)

- Everything runs on `localhost` by default, where real UDP loss is ~0%. The loss/jitter sliders **simulate** network conditions by dropping/delaying datagrams in the drone before `sendto()`. Real drones on Wi-Fi would show real loss.
- The map is 2-D with straight-line flight; no obstacles.
- No authentication or encryption on the sockets.
