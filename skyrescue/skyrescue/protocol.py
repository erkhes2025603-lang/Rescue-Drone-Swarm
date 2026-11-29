"""
protocol.py - the wire protocol shared by the server and every drone.

Two channels, two very different jobs:

  UDP  (fire-and-forget, 10 Hz)  binary telemetry datagram: position, battery, speed, state
  TCP  (reliable, ordered)       newline-delimited JSON: REGISTER, ASSIGN, ACK, NETEM, FAULT ...

Why binary for UDP and JSON for TCP?
  * Telemetry is tiny, constant and disposable. A fixed-size struct is cheap to build and parse,
    and a datagram arrives whole or not at all. If one is lost, the next one (100 ms later)
    makes it irrelevant, so retransmitting it would be wasted effort.
  * Commands are rare, must NEVER be lost or reordered, and benefit from being readable and
    extensible. That is exactly what TCP guarantees.
"""
import json
import socket
import struct
import threading

# ---- network ports -------------------------------------------------------------------------
TCP_PORT = 9000     # drone <-> server control channel
UDP_PORT = 9001     # drone -> server telemetry
HTTP_PORT = 8080    # browser dashboard

# ---- simulation constants (shared so the server's estimates match the drones' physics) -----
MAP_SIZE = 1000.0
HQ = (500.0, 500.0)
TELEMETRY_HZ = 10
DRAIN_PER_UNIT = 0.006     # battery % consumed per map unit flown
LOW_BATTERY = 25.0         # server recalls a drone below this
DWELL_SECONDS = 1.5        # time a drone hovers over a survivor
ARRIVE_RADIUS = 8.0
CHARGE_RATE = 8.0          # battery % per second while charging at HQ

# ---- UDP telemetry datagram ------------------------------------------------------------------
STATES = ["PATROL", "ENROUTE", "ONSITE", "RTB", "CHARGING"]
STATE_ID = {name: i for i, name in enumerate(STATES)}

MAGIC = 0x5A
# network byte order ("!"), no padding:
#   magic u8 | drone_id u8 | seq u32 | timestamp f64 | x f32 | y f32 | battery f32 | speed f32 | state u8 | queue_len u8
TELEMETRY_FMT = "!BBIdffffBB"
TELEMETRY_SIZE = struct.calcsize(TELEMETRY_FMT)   # 32 bytes


def pack_telemetry(drone_id, seq, ts, x, y, battery, speed, state, queue_len):
    return struct.pack(TELEMETRY_FMT, MAGIC, drone_id, seq & 0xFFFFFFFF, ts,
                       x, y, battery, speed, STATE_ID[state], min(queue_len, 255))


def unpack_telemetry(data):
    """Return a dict, or None if the datagram is malformed (wrong size / magic): UDP can hand us junk."""
    if len(data) != TELEMETRY_SIZE:
        return None
    magic, drone_id, seq, ts, x, y, battery, speed, state, qlen = struct.unpack(TELEMETRY_FMT, data)
    if magic != MAGIC or state >= len(STATES):
        return None
    return {"drone_id": drone_id, "seq": seq, "ts": ts, "x": x, "y": y,
            "battery": battery, "speed": speed, "state": STATES[state], "queue_len": qlen}


# ---- TCP framing -----------------------------------------------------------------------------
class JsonLines:
    """
    Newline-delimited JSON over a TCP socket.

    TCP is a byte STREAM, not a message protocol: one send() can arrive split across several
    recv() calls, and two send() calls can arrive glued together. So we frame messages ourselves:
    one JSON object per line, and we keep a buffer until we have a complete line.
    """

    def __init__(self, sock):
        self.sock = sock
        self.buf = b""
        self.send_lock = threading.Lock()
        self.bytes_out = 0
        self.bytes_in = 0

    def send(self, msg):
        data = (json.dumps(msg, separators=(",", ":")) + "\n").encode()
        with self.send_lock:
            self.sock.sendall(data)
            self.bytes_out += len(data)

    def recv(self):
        """Block until one full message arrives. Returns a dict, or None when the peer closed."""
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                return None
            self.bytes_in += len(chunk)
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return json.loads(line)

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)     # also wakes up a thread blocked in recv()
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
