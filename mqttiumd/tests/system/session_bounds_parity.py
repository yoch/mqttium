#!/usr/bin/env python3
"""The same client sequences of `persistent_client_expiration` and
`max_keepalive` against mqttiumd and the installed Mosquitto 2.1.4, with
bytes written here: what each broker answers, row by row, and whether it is
what that broker is expected to answer.

    python3 session_bounds_parity.py --broker BIN --dir DIR [--port N]
    python3 session_bounds_parity.py --mosquitto --dir DIR [--port N]

Each row prints `name: observed` and `ok` or `DIFFERS (expected ...)`. The
expectations are Mosquitto's except where a row names a stated difference.
Exit status 0 when every row holds. Standard library only; every wait is
bounded; every broker started is stopped and reaped.
"""

from __future__ import annotations

import argparse
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

MOSQUITTO = "/usr/sbin/mosquitto"

# Stated differences, by row: the value mqttiumd answers instead of
# Mosquitto's, and the requirement.
DIFFERENCES = {
    # MQTT 5 3.2.2.3.2: the CONNACK tells the client the interval the broker
    # uses when it is not the client's; Mosquitto sends none.
    "pce v5 SEI 100: CONNACK Session Expiry": 2,
    "pce v5 SEI never: CONNACK Session Expiry": 2,
    # A refused CONNECT changes no state; Mosquitto opens the session first.
    "max_keepalive 3.1.1 refused, then accepted: Session Present": 0,
}


def varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b, n = n % 128, n // 128
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def utf8(s: bytes) -> bytes:
    return struct.pack("!H", len(s)) + s


def packet(first: int, body: bytes) -> bytes:
    return bytes([first]) + varint(len(body)) + body


class Client:
    """One connection: its CONNACK's flags, return code and properties."""

    def __init__(self, port, cid, v5=True, clean=False, keep_alive=0, expiry=None):
        self.v5 = v5
        self.s = socket.create_connection(("127.0.0.1", port), timeout=5)
        props = b"" if expiry is None or not v5 else b"\x11" + struct.pack("!I", expiry)
        flags = 0x02 if clean else 0
        body = utf8(b"MQTT") + bytes([5 if v5 else 4, flags]) + struct.pack("!H", keep_alive)
        if v5:
            body += varint(len(props)) + props
        body += utf8(cid.encode())
        self.s.sendall(packet(0x10, body))
        first, data = self.read()
        assert first == 0x20, first
        self.present, self.rc = data[0] & 1, data[1]
        self.props = parse_props(data[2:]) if v5 else {}

    def read(self, timeout=5.0):
        self.s.settimeout(timeout)
        head = self.s.recv(1)
        if not head:
            raise EOFError
        n, mult = 0, 1
        while True:
            b = self.s.recv(1)
            if not b:
                raise EOFError
            n += (b[0] & 0x7F) * mult
            mult *= 128
            if not b[0] & 0x80:
                break
        data = b""
        while len(data) < n:
            chunk = self.s.recv(n - len(data))
            if not chunk:
                raise EOFError
            data += chunk
        return head[0], data

    def subscribe(self, topic: bytes):
        body = b"\x00\x01" + (b"\x00" if self.v5 else b"") + utf8(topic) + b"\x01"
        self.s.sendall(packet(0x82, body))
        assert self.read()[0] == 0x90

    def publish(self, topic: bytes, payload: bytes):
        body = utf8(topic) + b"\x00\x07" + (b"\x00" if self.v5 else b"") + payload
        self.s.sendall(packet(0x32, body))
        assert self.read()[0] == 0x40

    def messages(self, timeout: float) -> list[bytes]:
        out, end = [], time.monotonic() + timeout
        while (left := end - time.monotonic()) > 0:
            try:
                first, data = self.read(left)
            except (socket.timeout, EOFError):
                break
            if first >> 4 == 3:
                out.append(data)
        return out

    def closed_after(self, timeout: float):
        start = time.monotonic()
        while (left := timeout - (time.monotonic() - start)) > 0:
            try:
                self.read(left)
            except socket.timeout:
                return None
            except (EOFError, ConnectionResetError):
                return time.monotonic() - start
        return None

    def disconnect(self, expiry=None):
        body = b""
        if self.v5 and expiry is not None:
            p = b"\x11" + struct.pack("!I", expiry)
            body = b"\x00" + varint(len(p)) + p
        self.s.sendall(packet(0xE0, body))
        self.s.close()


def parse_props(data: bytes) -> dict[int, int]:
    n, i = 0, 0
    mult = 1
    while True:
        n += (data[i] & 0x7F) * mult
        mult *= 128
        i += 1
        if not data[i - 1] & 0x80:
            break
    end, out = i + n, {}
    sizes = {0x21: 2, 0x22: 2, 0x13: 2, 0x27: 4, 0x11: 4}
    while i < end:
        ident = data[i]
        i += 1
        if ident in (0x12, 0x1F):
            ln = struct.unpack("!H", data[i:i + 2])[0]
            i += 2 + ln
            continue
        size = sizes.get(ident, 1)
        out[ident] = int.from_bytes(data[i:i + size], "big")
        i += size
    return out


class Broker:
    def __init__(self, command, directory: Path, port: int, name: str, lines: str):
        self.dir = directory / name
        self.dir.mkdir(parents=True, exist_ok=True)
        self.port = port
        conf = self.dir / "mosquitto.conf"
        conf.write_text(f"listener {port} 127.0.0.1\nallow_anonymous true\npersistence false\n{lines}")
        self.log = open(self.dir / "broker.out", "w")
        self.proc = subprocess.Popen([*command, "-c", str(conf)], cwd=self.dir,
                                     stdout=self.log, stderr=subprocess.STDOUT)

    def wait_ready(self) -> bool:
        end = time.monotonic() + 15
        while time.monotonic() < end:
            if self.proc.poll() is not None:
                return False
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                return True
            except OSError:
                time.sleep(0.1)
        return False

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log.close()


class Rows:
    def __init__(self, mosquitto: bool):
        self.mosquitto = mosquitto
        self.failed = 0

    def check(self, name: str, observed, expected):
        if not self.mosquitto and name in DIFFERENCES:
            expected = DIFFERENCES[name]
        ok = observed == expected
        self.failed += not ok
        print(f"{name}: {observed!r} {'ok' if ok else f'DIFFERS (expected {expected!r})'}", flush=True)


def refused_values(command, directory, port, rows):
    for line in ["persistent_client_expiration 0s", "persistent_client_expiration 10",
                 "persistent_client_expiration never", "max_keepalive 65536"]:
        b = Broker(command, directory, port, "refused", line + "\n")
        try:
            code = b.proc.wait(10)
        except subprocess.TimeoutExpired:
            code = None
        b.stop()
        rows.check(f"{line}: refused at start", code not in (None, 0), True)


def expiration(command, directory, port, rows):
    b = Broker(command, directory, port, "pce", "persistent_client_expiration 2s\n")
    assert b.wait_ready(), "broker did not start"
    try:
        clients = [("3.1.1", "c311", False, None), ("v5 SEI 100", "c100", True, 100),
                   ("v5 SEI never", "cnever", True, 0xFFFFFFFF)]
        for label, cid, v5, sei in clients:
            c = Client(port, cid, v5=v5, expiry=sei)
            if v5:
                rows.check(f"pce {label}: CONNACK Session Expiry", c.props.get(0x11), None)
            c.subscribe(b"q/" + cid.encode())
            c.disconnect()
            p = Client(port, "pub", clean=True)
            p.publish(b"q/" + cid.encode(), b"m1")
            p.disconnect()
        for label, cid, v5, sei in clients:
            c = Client(port, cid, v5=v5, expiry=sei)
            rows.check(f"pce {label}: quick reconnect, Session Present and message",
                       (c.present, len(c.messages(0.5))), (1, 1))
            c.disconnect()
        d = Client(port, "raised", expiry=1)
        d.disconnect(0xFFFFFFFF)
        lost = time.monotonic()
        time.sleep(max(0.0, 3.2 - (time.monotonic() - lost)))
        for label, cid, v5, sei in clients:
            c = Client(port, cid, v5=v5, expiry=sei)
            rows.check(f"pce {label}: Session Present 3.2 s after", c.present, 0)
            c.disconnect()
        c = Client(port, "raised", expiry=1)
        rows.check("pce v5 DISCONNECT SEI never: Session Present 3.2 s after", c.present, 0)
        c.disconnect()
    finally:
        b.stop()


def keepalive(command, directory, port, rows):
    b = Broker(command, directory, port, "max_keepalive", "max_keepalive 10\n")
    assert b.wait_ready(), "broker did not start"
    try:
        for v5, asked, expected in [(True, 60, (0, 10)), (True, 0, (0, 10)), (True, 10, (0, None)),
                                    (True, 5, (0, None)), (False, 60, (2, None)), (False, 0, (2, None)),
                                    (False, 10, (0, None))]:
            c = Client(port, f"k{int(v5)}{asked}", v5=v5, clean=True, keep_alive=asked)
            label = f"max_keepalive {'v5' if v5 else '3.1.1'} {asked}"
            rows.check(f"{label}: return code, Server Keep Alive", (c.rc, c.props.get(0x13)), expected)
            if c.rc:
                rows.check(f"{label}: closed", c.closed_after(1) is not None, True)
            else:
                c.disconnect()
        c = Client(port, "refused311", v5=False, keep_alive=60)
        c.closed_after(1)
        c = Client(port, "refused311", v5=False, keep_alive=10)
        rows.check("max_keepalive 3.1.1 refused, then accepted: Session Present", c.present, 1)
        c.disconnect()
    finally:
        b.stop()
    b = Broker(command, directory, port, "keepalive_enforced", "max_keepalive 2\n")
    assert b.wait_ready(), "broker did not start"
    try:
        c = Client(port, "silent", keep_alive=60)
        closed = c.closed_after(6)
        rows.check("max_keepalive 2, v5 asks 60, silent: closed within 2.9..5 s",
                   closed is not None and 2.9 <= closed <= 5, True)
    finally:
        b.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--broker", help="the mqttiumd executable")
    which.add_argument("--mosquitto", action="store_true", help=f"run {MOSQUITTO}")
    parser.add_argument("--dir", required=True, type=Path)
    parser.add_argument("--port", type=int, default=22480)
    args = parser.parse_args()
    if args.port <= 20000:
        parser.error("a parity run listens above port 20000")
    command = [MOSQUITTO] if args.mosquitto else [args.broker]
    args.dir.mkdir(parents=True, exist_ok=True)
    rows = Rows(args.mosquitto)
    refused_values(command, args.dir, args.port, rows)
    expiration(command, args.dir, args.port, rows)
    keepalive(command, args.dir, args.port, rows)
    print("all rows hold" if not rows.failed else f"{rows.failed} row(s) differ")
    return 1 if rows.failed else 0


if __name__ == "__main__":
    sys.exit(main())
