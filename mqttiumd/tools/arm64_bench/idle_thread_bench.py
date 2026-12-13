#!/usr/bin/env python3
"""Per-thread cost of an idle mqttiumd: CPU and wake-ups of each broker thread.

N MQTT 5 clients connect (with or without a Will, Keep Alive K, 0 allowed)
and then send nothing but PINGREQ every K/2 seconds (none when K is 0). After
`--settle` seconds, each of `--windows` consecutive windows reads, for every
thread of the broker (name from `comm`), the run time from
`/proc/<pid>/task/<tid>/schedstat` and the voluntary and involuntary context
switches from its `status`, plus the process's `/proc/<pid>/io`. One JSON line
per window is appended to `--out`: CPU ms per second and switches per second
of each thread, and their totals.

Targets are interleaved: every (mode, count, will, Keep Alive) case runs on
each target in the order of `--target` on even repetitions and in the reverse
order on odd ones, each run on a fresh broker and a fresh store directory.

Any broker process is read the same way. A target labelled `mosquitto` (or
`mosquitto-*`) starts Mosquitto with the comparison's configuration
(`persistence false` unless `--mosquitto-conf-fragment`; it runs in the first
mode only and is recorded with mode `mosquitto`). `--attach PID:PORT[:LABEL]`
measures a broker that is already running (any implementation): the clients
connect to PORT and the threads of PID are read; it is neither started nor
stopped, and runs in the first mode only, recorded with mode `attached`.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from compare_common import (  # noqa: E402
    QUEUE_SETTINGS,
    is_mosquitto,
    load_fragment,
    machine_info,
    mosquitto_build_info,
    mosquitto_config,
    mqttiumd_build_info,
    port_answers,
)
from run_arm64_bench import free_port, thread_sample, thread_window  # noqa: E402

SCHEMA_VERSION = 1

MODES = {
    "volatile": ["--storage-mode", "volatile", "--no-db"],
    "log": ["--storage-mode", "log"],
    "durable": ["--storage-mode", "durable"],
}

PINGREQ = b"\xc0\x00"


def varint(n: int) -> bytes:
    out = bytearray()
    while True:
        byte = n % 128
        n //= 128
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def s16(value: bytes) -> bytes:
    return struct.pack("!H", len(value)) + value


def make_connect(cid: str, will: bool, keep_alive: int) -> bytes:
    """A level-5 Clean Start CONNECT; the Will is QoS 1 (the profile refuses Will QoS 0)."""
    flags = 0x02 | (0x0C if will else 0)
    body = b"\x00\x04MQTT\x05" + bytes([flags]) + struct.pack("!H", keep_alive) + b"\x00"
    body += s16(cid.encode())
    if will:
        body += b"\x00" + s16(f"idle/will/{cid}".encode()) + s16(b"gone")
    return b"\x10" + varint(len(body)) + body


def parse_target(text: str) -> tuple[str, Path, list[str]]:
    label, _, rest = text.partition("=")
    if not label or not rest:
        raise SystemExit(f"bad target {text!r}: LABEL=EXECUTABLE[,ARG...]")
    executable, *args = rest.split(",")
    return label, Path(executable).resolve(), args


def io_sample(pid: int) -> dict[str, int]:
    io = {}
    for line in Path(f"/proc/{pid}/io").read_text().splitlines():
        key, value = line.split(":")
        io[key] = int(value)
    return io


class Pinger:
    """Sends PINGREQ on every client every K/2 seconds, staggered, and drains what comes back."""

    def __init__(self, socks: list[socket.socket], keep_alive: int) -> None:
        self.socks = socks
        self.period = keep_alive / 2
        self.sent = 0
        self.failed = 0
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self) -> None:
        count = len(self.socks)
        started = time.monotonic()
        rounds = 0
        while not self.stop.is_set():
            rounds += 1
            for index, s in enumerate(self.socks):
                due = started + self.period * (rounds - 1 + index / count)
                if self.stop.wait(max(0.0, due - time.monotonic())):
                    return
                try:
                    s.sendall(PINGREQ)
                    s.recv(64)  # PINGRESP (two bytes); the client is otherwise silent
                    self.sent += 1
                except OSError:
                    self.failed += 1


class Attached:
    """A broker process this tool did not start: read, never signalled."""

    def __init__(self, pid: int) -> None:
        self.pid = pid

    def poll(self) -> None:
        return None


def parse_attach(text: str) -> tuple[str, int, int]:
    parts = text.split(":")
    if len(parts) not in (2, 3) or not parts[0].isdigit() or not parts[1].isdigit():
        raise SystemExit(f"bad --attach {text!r}: PID:PORT[:LABEL]")
    label = parts[2] if len(parts) == 3 else f"pid{parts[0]}"
    return label, int(parts[0]), int(parts[1])


def run_case(
    label: str,
    binary: Path | None,
    extra: list[str],
    mode: str,
    n: int,
    will: bool,
    keep_alive: int,
    args: argparse.Namespace,
    attach: tuple[int, int] | None = None,
) -> list[dict]:
    work = Path(tempfile.mkdtemp(prefix="idle-threads-", dir=args.work_dir))
    config_text = None
    if attach is not None:
        kind = "attached"
        pid, port = attach
        broker_args: list[str] = []
        command = [f"(attached pid {pid})"]
        try:
            command = Path(f"/proc/{pid}/cmdline").read_bytes().rstrip(b"\0").decode().split("\0")
        except OSError as exc:
            raise SystemExit(f"--attach: cannot read process {pid}: {exc}") from exc
        mode = "attached"
    elif is_mosquitto(label):
        kind = "mosquitto"
        port = free_port()
        config_text = mosquitto_config(port, work, max_inflight=None, queue=args.mosquitto_queue,
                                       fragment=args.fragment)
        (work / "mosquitto.conf").write_text(config_text)
        broker_args = ["-c", str(work / "mosquitto.conf")]
        mode = "mosquitto"
    else:
        kind = "mqttiumd"
        port = free_port()
    events = work / "events.jsonl"
    if kind == "mqttiumd":
        broker_args = [
            "--listen", f"127.0.0.1:{port}",
            "--events", str(events),
            "--event-level", "ops",
            # `--no-db` is the runners' word for "no --db", not a broker option.
            *[a for a in MODES[mode] if a != "--no-db"],
            "--io-threads", str(args.io_threads),
        ]
        if mode != "volatile":
            broker_args += ["--db", str(work / "broker.sqlite")]
        if args.delivery_shards is not None:
            broker_args += ["--delivery-shards", str(args.delivery_shards)]
        if args.max_connections is not None:
            broker_args += ["--max-connections", str(args.max_connections)]
        broker_args += extra
    log = (work / "broker.log").open("wb")
    if kind == "attached":
        proc = Attached(attach[0])
    else:
        command = ["taskset", "-c", args.broker_cpus, str(binary), *broker_args]
        proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
    socks: list[socket.socket] = []
    pinger = None
    rows = []
    try:
        deadline = time.monotonic() + 10
        while True:
            if kind == "mqttiumd":
                if events.exists() and b'"ready"' in events.read_bytes():
                    break
            elif port_answers(port):
                break
            if proc.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"{label}: broker not ready: {(work / 'broker.log').read_text()}")
            time.sleep(0.02)
        for index in range(n):
            s = socket.create_connection(("127.0.0.1", port), timeout=5)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            s.sendall(make_connect(f"idle-{index}", will, keep_alive))
            data = s.recv(64)
            if len(data) < 4 or data[0] != 0x20 or data[3] != 0:
                raise RuntimeError(f"{label} client {index}: bad CONNACK {data!r}")
            socks.append(s)
        if keep_alive:
            pinger = Pinger(socks, keep_alive)
            pinger.thread.start()
        time.sleep(args.settle)
        for window in range(args.windows):
            t0, threads0, io0 = time.monotonic(), thread_sample(proc.pid), io_sample(proc.pid)
            pings0 = pinger.sent if pinger else 0
            time.sleep(args.window)
            t1, threads1, io1 = time.monotonic(), thread_sample(proc.pid), io_sample(proc.pid)
            seconds = t1 - t0
            row = {
                "schema_version": SCHEMA_VERSION,
                "target": label,
                "kind": kind,
                "executable": str(binary) if binary is not None else command[0],
                "broker_args": broker_args,
                "cmd": command,
                "config_text": config_text,
                "mosquitto_conf_fragment": args.fragment if kind == "mosquitto" else None,
                "identity": args.identities.get(label),
                "machine": args.machine,
                "mode": mode,
                "clients": n,
                "will": will,
                "keep_alive": keep_alive,
                "io_threads": args.io_threads,
                "delivery_shards": args.delivery_shards,
                "window": window,
                "pings_in_window": (pinger.sent if pinger else 0) - pings0,
                **thread_window(threads0, threads1, seconds),
                "io_per_s": {key: round((io1[key] - io0[key]) / seconds, 2) for key in io1},
                "load_average": float(Path("/proc/loadavg").read_text().split()[0]),
            }
            rows.append(row)
        # A client the broker closed reads b"" without blocking.
        dropped = 0
        if pinger:
            pinger.stop.set()
            pinger.thread.join()
        for s in socks:
            s.setblocking(False)
            try:
                while True:
                    chunk = s.recv(64)
                    if chunk == b"":
                        dropped += 1
                        break
            except BlockingIOError:
                pass
            except OSError:
                dropped += 1
        for row in rows:
            row["dropped_clients"] = dropped
            row["ping_failures"] = pinger.failed if pinger else 0
        return rows
    finally:
        if pinger:
            pinger.stop.set()
        for s in socks:
            s.close()
        if kind != "attached":
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        log.close()
        shutil.rmtree(work, ignore_errors=True)


def by_name(threads: list[dict]) -> dict[str, list[float]]:
    """Threads of one name merged: [cpu ms/s, voluntary/s, involuntary/s, count]."""
    merged: dict[str, list[float]] = {}
    for t in threads:
        cell = merged.setdefault(t["comm"], [0.0, 0.0, 0.0, 0])
        cell[0] += t["cpu_ms_per_s"]
        cell[1] += t["vol_cs_per_s"]
        cell[2] += t["inv_cs_per_s"]
        cell[3] += 1
    return merged


def print_row(row: dict) -> None:
    head = (
        f"{row['target']} {row['mode']} n={row['clients']} will={int(row['will'])} "
        f"K={row['keep_alive']} window {row['window']} ({row['window_s']} s, "
        f"dropped {row.get('dropped_clients', '?')})"
    )
    print(head, flush=True)
    for name, (cpu, vol, inv, count) in sorted(by_name(row["threads"]).items()):
        print(f"  {name:24s} x{count}  cpu {cpu:8.4f} ms/s  vol {vol:8.2f}/s  inv {inv:6.2f}/s", flush=True)
    print(
        f"  {'total':24s}     cpu {row['total_cpu_ms_per_s']:8.4f} ms/s  vol {row['total_vol_cs_per_s']:8.2f}/s"
        f"  inv {row['total_inv_cs_per_s']:6.2f}/s",
        flush=True,
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", action="append", default=[],
                    help="LABEL=EXECUTABLE[,ARG...]; LABEL mosquitto (or mosquitto-*) starts Mosquitto")
    ap.add_argument("--attach", action="append", default=[],
                    help="PID:PORT[:LABEL] of a running broker to measure (not started, not stopped)")
    ap.add_argument("--mosquitto-conf-fragment", default=None,
                    help="file whose lines replace 'persistence false' in Mosquitto's configuration "
                         "({run_dir} = the run's directory); recorded verbatim")
    ap.add_argument("--mosquitto-queue", choices=sorted(QUEUE_SETTINGS), default="default",
                    help="Mosquitto queue setting (default: its own max_queued_messages 1000)")
    ap.add_argument("--modes", default="log,durable", help=f"comma-separated, of {sorted(MODES)}")
    ap.add_argument("--counts", default="1,200", help="idle clients per run, comma-separated")
    ap.add_argument("--wills", default="off", help="comma-separated off,on: every client with or without a Will")
    ap.add_argument("--keep-alives", default="0", help="Keep Alive seconds, comma-separated; 0 sends no PINGREQ")
    ap.add_argument("--io-threads", type=int, default=2)
    ap.add_argument("--delivery-shards", type=int, default=None)
    ap.add_argument("--max-connections", type=int, default=None)
    ap.add_argument("--reps", type=int, default=1, help="fresh brokers per case and target")
    ap.add_argument("--windows", type=int, default=2, help="consecutive windows per broker")
    ap.add_argument("--settle", type=float, default=10.0)
    ap.add_argument("--window", type=float, default=60.0)
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--work-dir", default="/var/tmp")
    ap.add_argument("--out", required=True, help="JSON lines, appended")
    args = ap.parse_args()
    targets = [parse_target(t) for t in args.target]
    attached = [parse_attach(a) for a in args.attach]
    if not targets and not attached:
        ap.error("give at least one --target or --attach")
    args.fragment = load_fragment(args.mosquitto_conf_fragment)
    args.machine = machine_info()
    args.identities = {
        label: (mosquitto_build_info(binary) if is_mosquitto(label) else mqttiumd_build_info(binary))
        for label, binary, _ in targets
    }
    modes = [m for m in args.modes.split(",") if m]
    unknown = [m for m in modes if m not in MODES]
    if unknown:
        ap.error(f"unknown modes: {unknown}")
    counts = [int(c) for c in args.counts.split(",")]
    wills = [{"off": False, "on": True}[w] for w in args.wills.split(",")]
    keep_alives = [int(k) for k in args.keep_alives.split(",")]
    if any(not 0 <= k <= 65535 for k in keep_alives):
        ap.error("Keep Alive is 0..65535")
    out = Path(args.out)
    for mode in modes:
        for n in counts:
            for will in wills:
                for keep_alive in keep_alives:
                    for rep in range(args.reps):
                        # Mosquitto and attached brokers have no storage mode: first mode only.
                        cases = [(label, binary, extra, None) for label, binary, extra in targets
                                 if mode == modes[0] or not is_mosquitto(label)]
                        if mode == modes[0]:
                            cases += [(label, None, [], (pid, port)) for label, pid, port in attached]
                        order = cases if rep % 2 == 0 else cases[::-1]
                        for label, binary, extra, attach in order:
                            for row in run_case(label, binary, extra, mode, n, will, keep_alive, args,
                                                attach=attach):
                                row["rep"] = rep
                                with out.open("a") as stream:
                                    stream.write(json.dumps(row) + "\n")
                                print_row(row)
    return 0


if __name__ == "__main__":
    sys.exit(main())
