#!/usr/bin/env python3
"""Start a broker, sample what it costs once a second, stop it.

    run_broker.py --port PORT [--seconds S] [--out FILE] -- BROKER ARGUMENT...

The first line gives the broker's process and the time it took to accept a
connection. Then one JSON line a second: the broker's memory, the share of a
processor each of its threads used, the system's sockets and memory. The last
line gives the time it took to stop and its exit status. The broker is
stopped by SIGTERM after S seconds, or when this script receives SIGTERM or
SIGINT. Its own output goes to standard error. Exit status: 0 when the broker
ended by SIGTERM with status 0, 1 otherwise.
"""
import argparse
import json
from pathlib import Path
import resource
import signal
import socket
import subprocess
import sys
import time


def fields(path):
    """The `Name: value` lines of a file of /proc, values in KiB."""
    lines = (line.split() for line in path.read_text().splitlines())
    return {words[0].rstrip(":"): int(words[1]) for words in lines
            if len(words) > 1 and words[1].isdigit()}


def threads(process):
    """Each thread's name and its time on a processor, in nanoseconds."""
    used = {}
    for task in (process / "task").iterdir():
        try:
            used[task.name] = ((task / "comm").read_text().strip(),
                               int((task / "schedstat").read_text().split()[0]))
        except (FileNotFoundError, ProcessLookupError):
            pass  # It ended since the directory was read.
    return used


def sockets():
    """The TCP line of sockstat; `mem` is in pages."""
    line = next(line for line in Path("/proc/net/sockstat").read_text().splitlines()
                if line.startswith("TCP:")).split()[1:]
    return dict(zip(line[::2], map(int, line[1::2])))


def sample(process, before, period):
    after = threads(process)
    cpu = {}
    for task, (name, used) in after.items():
        share = (used - before.get(task, (name, 0))[1]) / 1e9 / period
        if share >= 0.0005:
            # Threads of the same name are told apart by their number.
            cpu[f"{name}/{task}"] = round(share, 3)
    memory = fields(process / "status")
    system = fields(Path("/proc/meminfo"))
    return after, {
        "rss_kib": memory["VmRSS"], "peak_kib": memory["VmHWM"], "swap_kib": memory["VmSwap"],
        "threads": len(after), "cpu": round(sum(cpu.values()), 3), "cpu_by_thread": cpu,
        "tcp": sockets(), "available_kib": system["MemAvailable"], "slab_kib": system["Slab"],
        "slab_unreclaimable_kib": system["SUnreclaim"],
    }


def accepts(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def main():
    split = sys.argv.index("--") if "--" in sys.argv else len(sys.argv)
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--seconds", type=float, default=float("inf"))
    parser.add_argument("--out", type=argparse.FileType("w"), default=sys.stdout)
    parser.add_argument("--start-timeout", type=float, default=120)
    parser.add_argument("--stop-timeout", type=float, default=120)
    options = parser.parse_args(sys.argv[1:split])
    command = sys.argv[split + 1:]
    if not command:
        parser.error("no broker after --")
    if accepts(options.port):
        parser.error(f"something already listens on port {options.port}")

    def write(**line):
        print(json.dumps(line), file=options.out, flush=True)

    stop = []
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: stop.append(True))
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    began = time.monotonic()
    # A process group of its own: a Ctrl-C reaches this script alone.
    broker = subprocess.Popen(command, stdout=sys.stderr, process_group=0)
    process = Path("/proc") / str(broker.pid)
    while not accepts(options.port):
        if broker.poll() is not None or stop or time.monotonic() - began > options.start_timeout:
            broker.kill()
            write(pid=broker.pid, started=False, exit=broker.wait())
            return 1
        time.sleep(0.005)
    ready = time.monotonic()
    write(pid=broker.pid, started=True, start_s=round(ready - began, 3))
    before, last, second = threads(process), ready, 0
    while broker.poll() is None and not stop and time.monotonic() < ready + options.seconds:
        second += 1
        while not stop and (left := ready + second - time.monotonic()) > 0:
            time.sleep(min(left, 0.1))
        try:
            at = time.monotonic()
            before, line = sample(process, before, at - last)
            last = at
        except (OSError, KeyError):
            continue  # It is ending: the loop sees it.
        write(s=second, **line)
    began = time.monotonic()
    ended_alone = broker.poll() is not None
    killed = False
    if not ended_alone:
        broker.terminate()
        try:
            broker.wait(options.stop_timeout)
        except subprocess.TimeoutExpired:
            broker.kill()
            killed = True
    status = broker.wait()
    write(stop_s=round(time.monotonic() - began, 3), exit=status, ended_alone=ended_alone,
          killed=killed)
    return 0 if status == 0 and not ended_alone and not killed else 1


if __name__ == "__main__":
    sys.exit(main())
