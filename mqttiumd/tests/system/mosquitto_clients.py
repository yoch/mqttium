#!/usr/bin/env python3
"""Run Mosquitto's own command-line clients against a broker started from a
configuration file: mqttiumd, or the installed Mosquitto for a parity run.

Every call is bounded by a timeout, and every process this module starts is
reaped before the module lets go of it (`Processes`). Standard library only.

    python3 mosquitto_clients.py smoke --broker BIN --dir DIR [--port N]

starts mqttiumd on a minimal loopback configuration in DIR and checks that
`mosquitto_sub -t t -C 1 -W 5` prints what `mosquitto_pub -t t -m x` sends.
`--mosquitto` runs the same check against `/usr/sbin/mosquitto`.
"""

from __future__ import annotations

import argparse
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

MOSQUITTO = "/usr/sbin/mosquitto"
CLIENT_TIMEOUT = 15.0
START_TIMEOUT = 15.0
STOP_TIMEOUT = 10.0
# A Mosquitto parity run listens above this port only.
PARITY_PORT_FLOOR = 20000


class Failed(Exception):
    """A check did not hold."""


def lan_address() -> str:
    """The first non-loopback IPv4 address of this host (`$LAN`)."""
    try:
        out = subprocess.run(
            ["ip", "-o", "-4", "addr", "show", "scope", "global"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        ).stdout
    except (OSError, subprocess.TimeoutExpired):
        out = ""
    for line in out.splitlines():
        fields = line.split()
        if "inet" in fields:
            address = fields[fields.index("inet") + 1].split("/")[0]
            if not address.startswith("127."):
                return address
    raise Failed("no non-loopback IPv4 address")


def free_port(floor: int = PARITY_PORT_FLOOR) -> int:
    """A loopback TCP port above `floor` that nothing listens on now."""
    for _ in range(64):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        if port > floor:
            return port
    raise Failed("no free port above the floor")


class Processes:
    """The processes a run started: each is stopped and reaped at the end."""

    def __init__(self) -> None:
        self.started: list[subprocess.Popen] = []

    def spawn(self, argv: list[str], **kwargs) -> subprocess.Popen:
        process = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=kwargs.pop("stdout", subprocess.PIPE),
            stderr=kwargs.pop("stderr", subprocess.PIPE),
            text=True,
            **kwargs,
        )
        self.started.append(process)
        return process

    def reap(self, process: subprocess.Popen, timeout: float = STOP_TIMEOUT) -> tuple[int, str, str]:
        """Waits for `process` at most `timeout`, then kills it; reaps it."""
        try:
            out, err = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            out, err = process.communicate()
        if process in self.started:
            self.started.remove(process)
        return process.returncode, out or "", err or ""

    def stop(self, process: subprocess.Popen, sig: int = signal.SIGTERM) -> tuple[int, str, str]:
        if process.poll() is None:
            process.send_signal(sig)
        return self.reap(process)

    def close(self) -> None:
        for process in list(self.started):
            self.stop(process)

    def __enter__(self) -> Processes:
        return self

    def __exit__(self, *_exc) -> None:
        self.close()


def run(argv: list[str], timeout: float = CLIENT_TIMEOUT) -> tuple[int, str, str]:
    """One bounded command: its exit code (-9 when it had to be killed),
    standard output and standard error."""
    try:
        done = subprocess.run(
            argv, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout, check=False
        )
    except subprocess.TimeoutExpired as expired:
        return -9, _text(expired.stdout), _text(expired.stderr)
    return done.returncode, done.stdout, done.stderr


def _text(value) -> str:
    if value is None:
        return ""
    return value.decode(errors="replace") if isinstance(value, bytes) else value


def pub(*args: str, timeout: float = CLIENT_TIMEOUT) -> tuple[int, str, str]:
    return run(["mosquitto_pub", *args], timeout)


def sub(*args: str, wait: int = 5, timeout: float | None = None) -> tuple[int, str, str]:
    """`mosquitto_sub` with `-W wait`; the process bound is `wait` plus a margin."""
    return run(["mosquitto_sub", "-W", str(wait), *args], timeout or wait + 5.0)


def passwd(*args: str) -> tuple[int, str, str]:
    return run(["mosquitto_passwd", *args])


def wait_listening(host: str, port: int, process: subprocess.Popen, timeout: float = START_TIMEOUT) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise Failed(f"the broker exited with {process.returncode} before listening")
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise Failed(f"nothing listens on {host}:{port} after {timeout} s")


def start_mqttiumd(processes: Processes, binary: str, conf: Path, host: str, port: int,
                   log: Path) -> subprocess.Popen:
    out = log.open("w")
    broker = processes.spawn([binary, "-c", str(conf)], stdout=out, stderr=subprocess.STDOUT)
    out.close()
    wait_listening(host, port, broker)
    return broker


def start_mosquitto(processes: Processes, conf: Path, host: str, port: int, log: Path) -> subprocess.Popen:
    if port <= PARITY_PORT_FLOOR:
        raise Failed(f"a Mosquitto parity run listens above {PARITY_PORT_FLOOR}, not on {port}")
    out = log.open("w")
    broker = processes.spawn([MOSQUITTO, "-c", str(conf)], stdout=out, stderr=subprocess.STDOUT)
    out.close()
    wait_listening(host, port, broker)
    return broker


def pub_until_received(processes: Processes, sub_args: list[str], pub_args: list[str],
                       wait: int = 5) -> tuple[int, str, str]:
    """Starts `mosquitto_sub -W wait sub_args`, publishes `pub_args` until
    it exits (it may not be subscribed yet), and returns its result."""
    subscriber = processes.spawn(["mosquitto_sub", "-W", str(wait), *sub_args])
    deadline = time.monotonic() + wait
    while subscriber.poll() is None and time.monotonic() < deadline:
        code, _, err = pub(*pub_args)
        if code != 0:
            processes.reap(subscriber, timeout=0)
            raise Failed(f"mosquitto_pub {pub_args} exited {code}: {err.strip()}")
        time.sleep(0.2)
    return processes.reap(subscriber, timeout=wait + 5.0)


def smoke(args: argparse.Namespace) -> int:
    directory = Path(args.dir).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    port = args.port or free_port()
    conf = directory / "minimal.conf"
    lines = [f"listener {port} 127.0.0.1", "allow_anonymous true", "persistence false"]
    if not args.mosquitto:
        lines.append(f"mqttiumd_events {directory / 'events.jsonl'}")
    conf.write_text("\n".join(lines) + "\n")
    with Processes() as processes:
        if args.mosquitto:
            broker = start_mosquitto(processes, conf, "127.0.0.1", port, directory / "mosquitto.log")
        else:
            broker = start_mqttiumd(processes, args.broker, conf, "127.0.0.1", port, directory / "broker.log")
        code, out, err = pub_until_received(
            processes,
            # Explicit ClientIDs: today's broker refuses an empty one.
            ["-h", "127.0.0.1", "-p", str(port), "-i", "l17-sub", "-t", "t", "-C", "1"],
            ["-h", "127.0.0.1", "-p", str(port), "-i", "l17-pub", "-t", "t", "-m", "x"],
        )
        stopped = processes.stop(broker)
    print(f"mosquitto_sub exit {code}, output {out.strip()!r}; broker exit {stopped[0]}")
    if code != 0 or out.strip() != "x":
        print(f"FAIL: {err.strip()}", file=sys.stderr)
        return 1
    print("PASS")
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("smoke", help="publish and receive one message on a minimal conf")
    check.add_argument("--broker", default=os.environ.get("MQTTIUMD_BIN", "mqttiumd"))
    check.add_argument("--dir", required=True, help="a directory of the run's files")
    check.add_argument("--port", type=int, default=0)
    check.add_argument("--mosquitto", action="store_true", help="run against /usr/sbin/mosquitto")
    commands.add_parser("lan", help="print $LAN")
    args = parser.parse_args(argv)
    try:
        if args.command == "lan":
            print(lan_address())
            return 0
        return smoke(args)
    except Failed as failure:
        print(f"FAIL: {failure}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
