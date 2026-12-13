"""Shared pieces of the drivers that compare mqttiumd with Mosquitto.

- `machine_info`, `disk_info`, `mosquitto_build_info`: metadata recorded in every row.
- `mosquitto_config`: the Mosquitto configuration the comparison writes, with the queue
  setting and the persistence fragment chosen by the caller (default: unbounded queue,
  `persistence false`, as the load runners always wrote it).
- `Broker`: one broker process (mqttiumd or Mosquitto) on a loopback port, started, stopped
  (SIGTERM or SIGKILL) and restarted on the same store.
- `Client`: a small asyncio MQTT 5 client (CONNECT, SUBSCRIBE, PUBLISH QoS 0/1/2 both ways,
  DISCONNECT), enough for the drivers; it is not a general client.

Standard library only. The placeholder `{run_dir}` in a Mosquitto fragment or in an
mqttiumd target argument stands for the run's own directory.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import socket
import struct
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from run_arm64_bench import free_port, mosquitto_identity, process_cpu_seconds  # noqa: E402

MODES = {
    "volatile": ["--storage-mode", "volatile", "--no-db"],
    "log": ["--storage-mode", "log"],
    "durable": ["--storage-mode", "durable"],
}

QUEUE_SETTINGS = {
    # The load runners' setting: no queue bound (throughput rows).
    "unbounded": ["max_queued_messages 0"],
    # Mosquitto's own defaults (max_queued_messages 1000): the rows about limits and slow consumers.
    "default": [],
}

DEFAULT_PERSISTENCE = "persistence false"


# ---------------------------------------------------------------------------
# Metadata


def _read(path: str) -> str:
    try:
        return Path(path).read_text().strip().replace("\x00", "")
    except OSError:
        return ""


def machine_info() -> dict:
    """What the run ran on: board, kernel, CPUs, memory (no host name)."""
    mem_kb = 0
    for line in _read("/proc/meminfo").splitlines():
        if line.startswith("MemTotal:"):
            mem_kb = int(line.split()[1])
    governors = sorted(
        {_read(f"/sys/devices/system/cpu/cpu{n}/cpufreq/scaling_governor") for n in range(os.cpu_count() or 0)} - {""}
    )
    return {
        "model": _read("/proc/device-tree/model") or platform.machine(),
        "arch": platform.machine(),
        "kernel": platform.release(),
        "cpus": os.cpu_count(),
        "mem_total_kb": mem_kb,
        "cpufreq_governors": governors,
        "python": platform.python_version(),
    }


def disk_info(path: Path | str) -> dict:
    """The file system and block device under `path`: mount, source, type, options, and the
    device's model, scheduler and rotational flag (durable rows state their device)."""
    out = {"path": str(path)}
    try:
        line = subprocess.check_output(
            ["findmnt", "-n", "-o", "TARGET,SOURCE,FSTYPE,OPTIONS", "-T", str(path)], text=True
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return out
    parts = line.split(None, 3)
    out.update(zip(("mount", "source", "fstype", "options"), parts, strict=False))
    source = out.get("source", "")
    if source.startswith("/dev/"):
        try:
            parent = subprocess.check_output(["lsblk", "-no", "pkname", source], text=True).strip()
        except (OSError, subprocess.CalledProcessError):
            parent = ""
        dev = parent or Path(source).name
        out["block_device"] = dev
        out["device_model"] = _read(f"/sys/block/{dev}/device/model")
        out["scheduler"] = _read(f"/sys/block/{dev}/queue/scheduler")
        out["rotational"] = _read(f"/sys/block/{dev}/queue/rotational")
    try:
        st = os.statvfs(path)
        out["fs_size_bytes"] = st.f_frsize * st.f_blocks
        out["fs_free_bytes"] = st.f_frsize * st.f_bavail
    except OSError:
        pass
    return out


def mosquitto_build_info(binary: Path | str) -> dict:
    """Version and digest (`mosquitto -h`), the full `-h` text, and the Debian package that
    owns the binary with its version and dependencies (`dpkg -S`, `dpkg -s`) when there is one."""
    path = Path(binary).resolve()
    info = dict(mosquitto_identity(path))
    info["path"] = str(path)
    info["help_text"] = subprocess.run([str(path), "-h"], capture_output=True, text=True).stdout
    try:
        owner = subprocess.run(["dpkg", "-S", str(path)], capture_output=True, text=True)
        package = owner.stdout.split(":", 1)[0].strip() if owner.returncode == 0 else ""
    except OSError:
        package = ""
    if package:
        status = subprocess.run(["dpkg", "-s", package], capture_output=True, text=True).stdout
        fields = {}
        for line in status.splitlines():
            key, sep, value = line.partition(":")
            if sep and not line.startswith(" ") and key in ("Package", "Version", "Architecture", "Depends"):
                fields[key.lower()] = value.strip()
        info["package"] = fields
    return info


def mqttiumd_build_info(binary: Path | str) -> dict:
    path = Path(binary).resolve()
    with path.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    return {"path": str(path), "sha256": digest, "bytes": path.stat().st_size}


# ---------------------------------------------------------------------------
# Mosquitto configuration


def load_fragment(path: str | None) -> str | None:
    """The text of a Mosquitto configuration fragment file, or None for the default."""
    if not path:
        return None
    text = Path(path).read_text()
    for line in text.splitlines():
        word = line.split("#", 1)[0].strip().split(" ", 1)[0]
        if word in ("listener", "port", "max_queued_messages", "max_inflight_messages", "allow_anonymous"):
            raise SystemExit(f"{path}: the fragment may not set {word!r}; the runner sets it")
    return text


def fragment_lines(fragment: str | None, run_dir: Path | str) -> list[str]:
    """The persistence lines: the fragment with `{run_dir}` substituted, else `persistence false`."""
    if fragment is None:
        return [DEFAULT_PERSISTENCE]
    return [line.replace("{run_dir}", str(run_dir)) for line in fragment.splitlines() if line.strip()]


def mosquitto_config(
    port: int,
    run_dir: Path | str,
    *,
    max_inflight: int | None = 8,
    queue: str = "unbounded",
    fragment: str | None = None,
    log_type: str = "error",
    extra: list[str] | None = None,
) -> str:
    lines = [
        f"listener {port} 127.0.0.1",
        "set_tcp_nodelay true",
        "max_connections -1",
    ]
    if max_inflight is not None:
        lines.append(f"max_inflight_messages {max_inflight}")
    lines += QUEUE_SETTINGS[queue]
    lines.append("allow_anonymous true")
    if os.geteuid() == 0:
        lines.append("user root")
    lines += list(extra or [])
    lines += fragment_lines(fragment, run_dir)
    lines += [f"log_type {log_type}", ""]
    return "\n".join(lines)


def substitute_run_dir(args: list[str], run_dir: Path | str) -> list[str]:
    return [a.replace("{run_dir}", str(run_dir)) for a in args]


# ---------------------------------------------------------------------------
# Targets and brokers


def parse_target(text: str) -> tuple[str, Path, list[str]]:
    """LABEL=EXECUTABLE[,ARG...]; the label `mosquitto` (or `mosquitto-*`) selects Mosquitto."""
    label, _, rest = text.partition("=")
    if not label or not rest:
        raise SystemExit(f"bad target {text!r}: LABEL=EXECUTABLE[,ARG...]")
    executable, *args = rest.split(",")
    return label, Path(executable).resolve(), args


def is_mosquitto(label: str) -> bool:
    return label == "mosquitto" or label.startswith("mosquitto-")


def add_broker_args(ap, *, default_mode: str = "volatile") -> None:
    ap.add_argument(
        "--target",
        action="append",
        required=True,
        help="LABEL=EXECUTABLE[,ARG...]; LABEL mosquitto (or mosquitto-*) starts Mosquitto, "
        "any other label mqttiumd with --mode and its own ARGs after it (ARGs may use {run_dir})",
    )
    ap.add_argument("--mode", choices=sorted(MODES), default=default_mode, help="mqttiumd storage mode")
    ap.add_argument("--io-threads", type=int, default=2, help="mqttiumd --io-threads (a target's own wins)")
    ap.add_argument(
        "--mosquitto-conf-fragment",
        default=None,
        help="file whose lines replace 'persistence false' in the Mosquitto configuration "
        "({run_dir} is the run's directory); recorded verbatim",
    )
    ap.add_argument(
        "--mosquitto-queue",
        choices=sorted(QUEUE_SETTINGS),
        default="default",
        help="Mosquitto queue setting: 'default' (max_queued_messages 1000) or 'unbounded' (max_queued_messages 0)",
    )
    ap.add_argument(
        "--mosquitto-max-inflight",
        type=int,
        default=8,
        help="Mosquitto max_inflight_messages (8 = mqttiumd's Receive Maximum)",
    )
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--gen-cpus", default="3", help="CPUs of this driver process")
    ap.add_argument("--work-dir", default="/var/tmp", help="parent of each run's directory")
    ap.add_argument("--out", required=True, help="JSON lines, appended")


def pin_self(cpus: str) -> None:
    if cpus:
        os.sched_setaffinity(0, {int(c) for c in cpus.split(",") if c.strip()})


class Broker:
    """One broker process on 127.0.0.1:`port` with its store in `run_dir`; its log, event
    journal and configuration go to `aux_dir` (default: `run_dir`)."""

    def __init__(
        self,
        label: str,
        exe: Path,
        target_args: list[str],
        run_dir: Path,
        args,
        *,
        max_connections: int = 4096,
        log_type: str = "error",
        aux_dir: Path | None = None,
    ) -> None:
        self.label = label
        self.kind = "mosquitto" if is_mosquitto(label) else "mqttiumd"
        self.exe = Path(exe)
        self.run_dir = Path(run_dir)
        self.port = free_port()
        self.proc: subprocess.Popen | None = None
        self.started_at = 0.0
        aux = Path(aux_dir) if aux_dir is not None else self.run_dir
        self.log_path = aux / "broker.log"
        # mqttiumd wants a new event journal at each start: events-0.jsonl, events-1.jsonl, ...
        self.aux = aux
        self.starts = 0
        self.events = aux / "events-0.jsonl"
        self.config_text = None
        self.fragment = load_fragment(args.mosquitto_conf_fragment) if self.kind == "mosquitto" else None
        if self.kind == "mosquitto":
            self.config_text = mosquitto_config(
                self.port,
                self.run_dir,
                max_inflight=args.mosquitto_max_inflight,
                queue=args.mosquitto_queue,
                fragment=self.fragment,
                log_type=log_type,
            )
            conf = aux / "mosquitto.conf"
            conf.write_text(self.config_text)
            self.broker_args = ["-c", str(conf)]
            self.mode = "mosquitto"
        else:
            mode = MODES[args.mode]
            extra = substitute_run_dir(target_args, self.run_dir)
            cmd = [
                "--listen",
                f"127.0.0.1:{self.port}",
                "--events",
                "{events}",
                "--event-level",
                "ops",
                *[a for a in mode if a != "--no-db"],
                "--io-threads",
                str(args.io_threads),
                "--max-connections",
                str(max_connections),
            ]
            # A target's own --db (a volatile snapshot, say) wins over the mode's --no-db.
            if "--no-db" not in mode and "--db" not in extra:
                cmd += ["--db", str(self.run_dir / "broker.sqlite")]
            self.broker_args = cmd + extra
            self.mode = args.mode
        self.cmd = [
            *(["taskset", "-c", args.broker_cpus] if args.broker_cpus else []),
            str(self.exe),
            *self.broker_args,
        ]
        self.identity = mosquitto_build_info(self.exe) if self.kind == "mosquitto" else mqttiumd_build_info(self.exe)

    @property
    def pid(self) -> int:
        assert self.proc is not None
        return self.proc.pid

    def metadata(self) -> dict:
        meta = {
            "label": self.label,
            "kind": self.kind,
            "mode": self.mode,
            "cmd": self.cmd,
            "identity": self.identity,
            "port": self.port,
        }
        if self.kind == "mosquitto":
            meta["config_text"] = self.config_text
            meta["mosquitto_conf_fragment"] = self.fragment
        return meta

    def start(self, timeout: float = 30.0) -> dict:
        """Starts the broker; returns times (s from exec) to the port answering and to ready
        (mqttiumd's `ready` event; for Mosquitto the port answering)."""
        self.events = self.aux / f"events-{self.starts}.jsonl"
        self.starts += 1
        cmd = [str(self.events) if a == "{events}" else a for a in self.cmd]
        log = self.log_path.open("ab")
        t0 = self.started_at = time.monotonic()
        self.proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        port_s = ready_s = None
        deadline = t0 + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.label} exited {self.proc.returncode}: {self.log_tail()}")
            now = time.monotonic()
            if port_s is None and port_answers(self.port):
                port_s = time.monotonic() - t0
            if ready_s is None and self.kind == "mqttiumd" and self.events.exists():
                if b'"ready"' in self.events.read_bytes():
                    ready_s = time.monotonic() - t0
            if self.kind == "mosquitto" and port_s is not None:
                ready_s = port_s
            if port_s is not None and ready_s is not None:
                return {"port_s": round(port_s, 6), "ready_s": round(ready_s, 6)}
            time.sleep(max(0.0, 0.002 - (time.monotonic() - now)))
        raise RuntimeError(f"{self.label} not ready after {timeout} s: {self.log_tail()}")

    def stop(self, how: str = "term", timeout: float = 30.0) -> dict:
        """SIGTERM (waits for the exit) or SIGKILL; returns the exit code and the time to exit."""
        if self.proc is None or self.proc.poll() is not None:
            return {"how": how, "rc": None if self.proc is None else self.proc.returncode, "exit_s": 0.0}
        t0 = time.monotonic()
        self.proc.send_signal(signal.SIGKILL if how == "kill" else signal.SIGTERM)
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            rc = self.proc.wait()
            how += "+kill_after_timeout"
        return {"how": how, "rc": rc, "exit_s": round(time.monotonic() - t0, 6)}

    def cpu_seconds(self) -> float:
        return process_cpu_seconds(self.pid)

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def log_tail(self, n: int = 4000) -> str:
        try:
            return self.log_path.read_text(errors="replace")[-n:]
        except OSError:
            return ""


def port_answers(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.05):
            return True
    except OSError:
        return False


def fresh_run_dir(work_dir: str, prefix: str) -> Path:
    import tempfile

    return Path(tempfile.mkdtemp(prefix=prefix, dir=work_dir))


def remove_run_dir(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)


def write_row(out: str, row: dict) -> None:
    with Path(out).open("a") as stream:
        stream.write(json.dumps(row) + "\n")


def common_meta(driver: str, argv: list[str]) -> dict:
    return {"driver": driver, "schema_version": 1, "argv": argv, "machine": machine_info(), "started": time.time()}


# ---------------------------------------------------------------------------
# A small asyncio MQTT 5 client


def varint(n: int) -> bytes:
    out = bytearray()
    while True:
        byte = n % 128
        n //= 128
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def s16(data: bytes) -> bytes:
    return struct.pack("!H", len(data)) + data


def packet(first: int, body: bytes) -> bytes:
    return bytes([first]) + varint(len(body)) + body


def connect_packet(
    cid: str, *, clean_start: bool, session_expiry: int, keep_alive: int, receive_maximum: int = 64
) -> bytes:
    props = b"\x21" + struct.pack("!H", receive_maximum)
    if session_expiry:
        props += b"\x11" + struct.pack("!I", session_expiry)
    flags = 0x02 if clean_start else 0x00
    body = b"\x00\x04MQTT\x05" + bytes([flags]) + struct.pack("!H", keep_alive)
    body += varint(len(props)) + props + s16(cid.encode())
    return packet(0x10, body)


def _skip_props(body: bytes, pos: int) -> int:
    length = shift = 0
    while True:
        byte = body[pos]
        pos += 1
        length |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return pos + length
        shift += 7


class MqttError(RuntimeError):
    pass


class Client:
    """One MQTT 5 connection. Received PUBLISH packets go to `on_message(topic, payload, qos,
    retain, dup)`; QoS 1 is acknowledged with PUBACK and QoS 2 with PUBREC/PUBCOMP."""

    def __init__(self, cid: str, on_message=None) -> None:
        self.cid = cid
        self.on_message = on_message
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.task: asyncio.Task | None = None
        self.next_pid = 0
        self.waiting: dict[int, asyncio.Future] = {}
        self.connack: asyncio.Future | None = None
        self.closed = asyncio.Event()
        self.disconnect_reason: int | None = None
        self.session_present = False

    def _pid(self) -> int:
        for _ in range(65535):
            self.next_pid = self.next_pid % 65535 + 1
            if self.next_pid not in self.waiting:
                return self.next_pid
        raise MqttError("no free packet identifier")

    async def connect(
        self,
        port: int,
        *,
        clean_start: bool = True,
        session_expiry: int = 0,
        keep_alive: int = 60,
        timeout: float = 10.0,
    ) -> int:
        """Returns the CONNACK reason code (0 = accepted); raises on a timeout or a close."""
        self.reader, self.writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), timeout)
        sock = self.writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        loop = asyncio.get_running_loop()
        self.connack = loop.create_future()
        self.task = asyncio.ensure_future(self._read_loop())
        self.writer.write(
            connect_packet(self.cid, clean_start=clean_start, session_expiry=session_expiry, keep_alive=keep_alive)
        )
        return await asyncio.wait_for(self.connack, timeout)

    async def _read_loop(self) -> None:
        assert self.reader is not None
        try:
            while True:
                first = (await self.reader.readexactly(1))[0]
                length = shift = 0
                while True:
                    byte = (await self.reader.readexactly(1))[0]
                    length |= (byte & 0x7F) << shift
                    if not byte & 0x80:
                        break
                    shift += 7
                body = await self.reader.readexactly(length) if length else b""
                self._handle(first, body)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            self.closed.set()
            err = MqttError(f"{self.cid}: connection closed (reason {self.disconnect_reason})")
            if self.connack is not None and not self.connack.done():
                self.connack.set_exception(err)
            for fut in self.waiting.values():
                if not fut.done():
                    fut.set_exception(err)
            self.waiting.clear()

    def _handle(self, first: int, body: bytes) -> None:
        kind = first >> 4
        if kind == 2:
            self.session_present = bool(body[0] & 1)
            if self.connack is not None and not self.connack.done():
                self.connack.set_result(body[1])
        elif kind in (4, 5, 7, 9, 11):
            pid = struct.unpack("!H", body[:2])[0]
            if kind == 5:  # PUBREC to our QoS 2 PUBLISH
                reason = body[2] if len(body) > 2 else 0
                if reason < 0x80:
                    self._write(packet(0x62, body[:2]))
                    return
            fut = self.waiting.pop(pid, None)
            if fut is None or fut.done():
                return
            if kind in (9, 11):
                pos = _skip_props(body, 2) if len(body) > 2 else 2
                fut.set_result(list(body[pos:]))
            else:
                fut.set_result(body[2] if len(body) > 2 else 0)
        elif kind == 3:
            qos = (first >> 1) & 3
            tlen = struct.unpack("!H", body[:2])[0]
            topic = body[2 : 2 + tlen].decode()
            pos = 2 + tlen
            pid = 0
            if qos:
                pid = struct.unpack("!H", body[pos : pos + 2])[0]
                pos += 2
            pos = _skip_props(body, pos)
            if self.on_message is not None:
                self.on_message(topic, body[pos:], qos, bool(first & 1), bool(first & 8))
            if qos == 1:
                self._write(packet(0x40, struct.pack("!H", pid)))
            elif qos == 2:
                self._write(packet(0x50, struct.pack("!H", pid)))
        elif kind == 6:  # PUBREL to our PUBREC
            self._write(packet(0x70, body[:2]))
        elif kind == 14:
            self.disconnect_reason = body[0] if body else 0

    def _write(self, data: bytes) -> None:
        if self.writer is not None and not self.writer.is_closing():
            self.writer.write(data)

    def _expect(self, pid: int) -> asyncio.Future:
        # Registered before the packet can leave: the answer may come at the next await.
        fut = asyncio.get_running_loop().create_future()
        self.waiting[pid] = fut
        return fut

    async def subscribe(self, filters: list[tuple[str, int]], timeout: float = 10.0) -> list[int]:
        pid = self._pid()
        fut = self._expect(pid)
        body = struct.pack("!H", pid) + b"\x00"
        for topic, qos in filters:
            body += s16(topic.encode()) + bytes([qos])
        self._write(packet(0x82, body))
        return await asyncio.wait_for(fut, timeout)

    def publish_nowait(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> asyncio.Future | None:
        """Sends one PUBLISH; for QoS 1/2 returns the future of its PUBACK / PUBCOMP reason code."""
        fut = None
        head = s16(topic.encode())
        if qos:
            pid = self._pid()
            fut = self._expect(pid)
            head += struct.pack("!H", pid)
        self._write(packet(0x30 | (qos << 1) | (1 if retain else 0), head + b"\x00" + payload))
        return fut

    async def drain(self) -> None:
        if self.writer is not None:
            await self.writer.drain()

    async def disconnect(self, reason: int = 0) -> None:
        self._write(packet(0xE0, bytes([reason, 0]) if reason else b""))
        await self.close()

    async def close(self) -> None:
        if self.writer is not None:
            try:
                self.writer.close()
                await asyncio.wait_for(self.writer.wait_closed(), 2)
            except (OSError, TimeoutError):
                pass
        if self.task is not None:
            self.task.cancel()
            try:
                await self.task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001 - the reader already ended
                pass

    def abort(self) -> None:
        """Closes the TCP connection without DISCONNECT (an abrupt client loss)."""
        if self.writer is not None:
            self.writer.transport.abort()


async def publish_window(
    client: Client, items, *, qos: int, window: int = 8, retain: bool = False, timeout: float = 30.0
) -> list[int]:
    """Publishes (topic, payload) items keeping at most `window` QoS 1/2 exchanges open;
    returns the reason codes in order (QoS 0: zeros)."""
    reasons: list[int] = []
    if qos == 0:
        for topic, payload in items:
            client.publish_nowait(topic, payload, 0, retain)
            reasons.append(0)
        await client.drain()
        return reasons
    pending: list[asyncio.Future] = []
    for topic, payload in items:
        if len(pending) >= window:
            reasons.append(await asyncio.wait_for(pending.pop(0), timeout))
        pending.append(client.publish_nowait(topic, payload, qos, retain))
        await client.drain()
    for fut in pending:
        reasons.append(await asyncio.wait_for(fut, timeout))
    return reasons


def raise_nofile(needed: int) -> None:
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < needed:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, max(needed, soft)), hard))
