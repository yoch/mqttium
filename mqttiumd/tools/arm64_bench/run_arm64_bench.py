#!/usr/bin/env python3
"""Reproducible ARM64 benchmark runner: mqttiumd vs Mosquitto reference (schema v2)."""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]


class _Timespec(ctypes.Structure):
    _fields_ = [("tv_sec", ctypes.c_long), ("tv_nsec", ctypes.c_long)]


_LIBC = None


def _get_libc():
    global _LIBC
    if _LIBC is None:
        try:
            _LIBC = ctypes.CDLL("libc.so.6", use_errno=True)
        except OSError:
            _LIBC = False
    return _LIBC or None


def mosquitto_identity(binary: Path | str) -> dict:
    path = Path(binary).resolve()
    help_text = subprocess.run([str(path), "-h"], capture_output=True, text=True, check=True).stdout
    version = re.search(r"^mosquitto version (\S+)\s*$", help_text, re.MULTILINE)
    if version is None:
        raise ValueError(f"cannot read Mosquitto version from {path}")
    with path.open("rb") as source:
        return {"version": version.group(1), "sha256": hashlib.file_digest(source, "sha256").hexdigest()}


def process_cpu_with_source(pid: int) -> tuple[float, str]:
    """Nanosecond user+system CPU seconds of a live process across all threads.

    Prefers POSIX clock_getcpuclockid(pid) (nanosecond resolution, includes live
    and exited threads via thread_group_cputime in 1 syscall), falls back to
    summing /proc/<pid>/task/*/schedstat (nanoseconds), then /proc/<pid>/stat
    (CLK_TCK ticks).
    """
    libc = _get_libc()
    if libc is not None:
        cid = ctypes.c_int(0)
        if libc.clock_getcpuclockid(ctypes.c_int(pid), ctypes.byref(cid)) == 0:
            ts = _Timespec()
            if libc.clock_gettime(cid, ctypes.byref(ts)) == 0:
                return (ts.tv_sec + ts.tv_nsec * 1e-9, "clock_getcpuclockid")

    task_dir = Path(f"/proc/{pid}/task")
    try:
        total_ns = 0
        count = 0
        for p in task_dir.glob("*/schedstat"):
            try:
                total_ns += int(p.read_text().split()[0])
                count += 1
            except (OSError, ValueError, IndexError):
                continue
        if count > 0:
            return (total_ns * 1e-9, "proc_schedstat")
    except OSError:
        pass

    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return ((int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"), "proc_stat")


def thread_sample(pid: int) -> dict[int, dict]:
    """Per thread of a live process: name (`comm`), run time (ns, from
    `schedstat`), voluntary and involuntary context switches."""
    threads: dict[int, dict] = {}
    try:
        tids = os.listdir(f"/proc/{pid}/task")
    except OSError:
        return threads
    for tid_text in tids:
        base = f"/proc/{pid}/task/{tid_text}"
        try:
            comm = Path(f"{base}/comm").read_text().strip()
            run_ns = int(Path(f"{base}/schedstat").read_text().split()[0])
            vol = inv = 0
            for line in Path(f"{base}/status").read_text().splitlines():
                if line.startswith("voluntary_ctxt_switches"):
                    vol = int(line.split()[1])
                elif line.startswith("nonvoluntary_ctxt_switches"):
                    inv = int(line.split()[1])
        except (OSError, ValueError, IndexError):
            continue  # the thread ended between the listing and the read
        threads[int(tid_text)] = {"comm": comm, "run_ns": run_ns, "vol": vol, "inv": inv}
    return threads


def thread_window(before: dict[int, dict], after: dict[int, dict], seconds: float) -> dict:
    """Rates between two `thread_sample`s of the threads alive at both ends;
    the threads that started or ended in between are named."""
    rows = []
    for tid in sorted(before.keys() & after.keys()):
        a, b = before[tid], after[tid]
        rows.append(
            {
                "tid": tid,
                "comm": b["comm"],
                "cpu_ms_per_s": round((b["run_ns"] - a["run_ns"]) / 1e6 / seconds, 4),
                "vol_cs_per_s": round((b["vol"] - a["vol"]) / seconds, 3),
                "inv_cs_per_s": round((b["inv"] - a["inv"]) / seconds, 3),
            }
        )
    return {
        "window_s": round(seconds, 4),
        "threads": rows,
        "total_cpu_ms_per_s": round(sum(r["cpu_ms_per_s"] for r in rows), 4),
        "total_vol_cs_per_s": round(sum(r["vol_cs_per_s"] for r in rows), 3),
        "total_inv_cs_per_s": round(sum(r["inv_cs_per_s"] for r in rows), 3),
        "threads_started": sorted(after[t]["comm"] for t in after.keys() - before.keys()),
        "threads_ended": sorted(before[t]["comm"] for t in before.keys() - after.keys()),
    }


def process_cpu_seconds(pid: int) -> float:
    """User and system CPU seconds of a live process (all threads)."""
    return process_cpu_with_source(pid)[0]


def children_cpu_seconds() -> float:
    """User and system CPU seconds of the children this process waited for."""
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def run_driver_with_sync(
    dcmd: list[str],
    broker_pid: int,
    timeout_s: float = 45.0,
    watch: "HostWatch | None" = None,
    threads: dict | None = None,
    probe=None,
) -> tuple[int, str, str, float, float, float, bool, str]:
    """Run a C driver with --sync-fd so broker CPU brackets [MEAS_START, MEAS_END] before drain.

    Returns (rc, stdout, stderr, broker_cpu_window_s, broker_cpu_with_drain_s,
    gen_proc_cpu_s, synced, clock_source). When `threads` is a dict, it
    receives the broker's per-thread window (`thread_window`) under "window"
    once both marks were seen. A `probe` (an object with `window_start()` and
    `window_end()`, such as windowed hardware counters) is called at both marks.
    """
    thread_start: tuple[float, dict] | None = None
    r_fd, w_fd = os.pipe()
    os.set_inheritable(w_fd, True)
    broker_fallback_before, clock_source = process_cpu_with_source(broker_pid)
    gen_before = children_cpu_seconds()
    broker_meas_before: float | None = None
    broker_meas_after: float | None = None
    broker_drain_after: float | None = None

    proc_gen = subprocess.Popen(
        [*dcmd, "--sync-fd", str(w_fd)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        pass_fds=(w_fd,),
        text=True,
    )
    os.close(w_fd)

    deadline = time.monotonic() + timeout_s
    buf = b""
    try:
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                proc_gen.kill()
                proc_gen.wait()
                raise subprocess.TimeoutExpired(dcmd, timeout_s)
            ready, _, _ = select.select([r_fd], [], [], min(rem, 0.5))
            if not ready:
                if proc_gen.poll() is not None:
                    break
                continue
            chunk = os.read(r_fd, 4096)
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                raw_line, buf = buf.split(b"\n", 1)
                tag = raw_line.decode("ascii", errors="ignore").strip()
                if tag == "MEAS_START":
                    broker_meas_before, clock_source = process_cpu_with_source(broker_pid)
                    if threads is not None:
                        thread_start = (time.monotonic(), thread_sample(broker_pid))
                    if watch is not None:
                        watch.window_start()
                    if probe is not None:
                        probe.window_start()
                elif tag == "MEAS_END":
                    broker_meas_after, _ = process_cpu_with_source(broker_pid)
                    if threads is not None and thread_start is not None:
                        threads["window"] = thread_window(
                            thread_start[1], thread_sample(broker_pid), time.monotonic() - thread_start[0]
                        )
                    if watch is not None:
                        watch.window_end()
                    if probe is not None:
                        probe.window_end()
                elif tag == "DRAIN_END":
                    broker_drain_after, _ = process_cpu_with_source(broker_pid)
    finally:
        os.close(r_fd)

    rem = max(0.5, deadline - time.monotonic())
    stdout, stderr = proc_gen.communicate(timeout=rem)
    gen_proc_cpu = children_cpu_seconds() - gen_before
    synced = broker_meas_before is not None and broker_meas_after is not None
    broker_end_fallback, _ = process_cpu_with_source(broker_pid)
    start_cpu = broker_meas_before if broker_meas_before is not None else broker_fallback_before
    win_end_cpu = broker_meas_after if broker_meas_after is not None else broker_end_fallback
    drain_end_cpu = broker_drain_after if broker_drain_after is not None else broker_end_fallback
    broker_cpu_window = max(0.0, win_end_cpu - start_cpu)
    broker_cpu_with_drain = max(0.0, drain_end_cpu - start_cpu)
    return (
        proc_gen.returncode,
        stdout,
        stderr,
        broker_cpu_window,
        broker_cpu_with_drain,
        gen_proc_cpu,
        synced,
        clock_source,
    )


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ---------------------------------------------------------------------------
# Generator binaries: always built from the current source, into a directory
# the caller names (or a fresh one), and refused unless they report the
# expected schema and the digest of the source they were built from.

EXPECTED_DRIVER_SCHEMA = 2
DEFAULT_V2_WINDOW = 8


class DriverMismatch(RuntimeError):
    """A generator binary that is not the one built from the current source."""


def sha256_path(path: Path) -> str:
    with Path(path).open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def build_driver(src: Path, build_dir: Path | None, name: str, link: list[str]) -> Path:
    """Compiles `src` into `build_dir/name` (a fresh directory when None), never reusing a binary."""
    out_dir = Path(build_dir) if build_dir is not None else Path(tempfile.mkdtemp(prefix="gen-v2-build-"))
    out_dir.mkdir(parents=True, exist_ok=True)
    exe = out_dir / name
    digest = sha256_path(src)
    tmp = out_dir / f".{name}.{os.getpid()}.tmp"
    subprocess.run(
        ["cc", "-O2", "-Wall", "-Wextra", "-pthread", f'-DGEN_SOURCE_SHA256="{digest}"',
         str(src), *link, "-o", str(tmp)],
        check=True,
    )
    os.replace(tmp, exe)
    ident = driver_identity(exe)
    if ident.get("source_sha256") != digest:
        raise DriverMismatch(f"{exe} reports source {ident.get('source_sha256')!r}, built from {digest}")
    return exe


_IDENTITIES: dict[tuple[str, int, int], dict] = {}


def driver_identity(exe: Path | str, expect_source: Path | None = None) -> dict:
    """`--version` of a generator: refused unless it is a schema-v2 build that names its source
    (and, with `expect_source`, unless that source is the current one)."""
    path = Path(exe).resolve()
    st = path.stat()
    key = (str(path), st.st_mtime_ns, st.st_size)
    if key in _IDENTITIES:
        ident = _IDENTITIES[key]
        _check_source(ident, path, expect_source)
        return ident
    proc = subprocess.run([str(path), "--version"], capture_output=True, text=True, timeout=10)
    try:
        ident = json.loads(proc.stdout.strip().splitlines()[-1]) if proc.returncode == 0 else None
    except (json.JSONDecodeError, IndexError):
        ident = None
    if not isinstance(ident, dict):
        raise DriverMismatch(f"{path} does not report a version (a v1 generator?): rc={proc.returncode}")
    if ident.get("schema_version") != EXPECTED_DRIVER_SCHEMA:
        raise DriverMismatch(f"{path} reports schema {ident.get('schema_version')!r}, expected {EXPECTED_DRIVER_SCHEMA}")
    if not ident.get("source_sha256"):
        raise DriverMismatch(f"{path} does not name the source it was built from")
    ident = {**ident, "path": str(path), "sha256": sha256_path(path)}
    _IDENTITIES[key] = ident
    _check_source(ident, path, expect_source)
    return ident


def _check_source(ident: dict, path: Path, expect_source: Path | None) -> None:
    if expect_source is not None and ident["source_sha256"] != sha256_path(expect_source):
        raise DriverMismatch(f"{path} was built from {ident['source_sha256']}, not from the current {expect_source}")


def ensure_driver(build_dir: Path | None = None) -> Path:
    return build_driver(HERE / "arm64_bench.c", build_dir, "arm64_bench", ["-lssl", "-lcrypto"])


# ---------------------------------------------------------------------------
# Validity the runner owns: CPU placement, host load, equal windows.

class CpuOverlapError(ValueError):
    """The generator and the broker could share a CPU."""


def parse_cpu_list(text: str) -> set[int]:
    cpus: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            cpus.update(range(int(lo), int(hi) + 1))
        else:
            cpus.add(int(part))
    return cpus


def check_cpu_sets(broker_cpus: str, gen_cpus: str, *, allow_overlap: bool) -> list[str]:
    """[] for disjoint pinned sets; refuses an overlap (or no pinning) unless overridden, then invalid."""
    broker = parse_cpu_list(broker_cpus or "")
    gen = parse_cpu_list(gen_cpus or "")
    if broker and gen and not broker & gen:
        return []
    problem = f"shared CPUs {sorted(broker & gen)}" if broker and gen else "a side is not pinned"
    if not allow_overlap:
        raise CpuOverlapError(
            f"generator CPUs {gen_cpus!r} and broker CPUs {broker_cpus!r}: {problem}; "
            "pass --allow-cpu-overlap to run anyway (the run is then recorded invalid)"
        )
    return ["cpu_overlap"]


def parse_proc_stat(text: str) -> dict[int, tuple[int, int]]:
    """Per CPU (busy, total) jiffies; idle and iowait count as idle, guest time is inside user."""
    out: dict[int, tuple[int, int]] = {}
    for line in text.splitlines():
        if not (line.startswith("cpu") and line[3:4].isdigit()):
            continue
        fields = line.split()
        vals = [int(v) for v in fields[1:9]]
        idle = vals[3] + vals[4]
        total = sum(vals)
        out[int(fields[0][3:])] = (total - idle, total)
    return out


def cpu_snapshot() -> dict[int, tuple[int, int]]:
    return parse_proc_stat(Path("/proc/stat").read_text())


def busy_cores(
    before: dict[int, tuple[int, int]],
    after: dict[int, tuple[int, int]],
    exclude: set[int] | frozenset[int] = frozenset(),
) -> float:
    """Cores' worth of non-idle time between two snapshots, over the CPUs not excluded."""
    total = 0.0
    for cpu, (busy1, all1) in after.items():
        if cpu in exclude or cpu not in before:
            continue
        busy0, all0 = before[cpu]
        if all1 > all0:
            total += (busy1 - busy0) / (all1 - all0)
    return total


def wait_host_quiet(max_busy: float, settle_s: float, sample_s: float = 1.0) -> float:
    """Samples whole-host busy cores until at most `max_busy` or `settle_s` passed; the last sample."""
    deadline = time.monotonic() + settle_s
    while True:
        a = cpu_snapshot()
        time.sleep(sample_s)
        busy = busy_cores(a, cpu_snapshot())
        if busy <= max_busy or time.monotonic() >= deadline:
            return busy


def host_load_reasons(
    pre_busy: float | None, foreign_busy: float | None, *, max_busy: float, max_foreign: float
) -> list[str]:
    if pre_busy is None or foreign_busy is None:
        return ["host_load_unmeasured"]
    reasons = []
    if pre_busy > max_busy:
        reasons.append("host_load_pre_run")
    if foreign_busy > max_foreign:
        reasons.append("host_load_during_run")
    return reasons


def window_reasons(
    row: dict,
    *,
    requested: int,
    qos: int,
    compat_0050: bool,
    requested_large: int | None = None,
) -> list[str]:
    """A v2 QoS 1 run is valid only when every publisher kept the window it asked for.

    Equal requested windows then mean equal effective windows for every broker compared.
    The compat-0050 profile reproduces the historical (unequal) windows and is not judged here.
    """
    if compat_0050 or qos == 0:
        return []
    reasons = []
    if row.get("effective_window_min") != requested or row.get("effective_window_max") != requested:
        reasons.append("window_clamped")
    if requested_large is not None and int(row.get("large_pairs", 0) or 0) > 0:
        if (row.get("effective_large_window_min") != requested_large
                or row.get("effective_large_window_max") != requested_large):
            reasons.append("large_window_clamped")
    return reasons


def apply_runner_validity(row: dict, reasons: list[str], checks: dict) -> dict:
    """Records the runner's own checks in the row; any reason makes the row invalid."""
    row["runner_checks"] = {**row.get("runner_checks", {}), **checks}
    row["runner_invalid_reasons"] = sorted({*row.get("runner_invalid_reasons", []), *reasons})
    if reasons:
        row["valid"] = False
        row["invalid_reasons"] = sorted({*row.get("invalid_reasons", []), *reasons})
    return row


class HostWatch:
    """Host load before a run (with a settle wait) and on the CPUs outside broker and generator during it."""

    def __init__(self, broker_cpus: str, gen_cpus: str, *, max_busy: float, max_foreign: float,
                 settle_s: float) -> None:
        self.own = parse_cpu_list(broker_cpus or "") | parse_cpu_list(gen_cpus or "")
        self.max_busy = max_busy
        self.max_foreign = max_foreign
        self.settle_s = settle_s
        self.pre_busy: float | None = None
        self.foreign_busy: float | None = None
        self._start: dict[int, tuple[int, int]] | None = None

    def before(self) -> None:
        self.pre_busy = wait_host_quiet(self.max_busy, self.settle_s)

    def window_start(self) -> None:
        self._start = cpu_snapshot()

    def window_end(self) -> None:
        if self._start is not None:
            self.foreign_busy = busy_cores(self._start, cpu_snapshot(), exclude=self.own)

    def reasons(self) -> list[str]:
        return host_load_reasons(self.pre_busy, self.foreign_busy,
                                 max_busy=self.max_busy, max_foreign=self.max_foreign)

    def checks(self) -> dict:
        return {"pre_run_busy_cores": self.pre_busy, "foreign_busy_cores": self.foreign_busy,
                "max_busy_cores": self.max_busy, "max_foreign_busy_cores": self.max_foreign,
                "own_cpus": sorted(self.own)}


def runner_guard_args(ap) -> None:
    """The runner-side validity options shared by every entry point."""
    ap.add_argument("--allow-cpu-overlap", action="store_true",
                    help="Run even when generator and broker CPUs overlap; such runs are recorded invalid")
    ap.add_argument("--max-host-busy", type=float, default=0.5,
                    help="Whole-host busy cores allowed before a run (1 s sample after the settle wait)")
    ap.add_argument("--max-foreign-busy", type=float, default=0.3,
                    help="Busy cores allowed during the window on CPUs outside broker and generator")
    ap.add_argument("--settle-s", type=float, default=20.0,
                    help="Longest wait for the host to become quiet before a run")


def make_pki(root: Path, max_pairs: int, idle_conns: int = 0) -> Path:
    pki = root / "pki"
    subprocess.run(
        [sys.executable, str(REPO / "tests/pki/demo-pki.py"), str(pki)],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    pol = pki / "identities.json"
    data = json.loads(pol.read_text())
    for ident, prefix in zip(data["principals"], ("sensor", "dashboard"), strict=True):
        cids = [f"{prefix}-{n}" for n in range(max_pairs)]
        if prefix == "dashboard" and idle_conns > 0:
            cids.extend(f"idle-{n}" for n in range(idle_conns))
        ident["client_ids"] = cids
        ident["publish"] = ["atelier/load"] if prefix == "sensor" else []
        ident["subscribe"] = ["atelier/load"] if prefix == "dashboard" else []
    pol.write_text(json.dumps(data, indent=2) + "\n")
    return pki


def wait_port(port: int, proc: subprocess.Popen, log_path: Path) -> None:
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"broker exited {proc.returncode}:\n{log_path.read_text()}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError(f"broker port timeout:\n{log_path.read_text()}")


def _sys_text(path: str) -> str:
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def backing_info(path: Path) -> dict:
    """Inspect real mount/filesystem backing for DB, WAL, and .mlog paths, and the block
    device under it (model, I/O scheduler, rotational flag): a durable row names its disk."""
    out = subprocess.check_output(
        ["findmnt", "-n", "-o", "TARGET,SOURCE,FSTYPE,OPTIONS", "-T", str(path)],
        text=True,
    ).strip()
    parts = out.split(None, 3)
    info = {
        "path": str(path),
        "mount": parts[0] if len(parts) > 0 else "",
        "source": parts[1] if len(parts) > 1 else "",
        "fstype": parts[2] if len(parts) > 2 else "",
        "options": parts[3] if len(parts) > 3 else "",
    }
    if info["source"].startswith("/dev/"):
        try:
            parent = subprocess.check_output(["lsblk", "-no", "pkname", info["source"]], text=True).strip()
        except (OSError, subprocess.CalledProcessError):
            parent = ""
        dev = parent or Path(info["source"]).name
        info["block_device"] = dev
        info["device_model"] = _sys_text(f"/sys/block/{dev}/device/model")
        info["scheduler"] = _sys_text(f"/sys/block/{dev}/queue/scheduler")
        info["rotational"] = _sys_text(f"/sys/block/{dev}/queue/rotational")
    return info


# Mosquitto's queue settings: none (the throughput rows), or its own defaults
# (max_queued_messages 1000: the rows about limits and slow consumers).
MOSQUITTO_QUEUE_LINES = {"unbounded": ["max_queued_messages 0"], "default": []}


def mosquitto_persistence_lines(fragment: str | None, run_dir: Path) -> list[str]:
    """`persistence false`, or the lines of a configuration fragment (autosave, location,
    plugin) with `{run_dir}` standing for the run's directory."""
    if fragment is None:
        return ["persistence false"]
    return [line.replace("{run_dir}", str(run_dir)) for line in fragment.splitlines() if line.strip()]


def resolve_pairs_profile_params(
    *,
    compat_0050: bool = False,
    send_window: int | None = None,
    mosquitto_max_inflight: int | None = None,
    warmup_ms: int | None = None,
) -> dict:
    """Resolve explicit pairs parameters for either v2 or --compat-0050."""
    if compat_0050:
        eff_win = 64 if send_window is None else send_window
        eff_mosq = 64 if mosquitto_max_inflight is None else mosquitto_max_inflight
        eff_wu = 0 if warmup_ms is None else warmup_ms
        mode = "compat-0050"
    else:
        # 8 = the Receive Maximum mqttiumd announces: the largest window every compared broker keeps.
        eff_win = DEFAULT_V2_WINDOW if send_window is None else send_window
        eff_mosq = eff_win if mosquitto_max_inflight is None else mosquitto_max_inflight
        eff_wu = 500 if warmup_ms is None else warmup_ms
        mode = "v2"
    return {
        "profile_mode": mode,
        "send_window": eff_win,
        "mosquitto_max_inflight": eff_mosq,
        "warmup_ms": eff_wu,
    }


def run_one(
    driver: Path,
    kind: str,
    binary: Path | str,
    extra_args: list[str],
    pki: Path | None,
    tls: bool,
    pairs: int,
    qos: int,
    rate: int,
    duration_ms: int,
    payload_bytes: int,
    broker_cpus: str,
    gen_cpus: str,
    work_dir: str = "/var/tmp",
    *,
    compat_0050: bool = False,
    send_window: int | None = None,
    mosquitto_max_inflight: int | None = None,
    warmup_ms: int | None = None,
    idle_conns: int = 0,
    keepalive_s: int = 30,
    gen_threads: int = 1,
    gen_extra_args: list[str] | None = None,
    allow_cpu_overlap: bool = False,
    max_host_busy: float = 0.5,
    max_foreign_busy: float = 0.3,
    settle_s: float = 20.0,
    broker_prefix: list[str] | None = None,
    probe=None,
    mosquitto_fragment: str | None = None,
    mosquitto_queue: str = "unbounded",
) -> dict:
    """One pairs run. `broker_prefix` goes before the broker command, inside its CPU pinning
    (e.g. `setarch <arch> -R` to turn address-space randomisation off). A `probe` (see
    `run_driver_with_sync`) also receives `ready(pid)` once the broker is ready and `finish()`
    after the run, whose result is recorded as `window_probe`.

    `mosquitto_fragment` replaces `persistence false` in the Mosquitto configuration and
    `mosquitto_queue` chooses its queue setting (`MOSQUITTO_QUEUE_LINES`). `{run_dir}` in a
    fragment or in an mqttiumd argument stands for the run's directory."""
    resolved = resolve_pairs_profile_params(
        compat_0050=compat_0050,
        send_window=send_window,
        mosquitto_max_inflight=mosquitto_max_inflight,
        warmup_ms=warmup_ms,
    )
    eff_win = resolved["send_window"]
    eff_mosq = resolved["mosquitto_max_inflight"]
    eff_wu = resolved["warmup_ms"]
    runner_reasons = check_cpu_sets(broker_cpus, gen_cpus, allow_overlap=allow_cpu_overlap)
    driver_ident = driver_identity(driver, expect_source=HERE / "arm64_bench.c")
    watch = HostWatch(broker_cpus, gen_cpus, max_busy=max_host_busy,
                      max_foreign=max_foreign_busy, settle_s=settle_s)
    watch.before()

    port = free_port()
    total_conns = 2 * pairs + idle_conns
    with tempfile.TemporaryDirectory(dir=work_dir, prefix=f"bench-{kind}-") as td:
        d = Path(td)
        log = d / "broker.log"
        db_path = d / "broker.sqlite"
        wal_path = d / "broker.sqlite-wal"
        mlog_path = d / "broker.sqlite.mlog"
        config_text = None
        if kind == "mosquitto":
            conf = d / "mosquitto.conf"
            lines = [
                f"listener {port} 127.0.0.1",
                # mqttiumd sets TCP_NODELAY on every connection. Without it here
                # Mosquitto's small PUBACK waits for Nagle and the kernel sends it
                # later from the publisher's softirq, charging the client's CPU.
                "set_tcp_nodelay true",
                "max_connections -1",
                f"max_inflight_messages {eff_mosq}",
                *MOSQUITTO_QUEUE_LINES[mosquitto_queue],
            ]
            if tls:
                acl = d / "acl"
                acl.write_text(
                    "user sensor\ntopic write atelier/load/#\nuser dashboard\ntopic read atelier/load/#\n"
                )
                lines += [
                    "allow_anonymous false",
                    "require_certificate true",
                    "use_identity_as_username true",
                    "tls_version tlsv1.3",
                    f"cafile {pki}/ca.crt",
                    f"certfile {pki}/server.crt",
                    f"keyfile {pki}/server.key",
                    f"acl_file {acl}",
                ]
            else:
                lines += ["allow_anonymous true"]
            if os.geteuid() == 0:
                lines += ["user root"]
            lines += [*mosquitto_persistence_lines(mosquitto_fragment, d), "log_type error", ""]
            config_text = "\n".join(lines)
            conf.write_text(config_text)
            cmd = [str(binary), "-c", str(conf)]
        else:
            extra_args = [a.replace("{run_dir}", str(d)) for a in extra_args]
            cmd = [
                str(binary),
                "--listen",
                f"127.0.0.1:{port}",
                "--events",
                str(d / "events.jsonl"),
                "--event-level",
                "ops",
            ]
            if "--no-db" not in extra_args:
                cmd += ["--db", str(db_path)]
            clean_extra = [a for a in extra_args if a != "--no-db"]
            if total_conns + 64 > 1024 and "--max-connections" not in clean_extra:
                cmd += ["--max-connections", str(total_conns + 128)]
            if tls:
                cmd += [
                    "--tls-cert",
                    str(pki / "server.crt"),
                    "--tls-key",
                    str(pki / "server.key"),
                    "--client-ca",
                    str(pki / "ca.crt"),
                    "--identities",
                    str(pki / "identities.json"),
                ]
            cmd += clean_extra
        if broker_prefix:
            cmd = [*broker_prefix, *cmd]
        if broker_cpus:
            cmd = ["taskset", "-c", broker_cpus, *cmd]
        with log.open("wb") as out:
            proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT)
            try:
                if kind == "mosquitto":
                    wait_port(port, proc, log)
                else:
                    deadline = time.monotonic() + 8
                    ev = d / "events.jsonl"
                    while time.monotonic() < deadline:
                        if proc.poll() is not None:
                            raise RuntimeError(
                                f"mqttiumd exited {proc.returncode}:\n{log.read_text()}"
                            )
                        if ev.exists() and b'"ready"' in ev.read_bytes():
                            break
                        time.sleep(0.01)
                    else:
                        raise RuntimeError(f"mqttiumd ready timeout:\n{log.read_text()}")
                if probe is not None:
                    probe.ready(proc.pid)
                dcmd = [
                    str(driver),
                    str(port),
                    str(pki) if tls else "none",
                    str(pairs),
                    str(qos),
                    str(rate),
                    str(duration_ms),
                    str(payload_bytes),
                    "--window",
                    str(eff_win),
                    "--warmup-ms",
                    str(eff_wu),
                ]
                if idle_conns > 0:
                    dcmd += ["--idle-conns", str(idle_conns), "--keepalive", str(keepalive_s)]
                if gen_threads > 1:
                    dcmd += ["--threads", str(gen_threads)]
                dcmd += list(gen_extra_args or [])
                if gen_cpus:
                    dcmd = ["taskset", "-c", gen_cpus, *dcmd]
                timeout_s = max(45.0, (eff_wu + duration_ms) / 1000.0 + 35.0)
                threads: dict = {}
                (
                    rc,
                    stdout,
                    stderr,
                    broker_cpu_win,
                    broker_cpu_drain,
                    gen_proc_cpu,
                    synced,
                    clock_source,
                ) = run_driver_with_sync(dcmd, proc.pid, timeout_s=timeout_s, watch=watch, threads=threads,
                                         probe=probe)
                if rc != 0:
                    raise RuntimeError(f"driver failed ({rc}): {stderr}\n{log.read_text()}")
                row = json.loads(stdout.strip())
                runner_reasons += watch.reasons()
                runner_reasons += window_reasons(row, requested=eff_win, qos=qos, compat_0050=compat_0050)
                apply_runner_validity(row, runner_reasons, {
                    **watch.checks(),
                    "cpu_overlap_override": "cpu_overlap" in runner_reasons,
                    "load_average_1m": float(Path("/proc/loadavg").read_text().split()[0]),
                })
                row["driver"] = driver_ident
                row["broker"] = kind
                # Distinct schema-v2 CPU keys (do not alias legacy lifetime broker_cpu_s / generator_cpu_s)
                row["broker_cpu_window_s"] = broker_cpu_win
                row["broker_cpu_with_drain_s"] = broker_cpu_drain
                row["broker_cpu_synced"] = synced
                row["broker_cpu_clock_source"] = clock_source
                row["generator_cpu_process_s"] = gen_proc_cpu
                # Per broker thread over [MEAS_START, MEAS_END]; absent when unsynced.
                row["broker_threads_window"] = threads.get("window")
                if probe is not None:
                    row["window_probe"] = probe.finish()
                row["run_params"] = {
                    **resolved,
                    "pairs": pairs,
                    "qos": qos,
                    "rate": rate,
                    "duration_ms": duration_ms,
                    "payload_bytes": payload_bytes,
                    "idle_conns": idle_conns,
                    "keepalive_s": keepalive_s,
                    "broker_cpus": broker_cpus,
                    "gen_cpus": gen_cpus,
                    "gen_threads": gen_threads,
                    "gen_extra_args": list(gen_extra_args or []),
                }
                row["work_dir_backing"] = backing_info(d)
                row["db_present"] = db_path.exists()
                row["db_bytes"] = db_path.stat().st_size if db_path.exists() else 0
                row["wal_present"] = wal_path.exists()
                row["wal_bytes"] = wal_path.stat().st_size if wal_path.exists() else 0
                row["mlog_present"] = mlog_path.exists()
                row["mlog_bytes"] = mlog_path.stat().st_size if mlog_path.exists() else 0
                row["cmd"] = cmd
                if config_text is not None:
                    row["config_text"] = config_text
                    row["mosquitto_queue"] = mosquitto_queue
                    row["mosquitto_conf_fragment"] = mosquitto_fragment
                return row
            finally:
                if probe is not None:
                    probe.close()
                if proc.poll() is None:
                    proc.send_signal(signal.SIGTERM)
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()


def _fmt_ms(val: float | None) -> str:
    return "inf" if val is None else f"{val:.2f}"


def format_run_line(kind: str, tls: bool, pairs: int, qos: int, rate: int, r: dict) -> str:
    shortfall = r.get("shortfall_pct")
    if shortfall is None:
        shortfall = 100.0 * (1.0 - r["delivered_after_drain"] / max(1, r["scheduled"]))
    sub_loss = r.get("submit_loss_pct")
    if sub_loss is None:
        sub_loss = 100.0 * (1.0 - r["delivered_after_drain"] / max(1, r["submitted"]))
    lat = r["deliv_ms"]
    p999 = lat[3] if len(lat) > 3 else lat[2]
    sub_lat = r.get("deliv_submit_ms", lat)
    lag = r.get("schedule_lag_ms", [0.0, 0.0, 0.0, 0.0])
    gen_u = r.get("generator_cpu_util", 0.0)
    eff_w = f"{r.get('effective_window_min', r.get('window', '?'))}"
    if r.get("effective_window_max") != r.get("effective_window_min"):
        eff_w = f"{r.get('effective_window_min')}..{r.get('effective_window_max')}"
    if "valid" not in r:
        status = "UNVERSIONED"
    elif r["valid"]:
        status = "ok"
    else:
        status = f"INVALID({','.join(r.get('invalid_reasons', []))})"
    return (
        f"{kind:16s} tls={int(tls)} p={pairs:3d} q={qos} offer={rate:7d}/s -> "
        f"deliv={r['delivered_mps']:8.0f}/s wire={r['wire_mps']:8.0f}/s "
        f"sub={r['submitted']:6d}/{r['scheduled']:6d} late={r.get('submitted_late', 0):5d} "
        f"wdrop={r.get('dropped_by_window', 0):5d} eff_w={eff_w} "
        f"shortfall={shortfall:5.2f}% sub_loss={sub_loss:5.2f}% "
        f"dup={r.get('duplicates', 0)} disc={r['disconnects']} inv={r['invalid']} "
        f"co_ms(p50/p99/p99.9)={_fmt_ms(lat[0])}/{_fmt_ms(lat[2])}/{_fmt_ms(p999)} "
        f"sub_p99={_fmt_ms(sub_lat[2])} lag_p99={_fmt_ms(lag[2])} gen_u={gen_u:.2f} {status}"
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", default=str(REPO / "target/dist/mqttiumd"))
    ap.add_argument("--mosquitto", default="/usr/sbin/mosquitto")
    ap.add_argument("--tls", action="store_true")
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--gen-cpus", default="3")
    ap.add_argument("--duration-ms", type=int, default=2000)
    ap.add_argument("--compat-0050", action="store_true", help="Reproduce report 0050 defaults (window 64, Mosquitto inflight 64, no warm-up)")
    ap.add_argument("--warmup-ms", type=int, default=None)
    ap.add_argument("--window", type=int, default=None)
    ap.add_argument("--mosquitto-max-inflight", type=int, default=None)
    ap.add_argument("--idle-conns", type=int, default=0)
    ap.add_argument("--keepalive", type=int, default=30)
    ap.add_argument("--payload", type=int, default=256)
    ap.add_argument("--extra", action="append", default=[])
    ap.add_argument("--only", choices=("mqttiumd", "mosquitto", "both"), default="both")
    ap.add_argument("--label", default="mqttiumd")
    ap.add_argument("--work-dir", default="/var/tmp")
    ap.add_argument("--strict", action="store_true", help="Exit non-zero if any run is invalid")
    ap.add_argument("--build-dir", default=None, help="Directory to build the generator into (default: a fresh one)")
    ap.add_argument("--gen-threads", type=int, default=1)
    runner_guard_args(ap)
    ap.add_argument(
        "--cases",
        default="4:0:60000,4:0:120000,32:0:60000,32:0:120000,4:1:3000,4:1:20000,32:1:3000,32:1:20000",
    )
    args = ap.parse_args()

    driver = ensure_driver(Path(args.build_dir) if args.build_dir else None)
    cases = [tuple(map(int, c.split(":"))) for c in args.cases.split(",")]
    max_pairs = max(p for p, _, _ in cases)
    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="bench-pki-") as td:
        pki = make_pki(Path(td), max(max_pairs, 64), idle_conns=args.idle_conns) if args.tls else None
        brokers = []
        if args.only in ("mqttiumd", "both"):
            brokers.append((args.label, args.binary, args.extra))
        if args.only in ("mosquitto", "both"):
            reference = mosquitto_identity(args.mosquitto)
            brokers.append(("mosquitto", args.mosquitto, []))
        results = []
        any_invalid = False
        for pairs, qos, rate in cases:
            for kind, binary, extra in brokers:
                r = run_one(
                    driver,
                    kind,
                    binary,
                    extra,
                    pki,
                    args.tls,
                    pairs,
                    qos,
                    rate,
                    args.duration_ms,
                    args.payload,
                    args.broker_cpus,
                    args.gen_cpus,
                    work_dir=args.work_dir,
                    compat_0050=args.compat_0050,
                    send_window=args.window,
                    mosquitto_max_inflight=args.mosquitto_max_inflight,
                    warmup_ms=args.warmup_ms,
                    idle_conns=args.idle_conns,
                    keepalive_s=args.keepalive,
                    gen_threads=args.gen_threads,
                    allow_cpu_overlap=args.allow_cpu_overlap,
                    max_host_busy=args.max_host_busy,
                    max_foreign_busy=args.max_foreign_busy,
                    settle_s=args.settle_s,
                )
                if kind == "mosquitto":
                    r["reference"] = reference
                results.append(r)
                if r.get("valid") is not True:
                    any_invalid = True
                print(format_run_line(kind, args.tls, pairs, qos, rate, r), flush=True)
        print(json.dumps(results))
        if args.strict and any_invalid:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
