#!/usr/bin/env python3
"""A/B comparison of broker builds over several code layouts per side.

A single linked binary is one draw of code layout (function placement, hence
instruction-cache sets and branch-predictor aliasing), and address-space
randomisation draws again at every launch. Both can move a broker's CPU per
delivery by more than the change under evaluation, so this tool compares
DISTRIBUTIONS of layouts rather than two binaries:

``layouts``
    Builds the checked-out tree's `dist` broker once (fat LTO) through a
    linker wrapper that keeps the final link, then links it again K times
    with `ld.lld --shuffle-sections=.text.*=SEED`: K layouts of the same
    code for the price of K links. Run it under the build runner, from
    `mqttiumd/`, once per commit.

``run``
    Plays pairs-driver cases (`run_arm64_bench.run_one`, the runner of
    `run_ab_campaign.py`) over two or more sides, layout k of every side in
    turn, the order of the sides alternating with k. Every broker runs under
    `setarch <arch> -R` (no randomisation: a layout is deterministic across
    launches) and is pinned per serving mode: one core with `--io-threads 0`,
    three otherwise. For each run it records, over the driver's measured
    window, the CPU of every broker thread (coordinator and I/O threads
    apart) and, in one more round per layout, per-thread hardware counters
    with user and kernel counts separated (`perf stat --per-thread`, enabled
    and disabled at the window's marks). Counting a thread adds kernel work
    at each of its context switches (about 9 % of the coordinator's CPU at
    50 000 deliveries/s): CPU figures come from the rounds without counters.

``summary``
    Per case and side: the median over layouts, interquartile range and
    range of every metric per delivery; for every side against the first:
    the difference of medians, the direction layout by layout, the share of
    all cross-side pairs in that direction, an exact permutation p-value and
    a verdict:

    - ``real``: at least ceil(5K/6) layouts move in the direction of the
      medians, the interquartile ranges do not overlap, and p <= 0.05;
    - ``within the floor``: otherwise, when the difference of medians is no
      larger than the layout floor (the wider relative interquartile range of
      the two sides);
    - ``not resolved``: otherwise (more layouts are needed).
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import glob
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import platform
import random
import select
import signal
import statistics
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from run_ab_campaign import MODES, figures  # noqa: E402
from run_arm64_bench import ensure_driver, make_pki, run_one, runner_guard_args  # noqa: E402

DEFAULT_SEEDS = "101,102,103,104,105,106"
DEFAULT_EVENTS = "instructions:u,instructions:k,cycles:u,cycles:k,branch-misses:u,L1-icache-load-misses:u"
SCHEMA = 1


# ---------------------------------------------------------------------------
# Layouts


def lld_dir() -> Path:
    """The `gcc-ld` directory of the active Rust toolchain (an `ld.lld` that runs its `rust-lld`)."""
    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    host = subprocess.check_output(["rustc", "--print", "host-tuple"], text=True).strip()
    found = Path(sysroot) / "lib" / "rustlib" / host / "bin" / "gcc-ld"
    if not (found / "ld.lld").exists():
        raise SystemExit(f"no ld.lld in the toolchain ({found})")
    return found


def relink_arguments(captured: list[str], output: Path, seed: int, gcc_ld: Path) -> list[str]:
    """The captured link with another output and lld shuffling the input `.text.*` sections."""
    args = list(captured)
    try:
        at = args.index("-o")
    except ValueError:
        raise SystemExit("the captured link names no output") from None
    args[at + 1] = str(output)
    # Seed 0 would make lld draw its own seed: every layout must be reproducible.
    if seed <= 0:
        raise SystemExit("a layout seed is a positive integer")
    return [*args, "-fuse-ld=lld", f"-B{gcc_ld}", f"-Wl,--shuffle-sections=.text.*={seed}"]


def md5(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "md5").hexdigest()


def layouts(args: argparse.Namespace) -> int:
    out = Path(args.out_dir).resolve()
    out.mkdir(parents=True, exist_ok=True)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    dirty = subprocess.run(["git", "diff", "--quiet", "HEAD", "--", "."], check=False).returncode != 0
    name = args.name or commit[:8]
    capture = out / f"{name}.capture"
    capture.mkdir(exist_ok=True)
    args_file = capture / "link.args"
    if not args.relink_only:
        args_file.unlink(missing_ok=True)
        # Removing the binary's own artifacts forces its final rustc call (LTO and link) to run.
        subprocess.run(["cargo", "clean", "--profile", "dist", "-p", "mqttiumd"], check=True)
        env = {**os.environ, "LAYOUT_CAPTURE_DIR": str(capture)}
        log = out / f"{name}.build.log"
        with log.open("w") as stream:
            rc = subprocess.run(
                ["cargo", "rustc", "--profile", "dist", "-p", "mqttiumd", "--bin", "mqttiumd", "--locked",
                 "--", "-C", f"linker={HERE / 'capture_link.sh'}"],
                env=env, stdout=stream, stderr=subprocess.STDOUT, check=False,
            ).returncode
        if rc != 0:
            print(log.read_text()[-4000:])
            raise SystemExit(f"build failed ({rc})")
        compiling = next((line.strip() for line in log.read_text().splitlines()
                          if line.strip().startswith("Compiling mqttiumd v")), None)
        if compiling is None:
            raise SystemExit("cargo did not compile mqttiumd: the captured link would be stale")
        (capture / "source.json").write_text(json.dumps({"commit": commit, "dirty": dirty, "compiling": compiling}))
    else:
        # The link was captured from the tree checked out then, not necessarily the current one.
        source = capture / "source.json"
        if not source.exists():
            raise SystemExit(f"{capture} does not record the commit it was built from")
        recorded = json.loads(source.read_text())
        commit, dirty, compiling = recorded["commit"], recorded["dirty"], recorded["compiling"]
    if not args_file.exists():
        raise SystemExit(f"no link captured in {capture}")
    captured = [str(capture / a) if a.startswith("inputs/") else a for a in args_file.read_text().splitlines()]
    gcc_ld = lld_dir()
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", "target"))
    built = target_dir / "dist" / "mqttiumd"
    records = []
    if built.exists():
        records.append({"layout": f"{name}-default", "seed": None, "md5": md5(built)})
    for seed in [int(s) for s in args.seeds.split(",") if s.strip()]:
        binary = out / f"{name}-s{seed}"
        subprocess.run(["cc", *relink_arguments(captured, binary, seed, gcc_ld)], check=True)
        records.append({"layout": binary.name, "seed": seed, "md5": md5(binary)})
        print(f"linked {binary}", flush=True)
    with (out / "PROVENANCE").open("a") as stream:
        for record in records:
            stream.write(json.dumps({"name": name, "commit": commit, "dirty": dirty, "compiling": compiling,
                                     **record}) + "\n")
    distinct = {r["md5"] for r in records if r["seed"] is not None}
    if len(distinct) != len([r for r in records if r["seed"] is not None]):
        raise SystemExit("two seeds produced the same binary: the shuffle did not apply")
    return 0


# ---------------------------------------------------------------------------
# Windowed per-thread probe


def thread_role(pid: int, tid: int, comm: str) -> str:
    if tid == pid:
        return "coord"
    if comm.startswith("mqttiumd-io"):
        return "io"
    return "other"


def parse_perf_per_thread(text: str) -> list[dict]:
    """`perf stat -x, --per-thread` output: one row per (thread, event)."""
    rows = []
    for line in text.splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        fields = line.split(",")
        if len(fields) < 4:
            continue
        thread, value, _unit, event = fields[:4]
        comm, _, tid = thread.rpartition("-")
        if not tid.isdigit():
            continue
        try:
            count = float(value)
        except ValueError:
            count = None  # "<not counted>" / "<not supported>"
        pct = None
        if len(fields) > 5 and fields[5]:
            try:
                pct = float(fields[5])
            except ValueError:
                pct = None
        rows.append({"comm": comm, "tid": int(tid), "event": event, "count": count, "pct": pct})
    return rows


class BrokerProbe:
    """Records where the broker's code was mapped and, with `events`, counts per thread over the window."""

    def __init__(self, events: str | None, cpus: str | None, work_dir: Path) -> None:
        self.events = events
        self.cpus = cpus
        self.work_dir = work_dir
        self.pid: int | None = None
        self.text_base: str | None = None
        self.comms: dict[int, str] = {}
        self.proc: subprocess.Popen | None = None
        self.ctl: int | None = None
        self.ack: int | None = None
        self.out: Path | None = None
        self.enabled = 0
        self.errors: list[str] = []

    def ready(self, pid: int) -> None:
        self.pid = pid
        try:
            exe = os.readlink(f"/proc/{pid}/exe")
            for line in Path(f"/proc/{pid}/maps").read_text().splitlines():
                parts = line.split()
                if len(parts) >= 6 and "x" in parts[1] and parts[5] == exe:
                    self.text_base = parts[0].split("-")[0]
                    break
        except OSError as error:
            self.errors.append(f"maps: {error}")
        for tid_text in os.listdir(f"/proc/{pid}/task"):
            try:
                self.comms[int(tid_text)] = Path(f"/proc/{pid}/task/{tid_text}/comm").read_text().strip()
            except OSError:
                continue
        if not self.events:
            return
        ctl_r, ctl_w = os.pipe()
        ack_r, ack_w = os.pipe()
        fd, name = tempfile.mkstemp(prefix="perf-", suffix=".csv", dir=self.work_dir)
        os.close(fd)
        self.out = Path(name)
        cmd = ["perf", "stat", "-x", ",", "--per-thread", "-t", ",".join(map(str, sorted(self.comms))),
               "-e", self.events, "-D", "-1", "--control", f"fd:{ctl_r},{ack_w}", "-o", str(self.out)]
        if self.cpus:
            cmd = ["taskset", "-c", self.cpus, *cmd]
        self.proc = subprocess.Popen(cmd, pass_fds=(ctl_r, ack_w), stdout=subprocess.DEVNULL,
                                     stderr=subprocess.PIPE, text=True)
        os.close(ctl_r)
        os.close(ack_w)
        self.ctl, self.ack = ctl_w, ack_r

    def _command(self, word: str) -> None:
        if self.ctl is None or self.ack is None:
            return
        os.write(self.ctl, f"{word}\n".encode())
        ready, _, _ = select.select([self.ack], [], [], 2.0)
        if not ready:
            self.errors.append(f"perf did not acknowledge {word}")
            return
        os.read(self.ack, 64)
        if word == "enable":
            self.enabled += 1

    def window_start(self) -> None:
        self._command("enable")

    def window_end(self) -> None:
        self._command("disable")

    def finish(self) -> dict:
        result: dict = {"text_base": self.text_base, "errors": self.errors}
        if self.proc is not None:
            self.proc.send_signal(signal.SIGINT)
            try:
                _, stderr = self.proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                _, stderr = self.proc.communicate()
            text = self.out.read_text() if self.out and self.out.exists() else ""
            rows = parse_perf_per_thread(text)
            threads: dict[int, dict] = {}
            for row in rows:
                entry = threads.setdefault(row["tid"], {
                    "tid": row["tid"], "comm": self.comms.get(row["tid"], row["comm"]),
                    "role": thread_role(self.pid or -1, row["tid"], self.comms.get(row["tid"], row["comm"])),
                    "counts": {}, "pct": {},
                })
                entry["counts"][row["event"]] = row["count"]
                entry["pct"][row["event"]] = row["pct"]
            result.update({
                "events": self.events,
                "enabled_windows": self.enabled,
                "threads": sorted(threads.values(), key=lambda t: t["tid"]),
            })
            if not rows:
                result["errors"] = [*self.errors, f"no perf rows: {stderr.strip()[-500:]}"]
            self.proc = None
        self.close()
        return result

    def close(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        for fd in (self.ctl, self.ack):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        self.ctl = self.ack = None
        if self.out is not None:
            self.out.unlink(missing_ok=True)
            self.out = None


# ---------------------------------------------------------------------------
# Run


def parse_side(text: str) -> tuple[str, list[Path]]:
    """LABEL=PATH[,PATH...], where a PATH may be a glob; the layouts are sorted by name."""
    label, _, rest = text.partition("=")
    if not label or not rest:
        raise SystemExit(f"bad side {text!r}: LABEL=BINARY[,BINARY...] (globs allowed)")
    paths: list[Path] = []
    for item in rest.split(","):
        matches = sorted(glob.glob(item)) or [item]
        paths.extend(Path(m).resolve() for m in matches)
    missing = [str(p) for p in paths if not p.is_file()]
    if missing:
        raise SystemExit(f"side {label}: no such binary {missing}")
    return label, paths


def default_broker_cpus(io_threads: int) -> str:
    return "0" if io_threads == 0 else "0,1,2"


def run(args: argparse.Namespace) -> int:
    sides = [parse_side(s) for s in args.side]
    if len(sides) < 2 and args.repeats < 2:
        raise SystemExit("compare two sides, or repeat one side (--repeats)")
    counts = {len(paths) for _, paths in sides}
    if len(counts) != 1:
        raise SystemExit(f"every side needs as many layouts: {[(lab, len(p)) for lab, p in sides]}")
    k = counts.pop()
    broker_cpus = args.broker_cpus or default_broker_cpus(args.io_threads)
    prefix = [] if args.aslr else ["setarch", platform.machine(), "-R"]
    mode = MODES[args.mode] + ["--io-threads", str(args.io_threads), *args.broker_arg]
    cases = [tuple(map(int, c.split(":"))) for c in args.cases.split(",") if c.strip()]
    driver = ensure_driver(Path(args.build_dir) if args.build_dir else None)
    out = Path(args.out)
    work_dir = Path(args.work_dir)
    # Per-thread counting adds work at every context switch of the counted threads: CPU figures come
    # from runs without counters, and with `--counters extra` one more round per layout counts.
    rounds = [(index, args.counters == "all") for index in range(k * args.repeats)]
    if args.counters == "extra":
        rounds += [(k * args.repeats + layout, True) for layout in range(k)]
    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="layout-ab-pki-") as td:
        pki = make_pki(Path(td), max(64, max(c[0] for c in cases))) if args.tls else None
        for case in cases:
            pairs, qos, rate = case
            for index, counting in rounds:
                layout = index % k
                order = sides if index % 2 == 0 else list(reversed(sides))
                for label, paths in order:
                    for attempt in range(1 + args.retries):
                        probe = BrokerProbe(args.events if counting else None, args.gen_cpus, work_dir)
                        duration = (args.counter_duration_ms if counting and args.counters == "extra"
                                    else args.duration_ms)
                        row = run_one(
                            driver, "mqttiumd", paths[layout], mode, pki, args.tls, pairs, qos, rate,
                            duration, args.payload, broker_cpus, args.gen_cpus,
                            work_dir=str(work_dir), send_window=args.window, warmup_ms=args.warmup_ms,
                            allow_cpu_overlap=args.allow_cpu_overlap, max_host_busy=args.max_host_busy,
                            max_foreign_busy=args.max_foreign_busy, settle_s=args.settle_s,
                            broker_prefix=prefix, probe=probe,
                        )
                        row.update({
                            "layout_ab_schema": SCHEMA,
                            "side": label,
                            "layout": layout,
                            "layout_name": paths[layout].name,
                            "round": index,
                            "attempt": attempt,
                            "counters": counting,
                            "case_name": f"{pairs}:{qos}:{rate}",
                            "io_threads": args.io_threads,
                            "tls": args.tls,
                            "aslr": args.aslr,
                            "executable": str(paths[layout]),
                            "executable_md5": md5(paths[layout]),
                        })
                        with out.open("a") as stream:
                            stream.write(json.dumps(row) + "\n")
                        m = run_metrics(row)
                        tag = "ok" if usable(row) else f"INVALID({','.join(row.get('invalid_reasons', []))})"
                        print(f"{row['case_name']} round {index} {label} {paths[layout].name} {tag} "
                              + " ".join(f"{n}={m[n]:.4g}" for n in HEADLINE if m.get(n) is not None),
                              flush=True)
                        if usable(row):
                            break
    return 0


# ---------------------------------------------------------------------------
# Metrics and decision


HEADLINE = ("total_us", "coord_us", "io_us", "coord_insn_u", "coord_cyc_u", "coord_bmiss_u")
EVENT_KEYS = {
    "instructions:u": "insn_u",
    "instructions:k": "insn_k",
    "cycles:u": "cyc_u",
    "cycles:k": "cyc_k",
    "branch-misses:u": "bmiss_u",
    "L1-icache-load-misses:u": "icmiss_u",
}


def run_metrics(row: dict) -> dict[str, float | None]:
    """Per-delivery figures of one run: CPU µs per thread role, hardware events per thread role."""
    deliveries = row.get("window_deliveries") or 0
    out: dict[str, float | None] = {}
    if row.get("schema_version") == 2:
        out["total_us"] = figures(row)["broker_cpu_us_per_delivery"]
    window = row.get("broker_threads_window") or {}
    if deliveries and window:
        seconds = window["window_s"]
        pid = min(t["tid"] for t in window["threads"])  # the main thread's id is the process id
        roles: dict[str, float] = {"coord": 0.0, "io": 0.0}
        for t in window["threads"]:
            role = thread_role(pid, t["tid"], t["comm"])
            if role in roles:
                roles[role] += t["cpu_ms_per_s"] * seconds * 1000.0 / deliveries
        out["coord_us"] = roles["coord"]
        out["io_us"] = roles["io"] if any(thread_role(pid, t["tid"], t["comm"]) == "io"
                                          for t in window["threads"]) else None
    probe = row.get("window_probe") or {}
    if deliveries and probe.get("threads"):
        for role in ("coord", "io"):
            members = [t for t in probe["threads"] if t["role"] == role]
            if not members:
                continue
            for event, key in EVENT_KEYS.items():
                # perf names some events without their modifier (`L1-icache-load-misses`).
                values = [t["counts"].get(event, t["counts"].get(event.split(":")[0])) for t in members]
                if any(v is None for v in values):
                    continue
                out[f"{role}_{key}"] = sum(values) / deliveries
            cyc = out.get(f"{role}_cyc_u")
            if cyc:
                out[f"{role}_ipc_u"] = out.get(f"{role}_insn_u", 0.0) / cyc
    return out


def quartiles(values: list[float]) -> tuple[float, float]:
    if len(values) < 2:
        return values[0], values[0]
    q = statistics.quantiles(values, n=4, method="inclusive")
    return q[0], q[2]


def ranks(values: list[float]) -> list[float]:
    """Ranks from 1, ties sharing their mean rank."""
    order = sorted(range(len(values)), key=lambda i: values[i])
    out = [0.0] * len(values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for t in range(i, j + 1):
            out[order[t]] = (i + j) / 2.0 + 1.0
        i = j + 1
    return out


def permutation_p(a: list[float], b: list[float], limit: int = 20000) -> float:
    """Two-sided p of the rank sum (Mann-Whitney), exact when the split count allows it."""
    pooled = a + b
    n = len(pooled)
    r = ranks(pooled)
    centre = len(a) * (n + 1) / 2.0
    observed = abs(sum(r[: len(a)]) - centre)
    total = math.comb(n, len(a))
    if total <= limit:
        splits: Iterable[tuple[int, ...]] = itertools.combinations(range(n), len(a))
    else:
        rng = random.Random(1)
        splits = (tuple(rng.sample(range(n), len(a))) for _ in range(limit))
        total = limit
    extreme = sum(1 for chosen in splits if abs(sum(r[i] for i in chosen) - centre) >= observed - 1e-9)
    return extreme / total


def compare(a: list[float], b: list[float], a_by_layout: dict[int, float] | None = None,
            b_by_layout: dict[int, float] | None = None) -> dict:
    """Side B against baseline A: medians, spreads, directions and the verdict."""
    ma, mb = statistics.median(a), statistics.median(b)
    qa, qb = quartiles(a), quartiles(b)
    delta = mb - ma
    sign = (delta > 0) - (delta < 0)
    pooled = statistics.median(a + b)
    delta_pct = 100.0 * delta / pooled if pooled else 0.0
    floor_pct = 100.0 * max(qa[1] - qa[0], qb[1] - qb[0]) / pooled if pooled else 0.0
    common = sorted(set(a_by_layout or {}) & set(b_by_layout or {}))
    same = sum(1 for k in common if sign and ((b_by_layout[k] - a_by_layout[k]) * sign) > 0)
    pairs = [(x, y) for x in a for y in b]
    superiority = sum(1.0 if (y - x) * sign > 0 else 0.5 if y == x else 0.0 for x, y in pairs) / len(pairs)
    disjoint = qb[0] > qa[1] or qa[0] > qb[1]
    p = permutation_p(a, b)
    needed = math.ceil(5 * len(common) / 6) if common else math.inf
    if sign and same >= needed and disjoint and p <= 0.05:
        verdict = "real"
    elif abs(delta_pct) <= floor_pct:
        verdict = "within the floor"
    else:
        verdict = "not resolved"
    return {
        "median_a": ma, "median_b": mb, "iqr_a": qa, "iqr_b": qb, "delta": delta, "delta_pct": delta_pct,
        "floor_pct": floor_pct, "same_direction": same, "layouts": len(common), "superiority": superiority,
        "iqr_disjoint": disjoint, "p": p, "verdict": verdict,
    }


CPU_METRICS = ("total_us", "coord_us", "io_us")
# A counting round reports events per delivery, not a latency: a generator that fell behind its schedule
# (perf shares its CPU) does not make its counts wrong.
COUNTING_TOLERATED = {"schedule_lag_exceeded"}


def usable(row: dict) -> bool:
    if row.get("valid") is True:
        return True
    reasons = set(row.get("invalid_reasons") or ["invalid"])
    return bool(row.get("counters")) and reasons <= COUNTING_TOLERATED


def usable_metrics(row: dict, plain: set[tuple[str, str]]) -> dict[str, float | None]:
    """A run's metrics, without the CPU figures of a counting run when its side has runs without counters."""
    metrics = run_metrics(row)
    if row.get("counters") and (row["case_name"], row["side"]) in plain:
        for name in CPU_METRICS:
            metrics.pop(name, None)
    return metrics


def plain_sides(rows: list[dict]) -> set[tuple[str, str]]:
    return {(r["case_name"], r["side"]) for r in rows if usable(r) and not r.get("counters")}


def collect(rows: list[dict]) -> dict:
    """case -> side -> metric -> {layout: median over that layout's valid runs}."""
    data: dict = {}
    plain = plain_sides(rows)
    for row in rows:
        if not usable(row):
            continue
        metrics = usable_metrics(row, plain)
        per_side = data.setdefault(row["case_name"], {}).setdefault(row["side"], {})
        for name, value in metrics.items():
            if value is not None:
                per_side.setdefault(name, {}).setdefault(row["layout"], []).append(value)
    return {
        case: {side: {name: {k: statistics.median(v) for k, v in by.items()} for name, by in metrics.items()}
               for side, metrics in sides.items()}
        for case, sides in data.items()
    }


def summary(path: str, metrics: list[str] | None, per_run: bool) -> int:
    rows = [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]
    if not rows:
        raise SystemExit("no rows")
    invalid = [r for r in rows if not usable(r)]
    order: list[str] = []
    for r in rows:
        if r["side"] not in order:
            order.append(r["side"])
    data = collect(rows)
    if per_run:
        # Run-to-run spread of every run, regardless of its layout (an A/A of one binary).
        for case in sorted({r["case_name"] for r in rows}):
            for side in order:
                plain = plain_sides(rows)
                runs = [usable_metrics(r, plain) for r in rows
                        if r["case_name"] == case and r["side"] == side and usable(r)]
                bases = sorted({(r.get("window_probe") or {}).get("text_base") for r in rows
                                if r["case_name"] == case and r["side"] == side})
                print(f"{case} {side}: {len(runs)} valid runs, text bases {len(bases)} distinct")
                for name in metrics or sorted({n for m in runs for n in m if m[n] is not None}):
                    vals = [m[name] for m in runs if m.get(name) is not None]
                    if len(vals) < 2:
                        continue
                    med = statistics.median(vals)
                    q1, q3 = quartiles(vals)
                    print(f"  {name:14s} median={med:10.4g} iqr={100 * (q3 - q1) / med:6.2f}% "
                          f"range={100 * (max(vals) - min(vals)) / med:6.2f}% "
                          f"cv={100 * statistics.stdev(vals) / med:6.2f}%")
        return 0
    for case, sides in data.items():
        print(f"== {case}  (layout medians; IQR; range)")
        names = metrics or sorted({n for s in sides.values() for n in s})
        for name in names:
            cells = []
            for side in order:
                by = sides.get(side, {}).get(name)
                if not by:
                    continue
                vals = list(by.values())
                q1, q3 = quartiles(vals)
                cells.append(f"{side}: {statistics.median(vals):.4g} [{q1:.4g}..{q3:.4g}] "
                             f"({min(vals):.4g}..{max(vals):.4g}, K={len(vals)})")
            if cells:
                print(f"  {name:14s} " + " | ".join(cells))
        base = order[0]
        for other in order[1:]:
            print(f"-- {other} against {base}")
            for name in names:
                a_by = sides.get(base, {}).get(name)
                b_by = sides.get(other, {}).get(name)
                if not a_by or not b_by:
                    continue
                c = compare(list(a_by.values()), list(b_by.values()), a_by, b_by)
                print(f"  {name:14s} {c['delta_pct']:+7.2f}%  floor {c['floor_pct']:5.2f}%  "
                      f"same direction {c['same_direction']}/{c['layouts']}  "
                      f"P(direction) {c['superiority']:.2f}  IQR disjoint {'yes' if c['iqr_disjoint'] else 'no '}  "
                      f"p={c['p']:.3f}  -> {c['verdict']}")
    if invalid:
        reasons = sorted({x for r in invalid for x in r.get("invalid_reasons", ["invalid"])})
        print(f"excluded {len(invalid)} invalid runs: {', '.join(reasons)}")
    return 0


# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)

    lay = sub.add_parser("layouts", help="build the checked-out tree once and link it K times (from mqttiumd/)")
    lay.add_argument("--out-dir", required=True)
    lay.add_argument("--name", default=None, help="layout name prefix (default: the commit's 8 first digits)")
    lay.add_argument("--seeds", default=DEFAULT_SEEDS)
    lay.add_argument("--relink-only", action="store_true", help="link again from an earlier capture")

    r = sub.add_parser("run", help="play the cases over every side's layouts")
    r.add_argument("--side", action="append", required=True,
                   help="LABEL=BINARY[,BINARY...] (globs allowed): one side's layouts, first side is the baseline")
    r.add_argument("--cases", required=True, help="PAIRS:QOS:RATE[,...]")
    r.add_argument("--io-threads", type=int, default=0)
    r.add_argument("--mode", choices=sorted(MODES), default="volatile")
    r.add_argument("--broker-arg", action="append", default=[])
    r.add_argument("--tls", action="store_true")
    r.add_argument("--repeats", type=int, default=1, help="runs per layout")
    r.add_argument("--broker-cpus", default=None, help="default: 0 with --io-threads 0, else 0,1,2")
    r.add_argument("--gen-cpus", default="3")
    r.add_argument("--aslr", action="store_true", help="keep address-space randomisation (no setarch -R)")
    r.add_argument("--counters", choices=("extra", "all", "none"), default="extra",
                   help="extra: one more round per layout with per-thread counters (CPU figures come from the "
                        "runs without); all: counters on every run; none")
    r.add_argument("--retries", type=int, default=1, help="runs again a layout whose run was invalid")
    r.add_argument("--counter-duration-ms", type=int, default=3000, help="window of the extra counting round")
    r.add_argument("--events", default=DEFAULT_EVENTS)
    r.add_argument("--duration-ms", type=int, default=6000)
    r.add_argument("--warmup-ms", type=int, default=None)
    r.add_argument("--window", type=int, default=8)
    r.add_argument("--payload", type=int, default=256)
    r.add_argument("--work-dir", default="/dev/shm")
    r.add_argument("--build-dir", default=None, help="where the generator is built (default: a fresh directory)")
    r.add_argument("--out", required=True)
    runner_guard_args(r)

    s = sub.add_parser("summary", help="medians, spreads and verdicts of a run file")
    s.add_argument("runs")
    s.add_argument("--metrics", default=None, help="comma-separated metric names (default: all)")
    s.add_argument("--per-run", action="store_true", help="spread of the runs of each side (A/A)")
    return ap


def main() -> int:
    args = build_parser().parse_args()
    if args.command == "layouts":
        return layouts(args)
    if args.command == "run":
        return run(args)
    return summary(args.runs, args.metrics.split(",") if args.metrics else None, args.per_run)


if __name__ == "__main__":
    sys.exit(main())
