#!/usr/bin/env python3
"""Alternated campaign over several brokers with the pairs or matrix driver (schema v2).

Each pass plays every case on every target, in the order of `--target` on
even passes and in the reverse order on odd passes. One JSON line per run is
appended to `--out`; `--summary` computes medians and ranges strictly over
VALID rows (invalid runs are excluded from statistics and reported separately),
refuses unversioned or mixed-schema JSONL files, and flags cross-target
effective window mismatches.

A target's own arguments come after the campaign's (`--mode`, `--io-threads`), and
mqttiumd keeps the last `--io-threads` it reads: `--target io0=BIN,--io-threads,0`
runs the single-owner mode inside a campaign of `--io-threads 2`. The `--no-db` of
`--mode volatile` only stops the runner from adding its own `--db`; a target's own
`--db PATH --snapshot-interval N` is passed through (write `{run_dir}` in PATH for
the run's fresh directory, so that no snapshot is carried from one run to the next).

Mosquitto runs with `persistence false` and no queue bound unless
`--mosquitto-conf-fragment FILE` (lines that replace `persistence false`, with
`{run_dir}` for the run's directory) and `--mosquitto-queue default` (its own
`max_queued_messages 1000`) say otherwise; both are recorded in every row.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import statistics
import sys
import tempfile
import time

from compare_common import load_fragment, machine_info, mosquitto_build_info
from run_arm64_bench import DEFAULT_V2_WINDOW, check_cpu_sets, make_pki, run_one, runner_guard_args
from run_arm64_bench import ensure_driver as ensure_pairs_driver
from run_matrix_bench import SCENARIOS, run_case
from run_matrix_bench import ensure_driver as ensure_matrix_driver

MODES = {
    "volatile": ["--storage-mode", "volatile", "--no-db"],
    "log": ["--storage-mode", "log"],
    "durable": ["--storage-mode", "durable"],
}

EXPECTED_SCHEMA_VERSION = 2


def parse_target(text: str) -> tuple[str, Path, list[str]]:
    label, _, rest = text.partition("=")
    if not label or not rest:
        raise SystemExit(f"bad target {text!r}: LABEL=EXECUTABLE[,ARG...]")
    executable, *args = rest.split(",")
    return label, Path(executable).resolve(), args


def matrix_arguments(case: str) -> list[str]:
    """The driver's arguments of a matrix case; NAME@RATE sets its rate."""
    name, _, rate = case.partition("@")
    arguments = list(dict(SCENARIOS)[name])
    if rate:
        arguments[arguments.index("--rate") + 1] = str(int(rate))
    return arguments


def load_average() -> float:
    return float(Path("/proc/loadavg").read_text().split()[0])


def _check_out_schema_compat(out: Path, expected_version: int = EXPECTED_SCHEMA_VERSION) -> None:
    if not out.exists():
        return
    for lineno, line in enumerate(out.read_text().splitlines(), 1):
        if not line.strip():
            continue
        row = json.loads(line)
        ver = row.get("schema_version")
        if ver != expected_version:
            raise SystemExit(
                f"refusing to append schema_version={expected_version} to {out}: "
                f"line {lineno} has schema_version={ver!r}"
            )


def choose_window(received_maxima: dict[str, int | None], default: int) -> int:
    """The one window every broker of the campaign keeps: the least Receive Maximum announced.

    A broker that announces none (65535 by the protocol) does not bound it; Mosquitto's is the
    max_inflight_messages the runner configures, so it follows the choice.
    """
    bounds = [rm for rm in received_maxima.values() if rm]
    return min(bounds) if bounds else default


def probe_receive_maxima(args: argparse.Namespace, targets, pairs_driver, mode: list[str]) -> dict[str, int | None]:
    """Receive Maximum each mqttiumd target announces, from one short pairs run per target."""
    found: dict[str, int | None] = {}
    for label, path, extra in targets:
        if label == "mosquitto":
            continue
        row = run_one(pairs_driver, "mqttiumd", path, [*mode, *extra], None, False, 1, 1, 200, 300, 64,
                      args.broker_cpus, args.gen_cpus, work_dir=args.work_dir, send_window=65535,
                      warmup_ms=0, allow_cpu_overlap=args.allow_cpu_overlap, settle_s=0.0)
        found[label] = row.get("broker_receive_maximum")
    return found


def campaign(args: argparse.Namespace) -> int:
    targets = [parse_target(t) for t in args.target]
    mode = MODES[args.mode] + ["--io-threads", str(args.io_threads)]
    out = Path(args.out)
    _check_out_schema_compat(out, EXPECTED_SCHEMA_VERSION)
    # Refuse an overlapping placement before building or starting anything.
    check_cpu_sets(args.broker_cpus, args.gen_cpus, allow_overlap=args.allow_cpu_overlap)
    build_dir = Path(args.build_dir) if args.build_dir else None
    pairs_driver = ensure_pairs_driver(build_dir)
    window_choice = {"requested": args.window, "compat_0050": args.compat_0050}
    if args.window is None and not args.compat_0050:
        maxima = probe_receive_maxima(args, targets, pairs_driver, mode)
        args.window = choose_window(maxima, DEFAULT_V2_WINDOW)
        window_choice.update({"probed_receive_maximum": maxima, "chosen": args.window})
        print(f"window {args.window} for every target (Receive Maximum probed: {maxima})", flush=True)
    if args.driver == "pairs":
        driver = pairs_driver
        cases = [tuple(map(int, c.split(":"))) for c in args.cases.split(",")]
    else:
        driver = ensure_matrix_driver(build_dir)
        known = dict(SCENARIOS)
        cases = [c.strip() for c in args.cases.split(",") if c.strip()] or list(known)
        unknown = [c for c in cases if c.partition("@")[0] not in known]
        if unknown:
            raise SystemExit(f"unknown matrix cases: {unknown}")
    identities = {
        label: mosquitto_build_info(path) for label, path, _ in targets if label == "mosquitto"
    }
    fragment = load_fragment(args.mosquitto_conf_fragment)
    mosquitto_settings = {"mosquitto_fragment": fragment, "mosquitto_queue": args.mosquitto_queue}
    machine = machine_info()
    any_invalid = False
    guards = {
        "gen_threads": args.gen_threads,
        "allow_cpu_overlap": args.allow_cpu_overlap,
        "max_host_busy": args.max_host_busy,
        "max_foreign_busy": args.max_foreign_busy,
        "settle_s": args.settle_s,
    }
    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="campaign-pki-") as td:
        pki = None
        if args.tls:
            pki = make_pki(Path(td), max(64, max(c[0] for c in cases)), idle_conns=args.idle_conns)
        for index in range(args.passes):
            order = targets if index % 2 == 0 else list(reversed(targets))
            for case in cases:
                for label, path, extra in order:
                    kind = "mosquitto" if label == "mosquitto" else "mqttiumd"
                    broker_args = [] if kind == "mosquitto" else [*mode, *extra]
                    load = load_average()
                    started = time.time()
                    if args.driver == "pairs":
                        pairs, qos, rate = case
                        row = run_one(
                            driver,
                            kind,
                            path,
                            broker_args,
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
                            gen_extra_args=args.gen_arg,
                            **guards,
                            **mosquitto_settings,
                        )
                        name = f"{pairs}:{qos}:{rate}"
                    else:
                        row = run_case(
                            driver,
                            label,
                            kind,
                            path,
                            broker_args,
                            case,
                            matrix_arguments(case),
                            args.work_dir,
                            args.broker_cpus,
                            args.gen_cpus,
                            compat_0050=args.compat_0050,
                            send_window=args.window,
                            large_window=args.large_window,
                            mosquitto_max_inflight=args.mosquitto_max_inflight,
                            warmup_ms=args.warmup_ms,
                            send_connect_rm=(False if args.no_connect_rm else None),
                            idle_conns=args.idle_conns,
                            keepalive_s=args.keepalive,
                            **guards,
                            **mosquitto_settings,
                        )
                        name = case
                    row.update(
                        {
                            "pass": index,
                            "target": label,
                            "case_name": name,
                            "mode": args.mode if kind == "mqttiumd" else "mosquitto",
                            "tls": args.tls,
                            "payload": args.payload,
                            "load_average": load,
                            "started": started,
                            "executable": str(path),
                            "broker_args": broker_args,
                            "window_choice": window_choice,
                            "machine": machine,
                        }
                    )
                    if label in identities:
                        row["reference"] = identities[label]
                    if row.get("valid") is not True:
                        any_invalid = True
                    with out.open("a") as stream:
                        stream.write(json.dumps(row) + "\n")
                    valid_tag = (
                        "ok"
                        if row.get("valid") is True
                        else f"INVALID({','.join(row.get('invalid_reasons', ['unversioned']))})"
                    )
                    print(
                        f"pass {index} {name:16s} {label:12s} {valid_tag} {figures(row)}",
                        flush=True,
                    )
    return 1 if (args.strict and any_invalid) else 0


def _num_or_inf(val: float | None) -> float:
    return math.inf if val is None else float(val)


def figures(row: dict) -> dict:
    """Comparable numeric figures of one run, consistent with console formatting."""
    ver = row.get("schema_version")
    if "deliv_fast_mps" in row:
        delivered_per_s = row["deliv_fast_mps"]
        latency = row["deliv_fast_ms"]
        submit_latency = row.get("deliv_fast_submit_ms")
        refused = row["acked_refused_fast"]
        shortfall = row.get("shortfall_fast_pct", row.get("loss_fast_pct", 0.0))
        sub_loss = row.get("submit_loss_fast_pct", row.get("loss_fast_pct", 0.0))
        reconciled_deliveries = row["delivered_fast"] + row["delivered_large"]
        submitted_late = row.get("submitted_late_fast", 0)
        dropped_by_window = row.get("dropped_by_window_fast", 0) + row.get("dropped_by_window_large", 0)
    else:
        delivered_per_s = row["delivered_mps"]
        latency = row["deliv_ms"]
        submit_latency = row.get("deliv_submit_ms")
        refused = row["acked_refused"]
        shortfall = row.get(
            "shortfall_pct",
            100.0 * (1.0 - row["delivered_after_drain"] / max(1, row.get("scheduled", row["submitted"]))),
        )
        sub_loss = row.get(
            "submit_loss_pct",
            100.0 * (1.0 - row["delivered_after_drain"] / max(1, row["submitted"])),
        )
        reconciled_deliveries = row["delivered_after_drain"]
        submitted_late = row.get("submitted_late", 0)
        dropped_by_window = row.get("dropped_by_window", 0)

    if ver == 2:
        cpu_s = row["broker_cpu_window_s"]
        cpu_deliveries = row["window_deliveries"] if (row.get("broker_cpu_synced") and row.get("window_deliveries", 0) > 0) else reconciled_deliveries
        gen_cpu = row["generator_cpu_window_s"]
        ack = row.get("ack_fast_ms" if "deliv_fast_mps" in row else "ack_ms") or [None, None, None]
        return {
            "deliv_per_s": round(delivered_per_s),
            "p50_ms": _num_or_inf(latency[0]),
            "p99_ms": _num_or_inf(latency[2]),
            "p999_ms": _num_or_inf(latency[3]),
            "submit_p99_ms": _num_or_inf(submit_latency[2]),
            "sched_lag_p99_ms": _num_or_inf(row["schedule_lag_ms"][2]),
            "submitted_late": submitted_late,
            "dropped_by_window": dropped_by_window,
            "refused": refused,
            "shortfall_pct": round(shortfall, 2),
            "submit_loss_pct": round(sub_loss, 2),
            "broker_cpu_us_per_delivery": round(1e6 * cpu_s / max(1, cpu_deliveries), 2),
            "gen_cpu_window_s": round(gen_cpu, 3),
            "gen_cpu_util": round(row["generator_cpu_util"], 3),
            # Beside broker CPU, the cost a broker can move to its peers.
            "gen_cpu_us_per_delivery": round(1e6 * gen_cpu / max(1, cpu_deliveries), 2),
            "puback_p50_ms": _num_or_inf(ack[0]),
            "puback_p99_ms": _num_or_inf(ack[2]),
        }

    # Explicit legacy v1 schema (only reachable when --allow-legacy-v1 is passed to summary)
    return {
        "deliv_per_s": round(delivered_per_s),
        "p50_ms": float(latency[0]),
        "p99_ms": float(latency[2]),
        "refused": refused,
        "submit_loss_pct": round(sub_loss, 2),
        "broker_cpu_us_per_delivery": round(1e6 * row["broker_cpu_s"] / max(1, reconciled_deliveries), 2),
        "generator_cpu_s": round(row["generator_cpu_s"], 2),
    }


def summarize_rows(
    rows: list[dict],
    *,
    allow_legacy_v1: bool = False,
) -> tuple[list[dict], list[str]]:
    """Aggregate campaign rows into structured summaries, acting on validity and schema versions.

    - Refuses unversioned rows unless allow_legacy_v1=True.
    - ALWAYS refuses pooling different schema versions in one dataset.
    - Excludes invalid rows from all medians and [min..max] ranges; reports invalid rows separately.
    - Flags cross-target effective window mismatches within the same case_name.
    """
    if not rows:
        return [], []
    versions = {r.get("schema_version") for r in rows}
    if len(versions) > 1:
        raise ValueError(f"cannot pool mixed schema_version values: {sorted(versions, key=lambda x: -1 if x is None else x)}")
    ver = next(iter(versions))
    if ver is None:
        if not allow_legacy_v1:
            raise ValueError("rows missing schema_version; pass --allow-legacy-v1 to summarize historical v1 files")
    elif ver != EXPECTED_SCHEMA_VERSION:
        raise ValueError(f"unsupported schema_version: {ver!r}")

    groups: dict[tuple[str, str, str], list[dict]] = {}
    windows_by_case: dict[str, dict[str, set[tuple[int | None, int | None]]]] = {}
    for row in rows:
        key = (row["case_name"], row["mode"], row["target"])
        groups.setdefault(key, []).append(row)
        if ver == 2:
            w = (row.get("effective_window_min"), row.get("effective_window_max"))
            windows_by_case.setdefault(row["case_name"], {}).setdefault(row["target"], set()).add(w)

    warnings: list[str] = []
    for case_name, target_wins in sorted(windows_by_case.items()):
        distinct = {w for ws in target_wins.values() for w in ws if w != (None, None)}
        if len(distinct) > 1:
            desc = ", ".join(f"{t}={sorted(ws)}" for t, ws in sorted(target_wins.items()))
            warnings.append(f"WINDOW_MISMATCH {case_name}: {desc}")

    summaries: list[dict] = []
    for (case, mode, target), group_rows in sorted(groups.items()):
        if ver == 2:
            valid_rows = [r for r in group_rows if r.get("valid") is True]
            invalid_rows = [r for r in group_rows if r.get("valid") is not True]
        else:
            valid_rows = list(group_rows)
            invalid_rows = []
        inv_reasons = sorted(
            {reason for r in invalid_rows for reason in (r.get("invalid_reasons") or ["invalid"])}
        )
        stats_map: dict[str, dict[str, float]] = {}
        if valid_rows:
            parsed = [figures(r) for r in valid_rows]
            keys = list(parsed[0].keys())
            for p in parsed[1:]:
                if list(p.keys()) != keys:
                    raise ValueError(f"inconsistent metric keys within group {(case, mode, target)}")
            for name in keys:
                vals = [p[name] for p in parsed]
                stats_map[name] = {
                    "median": statistics.median(vals),
                    "min": min(vals),
                    "max": max(vals),
                }
        summaries.append(
            {
                "case_name": case,
                "mode": mode,
                "target": target,
                "total_runs": len(group_rows),
                "valid_runs": len(valid_rows),
                "invalid_runs": len(invalid_rows),
                "invalid_reasons": inv_reasons,
                "metrics": stats_map,
            }
        )
    return summaries, warnings


def summary(path: str, *, allow_legacy_v1: bool = False) -> int:
    rows = [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]
    summaries, warnings = summarize_rows(rows, allow_legacy_v1=allow_legacy_v1)
    for w in warnings:
        print(f"WARNING: {w}", file=sys.stderr)
    any_invalid = False
    for s in summaries:
        if s["invalid_runs"] > 0:
            any_invalid = True
        validity = f"valid={s['valid_runs']}/{s['total_runs']}"
        if s["invalid_runs"] > 0:
            validity += f"(excluded_invalid={s['invalid_runs']}:{','.join(s['invalid_reasons'])})"
        if not s["metrics"]:
            print(f"{s['case_name']:16s} {s['mode']:9s} {s['target']:12s} {validity} NO_VALID_RUNS")
            continue
        cells = []
        for name, m in s["metrics"].items():
            cells.append(f"{name}={m['median']:g} [{m['min']:g}..{m['max']:g}]")
        print(f"{s['case_name']:16s} {s['mode']:9s} {s['target']:12s} {validity} " + " ".join(cells))
    return 1 if (warnings or any_invalid) else 0


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--summary", metavar="RUNS_JSONL")
    ap.add_argument("--allow-legacy-v1", action="store_true", help="Allow summarizing pre-v2 JSONL files without schema_version")
    ap.add_argument("--driver", choices=("pairs", "matrix"))
    ap.add_argument("--target", action="append", default=[])
    ap.add_argument("--mode", choices=sorted(MODES), default="volatile")
    ap.add_argument("--cases", default="")
    ap.add_argument("--passes", type=int, default=6)
    ap.add_argument("--tls", action="store_true")
    ap.add_argument("--payload", type=int, default=256)
    ap.add_argument("--duration-ms", type=int, default=2000)
    ap.add_argument("--compat-0050", action="store_true", help="Reproduce report 0050 defaults")
    ap.add_argument("--warmup-ms", type=int, default=None)
    ap.add_argument("--window", type=int, default=None)
    ap.add_argument("--large-window", type=int, default=None)
    ap.add_argument("--mosquitto-max-inflight", type=int, default=None)
    ap.add_argument("--no-connect-rm", action="store_true")
    ap.add_argument("--idle-conns", type=int, default=0)
    ap.add_argument("--keepalive", type=int, default=30)
    ap.add_argument("--io-threads", type=int, default=2)
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--gen-cpus", default="3")
    ap.add_argument("--work-dir", default="/var/tmp")
    ap.add_argument("--strict", action="store_true", help="Exit non-zero if any run is invalid or windows mismatch")
    ap.add_argument(
        "--build-dir", default=None,
        help="Directory the generator is built into from the current source (default: a fresh one)",
    )
    ap.add_argument("--gen-threads", type=int, default=1, help="Generator threads (disjoint connections each)")
    ap.add_argument("--gen-arg", action="append", default=[],
                    help="Extra generator argument (pairs driver only, recorded in run_params), e.g. --gen-arg=--spin-below-us --gen-arg=1000")
    ap.add_argument("--mosquitto-conf-fragment", default=None,
                    help="File whose lines replace 'persistence false' in Mosquitto's configuration "
                         "({run_dir} = the run's directory), e.g. 'persistence true', 'autosave_interval 5', "
                         "'persistence_location {run_dir}/'; recorded verbatim in each row")
    ap.add_argument("--mosquitto-queue", choices=("unbounded", "default"), default="unbounded",
                    help="Mosquitto queue setting: unbounded (max_queued_messages 0, the default here: "
                         "throughput rows) or default (Mosquitto's own 1000: limits and slow consumers)")
    runner_guard_args(ap)
    ap.add_argument("--out", default="")
    return ap


def main() -> int:
    ap = build_parser()
    args = ap.parse_args()
    if args.summary:
        rc = summary(args.summary, allow_legacy_v1=args.allow_legacy_v1)
        return rc if args.strict else 0
    if not args.driver or not args.target or not args.out:
        ap.error("--driver, --target and --out are required for a campaign")
    if args.tls and args.driver == "matrix":
        ap.error("the matrix driver is plain TCP only")
    return campaign(args)


if __name__ == "__main__":
    sys.exit(main())
