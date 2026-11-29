#!/usr/bin/env python3
"""Alternated campaign over several brokers with the pairs or matrix driver.

Each pass plays every case on every target, in the order of `--target` on
even passes and in the reverse order on odd passes, as the performance gate
of report 0043 alternates its two builds. One JSON line per run is appended
to `--out`; `--summary` prints the median and the range of each figure over
the passes.

    run_ab_campaign.py --driver pairs --target lot8=A/mqttiumd \\
        --target lot9=B/mqttiumd --mode volatile --cases 32:1:100000 \\
        --passes 6 --out runs.jsonl
    run_ab_campaign.py --driver matrix --target head=B/mqttiumd \\
        --target head-k2=B/mqttiumd,--delivery-shards,2 --mode log \\
        --cases fanout-1x16-q1 --passes 6 --out runs.jsonl
    run_ab_campaign.py --summary runs.jsonl

A matrix case NAME@RATE plays NAME at another total rate. A target is
LABEL=EXECUTABLE[,ARG...]: the arguments are added to the
broker's command line. The label `mosquitto` names a Mosquitto executable,
which runs with `persistence false` and is only meaningful against
`--mode volatile`. Modes: volatile (no database), log and durable, on
`--work-dir`.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time

from run_arm64_bench import ensure_driver as ensure_pairs_driver
from run_arm64_bench import make_pki, mosquitto_identity, run_one
from run_matrix_bench import SCENARIOS, run_case
from run_matrix_bench import ensure_driver as ensure_matrix_driver

MODES = {
    "volatile": ["--storage-mode", "volatile", "--no-db"],
    "log": ["--storage-mode", "log"],
    "durable": ["--storage-mode", "durable"],
}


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


def campaign(args: argparse.Namespace) -> int:
    targets = [parse_target(t) for t in args.target]
    mode = MODES[args.mode] + ["--io-threads", str(args.io_threads)]
    out = Path(args.out)
    if args.driver == "pairs":
        driver = ensure_pairs_driver(Path(args.build_dir))
        cases = [tuple(map(int, c.split(":"))) for c in args.cases.split(",")]
    else:
        driver = ensure_matrix_driver()
        known = dict(SCENARIOS)
        cases = [c.strip() for c in args.cases.split(",") if c.strip()] or list(known)
        unknown = [c for c in cases if c.partition("@")[0] not in known]
        if unknown:
            raise SystemExit(f"unknown matrix cases: {unknown}")
    identities = {
        label: mosquitto_identity(path) for label, path, _ in targets if label == "mosquitto"
    }
    any_invalid = False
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
                            send_window=args.window,
                            warmup_ms=args.warmup_ms,
                            idle_conns=args.idle_conns,
                            keepalive_s=args.keepalive,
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
                            send_window=args.window,
                            warmup_ms=args.warmup_ms,
                            idle_conns=args.idle_conns,
                            keepalive_s=args.keepalive,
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
                        }
                    )
                    if label in identities:
                        row["reference"] = identities[label]
                    if not row.get("valid", True):
                        any_invalid = True
                    with out.open("a") as stream:
                        stream.write(json.dumps(row) + "\n")
                    valid_tag = (
                        "ok"
                        if row.get("valid", True)
                        else f"INVALID({','.join(row.get('invalid_reasons', []))})"
                    )
                    print(
                        f"pass {index} {name:16s} {label:12s} {valid_tag} {figures(row)}",
                        flush=True,
                    )
    return 1 if (args.strict and any_invalid) else 0


def figures(row: dict) -> dict:
    """The comparable numeric figures of one run, from either driver (v1 & v2 compatible)."""
    if "deliv_fast_mps" in row:
        delivered_per_s = row["deliv_fast_mps"]
        latency = row["deliv_fast_ms"]
        submit_latency = row.get("deliv_fast_submit_ms")
        refused = row["acked_refused_fast"]
        loss = row["loss_fast_pct"]
        reconciled_deliveries = row["delivered_fast"] + row["delivered_large"]
        submitted_late = row.get("submitted_late_fast", 0)
        dropped_by_window = row.get("dropped_by_window_fast", 0) + row.get(
            "dropped_by_window_large", 0
        )
    else:
        delivered_per_s = row["delivered_mps"]
        latency = row["deliv_ms"]
        submit_latency = row.get("deliv_submit_ms")
        refused = row["acked_refused"]
        if "shortfall_pct" in row:
            loss = row["shortfall_pct"]
        else:
            loss = 100.0 * (1.0 - row["delivered_after_drain"] / max(1, row["submitted"]))
        reconciled_deliveries = row["delivered_after_drain"]
        submitted_late = row.get("submitted_late", 0)
        dropped_by_window = row.get("dropped_by_window", 0)

    # Match broker_cpu_s (bracketed over [MEAS_START, MEAS_END] before drain) with
    # deliveries completed in the exact same interval when synced; fall back to
    # post-drain reconciled deliveries for legacy v1 rows.
    if row.get("broker_cpu_synced") and row.get("window_deliveries", 0) > 0:
        cpu_deliveries = row["window_deliveries"]
    else:
        cpu_deliveries = reconciled_deliveries

    out = {
        "deliv_per_s": round(delivered_per_s),
        "p50_ms": latency[0],
        "p99_ms": latency[2],
    }
    if len(latency) > 3:
        out["p999_ms"] = latency[3]
    if submit_latency is not None and len(submit_latency) >= 3:
        out["submit_p99_ms"] = submit_latency[2]
    if "schedule_lag_ms" in row and len(row["schedule_lag_ms"]) >= 3:
        out["sched_lag_p99_ms"] = row["schedule_lag_ms"][2]
    if "submitted_late" in row or "submitted_late_fast" in row:
        out["submitted_late"] = submitted_late
        out["dropped_by_window"] = dropped_by_window
    out["refused"] = refused
    out["loss_pct"] = round(loss, 2)
    out["broker_cpu_us_per_delivery"] = round(1e6 * row["broker_cpu_s"] / max(1, cpu_deliveries), 2)
    out["generator_cpu_s"] = round(row["generator_cpu_s"], 2)
    if "generator_cpu_util" in row:
        out["gen_cpu_util"] = round(row["generator_cpu_util"], 3)
    return out


def summary(path: str) -> None:
    groups: dict[tuple[str, str, str], list[tuple[dict, bool, list[str]]]] = {}
    for line in Path(path).read_text().splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        key = (row["case_name"], row["mode"], row["target"])
        groups.setdefault(key, []).append(
            (figures(row), bool(row.get("valid", True)), list(row.get("invalid_reasons", [])))
        )
    for (case, mode, target), entries in sorted(groups.items()):
        runs = [e[0] for e in entries]
        valid_count = sum(1 for e in entries if e[1])
        reasons = sorted({r for e in entries for r in e[2]})
        cells = []
        for name in runs[0]:
            values = [r[name] for r in runs if name in r]
            cells.append(f"{name}={statistics.median(values):g} [{min(values):g}..{max(values):g}]")
        validity = f"valid={valid_count}/{len(runs)}"
        if reasons:
            validity += f"({','.join(reasons)})"
        print(f"{case:16s} {mode:9s} {target:12s} n={len(runs)} {validity} " + " ".join(cells))


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--summary", metavar="RUNS_JSONL")
    ap.add_argument("--driver", choices=("pairs", "matrix"))
    ap.add_argument("--target", action="append", default=[])
    ap.add_argument("--mode", choices=sorted(MODES), default="volatile")
    ap.add_argument("--cases", default="")
    ap.add_argument("--passes", type=int, default=6)
    ap.add_argument("--tls", action="store_true")
    ap.add_argument("--payload", type=int, default=256)
    ap.add_argument("--duration-ms", type=int, default=2000)
    ap.add_argument("--warmup-ms", type=int, default=500)
    ap.add_argument("--window", type=int, default=256)
    ap.add_argument("--idle-conns", type=int, default=0)
    ap.add_argument("--keepalive", type=int, default=30)
    ap.add_argument("--io-threads", type=int, default=2)
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--gen-cpus", default="3")
    ap.add_argument("--work-dir", default="/var/tmp")
    ap.add_argument("--strict", action="store_true", help="Exit non-zero if any run is invalid")
    ap.add_argument(
        "--build-dir", default=os.path.join(tempfile.gettempdir(), "mqttiumd-arm64-bench")
    )
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    if args.summary:
        summary(args.summary)
        return 0
    if not args.driver or not args.target or not args.out:
        ap.error("--driver, --target and --out are required for a campaign")
    if args.tls and args.driver == "matrix":
        ap.error("the matrix driver is plain TCP only")
    return campaign(args)


if __name__ == "__main__":
    sys.exit(main())
