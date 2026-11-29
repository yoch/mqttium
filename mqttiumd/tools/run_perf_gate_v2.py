#!/usr/bin/env python3
"""Performance Gate v2: matched-rate efficiency + separate capacity gate.

Compares base vs candidate mqttiumd builds (or mqttiumd vs Mosquitto for the
stop rule) in alternating passes at frozen fractions of baseline S plus fixed
absolute production rates, enforcing per-shape/rate/host verdicts (never
aggregated across shapes), generator validity flags, and a bounded per-shape
A/A noise floor (eps_AA <= 3%; excessive variance yields INCONCLUSIVE and fails
closed on release profiles).

Standard library only. Keeps tools/run_perf_gate.py untouched.

Exit codes:
  0  Every deciding cell passed.
  1  At least one deciding cell failed or was invalid, or was INCONCLUSIVE
     under a fail-closed profile (full, release, pgo-release, stop-rule, or
     --fail-on-inconclusive).
  2  No failures/invalids, but at least one deciding cell was INCONCLUSIVE
     under a non-fail-closed profile (fast, or --aa with eps_AA > 3%).
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
import json
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any

HERE = Path(__file__).resolve().parent
BENCH_DIR = HERE / "arm64_bench"
DEFAULT_CONFIG = HERE / "perf_gate_shapes.json"

STORAGE_ARGS: dict[str, list[str]] = {
    "volatile": ["--storage-mode", "volatile", "--no-db"],
    "log": ["--storage-mode", "log"],
    "durable": ["--storage-mode", "durable"],
}

DEFAULT_THRESHOLDS: dict[str, float] = {
    "max_gen_util": 0.70,
    "max_lag_p99_ms": 2.0,
    "min_submit_ratio": 0.99,
    "max_pre_run_load": 0.50,
    "max_aa_eps": 0.03,
}


@dataclass(frozen=True)
class ShapePoint:
    point_id: str
    shape_id: str
    family: str
    pgo_role: str
    driver: str
    storage_mode: str
    mosquitto_comparable: bool
    host_class: str
    offered_rate: int
    rate_origin: str
    window_ms: int
    warmup_ms: int
    send_window: int
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CapacityRamp:
    ramp_id: str
    family: str
    driver: str
    storage_mode: str
    host_class: str
    ramp_rates: tuple[int, ...]
    step_duration_ms: int
    warmup_ms: int
    send_window: int
    max_e2e_p99_ms: float
    min_delivered_ratio: float
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ParsedRun:
    driver_format: str
    schema_version: int | None
    broker_cpu_us_per_delivery: float | None
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    p999_ms: float | None
    p99_is_inf: bool
    submit_p99_ms: float | None
    schedule_lag_p99_ms: float | None
    generator_cpu_util: float | None
    effective_window_min: int | None
    effective_window_max: int | None
    scheduled: int
    submitted: int
    submitted_late: int
    dropped_by_window: int
    expected_deliveries: int
    delivered: int
    window_deliveries: int
    delivered_mps: float
    valid: bool
    invalid_flags: dict[str, bool]
    invalid_reasons: list[str]


@dataclass(frozen=True)
class AAResult:
    point_id: str
    n_pairs: int
    median_ratio: float | None
    iqr: float | None
    eps_aa: float | None
    max_aa_eps: float
    acceptable: bool


@dataclass(frozen=True)
class CellVerdict:
    cell_id: str
    tier: str
    shape_id: str
    family: str
    host_class: str
    offered_rate: int
    status: str  # PASS | CONFIRM | FAIL | INVALID | INCONCLUSIVE
    cpu_ratio: float | None
    base_cpu_us: float | None
    cand_cpu_us: float | None
    p99_base_ms: float | None
    p99_cand_ms: float | None
    p999_cand_ms: float | None
    submit_p99_cand_ms: float | None
    lag_p99_cand_ms: float | None
    gen_util_cand: float | None
    aa_eps: float | None
    capacity_base_mps: float | None = None
    capacity_cand_mps: float | None = None
    capacity_ratio: float | None = None
    reasons: list[str] = field(default_factory=list)
    confirmed: bool = False


def load_config(path: Path | str = DEFAULT_CONFIG) -> dict[str, Any]:
    cfg = json.loads(Path(path).read_text())
    validate_config(cfg)
    return cfg


def validate_config(cfg: dict[str, Any]) -> None:
    if cfg.get("schema_version") != 2:
        raise ValueError(f"unsupported schema_version: {cfg.get('schema_version')!r}")
    host_classes = set(cfg.get("host_classes", []))
    if not host_classes:
        raise ValueError("host_classes must be non-empty")

    pgo_fams = cfg.get("pgo_families", {})
    train_fams = set(pgo_fams.get("training", []))
    held_fams = set(pgo_fams.get("held_out", []))
    overlap = train_fams & held_fams
    if overlap:
        raise ValueError(f"PGO training and held_out families overlap: {sorted(overlap)}")

    seen_ids: set[str] = set()
    shapes_by_id: dict[str, dict[str, Any]] = {}
    for shape in cfg.get("tier1_shapes", []):
        sid = shape["id"]
        if sid in seen_ids:
            raise ValueError(f"duplicate tier1 shape id: {sid}")
        seen_ids.add(sid)
        shapes_by_id[sid] = shape
        fam = shape["family"]
        role = shape["pgo_role"]
        if role == "training" and fam not in train_fams:
            raise ValueError(f"shape {sid} family {fam!r} not listed in pgo_families.training")
        if role == "held_out" and fam not in held_fams:
            raise ValueError(f"shape {sid} family {fam!r} not listed in pgo_families.held_out")
        if role not in ("training", "held_out"):
            raise ValueError(f"shape {sid} invalid pgo_role: {role!r}")
        if fam == "idle-heavy":
            ka_ms = int(shape.get("keepalive_s", 30)) * 1000
            if int(shape["window_ms"]) < ka_ms:
                raise ValueError(
                    f"idle-heavy shape {sid} window_ms ({shape['window_ms']}) < keepalive ({ka_ms} ms)"
                )
        for hc in host_classes:
            if hc not in shape.get("frozen_s", {}):
                raise ValueError(f"shape {sid} missing frozen_s for host_class {hc!r}")

    ramps_by_id: dict[str, dict[str, Any]] = {}
    for ramp in cfg.get("tier2_capacity_ramps", []):
        rid = ramp["id"]
        if rid in ramps_by_id:
            raise ValueError(f"duplicate tier2 ramp id: {rid}")
        ramps_by_id[rid] = ramp
        for hc in host_classes:
            rates = ramp.get("ramp_rates", {}).get(hc, [])
            if not rates or list(rates) != sorted(rates):
                raise ValueError(f"ramp {rid} ramp_rates for {hc!r} must be non-empty ascending")

    for pname, prof in cfg.get("profiles", {}).items():
        sel = prof.get("tier1_selection")
        if isinstance(sel, list):
            for entry in sel:
                if entry["shape_id"] not in shapes_by_id:
                    raise ValueError(f"profile {pname} references unknown shape {entry['shape_id']!r}")
        elif sel not in ("all", "held_out", "mosquitto_comparable"):
            raise ValueError(f"profile {pname} invalid tier1_selection: {sel!r}")
        for rid in prof.get("tier2_ramps", []):
            if rid not in ramps_by_id:
                raise ValueError(f"profile {pname} references unknown ramp {rid!r}")


def _shape_rate_points(
    shape: dict[str, Any],
    host_class: str,
    fractions: list[float] | None = None,
    include_absolute: bool = True,
) -> list[tuple[int, str]]:
    """Expand frozen S fractions and fixed absolute rates, deduplicating identical rates."""
    frozen_s = int(shape["frozen_s"][host_class])
    use_fracs = shape.get("fractions", []) if fractions is None else fractions
    by_rate: dict[int, list[str]] = {}
    for frac in use_fracs:
        r = max(1, int(round(frozen_s * float(frac))))
        by_rate.setdefault(r, []).append(f"S*{frac:g}")
    if include_absolute:
        for r in shape.get("absolute_rates", {}).get(host_class, []):
            by_rate.setdefault(int(r), []).append("abs")
    return [(rate, "+".join(tags)) for rate, tags in sorted(by_rate.items())]


def expand_profile_points(
    cfg: dict[str, Any],
    profile: str,
    host_class: str,
    only: list[str] | None = None,
) -> tuple[list[ShapePoint], list[CapacityRamp], dict[str, Any]]:
    if host_class not in cfg["host_classes"]:
        raise ValueError(f"unknown host_class {host_class!r}; expected one of {cfg['host_classes']}")
    if profile not in cfg["profiles"]:
        raise ValueError(f"unknown profile {profile!r}; expected one of {sorted(cfg['profiles'])}")

    prof = cfg["profiles"][profile]
    shapes_by_id = {s["id"]: s for s in cfg["tier1_shapes"]}
    ramps_by_id = {r["id"]: r for r in cfg["tier2_capacity_ramps"]}
    sel = prof["tier1_selection"]

    selected_specs: list[tuple[dict[str, Any], list[float] | None, bool]] = []
    if sel == "all":
        selected_specs = [(s, None, True) for s in cfg["tier1_shapes"]]
    elif sel == "held_out":
        selected_specs = [(s, None, True) for s in cfg["tier1_shapes"] if s["pgo_role"] == "held_out"]
    elif sel == "mosquitto_comparable":
        selected_specs = [(s, None, True) for s in cfg["tier1_shapes"] if s.get("mosquitto_comparable")]
    else:
        for entry in sel:
            selected_specs.append(
                (
                    shapes_by_id[entry["shape_id"]],
                    entry.get("fractions"),
                    bool(entry.get("include_absolute", True)),
                )
            )

    points: list[ShapePoint] = []
    for shape, fracs, inc_abs in selected_specs:
        rate_list = _shape_rate_points(shape, host_class, fractions=fracs, include_absolute=inc_abs)
        idle_cfg = shape.get("idle_conns", 0)
        idle_val = int(idle_cfg[host_class]) if isinstance(idle_cfg, dict) else int(idle_cfg)
        params = {
            k: v
            for k, v in shape.items()
            if k
            not in {
                "id", "family", "pgo_role", "driver", "storage_mode",
                "mosquitto_comparable", "window_ms", "warmup_ms", "send_window",
                "fractions", "frozen_s", "absolute_rates", "idle_conns",
            }
        }
        if idle_val > 0:
            params["idle_conns"] = idle_val
        for rate, origin in rate_list:
            pid = f"{shape['id']}@{rate}" if rate > 0 else shape["id"]
            points.append(
                ShapePoint(
                    point_id=pid,
                    shape_id=shape["id"],
                    family=shape["family"],
                    pgo_role=shape["pgo_role"],
                    driver=shape["driver"],
                    storage_mode=shape["storage_mode"],
                    mosquitto_comparable=bool(shape.get("mosquitto_comparable", False)),
                    host_class=host_class,
                    offered_rate=rate,
                    rate_origin=origin,
                    window_ms=int(shape["window_ms"]),
                    warmup_ms=int(shape.get("warmup_ms", 500)),
                    send_window=int(shape.get("send_window", 256)),
                    params=params,
                )
            )

    ramps: list[CapacityRamp] = []
    for rid in prof.get("tier2_ramps", []):
        r = ramps_by_id[rid]
        params = {
            k: v
            for k, v in r.items()
            if k
            not in {
                "id", "family", "driver", "storage_mode", "ramp_rates",
                "step_duration_ms", "warmup_ms", "send_window",
                "max_e2e_p99_ms", "min_delivered_ratio",
            }
        }
        ramps.append(
            CapacityRamp(
                ramp_id=rid,
                family=r["family"],
                driver=r["driver"],
                storage_mode=r["storage_mode"],
                host_class=host_class,
                ramp_rates=tuple(int(x) for x in r["ramp_rates"][host_class]),
                step_duration_ms=int(r["step_duration_ms"]),
                warmup_ms=int(r.get("warmup_ms", 500)),
                send_window=int(r.get("send_window", 256)),
                max_e2e_p99_ms=float(r.get("max_e2e_p99_ms", 50.0)),
                min_delivered_ratio=float(r.get("min_delivered_ratio", 0.99)),
                params=params,
            )
        )

    if only:
        wanted = set(only)
        points = [p for p in points if p.point_id in wanted or p.shape_id in wanted or p.family in wanted]
        ramps = [r for r in ramps if r.ramp_id in wanted or r.family in wanted]
    return points, ramps, prof


def pass_order(targets: list[Any], pass_index: int) -> list[Any]:
    """Alternate target execution order on even vs odd passes."""
    return list(targets) if pass_index % 2 == 0 else list(reversed(targets))


def median_of_ratios(base_vals: list[float | None], cand_vals: list[float | None]) -> float | None:
    """Median of per-pass B/A ratios (never ratio of medians)."""
    ratios = [b / a for a, b in zip(base_vals, cand_vals) if a is not None and b is not None and a > 0 and b > 0]
    return statistics.median(ratios) if ratios else None


def _quartiles(sorted_vals: list[float]) -> tuple[float, float]:
    n = len(sorted_vals)
    if n < 2:
        return (sorted_vals[0], sorted_vals[0])
    if n < 4:
        return (sorted_vals[0], sorted_vals[-1])
    qs = statistics.quantiles(sorted_vals, n=4, method="inclusive")
    return (qs[0], qs[2])


def compute_aa_epsilon(
    a_vals: list[float | None],
    b_vals: list[float | None],
    point_id: str = "",
    max_aa_eps: float = 0.03,
) -> AAResult:
    """Estimate per-shape A/A noise floor: eps_AA = max(|median(B/A) - 1|, IQR(B/A)/2)."""
    ratios = sorted(
        b / a for a, b in zip(a_vals, b_vals) if a is not None and b is not None and a > 0 and b > 0
    )
    if not ratios:
        return AAResult(point_id, 0, None, None, None, max_aa_eps, False)
    med = statistics.median(ratios)
    q25, q75 = _quartiles(ratios)
    iqr = q75 - q25
    eps = max(abs(med - 1.0), iqr / 2.0)
    return AAResult(point_id, len(ratios), med, iqr, eps, max_aa_eps, eps <= max_aa_eps)


def parse_driver_row(
    row: dict[str, Any],
    thresholds: dict[str, float] | None = None,
    *,
    allow_legacy_v1: bool = False,
) -> ParsedRun:
    """Parse JSON from schema v2 drivers (or legacy v1 when allow_legacy_v1=True)."""
    th = {**DEFAULT_THRESHOLDS, **(thresholds or {})}
    flags: dict[str, bool] = dict(row.get("invalid_flags", {}))
    reasons: set[str] = set(row.get("invalid_reasons", []))
    ver = row.get("schema_version")
    eff_w_min = int(row["effective_window_min"]) if row.get("effective_window_min") is not None else None
    eff_w_max = int(row["effective_window_max"]) if row.get("effective_window_max") is not None else None

    if "deliv_fast_ms" in row:
        is_v2 = ver == 2
        if not is_v2 and not allow_legacy_v1:
            return ParsedRun(
                driver_format="matrix_unversioned", schema_version=ver,
                broker_cpu_us_per_delivery=None, p50_ms=None, p95_ms=None, p99_ms=None, p999_ms=None,
                p99_is_inf=False, submit_p99_ms=None, schedule_lag_p99_ms=None, generator_cpu_util=None,
                effective_window_min=eff_w_min, effective_window_max=eff_w_max,
                scheduled=0, submitted=0, submitted_late=0, dropped_by_window=0,
                expected_deliveries=0, delivered=0, window_deliveries=0, delivered_mps=0.0,
                valid=False, invalid_flags={"missing_schema_version": True},
                invalid_reasons=["missing_schema_version"],
            )
        fmt = "matrix_v2" if is_v2 else "matrix_v1"
        lat = row["deliv_fast_ms"]
        sub_lat = row.get("deliv_fast_submit_ms")
        lag = row.get("schedule_lag_ms")
        scheduled = int(row.get("scheduled_fast", row.get("submitted_fast", 0)))
        submitted = int(row.get("submitted_fast", 0))
        submitted_late = int(row.get("submitted_late_fast", 0))
        dropped_win = int(row.get("dropped_by_window_fast", 0)) + int(row.get("dropped_by_window_large", 0))
        expected = int(row.get("expected_fast_deliveries", 0))
        delivered = int(row.get("delivered_fast", 0))
        reconciled_total = delivered + int(row.get("delivered_large", 0))
        win_deliv = int(row.get("window_deliveries", 0))
        delivered_mps = float(row.get("deliv_fast_mps", 0.0))
        gen_util = float(row["generator_cpu_util"]) if "generator_cpu_util" in row else None

        win_cpu = row.get("broker_cpu_window_s", row.get("broker_cpu_s"))
        if is_v2 and row.get("broker_cpu_synced") and win_deliv > 0 and win_cpu is not None:
            cpu_us: float | None = 1e6 * float(win_cpu) / win_deliv
        elif win_cpu is not None and reconciled_total > 0:
            cpu_us = 1e6 * float(win_cpu) / reconciled_total
        else:
            cpu_us = None

        if not is_v2:
            qos = int(row.get("qos", 1))
            if int(row.get("acked_refused_fast", 0)) > 0 or int(row.get("acked_refused_large", 0)) > 0:
                flags["refusals"] = True
            if int(row.get("disconnects_fast", 0)) > 0:
                flags["disconnects"] = True
            if int(row.get("invalid", 0)) > 0:
                flags["invalid_packets"] = True
            if qos == 1 and expected > 0 and delivered < expected:
                flags["delivery_incomplete"] = True

    elif "deliv_ms" in row:
        is_v2 = ver == 2
        if not is_v2 and not allow_legacy_v1:
            return ParsedRun(
                driver_format="pairs_unversioned", schema_version=ver,
                broker_cpu_us_per_delivery=None, p50_ms=None, p95_ms=None, p99_ms=None, p999_ms=None,
                p99_is_inf=False, submit_p99_ms=None, schedule_lag_p99_ms=None, generator_cpu_util=None,
                effective_window_min=eff_w_min, effective_window_max=eff_w_max,
                scheduled=0, submitted=0, submitted_late=0, dropped_by_window=0,
                expected_deliveries=0, delivered=0, window_deliveries=0, delivered_mps=0.0,
                valid=False, invalid_flags={"missing_schema_version": True},
                invalid_reasons=["missing_schema_version"],
            )
        fmt = "pairs_v2" if is_v2 else "pairs_v1"
        lat = row["deliv_ms"]
        sub_lat = row.get("deliv_submit_ms")
        lag = row.get("schedule_lag_ms")
        scheduled = int(row.get("scheduled", 0))
        submitted = int(row.get("submitted", 0))
        submitted_late = int(row.get("submitted_late", 0))
        dropped_win = int(row.get("dropped_by_window", 0))
        expected = scheduled
        delivered = int(row.get("delivered_after_drain", row.get("received", 0)))
        win_deliv = int(row.get("window_deliveries", 0))
        delivered_mps = float(row.get("delivered_mps", 0.0))
        gen_util = float(row["generator_cpu_util"]) if "generator_cpu_util" in row else None

        win_cpu = row.get("broker_cpu_window_s", row.get("broker_cpu_s"))
        if is_v2 and row.get("broker_cpu_synced") and win_deliv > 0 and win_cpu is not None:
            cpu_us = 1e6 * float(win_cpu) / win_deliv
        elif win_cpu is not None and delivered > 0:
            cpu_us = 1e6 * float(win_cpu) / delivered
        else:
            cpu_us = None

        if not is_v2:
            qos = int(row.get("qos", 1))
            if scheduled > 0 and submitted < th["min_submit_ratio"] * scheduled:
                flags["under_submitted"] = True
            if int(row.get("acked_refused", 0)) > 0:
                flags["refusals"] = True
            if int(row.get("disconnects", 0)) > 0:
                flags["disconnects"] = True
            if int(row.get("invalid", 0)) > 0:
                flags["invalid_packets"] = True
            if qos == 1 and (
                delivered < submitted
                or int(row.get("ack_missing", 0)) > 0
                or int(row.get("ack_no_deliv", 0)) > 0
            ):
                flags["delivery_incomplete"] = True

    elif "pubcomp_since_burst_ms" in row:
        fmt = "qos2_waiting"
        dist = row["pubcomp_since_burst_ms"]
        p50_v = float(dist.get("p50", 0.0))
        p99_v = float(dist.get("p99", 0.0))
        p999_v = float(dist.get("max", p99_v))
        lat = [p50_v, p99_v, p99_v, p999_v]
        sub_lat = None
        lag = None
        wt = row.get("wire_totals", {})
        scheduled = int(wt.get("submitted_publish", row.get("ordered_unique", 0)))
        submitted = scheduled
        submitted_late = 0
        dropped_win = 0
        expected = scheduled
        delivered = int(row.get("ordered_unique", wt.get("ordered_subscriber_copies", 0)))
        win_deliv = delivered
        delivered_mps = float(row.get("completed_per_second", 0.0))
        gen_util = None
        proc_cpu = row.get("process", {}).get("cpu_seconds")
        cpu_us = (1e6 * float(proc_cpu) / delivered) if (proc_cpu is not None and delivered > 0) else None
        if delivered < expected or int(wt.get("observed_pubcomp", delivered)) < expected:
            flags["delivery_incomplete"] = True

    elif "broker_cpu_us_per_delivery" in row:
        fmt = "tool_direct"
        lat = row.get("deliv_ms") or [0.0, 0.0, float(row.get("p99_ms", 0.0)), float(row.get("p999_ms", row.get("p99_ms", 0.0)))]
        sub_lat = None
        lag = None
        scheduled = int(row.get("messages", row.get("expected_deliveries", 0)))
        submitted = scheduled
        submitted_late = 0
        dropped_win = 0
        expected = int(row.get("expected_deliveries", scheduled))
        delivered = int(row.get("received", row.get("delivered", expected)))
        win_deliv = delivered
        delivered_mps = float(row.get("delivered_mps", row.get("rate", 0.0)))
        gen_util = None
        cpu_us = float(row["broker_cpu_us_per_delivery"]) if row["broker_cpu_us_per_delivery"] is not None else None
        if int(row.get("missing", 0)) > 0:
            flags["delivery_incomplete"] = True
    else:
        return ParsedRun(
            driver_format="unknown", schema_version=ver,
            broker_cpu_us_per_delivery=None, p50_ms=None, p95_ms=None, p99_ms=None, p999_ms=None,
            p99_is_inf=False, submit_p99_ms=None, schedule_lag_p99_ms=None, generator_cpu_util=None,
            effective_window_min=None, effective_window_max=None,
            scheduled=0, submitted=0, submitted_late=0, dropped_by_window=0,
            expected_deliveries=0, delivered=0, window_deliveries=0, delivered_mps=0.0,
            valid=False, invalid_flags={"unrecognized_row": True},
            invalid_reasons=["unrecognized_row"],
        )

    def _opt_float(arr: list | None, idx: int) -> float | None:
        if not arr or len(arr) <= idx or arr[idx] is None:
            return None
        return float(arr[idx])

    p50 = _opt_float(lat, 0)
    p95 = _opt_float(lat, 1)
    p99 = _opt_float(lat, 2)
    p999 = _opt_float(lat, 3)
    p99_is_inf = bool(lat and len(lat) >= 3 and lat[2] is None)
    submit_p99 = _opt_float(sub_lat, 2)
    lag_p99 = _opt_float(lag, 2)

    if gen_util is not None and gen_util > th["max_gen_util"]:
        flags["generator_saturated"] = True
    if lag_p99 is not None and lag_p99 > th["max_lag_p99_ms"]:
        flags["schedule_lag_exceeded"] = True
    if scheduled > 0 and submitted < th["min_submit_ratio"] * scheduled:
        flags["under_submitted"] = True
    if dropped_win > 0:
        flags["dropped_by_window"] = True
    if row.get("load_average") is not None and float(row["load_average"]) > th["max_pre_run_load"]:
        flags["pre_run_load_exceeded"] = True
    if p99_is_inf:
        flags["delivery_incomplete"] = True

    for name, active in flags.items():
        if active:
            reasons.add(name)
    if fmt.endswith("_v2"):
        if row.get("valid") is not True and not reasons:
            reasons.add("driver_marked_invalid" if "valid" in row else "missing_valid_field")
        valid = (len(reasons) == 0) and (row.get("valid") is True)
    else:
        valid = (len(reasons) == 0) and (row.get("valid", True) is not False)

    return ParsedRun(
        driver_format=fmt,
        schema_version=ver,
        broker_cpu_us_per_delivery=cpu_us,
        p50_ms=p50,
        p95_ms=p95,
        p99_ms=p99,
        p999_ms=p999,
        p99_is_inf=p99_is_inf,
        submit_p99_ms=submit_p99,
        schedule_lag_p99_ms=lag_p99,
        generator_cpu_util=gen_util,
        effective_window_min=eff_w_min,
        effective_window_max=eff_w_max,
        scheduled=scheduled,
        submitted=submitted,
        submitted_late=submitted_late,
        dropped_by_window=dropped_win,
        expected_deliveries=expected,
        delivered=delivered,
        window_deliveries=win_deliv,
        delivered_mps=delivered_mps,
        valid=valid,
        invalid_flags=flags,
        invalid_reasons=sorted(reasons),
    )


def _median_opt(vals: list[float | None]) -> float | None:
    present = [v for v in vals if v is not None]
    return statistics.median(present) if present else None


def _p99_ok(base_p99: float | None, cand_p99: float | None, max_ratio: float, floor_ms: float) -> bool:
    if base_p99 is None or cand_p99 is None:
        return True
    allowed = max(base_p99 * max_ratio, base_p99 + floor_ms)
    return cand_p99 <= allowed


def _effective_window_mismatch(a_runs: list[ParsedRun], b_runs: list[ParsedRun]) -> str | None:
    a_wins = {(r.effective_window_min, r.effective_window_max) for r in a_runs if r.effective_window_min is not None}
    b_wins = {(r.effective_window_min, r.effective_window_max) for r in b_runs if r.effective_window_min is not None}
    if a_wins and b_wins and a_wins != b_wins:
        return f"effective_window_mismatch:a={sorted(a_wins)}_vs_b={sorted(b_wins)}"
    return None


def evaluate_matched_cell(
    point_id: str,
    shape_id: str,
    family: str,
    host_class: str,
    offered_rate: int,
    base_runs: list[ParsedRun],
    cand_runs: list[ParsedRun],
    rules: dict[str, Any],
    aa_eps: float | None = None,
    confirmed: bool = False,
) -> CellVerdict:
    """Compute a standalone per-shape/rate/host verdict for base vs candidate."""
    base_cpu = [r.broker_cpu_us_per_delivery for r in base_runs]
    cand_cpu = [r.broker_cpu_us_per_delivery for r in cand_runs]
    cpu_ratio = median_of_ratios(base_cpu, cand_cpu)
    med_base_cpu = _median_opt(base_cpu)
    med_cand_cpu = _median_opt(cand_cpu)
    p99_base = _median_opt([r.p99_ms for r in base_runs])
    p99_cand = _median_opt([r.p99_ms for r in cand_runs])
    p999_cand = _median_opt([r.p999_ms for r in cand_runs])
    sub_p99_cand = _median_opt([r.submit_p99_ms for r in cand_runs])
    lag_p99_cand = _median_opt([r.schedule_lag_p99_ms for r in cand_runs])
    gen_util_cand = _median_opt([r.generator_cpu_util for r in cand_runs])

    def _make(status: str, reasons: list[str]) -> CellVerdict:
        return CellVerdict(
            cell_id=point_id,
            tier="tier1",
            shape_id=shape_id,
            family=family,
            host_class=host_class,
            offered_rate=offered_rate,
            status=status,
            cpu_ratio=cpu_ratio,
            base_cpu_us=med_base_cpu,
            cand_cpu_us=med_cand_cpu,
            p99_base_ms=p99_base,
            p99_cand_ms=p99_cand,
            p999_cand_ms=p999_cand,
            submit_p99_cand_ms=sub_p99_cand,
            lag_p99_cand_ms=lag_p99_cand,
            gen_util_cand=gen_util_cand,
            aa_eps=aa_eps,
            reasons=reasons,
            confirmed=confirmed,
        )

    inv_reasons: set[str] = set()
    for tag, runs in (("base", base_runs), ("cand", cand_runs)):
        for r in runs:
            if not r.valid:
                for reason in r.invalid_reasons or ["invalid"]:
                    inv_reasons.add(f"{tag}:{reason}")
    if inv_reasons:
        return _make("INVALID", sorted(inv_reasons))
    if not base_runs or not cand_runs or cpu_ratio is None:
        return _make("INVALID", ["missing_samples"])
    win_mm = _effective_window_mismatch(base_runs, cand_runs)
    if win_mm is not None:
        return _make("INVALID", [win_mm])

    max_aa_eps = float(rules.get("max_aa_eps", 0.03))
    if aa_eps is not None and aa_eps > max_aa_eps:
        return _make("INCONCLUSIVE", [f"aa_noise_exceeded:{aa_eps:.4f}>{max_aa_eps:.4f}"])

    max_cpu = float(rules.get("max_cpu_ratio", 1.03))
    confirm_cpu = float(rules.get("confirm_cpu_ratio", 1.05))
    max_p99 = float(rules.get("max_p99_ratio", 1.10))
    p99_floor = float(rules.get("p99_floor_ms", 0.20))

    fail_reasons: list[str] = []
    if not _p99_ok(p99_base, p99_cand, max_p99, p99_floor):
        fail_reasons.append(f"p99_regressed:{p99_cand:.3f}ms_vs_{p99_base:.3f}ms")

    if cpu_ratio > confirm_cpu:
        fail_reasons.append(f"cpu_regressed:{cpu_ratio:.4f}>{confirm_cpu:.2f}")
    elif cpu_ratio > max_cpu:
        if confirmed or confirm_cpu <= max_cpu:
            fail_reasons.append(f"cpu_regressed:{cpu_ratio:.4f}>{max_cpu:.2f}")
        elif not fail_reasons:
            return _make("CONFIRM", [f"cpu_borderline:{cpu_ratio:.4f}>{max_cpu:.2f}"])

    if fail_reasons:
        return _make("FAIL", fail_reasons)
    return _make("PASS", [])


def evaluate_stop_rule_cell(
    point_id: str,
    shape_id: str,
    family: str,
    host_class: str,
    offered_rate: int,
    mosq_runs: list[ParsedRun],
    cand_runs: list[ParsedRun],
    rules: dict[str, Any],
    aa_eps: float | None = None,
    baseline_runs: list[ParsedRun] | None = None,
) -> CellVerdict:
    """Enforce <= 1.50x Mosquitto CPU/delivery on one (shape, rate, host) cell."""
    mosq_cpu = [r.broker_cpu_us_per_delivery for r in mosq_runs]
    cand_cpu = [r.broker_cpu_us_per_delivery for r in cand_runs]
    cpu_ratio = median_of_ratios(mosq_cpu, cand_cpu)
    med_mosq_cpu = _median_opt(mosq_cpu)
    med_cand_cpu = _median_opt(cand_cpu)
    p99_mosq = _median_opt([r.p99_ms for r in mosq_runs])
    p99_cand = _median_opt([r.p99_ms for r in cand_runs])
    p99_base = _median_opt([r.p99_ms for r in baseline_runs]) if baseline_runs else p99_mosq
    p999_cand = _median_opt([r.p999_ms for r in cand_runs])
    sub_p99_cand = _median_opt([r.submit_p99_ms for r in cand_runs])
    lag_p99_cand = _median_opt([r.schedule_lag_p99_ms for r in cand_runs])
    gen_util_cand = _median_opt([r.generator_cpu_util for r in cand_runs])

    def _make(status: str, reasons: list[str]) -> CellVerdict:
        return CellVerdict(
            cell_id=point_id,
            tier="tier1_stop_rule",
            shape_id=shape_id,
            family=family,
            host_class=host_class,
            offered_rate=offered_rate,
            status=status,
            cpu_ratio=cpu_ratio,
            base_cpu_us=med_mosq_cpu,
            cand_cpu_us=med_cand_cpu,
            p99_base_ms=p99_base,
            p99_cand_ms=p99_cand,
            p999_cand_ms=p999_cand,
            submit_p99_cand_ms=sub_p99_cand,
            lag_p99_cand_ms=lag_p99_cand,
            gen_util_cand=gen_util_cand,
            aa_eps=aa_eps,
            reasons=reasons,
        )

    inv_reasons: set[str] = set()
    for tag, runs in (("mosquitto", mosq_runs), ("cand", cand_runs), ("baseline", baseline_runs or [])):
        for r in runs:
            if not r.valid:
                for reason in r.invalid_reasons or ["invalid"]:
                    inv_reasons.add(f"{tag}:{reason}")
    if inv_reasons:
        return _make("INVALID", sorted(inv_reasons))
    if not mosq_runs or not cand_runs or cpu_ratio is None:
        return _make("INVALID", ["missing_samples"])
    win_mm = _effective_window_mismatch(mosq_runs, cand_runs)
    if win_mm is not None:
        return _make("INVALID", [win_mm])

    max_aa_eps = float(rules.get("max_aa_eps", 0.03))
    if aa_eps is not None and aa_eps > max_aa_eps:
        return _make("INCONCLUSIVE", [f"aa_noise_exceeded:{aa_eps:.4f}>{max_aa_eps:.4f}"])

    max_ratio = float(rules.get("max_mosquitto_ratio", 1.50))
    max_p99 = float(rules.get("max_p99_ratio", 1.10))
    p99_floor = float(rules.get("p99_floor_ms", 0.20))

    fail_reasons: list[str] = []
    if cpu_ratio > max_ratio:
        fail_reasons.append(f"above_mosquitto_stop_rule:{cpu_ratio:.4f}>{max_ratio:.2f}")
    if baseline_runs and not _p99_ok(p99_base, p99_cand, max_p99, p99_floor):
        fail_reasons.append(f"p99_above_baseline:{p99_cand:.3f}ms_vs_{p99_base:.3f}ms")

    if fail_reasons:
        return _make("FAIL", fail_reasons)
    return _make("PASS", [])


def is_capacity_step_sustainable(
    run: ParsedRun,
    min_delivered_ratio: float = 0.99,
    max_e2e_p99_ms: float = 50.0,
) -> bool:
    """Check whether one step of a Tier-2 capacity ramp was cleanly sustained."""
    if run.invalid_flags.get("generator_saturated"):
        return False
    if run.invalid_flags.get("refusals") or run.invalid_flags.get("disconnects") or run.invalid_flags.get("invalid_packets"):
        return False
    denom = run.expected_deliveries if run.expected_deliveries > 0 else run.scheduled
    if denom <= 0:
        return False
    if (run.delivered / denom) < min_delivered_ratio:
        return False
    if run.p99_is_inf or (run.p99_ms is not None and run.p99_ms >= max_e2e_p99_ms):
        return False
    return True


def evaluate_capacity_cell(
    ramp_id: str,
    family: str,
    host_class: str,
    base_peaks: list[float],
    cand_peaks: list[float],
    rules: dict[str, Any],
) -> CellVerdict:
    """Evaluate a separate one-sided Tier-2 capacity gate (cand peak >= min_ratio * base peak)."""
    base_med = statistics.median(base_peaks) if base_peaks else None
    cand_med = statistics.median(cand_peaks) if cand_peaks else None
    ratio = (cand_med / base_med) if (base_med and cand_med and base_med > 0) else None
    min_cap = float(rules.get("min_capacity_ratio", 0.95))

    if ratio is None:
        status, reasons = "INVALID", ["missing_capacity_peak"]
    elif ratio < min_cap:
        status, reasons = "FAIL", [f"capacity_regressed:{ratio:.4f}<{min_cap:.2f}"]
    else:
        status, reasons = "PASS", []

    return CellVerdict(
        cell_id=ramp_id,
        tier="tier2_capacity",
        shape_id=ramp_id,
        family=family,
        host_class=host_class,
        offered_rate=0,
        status=status,
        cpu_ratio=None,
        base_cpu_us=None,
        cand_cpu_us=None,
        p99_base_ms=None,
        p99_cand_ms=None,
        p999_cand_ms=None,
        submit_p99_cand_ms=None,
        lag_p99_cand_ms=None,
        gen_util_cand=None,
        aa_eps=None,
        capacity_base_mps=base_med,
        capacity_cand_mps=cand_med,
        capacity_ratio=ratio,
        reasons=reasons,
    )


def overall_verdict(
    verdicts: list[CellVerdict],
    inconclusive_fails_closed: bool,
) -> tuple[str, int]:
    """Compute overall status & exit code from per-cell verdicts without aggregating metrics."""
    if not verdicts:
        return ("INVALID", 1)
    statuses = [v.status for v in verdicts]
    if any(s in ("FAIL", "INVALID", "CONFIRM") for s in statuses):
        return ("FAIL", 1)
    if any(s == "INCONCLUSIVE" for s in statuses):
        return ("INCONCLUSIVE", 1 if inconclusive_fails_closed else 2)
    return ("PASS", 0)


def render_markdown_report(report: dict[str, Any]) -> str:
    """Render a concise GitHub-flavored Markdown summary table of per-cell verdicts."""
    lines = [
        f"# Performance Gate v2 — `{report['profile']}` (`{report['host_class']}`)",
        "",
        f"- **Overall:** **{report['overall_status']}** (exit `{report['exit_code']}`)",
        f"- **Base:** `{report.get('base', '')}`",
        f"- **Candidate:** `{report.get('cand', '')}`",
    ]
    if report.get("mosquitto"):
        lines.append(f"- **Mosquitto:** `{report['mosquitto']}`")
    lines.append("")

    t1 = [v for v in report["verdicts"] if v["tier"].startswith("tier1")]
    if t1:
        lines.extend(
            [
                "## Tier 1 — Matched-Rate Verdicts (per shape / rate / host)",
                "",
                "| Cell | Family | Rate | Base µs/del | Cand µs/del | CPU B/A | CO p99 (B→C ms) | CO p99.9 | Sub p99 | Lag p99 | Gen U | ε_AA | Verdict | Reasons |",
                "| - | - | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | - | - |",
            ]
        )
        for v in t1:
            def _f(x: float | None, fmt: str = ".2f") -> str:
                return "-" if x is None else format(x, fmt)

            p99_pair = f"{_f(v['p99_base_ms'])}→{_f(v['p99_cand_ms'])}"
            reasons = ", ".join(v["reasons"]) if v["reasons"] else "-"
            lines.append(
                f"| `{v['cell_id']}` | {v['family']} | {v['offered_rate']} | "
                f"{_f(v['base_cpu_us'])} | {_f(v['cand_cpu_us'])} | {_f(v['cpu_ratio'], '.3f')} | "
                f"{p99_pair} | {_f(v['p999_cand_ms'])} | {_f(v['submit_p99_cand_ms'])} | "
                f"{_f(v['lag_p99_cand_ms'])} | {_f(v['gen_util_cand'], '.3f')} | "
                f"{_f(v['aa_eps'], '.3f')} | **{v['status']}** | {reasons} |"
            )
        lines.append("")

    t2 = [v for v in report["verdicts"] if v["tier"] == "tier2_capacity"]
    if t2:
        lines.extend(
            [
                "## Tier 2 — Capacity Gate (one-sided peak sustainable throughput)",
                "",
                "| Ramp | Family | Base Peak (deliv/s) | Cand Peak (deliv/s) | Ratio | Verdict | Reasons |",
                "| - | - | -: | -: | -: | - | - |",
            ]
        )
        for v in t2:
            def _f(x: float | None, fmt: str = ".0f") -> str:
                return "-" if x is None else format(x, fmt)

            reasons = ", ".join(v["reasons"]) if v["reasons"] else "-"
            lines.append(
                f"| `{v['cell_id']}` | {v['family']} | {_f(v['capacity_base_mps'])} | "
                f"{_f(v['capacity_cand_mps'])} | {_f(v['capacity_ratio'], '.3f')} | "
                f"**{v['status']}** | {reasons} |"
            )
        lines.append("")

    return "\n".join(lines)


def build_report_dict(
    *,
    profile: str,
    host_class: str,
    base: str,
    cand: str,
    mosquitto: str,
    rules: dict[str, Any],
    verdicts: list[CellVerdict],
    raw_runs: list[dict[str, Any]],
    aa_map: dict[str, Any] | None = None,
    inconclusive_fails_closed: bool = True,
) -> dict[str, Any]:
    status, code = overall_verdict(verdicts, inconclusive_fails_closed)
    return {
        "schema_version": 2,
        "profile": profile,
        "host_class": host_class,
        "base": base,
        "cand": cand,
        "mosquitto": mosquitto,
        "rules": rules,
        "inconclusive_fails_closed": inconclusive_fails_closed,
        "overall_status": status,
        "exit_code": code,
        "verdicts": [asdict(v) for v in verdicts],
        "aa_noise": aa_map or {},
        "raw_runs": raw_runs,
    }


# ---------------- Live Execution Helpers (require real brokers) ----------------


def _load_average() -> float:
    return float(Path("/proc/loadavg").read_text().split()[0])


def _run_pairs_log_restart(
    driver: Path,
    binary: str,
    broker_extra: list[str],
    point: ShapePoint,
    broker_cpus: str,
    gen_cpus: str,
    work_dir: str,
) -> dict[str, Any]:
    """Seed log mode, stop cleanly with SIGTERM, reopen same .mlog, then measure."""
    sys.path.insert(0, str(BENCH_DIR))
    import run_arm64_bench as rb

    port1 = rb.free_port()
    port2 = rb.free_port()
    pairs = int(point.params["pairs"])
    qos = int(point.params["qos"])
    payload = int(point.params["payload_bytes"])
    seed_msgs = int(point.params.get("seed_messages", 50000))
    seed_rate = int(point.params.get("seed_rate", 25000))
    seed_dur_ms = max(500, int(round(1000.0 * seed_msgs / max(1, seed_rate))))

    def _start_broker(td: Path, port: int, log_name: str, ev_name: str) -> tuple[subprocess.Popen, Path]:
        ev = td / ev_name
        log = td / log_name
        cmd = [
            str(binary),
            "--listen", f"127.0.0.1:{port}",
            "--events", str(ev),
            "--event-level", "ops",
            "--db", str(td / "broker.sqlite"),
            *[a for a in broker_extra if a != "--no-db"],
        ]
        if broker_cpus:
            cmd = ["taskset", "-c", broker_cpus, *cmd]
        out = log.open("wb")
        proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT)
        out.close()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"mqttiumd exited {proc.returncode}:\n{log.read_text()}")
            if ev.exists() and b'"ready"' in ev.read_bytes():
                return proc, log
            time.sleep(0.01)
        proc.kill()
        proc.wait()
        raise RuntimeError(f"mqttiumd ready timeout:\n{log.read_text()}")

    with tempfile.TemporaryDirectory(dir=work_dir, prefix="gate-log-restart-") as td_str:
        td = Path(td_str)
        # Phase 1: seed .mlog and stop cleanly
        p1, log1 = _start_broker(td, port1, "seed.log", "seed-events.jsonl")
        try:
            seed_cmd = [
                str(driver), str(port1), "none", str(pairs), str(qos),
                str(seed_rate), str(seed_dur_ms), str(payload),
                "--window", str(point.send_window), "--warmup-ms", "0",
            ]
            if gen_cpus:
                seed_cmd = ["taskset", "-c", gen_cpus, *seed_cmd]
            res = subprocess.run(seed_cmd, capture_output=True, text=True, timeout=60)
            if res.returncode != 0:
                raise RuntimeError(f"log-restart seed failed ({res.returncode}): {res.stderr}\n{log1.read_text()}")
        finally:
            if p1.poll() is None:
                p1.send_signal(signal.SIGTERM)
                p1.wait(timeout=10)

        # Phase 2: reopen same .mlog (hot_scope_clean=false) and measure with 3-marker sync
        p2, log2 = _start_broker(td, port2, "meas.log", "meas-events.jsonl")
        try:
            dcmd = [
                str(driver), str(port2), "none", str(pairs), str(qos),
                str(point.offered_rate), str(point.window_ms), str(payload),
                "--window", str(point.send_window), "--warmup-ms", str(point.warmup_ms),
            ]
            if gen_cpus:
                dcmd = ["taskset", "-c", gen_cpus, *dcmd]
            timeout_s = max(45.0, (point.warmup_ms + point.window_ms) / 1000.0 + 35.0)
            rc, stdout, stderr, b_win, b_drain, g_cpu, synced, clk_src = rb.run_driver_with_sync(
                dcmd, p2.pid, timeout_s=timeout_s
            )
            if rc != 0:
                raise RuntimeError(f"log-restart measure failed ({rc}): {stderr}\n{log2.read_text()}")
            row = json.loads(stdout.strip())
            row["broker"] = "mqttiumd"
            row["broker_cpu_window_s"] = b_win
            row["broker_cpu_with_drain_s"] = b_drain
            row["broker_cpu_synced"] = synced
            row["broker_cpu_clock_source"] = clk_src
            row["generator_cpu_process_s"] = g_cpu
            row["restarted_from_mlog"] = (td / "broker.sqlite.mlog").exists()
            return row
        finally:
            if p2.poll() is None:
                p2.send_signal(signal.SIGTERM)
                try:
                    p2.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p2.kill()
                    p2.wait()


def _pinned_wrapper(binary: str, broker_cpus: str, td: Path) -> str:
    """Wrapper exec'ing a broker pinned to broker_cpus for standalone Python tools."""
    if not broker_cpus:
        return os.path.abspath(binary)
    wrapper = td / "pinned-broker.sh"
    wrapper.write_text(f'#!/usr/bin/env bash\nexec taskset -c {broker_cpus} {os.path.abspath(binary)} "$@"\n')
    wrapper.chmod(0o755)
    return str(wrapper)


def _execute_point(
    point: ShapePoint,
    kind: str,
    binary: str,
    broker_extra: list[str],
    pairs_driver: Path | None,
    matrix_driver: Path | None,
    pki: Path | None,
    broker_cpus: str,
    gen_cpus: str,
    work_dir: str,
) -> dict[str, Any]:
    sys.path.insert(0, str(BENCH_DIR))
    import run_arm64_bench as rb
    import run_matrix_bench as rm

    load = _load_average()
    mode_args = [] if kind == "mosquitto" else [*STORAGE_ARGS[point.storage_mode], *broker_extra]

    if point.driver == "pairs":
        assert pairs_driver is not None
        row = rb.run_one(
            pairs_driver,
            kind,
            binary,
            mode_args,
            pki if point.params.get("tls") else None,
            bool(point.params.get("tls", False)),
            int(point.params["pairs"]),
            int(point.params["qos"]),
            point.offered_rate,
            point.window_ms,
            int(point.params["payload_bytes"]),
            broker_cpus,
            gen_cpus,
            work_dir=work_dir,
            send_window=point.send_window,
            warmup_ms=point.warmup_ms,
            idle_conns=int(point.params.get("idle_conns", 0)),
            keepalive_s=int(point.params.get("keepalive_s", 30)),
        )
    elif point.driver == "pairs_log_restart":
        assert pairs_driver is not None
        row = _run_pairs_log_restart(
            pairs_driver, binary, mode_args, point, broker_cpus, gen_cpus, work_dir
        )
    elif point.driver == "matrix":
        assert matrix_driver is not None
        case_args = [
            *point.params["matrix_args"],
            "--rate", str(point.offered_rate),
            "--duration-ms", str(point.window_ms),
        ]
        row = rm.run_case(
            matrix_driver,
            kind,
            kind,
            Path(binary),
            mode_args,
            point.point_id,
            case_args,
            work_dir,
            broker_cpus,
            gen_cpus,
            send_window=point.send_window,
            warmup_ms=point.warmup_ms,
            idle_conns=int(point.params.get("idle_conns", 0)),
            keepalive_s=int(point.params.get("keepalive_s", 30)),
        )
    elif point.driver == "qos0_bursts":
        tool = HERE / "measure_qos0_delivery.py"
        with tempfile.TemporaryDirectory(dir=work_dir, prefix="gate-qos0-") as td:
            wrapped = _pinned_wrapper(binary, broker_cpus, Path(td))
            cmd = [sys.executable, "-I", str(tool), "--binary", wrapped, *point.params["tool_args"]]
            if gen_cpus:
                cmd = ["taskset", "-c", gen_cpus, *cmd]
            out = subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=True)
            lines = [ln for ln in out.stdout.splitlines() if ln.startswith("{")]
            row = json.loads(lines[-1])
    elif point.driver == "qos2_waiting":
        tool = HERE / "runtime_load/profiles.py"
        with tempfile.TemporaryDirectory(dir=work_dir, prefix="gate-qos2-") as td:
            cmd = [
                sys.executable, str(tool),
                *point.params["tool_args"],
                "--binary", os.path.abspath(binary),
                "--out", td,
            ]
            if broker_cpus:
                cmd += ["--broker-cpus", broker_cpus]
            if gen_cpus:
                cmd = ["taskset", "-c", gen_cpus, *cmd]
            subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=True)
            row = json.loads((Path(td) / "result.json").read_text())
    else:
        raise ValueError(f"unsupported driver: {point.driver!r}")

    row["load_average"] = load
    return row


def _run_capacity_ramp(
    ramp: CapacityRamp,
    kind: str,
    binary: str,
    broker_extra: list[str],
    pairs_driver: Path | None,
    matrix_driver: Path | None,
    broker_cpus: str,
    gen_cpus: str,
    work_dir: str,
    thresholds: dict[str, float],
) -> tuple[float, list[dict[str, Any]]]:
    """Walk ascending ramp_rates and return highest sustainable delivered/s."""
    peak = 0.0
    step_logs: list[dict[str, Any]] = []
    consec_unsustained = 0
    for rate in ramp.ramp_rates:
        pt = ShapePoint(
            point_id=f"{ramp.ramp_id}@{rate}",
            shape_id=ramp.ramp_id,
            family=ramp.family,
            pgo_role="training",
            driver=ramp.driver,
            storage_mode=ramp.storage_mode,
            mosquitto_comparable=False,
            host_class=ramp.host_class,
            offered_rate=rate,
            rate_origin="ramp",
            window_ms=ramp.step_duration_ms,
            warmup_ms=ramp.warmup_ms,
            send_window=ramp.send_window,
            params=ramp.params,
        )
        raw = _execute_point(
            pt, kind, binary, broker_extra, pairs_driver, matrix_driver,
            None, broker_cpus, gen_cpus, work_dir,
        )
        parsed = parse_driver_row(raw, thresholds)
        ok = is_capacity_step_sustainable(parsed, ramp.min_delivered_ratio, ramp.max_e2e_p99_ms)
        step_logs.append({"ramp_id": ramp.ramp_id, "rate": rate, "sustainable": ok, "raw": raw})
        if ok:
            peak = max(peak, parsed.delivered_mps)
            consec_unsustained = 0
        else:
            consec_unsustained += 1
            if consec_unsustained >= 2:
                break
    return peak, step_logs


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--config", default=str(DEFAULT_CONFIG))
    ap.add_argument("--host-class", required=True, choices=("x86-atom", "x86-xeon", "arm64-pi"))
    ap.add_argument("--profile", default="fast", choices=("fast", "full", "release", "pgo-release", "stop-rule"))
    ap.add_argument("--base", default="", help="Reference mqttiumd binary (or baseline for stop-rule p99)")
    ap.add_argument("--cand", default="", help="Candidate mqttiumd binary")
    ap.add_argument("--mosquitto", default="", help="Mosquitto binary (required for --profile stop-rule)")
    ap.add_argument("--aa", action="store_true", help="Run A/A noise calibration of --base against itself")
    ap.add_argument("--aa-file", default="", help="Load per-point A/A noise JSON (or write if --aa)")
    ap.add_argument("--aa-out", default="", help="Write A/A noise JSON when running --aa")
    ap.add_argument("--passes", type=int, default=0, help="Override pass count from profile")
    ap.add_argument("--confirm-passes", type=int, default=0, help="Override confirm pass count")
    ap.add_argument("--io-threads", type=int, default=2)
    ap.add_argument("--base-extra", action="append", default=[])
    ap.add_argument("--cand-extra", action="append", default=[])
    ap.add_argument("--broker-cpus", default="0,1,2")
    ap.add_argument("--gen-cpus", default="4,5")
    ap.add_argument("--work-dir", default="/var/tmp")
    ap.add_argument("--build-dir", default=os.path.join(tempfile.gettempdir(), "mqttiumd-arm64-bench"))
    ap.add_argument("--only", action="append", default=[], help="Filter by point_id, shape_id, or family")
    ap.add_argument("--out-json", default="", help="Write machine-readable JSON verdict file")
    ap.add_argument("--out-md", default="", help="Write Markdown table report")
    ap.add_argument("--fail-on-inconclusive", action="store_true")
    args = ap.parse_args(argv)

    cfg = load_config(args.config)
    points, ramps, prof = expand_profile_points(cfg, args.profile, args.host_class, only=args.only or None)
    thresholds = dict(cfg["validity_thresholds"])
    rules = dict(prof["rules"])
    passes = args.passes or int(prof["passes"])
    confirm_passes = args.confirm_passes or int(prof.get("confirm_passes", passes * 2))
    fail_closed = bool(rules.get("inconclusive_fails_closed", True) or args.fail_on_inconclusive)

    if args.aa:
        if not args.base:
            ap.error("--aa requires --base")
    elif args.profile == "stop-rule":
        if not args.mosquitto or not args.cand:
            ap.error("--profile stop-rule requires --mosquitto and --cand")
    else:
        if not args.base or not args.cand:
            ap.error(f"--profile {args.profile} requires --base and --cand")

    aa_map: dict[str, Any] = {}
    if not args.aa and args.aa_file:
        aa_map = json.loads(Path(args.aa_file).read_text())

    sys.path.insert(0, str(BENCH_DIR))
    import run_arm64_bench as rb
    import run_matrix_bench as rm

    need_pairs = any(p.driver in ("pairs", "pairs_log_restart") for p in points) or any(
        r.driver == "pairs" for r in ramps
    )
    need_matrix = any(p.driver == "matrix" for p in points) or any(r.driver == "matrix" for r in ramps)
    pairs_driver = rb.ensure_driver(Path(args.build_dir)) if need_pairs else None
    matrix_driver = rm.ensure_driver() if need_matrix else None

    base_extra = ["--io-threads", str(args.io_threads), *args.base_extra]
    cand_extra = ["--io-threads", str(args.io_threads), *args.cand_extra]

    need_tls = any(p.params.get("tls") for p in points)
    max_pairs = max((int(p.params.get("pairs", 0)) for p in points), default=64)
    max_idle = max((int(p.params.get("idle_conns", 0)) for p in points), default=0)

    raw_runs: list[dict[str, Any]] = []
    verdicts: list[CellVerdict] = []

    with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="gate-v2-pki-") as pki_td:
        pki = rb.make_pki(Path(pki_td), max(max_pairs, 64), idle_conns=max_idle) if need_tls else None

        if args.aa:
            aa_out_data: dict[str, Any] = {}
            any_unacceptable = False
            for pt in points:
                a_cpu: list[float | None] = []
                b_cpu: list[float | None] = []
                for p_idx in range(passes):
                    for side in pass_order(["A", "B"], p_idx):
                        row = _execute_point(
                            pt, "mqttiumd", args.base, base_extra, pairs_driver, matrix_driver,
                            pki, args.broker_cpus, args.gen_cpus, args.work_dir,
                        )
                        parsed = parse_driver_row(row, thresholds)
                        raw_runs.append({"pass": p_idx, "point_id": pt.point_id, "side": side, "raw": row})
                        (a_cpu if side == "A" else b_cpu).append(parsed.broker_cpu_us_per_delivery if parsed.valid else None)
                res = compute_aa_epsilon(a_cpu, b_cpu, pt.point_id, float(thresholds["max_aa_eps"]))
                aa_out_data[pt.point_id] = asdict(res)
                if not res.acceptable:
                    any_unacceptable = True
                print(
                    f"AA {pt.point_id:28s} n={res.n_pairs} med={res.median_ratio} iqr={res.iqr} "
                    f"eps_AA={res.eps_aa} {'OK' if res.acceptable else 'INCONCLUSIVE'}",
                    flush=True,
                )
            out_path = args.aa_out or args.aa_file
            if out_path:
                Path(out_path).write_text(json.dumps(aa_out_data, indent=2) + "\n")
            return (1 if fail_closed else 2) if any_unacceptable else 0

        # Tier-1 matched-rate campaign
        for pt in points:
            aa_entry = aa_map.get(pt.point_id)
            aa_eps = float(aa_entry["eps_aa"]) if (isinstance(aa_entry, dict) and aa_entry.get("eps_aa") is not None) else None

            if rules["mode"] == "stop_rule":
                targets = [("mosquitto", "mosquitto", args.mosquitto, []), ("cand", "mqttiumd", args.cand, cand_extra)]
                if args.base:
                    targets.append(("baseline", "mqttiumd", args.base, base_extra))
                by_side: dict[str, list[ParsedRun]] = {t[0]: [] for t in targets}
                for p_idx in range(passes):
                    for side, kind, binary, extra in pass_order(targets, p_idx):
                        row = _execute_point(
                            pt, kind, binary, extra, pairs_driver, matrix_driver,
                            pki, args.broker_cpus, args.gen_cpus, args.work_dir,
                        )
                        parsed = parse_driver_row(row, thresholds)
                        by_side[side].append(parsed)
                        raw_runs.append({"pass": p_idx, "point_id": pt.point_id, "side": side, "raw": row})
                v = evaluate_stop_rule_cell(
                    pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
                    by_side["mosquitto"], by_side["cand"], rules, aa_eps=aa_eps,
                    baseline_runs=by_side.get("baseline"),
                )
                verdicts.append(v)
            else:
                targets = [("base", "mqttiumd", args.base, base_extra), ("cand", "mqttiumd", args.cand, cand_extra)]
                by_side = {"base": [], "cand": []}
                for p_idx in range(passes):
                    for side, kind, binary, extra in pass_order(targets, p_idx):
                        row = _execute_point(
                            pt, kind, binary, extra, pairs_driver, matrix_driver,
                            pki, args.broker_cpus, args.gen_cpus, args.work_dir,
                        )
                        by_side[side].append(parse_driver_row(row, thresholds))
                        raw_runs.append({"pass": p_idx, "point_id": pt.point_id, "side": side, "raw": row})
                v = evaluate_matched_cell(
                    pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
                    by_side["base"], by_side["cand"], rules, aa_eps=aa_eps, confirmed=False,
                )
                if v.status == "CONFIRM":
                    c_side: dict[str, list[ParsedRun]] = {"base": [], "cand": []}
                    for p_idx in range(confirm_passes):
                        for side, kind, binary, extra in pass_order(targets, p_idx):
                            row = _execute_point(
                                pt, kind, binary, extra, pairs_driver, matrix_driver,
                                pki, args.broker_cpus, args.gen_cpus, args.work_dir,
                            )
                            c_side[side].append(parse_driver_row(row, thresholds))
                            raw_runs.append({"pass": p_idx, "confirm": True, "point_id": pt.point_id, "side": side, "raw": row})
                    v = evaluate_matched_cell(
                        pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
                        c_side["base"], c_side["cand"], rules, aa_eps=aa_eps, confirmed=True,
                    )
                verdicts.append(v)

        # Tier-2 capacity ramps (separate, one-sided)
        if ramps and rules["mode"] == "build_vs_build":
            ramp_passes = 1 if args.profile == "fast" else 2
            targets = [("base", "mqttiumd", args.base, base_extra), ("cand", "mqttiumd", args.cand, cand_extra)]
            for ramp in ramps:
                peaks: dict[str, list[float]] = {"base": [], "cand": []}
                for p_idx in range(ramp_passes):
                    for side, kind, binary, extra in pass_order(targets, p_idx):
                        peak, logs = _run_capacity_ramp(
                            ramp, kind, binary, extra, pairs_driver, matrix_driver,
                            args.broker_cpus, args.gen_cpus, args.work_dir, thresholds,
                        )
                        peaks[side].append(peak)
                        raw_runs.append({"pass": p_idx, "ramp_id": ramp.ramp_id, "side": side, "peak_mps": peak, "steps": logs})
                verdicts.append(
                    evaluate_capacity_cell(
                        ramp.ramp_id, ramp.family, ramp.host_class,
                        peaks["base"], peaks["cand"], rules,
                    )
                )

    report = build_report_dict(
        profile=args.profile,
        host_class=args.host_class,
        base=args.base,
        cand=args.cand,
        mosquitto=args.mosquitto,
        rules=rules,
        verdicts=verdicts,
        raw_runs=raw_runs,
        aa_map=aa_map,
        inconclusive_fails_closed=fail_closed,
    )
    md = render_markdown_report(report)
    print(md)
    if args.out_json:
        Path(args.out_json).write_text(json.dumps(report, indent=2) + "\n")
    if args.out_md:
        Path(args.out_md).write_text(md + "\n")
    return int(report["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
