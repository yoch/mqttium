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
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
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
DEFAULT_PGO_MANIFEST = HERE / "pgo" / "manifest.json"
PGO_MANIFEST_SCHEMA = "mqttiumd-pgo-manifest/2"
PGO_GATE_RESULT_SCHEMA = "mqttiumd-pgo-gate-result/1"
PGO_TRAINING_PLACEHOLDERS = {
    "python",
    "bin",
    "bin_pinned",
    "work",
    "out",
    "broker_cpus",
    "owner_cpu",
    "gen_cpus",
}
PGO_ALLOWED_CHECKS = {"campaign", "qos0", "qos1", "profile"}
PGO_ALLOWED_REGIMES = {"saturation", "sub-saturation"}
# The runtime a training shape exercises: the default threaded runtime, or the
# single-owner loop of `--io-threads 0`.
PGO_IO_MODES = {"threaded": None, "single-owner": 0}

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
    # Cost that a broker can move to its peers: the generator's CPU per
    # delivery over the same window, and the PUBACK latency the publishers saw.
    generator_cpu_us_per_delivery: float | None = None
    puback_p50_ms: float | None = None
    puback_p99_ms: float | None = None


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
    gen_cpu_base_us: float | None = None
    gen_cpu_cand_us: float | None = None
    puback_p50_base_ms: float | None = None
    puback_p50_cand_ms: float | None = None
    puback_p99_base_ms: float | None = None
    puback_p99_cand_ms: float | None = None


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
        if "io_threads" in shape:
            io = shape["io_threads"]
            if not isinstance(io, int) or isinstance(io, bool) or not 0 <= io <= 32:
                raise ValueError(f"shape {sid} io_threads must be an integer in 0..32: {io!r}")
            if io == 0 and (shape.get("tls") or shape.get("driver") not in ("pairs", "matrix")):
                raise ValueError(f"shape {sid}: io_threads 0 (single-owner) runs plain TCP pairs or matrix only")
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

    held_shape_fams = {
        s["family"] for s in cfg.get("tier1_shapes", []) if s.get("pgo_role") == "held_out"
    }
    uncovered_held = held_fams - held_shape_fams
    if uncovered_held:
        raise ValueError(
            f"PGO held_out families without any Tier-1 gate shape: {sorted(uncovered_held)}"
        )


def _argv_placeholders(argv: list[str]) -> set[str]:
    return {h for arg in argv for h in re.findall(r"\{([a-z_]+)\}", arg)}


def _cases_in_argv(argv: list[str]) -> list[str]:
    cases: list[str] = []
    for idx, token in enumerate(argv):
        if token == "--cases" and idx + 1 < len(argv):
            for item in argv[idx + 1].split(","):
                name = item.strip().partition("@")[0]
                if name:
                    cases.append(name)
        elif token.startswith("--cases="):
            for item in token.split("=", 1)[1].split(","):
                name = item.strip().partition("@")[0]
                if name:
                    cases.append(name)
    return cases


def _argv_value(argv: list[str], flag: str) -> str | None:
    for idx, token in enumerate(argv):
        if token == flag and idx + 1 < len(argv):
            return argv[idx + 1]
        if token.startswith(flag + "="):
            return token.split("=", 1)[1]
    return None


def held_out_cells(gate_cfg: dict[str, Any]) -> dict[tuple[int, int, int, int], str]:
    """(io_threads, pairs, qos, payload_bytes) of every held-out pairs shape that pins its runtime."""
    cells: dict[tuple[int, int, int, int], str] = {}
    for s in gate_cfg["tier1_shapes"]:
        if s["pgo_role"] == "held_out" and s.get("driver") == "pairs" and "io_threads" in s:
            key = (int(s["io_threads"]), int(s["pairs"]), int(s["qos"]), int(s["payload_bytes"]))
            cells[key] = s["id"]
    return cells


def training_argv_cells(argv: list[str]) -> list[tuple[int, int, int, int]]:
    """The (io_threads, pairs, qos, payload_bytes) cells a pairs-campaign training argv runs, any rate."""
    if _argv_value(argv, "--driver") != "pairs":
        return []
    io = int(_argv_value(argv, "--io-threads") or 2)
    payload = int(_argv_value(argv, "--payload") or 256)
    cells = []
    for case in _cases_in_argv(argv):
        fields = case.split(":")
        if len(fields) >= 2 and all(f.isdigit() for f in fields[:2]):
            cells.append((io, int(fields[0]), int(fields[1]), payload))
    return cells


def validate_pgo_manifest(
    manifest: dict[str, Any],
    gate_cfg: dict[str, Any],
) -> dict[str, Any]:
    """Validate a PGO training manifest against the single family definition in perf_gate_shapes.json.

    Fails if any family is both trained and used as a held-out gate shape, if a
    training entry invents an undeclared family, if a training argv exercises a
    held-out workload, or if sub-saturation training shapes are missing.
    """
    validate_config(gate_cfg)
    if manifest.get("schema") != PGO_MANIFEST_SCHEMA:
        raise ValueError(
            f"unsupported PGO manifest schema: {manifest.get('schema')!r} (expected {PGO_MANIFEST_SCHEMA!r})"
        )
    families_source = manifest.get("families_source")
    if not isinstance(families_source, str) or not families_source.strip():
        raise ValueError("PGO manifest must declare families_source pointing to perf_gate_shapes.json")

    held_profile = manifest.get("held_out_gate_profile")
    profiles = gate_cfg.get("profiles", {})
    if not isinstance(held_profile, str) or held_profile not in profiles:
        raise ValueError(f"PGO manifest held_out_gate_profile {held_profile!r} not in gate profiles")
    if profiles[held_profile].get("tier1_selection") != "held_out":
        raise ValueError(
            f"PGO manifest held_out_gate_profile {held_profile!r} must use tier1_selection='held_out'"
        )

    train_fams = set(gate_cfg["pgo_families"]["training"])
    held_fams = set(gate_cfg["pgo_families"]["held_out"])
    held_shapes = [s for s in gate_cfg["tier1_shapes"] if s["pgo_role"] == "held_out"]
    held_gate_fams = {s["family"] for s in held_shapes}
    forbidden_cases = {s["id"] for s in held_shapes}
    if "slow-sub" in held_fams:
        forbidden_cases.update({"slow-sub-q0", "slow-sub-q1"})
    if "churn" in held_fams:
        forbidden_cases.add("churn-q1")
    if "mixed-payload" in held_fams:
        forbidden_cases.add("mixed-256b-64k")

    training = manifest.get("training")
    if not isinstance(training, list) or not training:
        raise ValueError("PGO manifest training list must be non-empty")
    forbidden_cells = held_out_cells(gate_cfg)
    coverage = manifest.get("profile_coverage", {})
    if not isinstance(coverage, dict) or any(
        mode not in PGO_IO_MODES or not isinstance(names, list) or not names
        or not all(isinstance(n, str) and n for n in names)
        for mode, names in coverage.items()
    ):
        raise ValueError(f"PGO manifest profile_coverage must map io modes to function names: {coverage!r}")
    modes_trained: set[str] = set()

    seen_ids: set[str] = set()
    weights: list[int] = []
    trained_fams: set[str] = set()
    train_argvs: set[tuple[str, ...]] = set()
    sat_count = 0
    sub_sat_count = 0

    for entry in training:
        sid = entry.get("id", "")
        if not isinstance(sid, str) or not re.fullmatch(r"[A-Za-z0-9._-]+", sid):
            raise ValueError(f"invalid PGO training shape id: {sid!r}")
        if sid in seen_ids:
            raise ValueError(f"duplicate PGO training shape id: {sid!r}")
        seen_ids.add(sid)

        weight = entry.get("weight")
        if not isinstance(weight, int) or isinstance(weight, bool) or weight <= 0:
            raise ValueError(f"PGO training shape {sid!r} weight must be a positive integer")
        weights.append(weight)

        regime = entry.get("regime")
        if regime not in PGO_ALLOWED_REGIMES:
            raise ValueError(
                f"PGO training shape {sid!r} invalid regime {regime!r}; expected one of {sorted(PGO_ALLOWED_REGIMES)}"
            )
        if regime == "saturation":
            sat_count += 1
        else:
            sub_sat_count += 1

        io_mode = entry.get("io_mode")
        if io_mode not in PGO_IO_MODES:
            raise ValueError(
                f"PGO training shape {sid!r} invalid io_mode {io_mode!r}; expected one of {sorted(PGO_IO_MODES)}"
            )
        modes_trained.add(io_mode)

        fam = entry.get("family")
        if not isinstance(fam, str) or not fam:
            raise ValueError(f"PGO training shape {sid!r} must declare a workload family")
        if fam in held_fams or fam in held_gate_fams:
            raise ValueError(
                f"PGO family overlap: training shape {sid!r} trains held-out gate family {fam!r}"
            )
        if fam not in train_fams:
            raise ValueError(
                f"PGO training shape {sid!r} uses undeclared family {fam!r}; expected one of {sorted(train_fams)}"
            )
        trained_fams.add(fam)

        runs = entry.get("runs")
        if not isinstance(runs, list) or not runs:
            raise ValueError(f"PGO training shape {sid!r} must declare at least one run")
        for run in runs:
            if run.get("check") not in PGO_ALLOWED_CHECKS:
                raise ValueError(f"PGO training shape {sid!r} unknown check: {run.get('check')!r}")
            if run.get("taskset", "gen") != "gen":
                raise ValueError(f"PGO training shape {sid!r} unknown taskset: {run.get('taskset')!r}")
            argv = run.get("argv")
            if not isinstance(argv, list) or not argv:
                raise ValueError(f"PGO training shape {sid!r} run argv must be non-empty")
            unknown_holes = _argv_placeholders(argv) - PGO_TRAINING_PLACEHOLDERS
            if unknown_holes:
                raise ValueError(f"PGO training shape {sid!r} unknown placeholders: {sorted(unknown_holes)}")
            if "idle-heavy" in held_fams and any(
                a == "--idle-conns" or a.startswith("--idle-conns=") for a in argv
            ):
                raise ValueError(
                    f"PGO family overlap: training shape {sid!r} argv uses --idle-conns (held-out family 'idle-heavy')"
                )
            io_arg = _argv_value(argv, "--io-threads")
            if io_mode == "single-owner" and io_arg != "0":
                raise ValueError(f"PGO training shape {sid!r} is single-owner but its argv lacks --io-threads 0")
            if io_mode == "threaded" and io_arg == "0":
                raise ValueError(f"PGO training shape {sid!r} is threaded but its argv runs --io-threads 0")
            leaked_cells = sorted(
                forbidden_cells[c] for c in training_argv_cells(argv) if c in forbidden_cells
            )
            if leaked_cells:
                raise ValueError(
                    f"PGO held-out cell: training shape {sid!r} argv runs the cell of held-out shapes {leaked_cells}"
                )
            leaked_cases = sorted(set(_cases_in_argv(argv)) & forbidden_cases)
            if leaked_cases:
                raise ValueError(
                    f"PGO family overlap: training shape {sid!r} argv runs held-out cases {leaked_cases}"
                )
            train_argvs.add(tuple(argv))

    if sum(weights) != 100:
        raise ValueError(f"PGO training weights sum to {sum(weights)}, expected 100")
    if sub_sat_count == 0:
        raise ValueError("PGO manifest must include at least one sub-saturation training shape")
    for mode in coverage:
        if mode not in modes_trained:
            raise ValueError(f"PGO manifest profile_coverage names io mode {mode!r} that no shape trains")
    held_modes = {
        "single-owner" if s.get("io_threads") == 0 else "threaded" for s in held_shapes
    }
    for mode in sorted(held_modes - modes_trained):
        raise ValueError(f"PGO manifest gates io mode {mode!r} with held-out shapes but trains none")
    if "single-owner" in modes_trained and "single-owner" not in coverage:
        raise ValueError("PGO manifest trains single-owner shapes without a single-owner profile_coverage")

    # Defensive check if an explicit held_out list is also supplied in the manifest.
    for entry in manifest.get("held_out", []):
        hid = entry.get("id", "<held_out>")
        hfam = entry.get("family")
        if hfam in trained_fams:
            raise ValueError(f"PGO family overlap: held_out {hid!r} shares trained family {hfam!r}")
        for run in entry.get("runs", []):
            if tuple(run.get("argv", [])) in train_argvs:
                raise ValueError(f"PGO held_out {hid!r} repeats a training argv")

    overlap = sorted(trained_fams & (held_fams | held_gate_fams))
    if overlap:
        raise ValueError(f"PGO family overlap between training and held-out gate shapes: {overlap}")

    return {
        "schema": manifest["schema"],
        "families_source": families_source,
        "held_out_gate_profile": held_profile,
        "training_shapes": len(training),
        "saturation_shapes": sat_count,
        "sub_saturation_shapes": sub_sat_count,
        "trained_families": sorted(trained_fams),
        "held_out_families": sorted(held_fams),
        "io_modes": sorted(modes_trained),
        "held_out_cells": sorted(forbidden_cells.values()),
        "profile_coverage": coverage,
        "overlap": overlap,
    }


def sha256_file(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def inspect_pgo_artifact(
    artifact_dir: Path | None,
    *,
    cand_path: Path,
    base_path: Path,
    manifest_path: Path,
    gate_cfg_path: Path,
    base_revision: str = "",
) -> dict[str, Any]:
    """Verify and collect PGO artifact provenance (profile/manifest/binary digests, toolchain, revision)."""
    binary_sha = sha256_file(cand_path) if cand_path.is_file() else None
    base_sha = sha256_file(base_path) if base_path.is_file() else None
    if binary_sha is not None and base_sha is not None and binary_sha == base_sha:
        raise ValueError("base and candidate binaries are identical (same sha256)")

    manifest_sha = sha256_file(manifest_path) if manifest_path.is_file() else None
    shapes_sha = sha256_file(gate_cfg_path) if gate_cfg_path.is_file() else None

    revision: str | None = None
    dirty: bool | None = None
    profile_sha: str | None = None
    toolchain: str | None = None
    same_revision_verified = False

    if artifact_dir is not None:
        prov_path = artifact_dir / "PROVENANCE.json"
        if not prov_path.is_file():
            raise ValueError(f"missing {prov_path} in PGO artifact directory")
        prov = json.loads(prov_path.read_text())

        prof_path = artifact_dir / "merged.profdata"
        if not prof_path.is_file():
            raise ValueError(f"missing {prof_path} in PGO artifact directory")
        profile_sha = sha256_file(prof_path)

        tc_path = artifact_dir / "toolchain.txt"
        toolchain = tc_path.read_text().strip() if tc_path.is_file() else str(prov.get("toolchain", "")).strip()
        if not toolchain:
            raise ValueError(f"missing toolchain metadata in PGO artifact directory {artifact_dir}")

        prov_sha = prov.get("sha256", {})
        if binary_sha is not None and prov_sha.get("mqttiumd") and prov_sha["mqttiumd"] != binary_sha:
            raise ValueError(
                f"PGO binary sha256 mismatch vs PROVENANCE.json: {binary_sha} != {prov_sha['mqttiumd']}"
            )
        if prov_sha.get("merged.profdata") and prov_sha["merged.profdata"] != profile_sha:
            raise ValueError(
                f"merged.profdata sha256 mismatch vs PROVENANCE.json: {profile_sha} != {prov_sha['merged.profdata']}"
            )
        art_manifest = artifact_dir / "manifest.json"
        if art_manifest.is_file():
            art_manifest_sha = sha256_file(art_manifest)
            if prov_sha.get("manifest.json") and prov_sha["manifest.json"] != art_manifest_sha:
                raise ValueError(
                    f"manifest.json sha256 mismatch vs PROVENANCE.json: {art_manifest_sha} != {prov_sha['manifest.json']}"
                )
            if manifest_sha is not None and manifest_sha != art_manifest_sha:
                raise ValueError(
                    f"validated manifest sha256 ({manifest_sha}) does not match artifact manifest.json ({art_manifest_sha})"
                )
            manifest_sha = art_manifest_sha
        elif prov_sha.get("manifest.json") and manifest_sha != prov_sha["manifest.json"]:
            raise ValueError(
                f"manifest.json sha256 mismatch vs PROVENANCE.json: {manifest_sha} != {prov_sha['manifest.json']}"
            )
        if (
            shapes_sha is not None
            and prov_sha.get("perf_gate_shapes.json")
            and prov_sha["perf_gate_shapes.json"] != shapes_sha
        ):
            raise ValueError(
                f"perf_gate_shapes.json sha256 mismatch vs PROVENANCE.json: {shapes_sha} != {prov_sha['perf_gate_shapes.json']}"
            )

        revision = str(prov.get("revision", "")) or None
        dirty = bool(prov["dirty"]) if "dirty" in prov else None
        if base_revision:
            if not revision or revision != base_revision:
                raise ValueError(
                    f"PGO and normal builds are not from the same revision: base={base_revision!r} vs PGO={revision!r}"
                )
            same_revision_verified = True

    return {
        "artifact_dir": str(artifact_dir) if artifact_dir is not None else None,
        "revision": revision,
        "base_revision": base_revision or None,
        "same_revision_verified": same_revision_verified,
        "dirty": dirty,
        "binary_sha256": binary_sha,
        "base_binary_sha256": base_sha,
        "profile_sha256": profile_sha,
        "manifest_sha256": manifest_sha,
        "shapes_catalog_sha256": shapes_sha,
        "toolchain": toolchain,
    }


def write_pgo_gate_result(
    artifact_dir: Path,
    pgo_meta: dict[str, Any],
    report: dict[str, Any],
    family_summary: dict[str, Any],
) -> tuple[Path, Path]:
    """Record profile digest, manifest digest, toolchain, and gate result beside the PGO artifact."""
    artifact_dir.mkdir(parents=True, exist_ok=True)
    record = {
        "schema": PGO_GATE_RESULT_SCHEMA,
        "recorded_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "profile": report["profile"],
        "host_class": report["host_class"],
        "revision": pgo_meta.get("revision"),
        "base_revision": pgo_meta.get("base_revision"),
        "same_revision_verified": bool(pgo_meta.get("same_revision_verified", False)),
        "dirty": pgo_meta.get("dirty"),
        "binary_sha256": pgo_meta.get("binary_sha256"),
        "base_binary_sha256": pgo_meta.get("base_binary_sha256"),
        "profile_sha256": pgo_meta.get("profile_sha256"),
        "manifest_sha256": pgo_meta.get("manifest_sha256"),
        "shapes_catalog_sha256": pgo_meta.get("shapes_catalog_sha256"),
        "toolchain": pgo_meta.get("toolchain"),
        "families_checked": {
            "training": family_summary["trained_families"],
            "held_out": family_summary["held_out_families"],
            "overlap": family_summary["overlap"],
        },
        "gate_result": {
            "overall_status": report["overall_status"],
            "exit_code": report["exit_code"],
            "inconclusive_fails_closed": report["inconclusive_fails_closed"],
            "rules": report["rules"],
            "verdicts": report["verdicts"],
            "aa_noise": report["aa_noise"],
        },
    }
    json_path = artifact_dir / "GATE_RESULT.json"
    md_path = artifact_dir / "GATE_RESULT.md"
    json_path.write_text(json.dumps(record, indent=2) + "\n")
    report_with_meta = dict(report)
    report_with_meta["pgo_artifact"] = pgo_meta
    md_path.write_text(render_markdown_report(report_with_meta) + "\n")
    return json_path, md_path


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
                "fractions", "frozen_s", "absolute_rates", "idle_conns", "description",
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
                    send_window=int(shape.get("send_window", 8)),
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
                send_window=int(r.get("send_window", 8)),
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
        ack = row.get("ack_fast_ms")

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
        ack = row.get("ack_ms")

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
        ack = None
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
        ack = None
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
    gen_window_s = row.get("generator_cpu_window_s")
    gen_us = (1e6 * float(gen_window_s) / win_deliv) if (gen_window_s is not None and win_deliv > 0) else None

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
        generator_cpu_us_per_delivery=gen_us,
        puback_p50_ms=_opt_float(ack, 0),
        puback_p99_ms=_opt_float(ack, 2),
    )


def peer_cost_fields(base_runs: list[ParsedRun], cand_runs: list[ParsedRun]) -> dict[str, float | None]:
    """Generator CPU and PUBACK latency medians beside broker CPU: cost moved to the peer stays visible."""
    return {
        "gen_cpu_base_us": _median_opt([r.generator_cpu_us_per_delivery for r in base_runs]),
        "gen_cpu_cand_us": _median_opt([r.generator_cpu_us_per_delivery for r in cand_runs]),
        "puback_p50_base_ms": _median_opt([r.puback_p50_ms for r in base_runs]),
        "puback_p50_cand_ms": _median_opt([r.puback_p50_ms for r in cand_runs]),
        "puback_p99_base_ms": _median_opt([r.puback_p99_ms for r in base_runs]),
        "puback_p99_cand_ms": _median_opt([r.puback_p99_ms for r in cand_runs]),
    }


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


def resolve_aa_eps(aa_map: dict[str, Any], point_id: str) -> tuple[float | None, str | None]:
    """Resolve per-point A/A noise epsilon from a loaded --aa-file map.

    When --aa-file is provided, a missing point or an unacceptable calibration
    (e.g. 0 valid pairs -> eps_aa=None, acceptable=False) returns a non-None
    reason so the cell becomes INCONCLUSIVE rather than silently skipping A/A.
    """
    if not aa_map:
        return (None, None)
    if point_id not in aa_map:
        return (None, "aa_point_missing")
    entry = aa_map[point_id]
    if not isinstance(entry, dict):
        return (None, "aa_entry_malformed")
    if entry.get("eps_aa") is not None:
        return (float(entry["eps_aa"]), None)
    if entry.get("acceptable") is False:
        return (None, "aa_calibration_unacceptable")
    return (None, "aa_eps_missing")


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
    aa_uncalibrated_reason: str | None = None,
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
            **peer_cost_fields(base_runs, cand_runs),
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
    if aa_uncalibrated_reason:
        return _make("INCONCLUSIVE", [aa_uncalibrated_reason])
    if aa_eps is not None and aa_eps > max_aa_eps:
        return _make("INCONCLUSIVE", [f"aa_noise_exceeded:{aa_eps:.4f}>{max_aa_eps:.4f}"])

    max_cpu = float(rules.get("max_cpu_ratio", 1.03))
    confirm_cpu = float(rules.get("confirm_cpu_ratio", 1.05))
    max_p99 = float(rules.get("max_p99_ratio", 1.10))
    p99_floor = float(rules.get("p99_floor_ms", 0.20))

    fail_reasons: list[str] = []
    if not _p99_ok(p99_base, p99_cand, max_p99, p99_floor):
        fail_reasons.append(f"p99_regressed:{p99_cand:.3f}ms_vs_{p99_base:.3f}ms")
    # The acknowledgement path is judged like delivery: a PUBACK held back is a latency
    # regression even when deliveries are on time.
    peer = peer_cost_fields(base_runs, cand_runs)
    ack_base, ack_cand = peer["puback_p99_base_ms"], peer["puback_p99_cand_ms"]
    if not _p99_ok(ack_base, ack_cand, max_p99, p99_floor):
        fail_reasons.append(f"puback_p99_regressed:{ack_cand:.3f}ms_vs_{ack_base:.3f}ms")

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
    aa_uncalibrated_reason: str | None = None,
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
            **peer_cost_fields(mosq_runs, cand_runs),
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
    if aa_uncalibrated_reason:
        return _make("INCONCLUSIVE", [aa_uncalibrated_reason])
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
    pgo_meta = report.get("pgo_artifact")
    if isinstance(pgo_meta, dict):
        if pgo_meta.get("revision"):
            rev_note = " (same revision verified)" if pgo_meta.get("same_revision_verified") else ""
            lines.append(f"- **Revision:** `{pgo_meta['revision']}`{rev_note}")
        if pgo_meta.get("profile_sha256"):
            lines.append(f"- **Profile SHA-256:** `{pgo_meta['profile_sha256']}`")
        if pgo_meta.get("manifest_sha256"):
            lines.append(f"- **Manifest SHA-256:** `{pgo_meta['manifest_sha256']}`")
        if pgo_meta.get("binary_sha256"):
            lines.append(f"- **PGO Binary SHA-256:** `{pgo_meta['binary_sha256']}`")
        if pgo_meta.get("toolchain"):
            tc_first = str(pgo_meta["toolchain"]).splitlines()[0]
            lines.append(f"- **Toolchain:** `{tc_first}`")
    lines.append("")

    t1 = [v for v in report["verdicts"] if v["tier"].startswith("tier1")]
    if t1:
        lines.extend(
            [
                "## Tier 1 — Matched-Rate Verdicts (per shape / rate / host)",
                "",
                "| Cell | Family | Rate | Base µs/del | Cand µs/del | CPU B/A | Gen µs/del (B→C) | PUBACK p50 (B→C ms) | PUBACK p99 (B→C ms) | CO p99 (B→C ms) | CO p99.9 | Sub p99 | Lag p99 | Gen U | ε_AA | Verdict | Reasons |",
                "| - | - | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | -: | - | - |",
            ]
        )
        for v in t1:
            def _f(x: float | None, fmt: str = ".2f") -> str:
                return "-" if x is None else format(x, fmt)

            p99_pair = f"{_f(v['p99_base_ms'])}→{_f(v['p99_cand_ms'])}"
            gen_pair = f"{_f(v.get('gen_cpu_base_us'))}→{_f(v.get('gen_cpu_cand_us'))}"
            ack50 = f"{_f(v.get('puback_p50_base_ms'))}→{_f(v.get('puback_p50_cand_ms'))}"
            ack99 = f"{_f(v.get('puback_p99_base_ms'))}→{_f(v.get('puback_p99_cand_ms'))}"
            reasons = ", ".join(v["reasons"]) if v["reasons"] else "-"
            lines.append(
                f"| `{v['cell_id']}` | {v['family']} | {v['offered_rate']} | "
                f"{_f(v['base_cpu_us'])} | {_f(v['cand_cpu_us'])} | {_f(v['cpu_ratio'], '.3f')} | "
                f"{gen_pair} | {ack50} | {ack99} | "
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
    pgo_artifact: dict[str, Any] | None = None,
    pgo_families_checked: dict[str, Any] | None = None,
) -> dict[str, Any]:
    status, code = overall_verdict(verdicts, inconclusive_fails_closed)
    out: dict[str, Any] = {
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
    if pgo_artifact is not None:
        out["pgo_artifact"] = pgo_artifact
    if pgo_families_checked is not None:
        out["pgo_families_checked"] = pgo_families_checked
    return out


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


def with_io_threads(extra: list[str], io_threads: int) -> list[str]:
    out: list[str] = []
    skip = False
    for idx, token in enumerate(extra):
        if skip:
            skip = False
            continue
        if token == "--io-threads":
            skip = idx + 1 < len(extra)
            continue
        if token.startswith("--io-threads="):
            continue
        out.append(token)
    return ["--io-threads", str(io_threads), *out]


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
    if "io_threads" in point.params:
        # A shape that pins its runtime overrides the run's --io-threads.
        broker_extra = with_io_threads(broker_extra, int(point.params["io_threads"]))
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
    ap.add_argument("--host-class", default="", choices=("", "x86-atom", "x86-xeon", "arm64-pi"))
    ap.add_argument("--profile", default="fast", choices=("fast", "full", "release", "pgo-release", "stop-rule"))
    ap.add_argument("--base", default="", help="Reference mqttiumd binary (or baseline for stop-rule p99)")
    ap.add_argument("--cand", default="", help="Candidate mqttiumd binary (defaults to <pgo-artifact-dir>/mqttiumd)")
    ap.add_argument("--mosquitto", default="", help="Mosquitto binary (required for --profile stop-rule)")
    ap.add_argument("--pgo-manifest", default="", help="PGO training manifest JSON (default: tools/pgo/manifest.json)")
    ap.add_argument(
        "--pgo-artifact-dir",
        default="",
        help="PGO build output dir (tools/build_pgo_dist.sh); verifies digests and writes GATE_RESULT.json/.md there",
    )
    ap.add_argument(
        "--base-revision",
        default="",
        help="Expected git revision of --base; verified equal to PROVENANCE.json revision on pgo-release",
    )
    ap.add_argument(
        "--no-record-artifact",
        action="store_true",
        help="Do not write GATE_RESULT.json/.md beside the PGO artifact",
    )
    ap.add_argument(
        "--validate-pgo",
        action="store_true",
        help="Validate shared workload families between --config and --pgo-manifest without running brokers",
    )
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
    ap.add_argument("--build-dir", default=None, help="Generator build directory (default: a fresh one)")
    ap.add_argument("--only", action="append", default=[], help="Filter by point_id, shape_id, or family")
    ap.add_argument("--out-json", default="", help="Write machine-readable JSON verdict file")
    ap.add_argument("--out-md", default="", help="Write Markdown table report")
    ap.add_argument("--fail-on-inconclusive", action="store_true")
    args = ap.parse_args(argv)

    cfg = load_config(args.config)
    if args.validate_pgo:
        manifest_path = Path(args.pgo_manifest) if args.pgo_manifest else DEFAULT_PGO_MANIFEST
        try:
            manifest = json.loads(manifest_path.read_text())
            summary = validate_pgo_manifest(manifest, cfg)
        except (OSError, ValueError) as exc:
            print(f"pgo validation failed: {exc}", file=sys.stderr)
            return 1
        print(json.dumps(summary, indent=2))
        return 0

    if not args.host_class:
        ap.error("--host-class is required")

    if args.pgo_artifact_dir and not args.cand:
        args.cand = str(Path(args.pgo_artifact_dir) / "mqttiumd")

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

    pgo_artifact_dir: Path | None = None
    pgo_meta: dict[str, Any] | None = None
    pgo_family_summary: dict[str, Any] | None = None
    if args.profile == "pgo-release" and not args.aa:
        if args.pgo_artifact_dir:
            pgo_artifact_dir = Path(args.pgo_artifact_dir).resolve()
        else:
            cand_parent = Path(args.cand).resolve().parent
            if (cand_parent / "PROVENANCE.json").is_file():
                pgo_artifact_dir = cand_parent

        if args.pgo_manifest:
            manifest_path = Path(args.pgo_manifest)
        elif pgo_artifact_dir is not None and (pgo_artifact_dir / "manifest.json").is_file():
            manifest_path = pgo_artifact_dir / "manifest.json"
        else:
            manifest_path = DEFAULT_PGO_MANIFEST

        try:
            manifest = json.loads(manifest_path.read_text())
            pgo_family_summary = validate_pgo_manifest(manifest, cfg)
            pgo_meta = inspect_pgo_artifact(
                pgo_artifact_dir,
                cand_path=Path(args.cand),
                base_path=Path(args.base),
                manifest_path=manifest_path,
                gate_cfg_path=Path(args.config),
                base_revision=args.base_revision,
            )
        except (OSError, ValueError) as exc:
            print(f"pgo-release preflight failed: {exc}", file=sys.stderr)
            return 1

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
    build_dir = Path(args.build_dir) if args.build_dir else None
    pairs_driver = rb.ensure_driver(build_dir) if need_pairs else None
    matrix_driver = rm.ensure_driver(build_dir) if need_matrix else None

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
            aa_eps, aa_uncal = resolve_aa_eps(aa_map, pt.point_id)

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
                    aa_uncalibrated_reason=aa_uncal,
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
                    aa_uncalibrated_reason=aa_uncal,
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
                        aa_uncalibrated_reason=aa_uncal,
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
        pgo_artifact=pgo_meta,
        pgo_families_checked=pgo_family_summary,
    )
    md = render_markdown_report(report)
    print(md)
    if args.out_json:
        Path(args.out_json).write_text(json.dumps(report, indent=2) + "\n")
    if args.out_md:
        Path(args.out_md).write_text(md + "\n")
    if (
        pgo_artifact_dir is not None
        and pgo_meta is not None
        and pgo_family_summary is not None
        and not args.no_record_artifact
    ):
        g_json, g_md = write_pgo_gate_result(pgo_artifact_dir, pgo_meta, report, pgo_family_summary)
        print(f"Recorded PGO gate result beside artifact: {g_json} and {g_md}", flush=True)
    return int(report["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
