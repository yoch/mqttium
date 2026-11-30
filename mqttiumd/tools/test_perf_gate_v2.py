#!/usr/bin/env python3
"""Broker-free unit tests for Performance Gate v2 (tools/run_perf_gate_v2.py).

Verifies catalog invariants (whole-family PGO hold-outs, idle-heavy keep-alive
window, fast profile contract), alternation order, v2 and legacy v1 generator
JSON parsing, per-pass verdict arithmetic, invalidation propagation, per-shape
A/A noise bounds (eps_AA <= 3%) and fail-closed INCONCLUSIVE semantics,
non-aggregated per-cell Mosquitto stop rules, capacity ramps, and report output.
"""

from __future__ import annotations

import copy
import io
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

import run_perf_gate_v2 as gate

sys.path.insert(0, str(Path(__file__).resolve().parent / "arm64_bench"))
import run_ab_campaign as camp
import run_arm64_bench as rb
import run_matrix_bench as rm


def _make_v2_pairs_row(
    *,
    cpu_s: float = 0.75,
    window_deliveries: int = 15000,
    delivered: int = 15000,
    scheduled: int = 15000,
    submitted: int = 15000,
    submitted_late: int = 0,
    dropped_by_window: int = 0,
    p50: float | None = 0.4,
    p95: float | None = 0.8,
    p99: float | None = 1.2,
    p999: float | None = 1.8,
    sub_p99: float = 1.1,
    lag_p99: float = 0.15,
    gen_util: float = 0.18,
    eff_win: int = 256,
    valid: bool = True,
    invalid_flags: dict[str, bool] | None = None,
    invalid_reasons: list[str] | None = None,
    synced: bool = True,
    load_average: float = 0.10,
) -> dict:
    return {
        "schema_version": 2,
        "pairs": 4,
        "qos": 1,
        "rate": 3000,
        "requested_window": 256,
        "effective_window_min": eff_win,
        "effective_window_max": eff_win,
        "scheduled": scheduled,
        "submitted": submitted,
        "submitted_late": submitted_late,
        "dropped_by_window": dropped_by_window,
        "acked_ok": submitted,
        "acked_refused": 0,
        "ack_missing": 0,
        "received": delivered,
        "delivered_after_drain": delivered,
        "window_deliveries": window_deliveries,
        "shortfall_pct": 100.0 * max(0, scheduled - delivered) / max(1, scheduled),
        "submit_loss_pct": 100.0 * max(0, submitted - delivered) / max(1, submitted),
        "delivered_mps": delivered / 5.0,
        "wire_mps": delivered / 5.0,
        "duplicates": 0,
        "invalid": 0,
        "disconnects": 0,
        "deliv_ms": [p50, p95, p99, p999],
        "deliv_submit_ms": [p50 or 0.4, p95 or 0.8, sub_p99, sub_p99 + 0.3],
        "schedule_lag_ms": [0.02, 0.08, lag_p99, lag_p99 + 0.1],
        "generator_cpu_window_s": 0.90,
        "generator_cpu_util": gen_util,
        "broker_cpu_window_s": cpu_s,
        "broker_cpu_with_drain_s": cpu_s + 0.01,
        "broker_cpu_synced": synced,
        "broker_cpu_clock_source": "clock_getcpuclockid",
        "valid": valid,
        "invalid_flags": invalid_flags or {},
        "invalid_reasons": invalid_reasons or [],
        "load_average": load_average,
    }


def _parsed(
    cpu_us: float,
    p99: float | None = 1.2,
    valid: bool = True,
    reasons: list[str] | None = None,
    eff_win: int = 256,
) -> gate.ParsedRun:
    row = _make_v2_pairs_row(
        cpu_s=cpu_us * 15000 / 1e6,
        window_deliveries=15000,
        p99=p99,
        eff_win=eff_win,
        valid=valid,
        invalid_reasons=reasons or ([] if valid else ["driver_marked_invalid"]),
    )
    return gate.parse_driver_row(row)


class CatalogInvariants(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = gate.load_config()

    def test_pgo_training_and_held_out_hold_out_whole_families(self) -> None:
        train = set(self.cfg["pgo_families"]["training"])
        held = set(self.cfg["pgo_families"]["held_out"])
        self.assertTrue(train and held)
        self.assertEqual(train & held, set())
        # Breaking family disjointness must fail validation
        broken = copy.deepcopy(self.cfg)
        broken["pgo_families"]["held_out"].append("pairs-q1")
        with self.assertRaises(ValueError):
            gate.validate_config(broken)

    def test_idle_heavy_window_exceeds_30s_keepalive_cycle(self) -> None:
        idle = [s for s in self.cfg["tier1_shapes"] if s["family"] == "idle-heavy"]
        self.assertEqual(len(idle), 1)
        self.assertGreaterEqual(idle[0]["window_ms"], idle[0]["keepalive_s"] * 1000)
        self.assertGreaterEqual(idle[0]["window_ms"], 30_000)
        # Shrinking the idle window below keepalive must be rejected
        broken = copy.deepcopy(self.cfg)
        for s in broken["tier1_shapes"]:
            if s["family"] == "idle-heavy":
                s["window_ms"] = 5000
        with self.assertRaises(ValueError):
            gate.validate_config(broken)

    def test_fast_profile_matches_pre_merge_contract(self) -> None:
        points, ramps, prof = gate.expand_profile_points(self.cfg, "fast", "x86-atom")
        self.assertEqual(prof["passes"], 4)
        self.assertEqual([p.shape_id for p in points], ["pairs-4-q1", "pairs-32-q1"])
        self.assertEqual([r.ramp_id for r in ramps], ["cap-pairs-32-q1"])
        rules = prof["rules"]
        self.assertAlmostEqual(rules["max_cpu_ratio"], 1.03)
        self.assertAlmostEqual(rules["max_p99_ratio"], 1.10)
        self.assertAlmostEqual(rules["min_capacity_ratio"], 0.95)
        self.assertAlmostEqual(rules["max_aa_eps"], 0.03)

    def test_full_combines_frozen_s_fractions_and_absolute_rates_without_duplicates(self) -> None:
        points, ramps, _ = gate.expand_profile_points(self.cfg, "full", "x86-atom")
        p4_rates = [p.offered_rate for p in points if p.shape_id == "pairs-4-q1"]
        # 25%, 50%, 80% of 25000 = 6250, 12500, 20000 + absolute 5000, 15000
        self.assertEqual(p4_rates, [5000, 6250, 12500, 15000, 20000])
        self.assertEqual(len(p4_rates), len(set(p4_rates)))
        self.assertEqual(len(ramps), 4)

    def test_pgo_release_selects_only_held_out_families(self) -> None:
        points, ramps, prof = gate.expand_profile_points(self.cfg, "pgo-release", "x86-atom")
        self.assertTrue(points)
        self.assertTrue(all(p.pgo_role == "held_out" for p in points))
        self.assertEqual(prof["rules"]["min_capacity_ratio"], 1.00)
        self.assertTrue(prof["rules"]["inconclusive_fails_closed"])
        self.assertTrue(ramps)

    def test_stop_rule_selects_only_mosquitto_comparable_shapes(self) -> None:
        points, ramps, prof = gate.expand_profile_points(self.cfg, "stop-rule", "x86-atom")
        self.assertTrue(points)
        self.assertTrue(all(p.mosquitto_comparable and p.storage_mode == "volatile" for p in points))
        self.assertEqual(ramps, [])
        self.assertAlmostEqual(prof["rules"]["max_mosquitto_ratio"], 1.50)
        self.assertTrue(prof["rules"]["inconclusive_fails_closed"])


class AlternationOrder(unittest.TestCase):
    def test_two_targets_alternate_even_and_odd(self) -> None:
        targets = ["base", "cand"]
        self.assertEqual(gate.pass_order(targets, 0), ["base", "cand"])
        self.assertEqual(gate.pass_order(targets, 1), ["cand", "base"])
        self.assertEqual(gate.pass_order(targets, 2), ["base", "cand"])
        self.assertEqual(gate.pass_order(targets, 3), ["cand", "base"])

    def test_three_targets_reverse_on_odd_passes(self) -> None:
        targets = ["mosquitto", "cand", "baseline"]
        self.assertEqual(gate.pass_order(targets, 0), ["mosquitto", "cand", "baseline"])
        self.assertEqual(gate.pass_order(targets, 1), ["baseline", "cand", "mosquitto"])


class GeneratorJsonParsing(unittest.TestCase):
    def test_parses_v2_pairs_json_using_synced_window_deliveries(self) -> None:
        row = _make_v2_pairs_row(
            cpu_s=0.60, window_deliveries=15000, delivered=15100, synced=True,
            p50=0.45, p99=1.30, p999=2.10, sub_p99=1.15, lag_p99=0.12, gen_util=0.21,
        )
        p = gate.parse_driver_row(row)
        self.assertEqual(p.driver_format, "pairs_v2")
        self.assertAlmostEqual(p.broker_cpu_us_per_delivery, 40.0)  # 0.60s / 15000
        self.assertAlmostEqual(p.p99_ms, 1.30)
        self.assertAlmostEqual(p.p999_ms, 2.10)
        self.assertAlmostEqual(p.submit_p99_ms, 1.15)
        self.assertAlmostEqual(p.schedule_lag_p99_ms, 0.12)
        self.assertAlmostEqual(p.generator_cpu_util, 0.21)
        self.assertTrue(p.valid)

    def test_parses_legacy_v1_pairs_json_refused_by_default_and_allowed_explicitly(self) -> None:
        v1_clean = {
            "pairs": 4, "qos": 1, "rate": 15000, "tls": False,
            "scheduled": 30000, "submitted": 30000, "acked_ok": 30000, "acked_refused": 0,
            "ack_missing": 0, "received": 30000, "delivered_after_drain": 30000, "in_window": 29990,
            "delivered_mps": 15000.0, "wire_mps": 14995.0, "duplicates": 0, "ack_no_deliv": 0,
            "invalid": 0, "disconnects": 0, "deliv_ms": [0.40, 0.80, 1.25], "ack_ms": [0.30, 0.90],
            "broker_cpu_s": 1.80, "generator_cpu_s": 0.40,
        }
        # Unversioned rows MUST be refused by default (never silently defaulted to valid)
        p_refused = gate.parse_driver_row(v1_clean)
        self.assertFalse(p_refused.valid)
        self.assertIn("missing_schema_version", p_refused.invalid_reasons)

        p_clean = gate.parse_driver_row(v1_clean, allow_legacy_v1=True)
        self.assertEqual(p_clean.driver_format, "pairs_v1")
        self.assertAlmostEqual(p_clean.broker_cpu_us_per_delivery, 60.0)
        self.assertAlmostEqual(p_clean.p99_ms, 1.25)
        self.assertIsNone(p_clean.p999_ms)
        self.assertIsNone(p_clean.submit_p99_ms)
        self.assertTrue(p_clean.valid)

        v1_skipped = {**v1_clean, "submitted": 13000, "acked_ok": 13000, "received": 13000, "delivered_after_drain": 13000}
        p_skip = gate.parse_driver_row(v1_skipped, allow_legacy_v1=True)
        self.assertFalse(p_skip.valid)
        self.assertIn("under_submitted", p_skip.invalid_reasons)

    def test_parses_v2_and_legacy_v1_matrix_json(self) -> None:
        v1_matrix = {
            "groups": 4, "pubs_per_group": 1, "subs_per_group": 4, "qos": 1,
            "submitted_fast": 10000, "acked_ok_fast": 10000, "acked_refused_fast": 0,
            "expected_fast_deliveries": 40000, "delivered_fast": 40000, "delivered_large": 0,
            "deliv_fast_mps": 20000.0, "loss_fast_pct": 0.0, "disconnects_fast": 0, "invalid": 0,
            "deliv_fast_ms": [0.5, 1.0, 2.0], "ack_fast_ms": [0.3, 0.7, 1.4],
            "broker_cpu_s": 1.2, "generator_cpu_s": 0.3,
        }
        self.assertFalse(gate.parse_driver_row(v1_matrix).valid)
        p1 = gate.parse_driver_row(v1_matrix, allow_legacy_v1=True)
        self.assertEqual(p1.driver_format, "matrix_v1")
        self.assertAlmostEqual(p1.broker_cpu_us_per_delivery, 30.0)
        self.assertTrue(p1.valid)

        v2_matrix = {
            **v1_matrix,
            "schema_version": 2,
            "effective_window_min": 256, "effective_window_max": 256,
            "scheduled_fast": 10000, "submitted_late_fast": 5, "dropped_by_window_fast": 0,
            "window_deliveries": 39000, "broker_cpu_synced": True, "broker_cpu_window_s": 1.17,
            "deliv_fast_ms": [0.6, 1.2, 2.4, 3.1], "deliv_fast_submit_ms": [0.5, 1.0, 2.0, 2.6],
            "schedule_lag_ms": [0.05, 0.2, 0.8, 1.1], "generator_cpu_window_s": 0.5, "generator_cpu_util": 0.25,
            "valid": True, "invalid_flags": {}, "invalid_reasons": [],
        }
        p2 = gate.parse_driver_row(v2_matrix)
        self.assertEqual(p2.driver_format, "matrix_v2")
        self.assertAlmostEqual(p2.broker_cpu_us_per_delivery, 30.0)  # 1.17 / 39000
        self.assertAlmostEqual(p2.p999_ms, 3.1)
        self.assertAlmostEqual(p2.submit_p99_ms, 2.0)
        self.assertTrue(p2.valid)

    def test_null_inf_p99_from_qos0_drop_marks_run_invalid_and_unsustainable(self) -> None:
        row = _make_v2_pairs_row(p99=None, p999=None, delivered=14250, valid=False, invalid_reasons=["delivery_incomplete"])
        parsed = gate.parse_driver_row(row)
        self.assertTrue(parsed.p99_is_inf)
        self.assertFalse(parsed.valid)
        self.assertFalse(gate.is_capacity_step_sustainable(parsed))

    def test_parses_qos2_waiting_and_qos0_bursts_rows(self) -> None:
        q2 = {
            "ordered_unique": 3200,
            "completed_per_second": 5800.0,
            "wire_totals": {"submitted_publish": 3200, "observed_pubcomp": 3200, "ordered_subscriber_copies": 3200},
            "pubcomp_since_burst_ms": {"p50": 2.1, "p99": 4.9, "max": 5.5},
            "process": {"cpu_seconds": 0.64},
        }
        p2 = gate.parse_driver_row(q2)
        self.assertEqual(p2.driver_format, "qos2_waiting")
        self.assertAlmostEqual(p2.broker_cpu_us_per_delivery, 200.0)
        self.assertAlmostEqual(p2.p99_ms, 4.9)
        self.assertTrue(p2.valid)

        q0 = {"broker_cpu_us_per_delivery": 8.5, "messages": 150000, "received": 600000, "missing": 0}
        p0 = gate.parse_driver_row(q0)
        self.assertEqual(p0.driver_format, "tool_direct")
        self.assertAlmostEqual(p0.broker_cpu_us_per_delivery, 8.5)
        self.assertTrue(p0.valid)

    def test_pre_run_load_and_generator_thresholds_invalidate_run(self) -> None:
        high_load = gate.parse_driver_row(_make_v2_pairs_row(load_average=0.90))
        self.assertFalse(high_load.valid)
        self.assertIn("pre_run_load_exceeded", high_load.invalid_reasons)

        gen_sat = gate.parse_driver_row(_make_v2_pairs_row(gen_util=0.75))
        self.assertFalse(gen_sat.valid)
        self.assertIn("generator_saturated", gen_sat.invalid_reasons)

        high_lag = gate.parse_driver_row(_make_v2_pairs_row(lag_p99=2.5))
        self.assertFalse(high_lag.valid)
        self.assertIn("schedule_lag_exceeded", high_lag.invalid_reasons)


class VerdictArithmeticAndRules(unittest.TestCase):
    def setUp(self) -> None:
        self.fast_rules = {
            "mode": "build_vs_build",
            "max_cpu_ratio": 1.03,
            "confirm_cpu_ratio": 1.05,
            "max_p99_ratio": 1.10,
            "p99_floor_ms": 0.20,
            "min_capacity_ratio": 0.95,
            "max_aa_eps": 0.03,
            "inconclusive_fails_closed": False,
        }

    def test_median_of_per_pass_ratios_differs_from_ratio_of_medians(self) -> None:
        # Ratios are 1.2 and 1.1 -> median 1.15 (ratio of medians would be 1.7/1.5 = 1.133)
        self.assertAlmostEqual(gate.median_of_ratios([1.0, 2.0], [1.2, 2.2]), 1.15)

    def test_build_vs_build_pass_confirm_fail_boundaries(self) -> None:
        base = [_parsed(100.0, p99=2.0) for _ in range(4)]

        # 1.02x CPU, 1.05x p99 -> PASS
        v_pass = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            base, [_parsed(102.0, p99=2.1) for _ in range(4)], self.fast_rules, aa_eps=0.01,
        )
        self.assertEqual(v_pass.status, "PASS")

        # 1.04x CPU -> CONFIRM initially, FAIL if still 1.04x after confirm passes
        v_conf = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            base, [_parsed(104.0, p99=2.0) for _ in range(4)], self.fast_rules, aa_eps=0.01, confirmed=False,
        )
        self.assertEqual(v_conf.status, "CONFIRM")
        v_conf_fail = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            base, [_parsed(104.0, p99=2.0) for _ in range(4)], self.fast_rules, aa_eps=0.01, confirmed=True,
        )
        self.assertEqual(v_conf_fail.status, "FAIL")

        # 1.06x CPU -> immediate FAIL
        v_fail = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            base, [_parsed(106.0, p99=2.0) for _ in range(4)], self.fast_rules, aa_eps=0.01,
        )
        self.assertEqual(v_fail.status, "FAIL")

    def test_p99_regression_fails_even_when_cpu_passes_and_floor_guards_sub_ms_jitter(self) -> None:
        # 2.0ms -> 2.3ms (+15% > 1.10x and > +0.20ms floor) must FAIL even at 0.95x CPU
        v_p99 = gate.evaluate_matched_cell(
            "pairs-32-q1@20800", "pairs-32-q1", "pairs-q1", "x86-atom", 20800,
            [_parsed(100.0, p99=2.0) for _ in range(4)],
            [_parsed(95.0, p99=2.3) for _ in range(4)],
            self.fast_rules,
        )
        self.assertEqual(v_p99.status, "FAIL")
        self.assertTrue(any("p99_regressed" in r for r in v_p99.reasons))

        # 0.15ms -> 0.30ms (2.0x ratio, but +0.15ms <= 0.20ms floor) must PASS
        v_floor = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            [_parsed(100.0, p99=0.15) for _ in range(4)],
            [_parsed(100.0, p99=0.30) for _ in range(4)],
            self.fast_rules,
        )
        self.assertEqual(v_floor.status, "PASS")

    def test_invalidation_flag_overrides_good_numbers(self) -> None:
        base = [_parsed(100.0) for _ in range(4)]
        cand = [_parsed(80.0), _parsed(80.0), _parsed(80.0, valid=False, reasons=["dropped_by_window"]), _parsed(80.0)]
        v = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500, base, cand, self.fast_rules
        )
        self.assertEqual(v.status, "INVALID")
        self.assertIn("cand:dropped_by_window", v.reasons)
        status, code = gate.overall_verdict([v], inconclusive_fails_closed=False)
        self.assertEqual((status, code), ("FAIL", 1))

    def test_aa_noise_above_3pct_is_inconclusive_and_fails_closed_on_release(self) -> None:
        # Clean A/A (~1%) passes epsilon check
        clean_aa = gate.compute_aa_epsilon([100.0, 101.0, 99.5, 100.2, 100.8, 99.7],
                                           [100.5, 100.2, 100.1, 99.8, 100.3, 100.4], "p4")
        self.assertTrue(clean_aa.acceptable)
        self.assertLessEqual(clean_aa.eps_aa, 0.03)

        # Bimodal A/A (like Atom 4:1@15k: 0.92..1.13) exceeds 3%
        noisy_aa = gate.compute_aa_epsilon([100.0, 100.0, 100.0, 100.0, 100.0, 100.0],
                                           [92.0, 94.0, 101.0, 109.0, 112.0, 113.0], "p4")
        self.assertFalse(noisy_aa.acceptable)
        self.assertGreater(noisy_aa.eps_aa, 0.03)

        # Even if cand looks identical to base, eps_AA > 3% MUST return INCONCLUSIVE, never PASS
        base = [_parsed(100.0) for _ in range(4)]
        cand = [_parsed(100.0) for _ in range(4)]
        v = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            base, cand, self.fast_rules, aa_eps=noisy_aa.eps_aa,
        )
        self.assertEqual(v.status, "INCONCLUSIVE")
        # Release/full/pgo-release/stop-rule fail closed (exit 1); fast never passes (exit 2)
        self.assertEqual(gate.overall_verdict([v], inconclusive_fails_closed=True), ("INCONCLUSIVE", 1))
        self.assertEqual(gate.overall_verdict([v], inconclusive_fails_closed=False), ("INCONCLUSIVE", 2))

    def test_stop_rule_enforced_per_cell_never_aggregated(self) -> None:
        stop_rules = {"mode": "stop_rule", "max_mosquitto_ratio": 1.50, "max_p99_ratio": 1.10, "p99_floor_ms": 0.20, "max_aa_eps": 0.03}
        passing_cells = [
            gate.evaluate_stop_rule_cell(
                f"shape-{i}@10000", f"shape-{i}", "pairs-q1", "x86-atom", 10000,
                [_parsed(50.0) for _ in range(6)],
                [_parsed(45.0) for _ in range(6)],  # 0.90x Mosquitto
                stop_rules,
            )
            for i in range(5)
        ]
        # One single cell at 1.55x Mosquitto (average across 6 cells would be 1.01x!)
        failing_cell = gate.evaluate_stop_rule_cell(
            "pairs-32-q1@21000", "pairs-32-q1", "pairs-q1", "x86-atom", 21000,
            [_parsed(50.0) for _ in range(6)],
            [_parsed(77.5) for _ in range(6)],  # 1.55x > 1.50x
            stop_rules,
        )
        self.assertTrue(all(c.status == "PASS" for c in passing_cells))
        self.assertEqual(failing_cell.status, "FAIL")
        self.assertEqual(
            gate.overall_verdict([*passing_cells, failing_cell], inconclusive_fails_closed=True),
            ("FAIL", 1),
        )

    def test_capacity_gate_sustainability_and_thresholds(self) -> None:
        good_step = gate.parse_driver_row(_make_v2_pairs_row(delivered=10000, scheduled=10000, p99=12.0))
        slow_step = gate.parse_driver_row(_make_v2_pairs_row(delivered=10000, scheduled=10000, p99=55.0))
        drop_step = gate.parse_driver_row(_make_v2_pairs_row(delivered=9500, scheduled=10000, p99=10.0))
        sat_gen = gate.parse_driver_row(_make_v2_pairs_row(delivered=10000, scheduled=10000, p99=5.0, gen_util=0.80))
        self.assertTrue(gate.is_capacity_step_sustainable(good_step))
        self.assertFalse(gate.is_capacity_step_sustainable(slow_step))
        self.assertFalse(gate.is_capacity_step_sustainable(drop_step))
        self.assertFalse(gate.is_capacity_step_sustainable(sat_gen))

        v_ok = gate.evaluate_capacity_cell("cap-pairs-32-q1", "pairs-q1", "x86-atom", [50000.0], [48000.0], self.fast_rules)
        v_bad = gate.evaluate_capacity_cell("cap-pairs-32-q1", "pairs-q1", "x86-atom", [50000.0], [47000.0], self.fast_rules)
        self.assertEqual(v_ok.status, "PASS")   # 0.96 >= 0.95
        self.assertEqual(v_bad.status, "FAIL")  # 0.94 < 0.95

        pgo_rules = {**self.fast_rules, "min_capacity_ratio": 1.00}
        v_pgo_bad = gate.evaluate_capacity_cell("cap-pairs-32-q1", "pairs-q1", "x86-atom", [50000.0], [49500.0], pgo_rules)
        self.assertEqual(v_pgo_bad.status, "FAIL")  # 0.99 < 1.00

    def test_report_json_and_markdown_rendering(self) -> None:
        v1 = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500,
            [_parsed(100.0, p99=1.2) for _ in range(4)],
            [_parsed(101.0, p99=1.25) for _ in range(4)],
            self.fast_rules, aa_eps=0.01,
        )
        v2 = gate.evaluate_capacity_cell("cap-pairs-32-q1", "pairs-q1", "x86-atom", [50000.0], [51000.0], self.fast_rules)
        rep = gate.build_report_dict(
            profile="fast", host_class="x86-atom", base="./base", cand="./cand", mosquitto="",
            rules=self.fast_rules, verdicts=[v1, v2], raw_runs=[], inconclusive_fails_closed=False,
        )
        encoded = json.dumps(rep)
        self.assertEqual(json.loads(encoded)["overall_status"], "PASS")
        md = gate.render_markdown_report(rep)
        self.assertIn("Tier 1 — Matched-Rate Verdicts", md)
        self.assertIn("Tier 2 — Capacity Gate", md)
        self.assertIn("pairs-4-q1@12500", md)
        self.assertIn("cap-pairs-32-q1", md)

    def test_effective_window_mismatch_invalidates_comparison(self) -> None:
        base = [_parsed(50.0, eff_win=64) for _ in range(4)]
        cand = [_parsed(50.0, eff_win=256) for _ in range(4)]
        v = gate.evaluate_matched_cell(
            "pairs-4-q1@12500", "pairs-4-q1", "pairs-q1", "x86-atom", 12500, base, cand, self.fast_rules
        )
        self.assertEqual(v.status, "INVALID")
        self.assertTrue(any("effective_window_mismatch" in r for r in v.reasons))


class RunnerReviewInvariants(unittest.TestCase):
    def test_one_invalid_row_does_not_change_campaign_summary_medians_or_ranges(self) -> None:
        valid_rows = [
            {**_make_v2_pairs_row(cpu_s=c * 15000 / 1e6), "case_name": "4:1:3000", "mode": "volatile", "target": "cand"}
            for c in (40.0, 42.0, 44.0)
        ]
        bad_row = {
            **_make_v2_pairs_row(cpu_s=999.0 * 15000 / 1e6, valid=False, invalid_reasons=["dropped_by_window"]),
            "case_name": "4:1:3000", "mode": "volatile", "target": "cand",
        }
        s_clean, _ = camp.summarize_rows(valid_rows)
        s_with_bad, _ = camp.summarize_rows([*valid_rows, bad_row])
        self.assertEqual(s_clean[0]["metrics"], s_with_bad[0]["metrics"])
        self.assertEqual(s_with_bad[0]["valid_runs"], 3)
        self.assertEqual(s_with_bad[0]["invalid_runs"], 1)
        self.assertEqual(s_with_bad[0]["invalid_reasons"], ["dropped_by_window"])

    def test_campaign_summary_refuses_unversioned_and_mixed_schema_versions(self) -> None:
        v2_row = {**_make_v2_pairs_row(), "case_name": "4:1:3000", "mode": "volatile", "target": "cand"}
        v1_row = {
            "case_name": "4:1:3000", "mode": "volatile", "target": "base",
            "scheduled": 15000, "submitted": 15000, "acked_refused": 0,
            "delivered_after_drain": 15000, "delivered_mps": 3000.0,
            "deliv_ms": [0.4, 0.8, 1.2], "broker_cpu_s": 0.6, "generator_cpu_s": 0.1,
        }
        with self.assertRaises(ValueError):
            camp.summarize_rows([v1_row])  # missing schema_version refused by default
        with self.assertRaises(ValueError):
            camp.summarize_rows([v1_row, v2_row], allow_legacy_v1=True)  # mixing versions ALWAYS refused

    def test_campaign_summary_flags_cross_target_effective_window_mismatch(self) -> None:
        r_mosq = {**_make_v2_pairs_row(eff_win=64), "case_name": "4:1:3000", "mode": "mosquitto", "target": "mosquitto"}
        r_mq = {**_make_v2_pairs_row(eff_win=256), "case_name": "4:1:3000", "mode": "volatile", "target": "mqttiumd"}
        _, warnings = camp.summarize_rows([r_mosq, r_mq])
        self.assertTrue(any("WINDOW_MISMATCH" in w for w in warnings))

    def test_compat_0050_preserves_exact_historical_defaults(self) -> None:
        p50 = rb.resolve_pairs_profile_params(compat_0050=True)
        self.assertEqual((p50["send_window"], p50["mosquitto_max_inflight"], p50["warmup_ms"]), (64, 64, 0))
        m50 = rm.resolve_matrix_profile_params(compat_0050=True)
        self.assertEqual(
            (m50["send_window"], m50["large_window"], m50["mosquitto_max_inflight"], m50["warmup_ms"], m50["send_connect_rm"]),
            (8, 4, 64, 0, False),
        )

    def test_nanosecond_broker_cpu_clock_source(self) -> None:
        t0, src = rb.process_cpu_with_source(os.getpid())
        sum(range(50_000))
        t1, _ = rb.process_cpu_with_source(os.getpid())
        self.assertIn(src, ("clock_getcpuclockid", "proc_schedstat"))
        self.assertGreater(t1, t0)


_PROC_STAT_A = """cpu  100 0 100 800 0 0 0 0 0 0
cpu0 10 0 10 80 0 0 0 0 0 0
cpu1 10 0 10 80 0 0 0 0 0 0
cpu2 10 0 10 80 0 0 0 0 0 0
cpu3 10 0 10 80 0 0 0 0 0 0
intr 1 2 3
"""
# Over the interval: cpu0 fully busy, cpu1 half busy, cpu2 idle, cpu3 a quarter busy (iowait is idle).
_PROC_STAT_B = """cpu  300 0 200 1200 0 0 0 0 0 0
cpu0 110 0 10 80 0 0 0 0 0 0
cpu1 35 0 35 130 0 0 0 0 0 0
cpu2 10 0 10 180 0 0 0 0 0 0
cpu3 35 0 10 140 15 0 0 0 0 0
intr 1 2 3
"""


def _fake_driver(directory: Path, version_json: str | None) -> Path:
    exe = directory / "fake-driver"
    if version_json is None:
        exe.write_text("#!/bin/sh\necho 'usage: arm64_bench --selftest' >&2\nexit 2\n")
    else:
        exe.write_text(f"#!/bin/sh\n[ \"$1\" = --version ] && echo '{version_json}' && exit 0\nexit 2\n")
    exe.chmod(0o755)
    return exe


class HarnessDefects(unittest.TestCase):
    """The defects found validating generator v2 against real brokers (lot 12, x86 report §3)."""

    # 1. A stale generator binary is never reused.
    def test_pairs_driver_is_rebuilt_into_the_given_directory_from_the_current_source(self) -> None:
        if shutil.which("cc") is None:
            self.skipTest("no C compiler")
        with tempfile.TemporaryDirectory() as td:
            stale = Path(td) / "arm64_bench"
            stale.write_text("#!/bin/sh\necho '{\"selftest\":\"pass\"}'\n")
            stale.chmod(0o755)
            os.utime(stale, (4e9, 4e9))  # newer than the source: the old mtime rule kept it
            exe = rb.ensure_driver(Path(td))
            self.assertEqual(exe.parent, Path(td))
            ident = rb.driver_identity(exe)
            self.assertEqual(ident["schema_version"], rb.EXPECTED_DRIVER_SCHEMA)
            self.assertEqual(ident["source_sha256"], rb.sha256_path(rb.HERE / "arm64_bench.c"))

    def test_matrix_driver_is_built_into_the_given_directory(self) -> None:
        if shutil.which("gcc") is None:
            self.skipTest("no C compiler")
        with tempfile.TemporaryDirectory() as td:
            exe = rm.ensure_driver(Path(td))
            self.assertEqual(exe.parent, Path(td))
            ident = rb.driver_identity(exe)
            self.assertEqual(ident["suite"], "arm64_matrix_bench")
            self.assertEqual(ident["source_sha256"], rb.sha256_path(rb.HERE / "arm64_matrix_bench.c"))

    def test_a_driver_without_the_expected_schema_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            v1 = _fake_driver(Path(td), None)  # a v1 binary has no --version
            with self.assertRaisesRegex(rb.DriverMismatch, "version"):
                rb.driver_identity(v1)
        with tempfile.TemporaryDirectory() as td:
            old = _fake_driver(Path(td), '{"schema_version":1,"suite":"arm64_bench"}')
            with self.assertRaisesRegex(rb.DriverMismatch, "schema"):
                rb.driver_identity(old)
        with tempfile.TemporaryDirectory() as td:
            other = _fake_driver(Path(td), '{"schema_version":2,"suite":"arm64_bench","source_sha256":"' + "0" * 64 + '"}')
            self.assertEqual(rb.driver_identity(other)["schema_version"], 2)
            with self.assertRaisesRegex(rb.DriverMismatch, "not from the current"):
                rb.driver_identity(other, expect_source=rb.HERE / "arm64_bench.c")

    def test_campaign_has_no_shared_default_build_directory(self) -> None:
        args = camp.build_parser().parse_args(["--driver", "pairs", "--target", "a=/bin/true", "--out", "x"])
        self.assertIsNone(args.build_dir)

    # 2. The generator never shares CPUs with the broker unless told to, and then the run is invalid.
    def test_overlapping_or_unpinned_cpu_sets_are_refused_without_override(self) -> None:
        for broker, gen in (("0,1,2", "0"), ("0-2", "2,4"), ("0,1,2", ""), ("", "4,5")):
            with self.assertRaises(rb.CpuOverlapError, msg=(broker, gen)):
                rb.check_cpu_sets(broker, gen, allow_overlap=False)
        self.assertEqual(rb.check_cpu_sets("0,1,2", "4,5", allow_overlap=False), [])
        self.assertEqual(rb.check_cpu_sets("0-2", "4-5", allow_overlap=False), [])
        self.assertEqual(rb.check_cpu_sets("0-2", "1", allow_overlap=True), ["cpu_overlap"])
        self.assertEqual(rb.parse_cpu_list("0-2,5"), {0, 1, 2, 5})

    def test_a_runner_reason_invalidates_the_row_and_is_recorded(self) -> None:
        row = _make_v2_pairs_row()
        rb.apply_runner_validity(row, ["cpu_overlap"], {"cpu_overlap_override": True})
        self.assertFalse(row["valid"])
        self.assertIn("cpu_overlap", row["invalid_reasons"])
        self.assertTrue(row["runner_checks"]["cpu_overlap_override"])
        self.assertEqual(row["runner_invalid_reasons"], ["cpu_overlap"])
        rows = [
            {**_make_v2_pairs_row(), "case_name": "4:1:3000", "mode": "volatile", "target": "t"},
            {**row, "case_name": "4:1:3000", "mode": "volatile", "target": "t"},
        ]
        summaries, _ = camp.summarize_rows(rows)
        self.assertEqual((summaries[0]["valid_runs"], summaries[0]["invalid_runs"]), (1, 1))

    # 3. Host load is acted on, before and during the run.
    def test_busy_cores_from_proc_stat_snapshots(self) -> None:
        a = rb.parse_proc_stat(_PROC_STAT_A)
        b = rb.parse_proc_stat(_PROC_STAT_B)
        self.assertAlmostEqual(rb.busy_cores(a, b), 1.75)
        self.assertAlmostEqual(rb.busy_cores(a, b, exclude={0, 1}), 0.25)

    def test_host_load_before_or_during_the_run_invalidates_it(self) -> None:
        self.assertEqual(rb.host_load_reasons(0.1, 0.05, max_busy=0.5, max_foreign=0.3), [])
        self.assertEqual(rb.host_load_reasons(0.8, 0.05, max_busy=0.5, max_foreign=0.3), ["host_load_pre_run"])
        self.assertEqual(rb.host_load_reasons(0.1, 0.40, max_busy=0.5, max_foreign=0.3), ["host_load_during_run"])
        self.assertEqual(rb.host_load_reasons(None, None, max_busy=0.5, max_foreign=0.3), ["host_load_unmeasured"])

    # 4. Both generators default to the same window and a clamped window is never valid.
    def test_default_windows_are_equal_for_both_generators_and_mosquitto(self) -> None:
        p = rb.resolve_pairs_profile_params()
        m = rm.resolve_matrix_profile_params()
        self.assertEqual(p["send_window"], m["send_window"])
        self.assertEqual(p["send_window"], 8)
        self.assertEqual(p["mosquitto_max_inflight"], p["send_window"])
        self.assertEqual(m["mosquitto_max_inflight"], m["send_window"])

    def test_the_campaign_window_is_the_least_receive_maximum_of_its_brokers(self) -> None:
        self.assertEqual(camp.choose_window({"io2": 8, "io1": 16}, 256), 8)
        self.assertEqual(camp.choose_window({"io2": None}, 8), 8)  # none announced: the default
        self.assertEqual(camp.choose_window({}, 8), 8)

    def test_an_effective_window_below_the_requested_one_invalidates_a_v2_run(self) -> None:
        clamped = {**_make_v2_pairs_row(eff_win=8), "requested_window": 256}
        self.assertEqual(rb.window_reasons(clamped, requested=256, qos=1, compat_0050=False), ["window_clamped"])
        same = {**_make_v2_pairs_row(eff_win=8), "requested_window": 8}
        self.assertEqual(rb.window_reasons(same, requested=8, qos=1, compat_0050=False), [])
        # The historical profile keeps its unequal windows on record without judging them.
        self.assertEqual(rb.window_reasons(clamped, requested=256, qos=1, compat_0050=True), [])
        matrix = {"effective_window_min": 8, "effective_window_max": 8,
                  "effective_large_window_min": 4, "effective_large_window_max": 4, "large_pairs": 2}
        self.assertEqual(
            rb.window_reasons(matrix, requested=8, qos=1, compat_0050=False, requested_large=8),
            ["large_window_clamped"],
        )


class PgoManifestAndFamilyOverlap(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = gate.load_config()
        self.manifest = json.loads(gate.DEFAULT_PGO_MANIFEST.read_text())

    def test_real_pgo_manifest_shares_families_and_has_zero_overlap(self) -> None:
        summary = gate.validate_pgo_manifest(self.manifest, self.cfg)
        self.assertEqual(summary["overlap"], [])
        self.assertGreater(summary["saturation_shapes"], 0)
        self.assertGreater(summary["sub_saturation_shapes"], 0)
        self.assertEqual(
            set(summary["trained_families"]) & set(summary["held_out_families"]),
            set(),
        )
        # Every held-out family in perf_gate_shapes.json is gated by pgo-release
        points, _, _ = gate.expand_profile_points(self.cfg, "pgo-release", "x86-atom")
        gated_families = {p.family for p in points}
        self.assertEqual(gated_families, set(self.cfg["pgo_families"]["held_out"]))

    def test_family_overlap_between_training_manifest_and_held_out_gate_fails(self) -> None:
        for held_fam in ("slow-sub", "idle-heavy", "churn", "mixed-payload", "log-restart"):
            broken = copy.deepcopy(self.manifest)
            broken["training"][0]["family"] = held_fam
            with self.assertRaisesRegex(ValueError, "PGO family overlap"):
                gate.validate_pgo_manifest(broken, self.cfg)

    def test_undeclared_family_and_uncovered_held_out_family_fail(self) -> None:
        broken_m = copy.deepcopy(self.manifest)
        broken_m["training"][0]["family"] = "unlisted-family"
        with self.assertRaisesRegex(ValueError, "undeclared family"):
            gate.validate_pgo_manifest(broken_m, self.cfg)

        broken_cfg = copy.deepcopy(self.cfg)
        broken_cfg["pgo_families"]["held_out"].append("uncovered-family")
        with self.assertRaisesRegex(ValueError, "without any Tier-1 gate shape"):
            gate.validate_pgo_manifest(self.manifest, broken_cfg)

    def test_disguised_held_out_case_or_idle_flag_in_training_argv_fails(self) -> None:
        # Sneaking a held-out matrix case under a training family label must fail
        broken_case = copy.deepcopy(self.manifest)
        for entry in broken_case["training"]:
            if entry["family"] == "fanout":
                entry["runs"][0]["argv"] = [
                    a.replace("fanout-1x16-q1", "mixed-256b-64k@20000") for a in entry["runs"][0]["argv"]
                ]
                break
        with self.assertRaisesRegex(ValueError, "PGO family overlap"):
            gate.validate_pgo_manifest(broken_case, self.cfg)

        # Sneaking --idle-conns under a pairs training family must fail
        broken_idle = copy.deepcopy(self.manifest)
        broken_idle["training"][0]["runs"][0]["argv"].extend(["--idle-conns", "500"])
        with self.assertRaisesRegex(ValueError, "idle-heavy"):
            gate.validate_pgo_manifest(broken_idle, self.cfg)

    def test_manifest_without_sub_saturation_shapes_fails(self) -> None:
        sat_only = copy.deepcopy(self.manifest)
        for entry in sat_only["training"]:
            entry["regime"] = "saturation"
        with self.assertRaisesRegex(ValueError, "sub-saturation"):
            gate.validate_pgo_manifest(sat_only, self.cfg)

    def test_cli_validate_pgo_passes_clean_and_fails_on_overlap(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = gate.main(["--validate-pgo"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertEqual(parsed["overlap"], [])

        with tempfile.TemporaryDirectory() as td:
            bad_path = Path(td) / "bad-manifest.json"
            bad = copy.deepcopy(self.manifest)
            bad["training"][0]["family"] = "slow-sub"
            bad_path.write_text(json.dumps(bad))
            err = io.StringIO()
            with redirect_stderr(err):
                rc_bad = gate.main(["--validate-pgo", "--pgo-manifest", str(bad_path)])
            self.assertEqual(rc_bad, 1)
            self.assertIn("PGO family overlap", err.getvalue())


class PgoReleaseVerdictsAndArtifact(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = gate.load_config()
        self.manifest = json.loads(gate.DEFAULT_PGO_MANIFEST.read_text())
        self.points, self.ramps, self.prof = gate.expand_profile_points(
            self.cfg, "pgo-release", "x86-atom"
        )
        self.rules = self.prof["rules"]

    def test_pgo_release_passes_when_all_held_out_families_within_cpu_p99_and_capacity(self) -> None:
        verdicts: list[gate.CellVerdict] = []
        for pt in self.points:
            base = [_parsed(100.0, p99=2.0) for _ in range(6)]
            cand = [_parsed(102.5, p99=2.0) for _ in range(6)]  # 1.025 <= 1.03, p99 equal
            verdicts.append(
                gate.evaluate_matched_cell(
                    pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
                    base, cand, self.rules, aa_eps=0.015,
                )
            )
        for ramp in self.ramps:
            verdicts.append(
                gate.evaluate_capacity_cell(
                    ramp.ramp_id, ramp.family, ramp.host_class,
                    [40000.0, 40000.0], [40500.0, 40500.0], self.rules,
                )
            )
        self.assertTrue(all(v.status == "PASS" for v in verdicts))
        self.assertEqual(
            gate.overall_verdict(verdicts, inconclusive_fails_closed=self.rules["inconclusive_fails_closed"]),
            ("PASS", 0),
        )

    def test_pgo_release_cpu_above_103_fails_immediately_without_confirm(self) -> None:
        pt = self.points[0]
        base = [_parsed(100.0, p99=2.0) for _ in range(6)]
        cand = [_parsed(103.5, p99=1.9) for _ in range(6)]  # 1.035 > 1.03
        v = gate.evaluate_matched_cell(
            pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
            base, cand, self.rules, aa_eps=0.01, confirmed=False,
        )
        self.assertEqual(v.status, "FAIL")
        self.assertTrue(any("cpu_regressed" in r for r in v.reasons))
        self.assertEqual(
            gate.overall_verdict([v], inconclusive_fails_closed=self.rules["inconclusive_fails_closed"]),
            ("FAIL", 1),
        )

    def test_pgo_release_fails_on_worse_p99_even_when_cpu_is_much_faster(self) -> None:
        pt = self.points[0]
        # 5.0ms -> 5.35ms (+7%, passes fast/full's 1.10x, fails pgo-release's 1.05x)
        base = [_parsed(100.0, p99=5.0) for _ in range(6)]
        cand = [_parsed(85.0, p99=5.35) for _ in range(6)]
        v = gate.evaluate_matched_cell(
            pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
            base, cand, self.rules, aa_eps=0.01,
        )
        self.assertEqual(v.status, "FAIL")
        self.assertTrue(any("p99_regressed" in r for r in v.reasons))
        self.assertEqual(
            gate.overall_verdict([v], inconclusive_fails_closed=self.rules["inconclusive_fails_closed"]),
            ("FAIL", 1),
        )

    def test_pgo_release_inconclusive_and_uncalibrated_aa_fail_closed(self) -> None:
        pt = self.points[0]
        base = [_parsed(100.0, p99=2.0) for _ in range(6)]
        cand = [_parsed(85.0, p99=1.5) for _ in range(6)]  # great numbers, noisy A/A

        v_noisy = gate.evaluate_matched_cell(
            pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
            base, cand, self.rules, aa_eps=0.045,
        )
        self.assertEqual(v_noisy.status, "INCONCLUSIVE")
        self.assertEqual(
            gate.overall_verdict([v_noisy], inconclusive_fails_closed=self.rules["inconclusive_fails_closed"]),
            ("INCONCLUSIVE", 1),
        )

        # Unacceptable A/A entry with eps_aa=None (0 valid pairs) must NOT be skipped
        aa_bad = {pt.point_id: {"eps_aa": None, "acceptable": False}}
        eps, reason = gate.resolve_aa_eps(aa_bad, pt.point_id)
        self.assertIsNone(eps)
        self.assertEqual(reason, "aa_calibration_unacceptable")
        v_uncal = gate.evaluate_matched_cell(
            pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
            base, cand, self.rules, aa_eps=eps, aa_uncalibrated_reason=reason,
        )
        self.assertEqual(v_uncal.status, "INCONCLUSIVE")
        self.assertEqual(
            gate.overall_verdict([v_uncal], inconclusive_fails_closed=self.rules["inconclusive_fails_closed"]),
            ("INCONCLUSIVE", 1),
        )

        # Missing point in a non-empty --aa-file must also be INCONCLUSIVE -> fail closed
        eps_m, reason_m = gate.resolve_aa_eps({"other@1000": {"eps_aa": 0.01, "acceptable": True}}, pt.point_id)
        self.assertIsNone(eps_m)
        self.assertEqual(reason_m, "aa_point_missing")

    def test_pgo_artifact_provenance_verification_and_gate_result_recording(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            art = root / "pgo-out"
            art.mkdir()
            base_bin = root / "mqttiumd-normal"
            pgo_bin = art / "mqttiumd"
            prof_file = art / "merged.profdata"
            man_file = art / "manifest.json"
            shapes_file = art / "perf_gate_shapes.json"
            tc_file = art / "toolchain.txt"

            base_bin.write_bytes(b"normal-dist-elf-bytes")
            pgo_bin.write_bytes(b"pgo-dist-elf-bytes")
            prof_file.write_bytes(b"fake-llvm-profdata-payload")
            man_file.write_text(gate.DEFAULT_PGO_MANIFEST.read_text())
            shapes_file.write_text(gate.DEFAULT_CONFIG.read_text())
            tc_text = "rustc 1.97.0 (pinned)\ncargo 1.97.0\nLLVM version 22.1.6\n"
            tc_file.write_text(tc_text)

            rev = "0123456789abcdef0123456789abcdef01234567"
            prov = {
                "schema": "mqttiumd-pgo-provenance/1",
                "revision": rev,
                "dirty": False,
                "toolchain": tc_text,
                "sha256": {
                    "mqttiumd": gate.sha256_file(pgo_bin),
                    "merged.profdata": gate.sha256_file(prof_file),
                    "manifest.json": gate.sha256_file(man_file),
                    "perf_gate_shapes.json": gate.sha256_file(shapes_file),
                },
            }
            (art / "PROVENANCE.json").write_text(json.dumps(prov, indent=2) + "\n")

            meta = gate.inspect_pgo_artifact(
                art,
                cand_path=pgo_bin,
                base_path=base_bin,
                manifest_path=man_file,
                gate_cfg_path=shapes_file,
                base_revision=rev,
            )
            self.assertTrue(meta["same_revision_verified"])
            self.assertEqual(meta["profile_sha256"], prov["sha256"]["merged.profdata"])
            self.assertEqual(meta["manifest_sha256"], prov["sha256"]["manifest.json"])
            self.assertEqual(meta["toolchain"], tc_text.strip())

            pt = self.points[0]
            v_pass = gate.evaluate_matched_cell(
                pt.point_id, pt.shape_id, pt.family, pt.host_class, pt.offered_rate,
                [_parsed(100.0, p99=2.0) for _ in range(6)],
                [_parsed(92.0, p99=1.8) for _ in range(6)],
                self.rules, aa_eps=0.01,
            )
            fam_summary = gate.validate_pgo_manifest(self.manifest, self.cfg)
            report = gate.build_report_dict(
                profile="pgo-release", host_class="x86-atom",
                base=str(base_bin), cand=str(pgo_bin), mosquitto="",
                rules=self.rules, verdicts=[v_pass], raw_runs=[],
                inconclusive_fails_closed=True,
                pgo_artifact=meta, pgo_families_checked=fam_summary,
            )
            g_json, g_md = gate.write_pgo_gate_result(art, meta, report, fam_summary)
            self.assertEqual(g_json, art / "GATE_RESULT.json")
            self.assertEqual(g_md, art / "GATE_RESULT.md")

            rec = json.loads(g_json.read_text())
            self.assertEqual(rec["schema"], gate.PGO_GATE_RESULT_SCHEMA)
            self.assertEqual(rec["revision"], rev)
            self.assertTrue(rec["same_revision_verified"])
            self.assertEqual(rec["profile_sha256"], prov["sha256"]["merged.profdata"])
            self.assertEqual(rec["manifest_sha256"], prov["sha256"]["manifest.json"])
            self.assertEqual(rec["toolchain"], tc_text.strip())
            self.assertEqual(rec["families_checked"]["overlap"], [])
            self.assertEqual(rec["gate_result"]["overall_status"], "PASS")
            self.assertEqual(rec["gate_result"]["exit_code"], 0)

            md_text = g_md.read_text()
            self.assertIn(prov["sha256"]["merged.profdata"], md_text)
            self.assertIn(prov["sha256"]["manifest.json"], md_text)
            self.assertIn("rustc 1.97.0 (pinned)", md_text)

            # Revision mismatch must fail closed
            with self.assertRaisesRegex(ValueError, "same revision"):
                gate.inspect_pgo_artifact(
                    art, cand_path=pgo_bin, base_path=base_bin,
                    manifest_path=man_file, gate_cfg_path=shapes_file,
                    base_revision="deadbeef" * 5,
                )

            # Identical base and cand binaries must fail closed
            with self.assertRaisesRegex(ValueError, "identical"):
                gate.inspect_pgo_artifact(
                    art, cand_path=pgo_bin, base_path=pgo_bin,
                    manifest_path=man_file, gate_cfg_path=shapes_file,
                    base_revision=rev,
                )

            # Tampered merged.profdata must fail closed
            prof_file.write_bytes(b"tampered-profile")
            with self.assertRaisesRegex(ValueError, "merged.profdata sha256 mismatch"):
                gate.inspect_pgo_artifact(
                    art, cand_path=pgo_bin, base_path=base_bin,
                    manifest_path=man_file, gate_cfg_path=shapes_file,
                    base_revision=rev,
                )


class SingleOwnerPgoAndPeerCost(unittest.TestCase):
    """One PGO build trained on both runtimes, a held-out single-owner cell, and peer cost beside broker CPU."""

    def setUp(self) -> None:
        self.cfg = gate.load_config()
        self.manifest = json.loads(gate.DEFAULT_PGO_MANIFEST.read_text())

    def _single_owner_pairs_entry(self, manifest: dict) -> dict:
        for entry in manifest["training"]:
            if entry["io_mode"] == "single-owner" and "pairs" in entry["runs"][0]["argv"]:
                return entry
        raise AssertionError("no single-owner pairs training shape")

    def test_real_manifest_trains_both_runtimes_and_covers_the_single_owner_loop(self) -> None:
        summary = gate.validate_pgo_manifest(self.manifest, self.cfg)
        self.assertEqual(summary["io_modes"], ["single-owner", "threaded"])
        self.assertIn("so-pairs-4-q1", summary["held_out_cells"])
        self.assertTrue(summary["profile_coverage"]["single-owner"])
        for entry in self.manifest["training"]:
            for run in entry["runs"]:
                io = gate._argv_value(run["argv"], "--io-threads")
                self.assertEqual(io == "0", entry["io_mode"] == "single-owner", entry["id"])

    def test_pgo_release_judges_the_single_owner_cell_under_io_threads_0(self) -> None:
        points, _, _ = gate.expand_profile_points(self.cfg, "pgo-release", "x86-atom")
        so = [p for p in points if p.shape_id == "so-pairs-4-q1"]
        self.assertEqual([p.point_id for p in so], ["so-pairs-4-q1@5000"])
        self.assertEqual(so[0].params["io_threads"], 0)
        self.assertEqual((so[0].params["pairs"], so[0].params["qos"], so[0].params["payload_bytes"]), (4, 1, 256))
        self.assertNotIn("description", so[0].params)

    def test_training_the_held_out_single_owner_cell_at_any_rate_fails(self) -> None:
        for cases in ("4:1:5000", "4:1:9000", "2:1:2000,4:1:300000"):
            broken = copy.deepcopy(self.manifest)
            entry = self._single_owner_pairs_entry(broken)
            argv = entry["runs"][0]["argv"]
            argv[argv.index("--cases") + 1] = cases
            argv[argv.index("--payload") + 1] = "256"
            with self.assertRaisesRegex(ValueError, "PGO held-out cell"):
                gate.validate_pgo_manifest(broken, self.cfg)
        # The same pairs and QoS with another payload, or under the threaded runtime, is another cell.
        other = copy.deepcopy(self.manifest)
        argv = self._single_owner_pairs_entry(other)["runs"][0]["argv"]
        argv[argv.index("--cases") + 1] = "4:1:5000"
        argv[argv.index("--payload") + 1] = "1024"
        gate.validate_pgo_manifest(other, self.cfg)
        self.assertEqual(gate.training_argv_cells(["--driver", "pairs", "--cases", "4:1:4000"]), [(2, 4, 1, 256)])

    def test_io_mode_must_match_the_argv_and_be_declared(self) -> None:
        broken = copy.deepcopy(self.manifest)
        argv = self._single_owner_pairs_entry(broken)["runs"][0]["argv"]
        argv[argv.index("--io-threads") + 1] = "2"
        with self.assertRaisesRegex(ValueError, "lacks --io-threads 0"):
            gate.validate_pgo_manifest(broken, self.cfg)
        broken = copy.deepcopy(self.manifest)
        broken["training"][0]["runs"][0]["argv"] = [
            "0" if a == "2" and i and broken["training"][0]["runs"][0]["argv"][i - 1] == "--io-threads" else a
            for i, a in enumerate(broken["training"][0]["runs"][0]["argv"])
        ]
        with self.assertRaisesRegex(ValueError, "threaded but its argv runs --io-threads 0"):
            gate.validate_pgo_manifest(broken, self.cfg)
        broken = copy.deepcopy(self.manifest)
        del broken["training"][0]["io_mode"]
        with self.assertRaisesRegex(ValueError, "invalid io_mode"):
            gate.validate_pgo_manifest(broken, self.cfg)

    def test_single_owner_training_requires_loop_coverage_and_a_gated_mode_requires_training(self) -> None:
        broken = copy.deepcopy(self.manifest)
        del broken["profile_coverage"]
        with self.assertRaisesRegex(ValueError, "without a single-owner profile_coverage"):
            gate.validate_pgo_manifest(broken, self.cfg)
        broken = copy.deepcopy(self.manifest)
        broken["profile_coverage"]["single-owner"] = []
        with self.assertRaisesRegex(ValueError, "profile_coverage"):
            gate.validate_pgo_manifest(broken, self.cfg)
        threaded_only = copy.deepcopy(self.manifest)
        threaded_only["training"] = [e for e in threaded_only["training"] if e["io_mode"] == "threaded"]
        for entry in threaded_only["training"]:
            entry["weight"] = 1
        threaded_only["training"][0]["weight"] += 100 - len(threaded_only["training"])
        del threaded_only["profile_coverage"]
        with self.assertRaisesRegex(ValueError, "gates io mode 'single-owner'"):
            gate.validate_pgo_manifest(threaded_only, self.cfg)

    def test_shape_io_threads_overrides_the_run_runtime(self) -> None:
        self.assertEqual(gate.with_io_threads(["--io-threads", "2", "--x"], 0), ["--io-threads", "0", "--x"])
        self.assertEqual(gate.with_io_threads(["--io-threads=1"], 0), ["--io-threads", "0"])
        bad = copy.deepcopy(self.cfg)
        next(s for s in bad["tier1_shapes"] if s["id"] == "so-pairs-4-q1")["tls"] = True
        with self.assertRaisesRegex(ValueError, "single-owner"):
            gate.validate_config(bad)

    def test_generator_cpu_and_puback_latency_reach_the_cell_and_report(self) -> None:
        row = _make_v2_pairs_row(cpu_s=0.75, window_deliveries=15000)
        row["ack_ms"] = [0.21, 0.23, 0.24, 0.27]
        p = gate.parse_driver_row(row)
        self.assertAlmostEqual(p.generator_cpu_us_per_delivery, 60.0)  # 0.90 s / 15000
        self.assertAlmostEqual(p.puback_p50_ms, 0.21)
        self.assertAlmostEqual(p.puback_p99_ms, 0.24)
        nagle = dict(row, ack_ms=[0.90, 0.91, 0.92, 1.67], generator_cpu_window_s=1.5)
        q = gate.parse_driver_row(nagle)
        rules = self.cfg["profiles"]["stop-rule"]["rules"]
        v = gate.evaluate_stop_rule_cell("c", "s", "f", "x86-atom", 5000, [q], [p], rules)
        self.assertAlmostEqual(v.gen_cpu_base_us, 100.0)
        self.assertAlmostEqual(v.gen_cpu_cand_us, 60.0)
        self.assertAlmostEqual(v.puback_p99_base_ms, 0.92)
        self.assertAlmostEqual(v.puback_p50_cand_ms, 0.21)
        m = gate.evaluate_matched_cell("c", "s", "f", "x86-atom", 5000, [p], [q], rules)
        self.assertAlmostEqual(m.gen_cpu_cand_us, 100.0)
        report = gate.build_report_dict(
            profile="stop-rule", host_class="x86-atom", base="a", cand="b", mosquitto="m",
            rules=rules, verdicts=[v, m], raw_runs=[],
        )
        text = gate.render_markdown_report(report)
        self.assertIn("PUBACK p99", text)
        self.assertIn("100.00→60.00", text)
        self.assertIn("0.92→0.24", text)
        matrix = {"deliv_fast_ms": [0.4, 0.8, 1.2, 1.8], "ack_fast_ms": [0.3, 0.5, 0.7, 0.9], "schema_version": 2,
                  "window_deliveries": 100, "generator_cpu_window_s": 0.01}
        self.assertAlmostEqual(gate.parse_driver_row(matrix).puback_p99_ms, 0.7)
        self.assertAlmostEqual(gate.parse_driver_row(matrix).generator_cpu_us_per_delivery, 100.0)

    def test_puback_p99_regression_fails_a_matched_cell_with_the_delivery_tolerance(self) -> None:
        rules = self.cfg["profiles"]["pgo-release"]["rules"]  # max_p99_ratio 1.05, floor 0.20 ms

        def run(ack_p99: float) -> gate.ParsedRun:
            row = _make_v2_pairs_row(cpu_s=0.75, window_deliveries=15000)
            row["ack_ms"] = [0.19, 0.22, ack_p99, ack_p99 + 0.1]
            return gate.parse_driver_row(row)

        base = [run(0.26)] * 3
        ok = gate.evaluate_matched_cell("c", "s", "f", "x86-atom", 5000, base, [run(0.45)] * 3, rules)
        self.assertEqual(ok.status, "PASS")  # 0.45 <= 0.26 + 0.20
        bad = gate.evaluate_matched_cell("c", "s", "f", "x86-atom", 5000, base, [run(0.50)] * 3, rules)
        self.assertEqual(bad.status, "FAIL")
        self.assertTrue(any(r.startswith("puback_p99_regressed:0.500ms") for r in bad.reasons), bad.reasons)
        # Delivery p99 unchanged in both: only the acknowledgement path regressed.
        self.assertEqual(bad.p99_base_ms, bad.p99_cand_ms)
        # QoS 0 or tool rows without PUBACK figures are not judged on it.
        no_ack = [_parsed(50.0)] * 3
        self.assertEqual(gate.evaluate_matched_cell("c", "s", "f", "x86-atom", 5000, no_ack, no_ack, rules).status, "PASS")

    def test_campaign_figures_carry_generator_cpu_and_puback(self) -> None:
        row = dict(_make_v2_pairs_row(cpu_s=0.75, window_deliveries=15000), ack_ms=[0.2, 0.3, 0.4, 0.5])
        f = camp.figures(row)
        self.assertAlmostEqual(f["gen_cpu_us_per_delivery"], 60.0)
        self.assertAlmostEqual(f["puback_p50_ms"], 0.2)
        self.assertAlmostEqual(f["puback_p99_ms"], 0.4)
        self.assertAlmostEqual(f["broker_cpu_us_per_delivery"], 50.0)

    def test_mosquitto_runs_with_tcp_nodelay_in_both_runners(self) -> None:
        for module in (rb, rm):
            text = Path(module.__file__).read_text()
            self.assertIn("set_tcp_nodelay true", text, module.__name__)


if __name__ == "__main__":
    unittest.main()
