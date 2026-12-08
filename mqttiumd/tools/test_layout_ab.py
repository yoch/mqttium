#!/usr/bin/env python3
"""Broker-free unit tests of tools/arm64_bench/layout_ab.py: the relink arguments, the parsing of
`perf stat --per-thread` output, per-thread metrics per delivery and the decision rule."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent / "arm64_bench"))
import layout_ab as lab


class RelinkArguments(unittest.TestCase):
    def test_output_replaced_and_shuffle_seeded(self) -> None:
        args = lab.relink_arguments(["a.o", "-o", "/x/mqttiumd-123", "-lc"], Path("/o/s101"), 101, Path("/gcc-ld"))
        self.assertEqual(args[:4], ["a.o", "-o", "/o/s101", "-lc"])
        self.assertIn("-fuse-ld=lld", args)
        self.assertIn("-B/gcc-ld", args)
        self.assertIn("-Wl,--shuffle-sections=.text.*=101", args)

    def test_seed_zero_refused(self) -> None:
        # lld draws a random seed for 0: the layout would not be reproducible.
        with self.assertRaises(SystemExit):
            lab.relink_arguments(["-o", "x"], Path("y"), 0, Path("/g"))

    def test_no_output_refused(self) -> None:
        with self.assertRaises(SystemExit):
            lab.relink_arguments(["a.o"], Path("y"), 1, Path("/g"))


class PerfParsing(unittest.TestCase):
    TEXT = (
        "# started on Mon Dec  7 10:00:00 2026\n\n"
        "s101-100,5000,,instructions:u,600,100.00,,\n"
        "mqttiumd-io-0-102,7000,,instructions:u,600,100.00,,\n"
        "s101-100,900,,instructions:k,600,100.00,,\n"
        "mqttiumd-io-0-102,<not counted>,,instructions:k,0,0.00,,\n"
    )

    def test_rows(self) -> None:
        rows = lab.parse_perf_per_thread(self.TEXT)
        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[0], {"comm": "s101", "tid": 100, "event": "instructions:u", "count": 5000.0,
                                   "pct": 100.0})
        self.assertEqual(rows[1]["comm"], "mqttiumd-io-0")
        self.assertIsNone(rows[3]["count"])

    def test_roles(self) -> None:
        self.assertEqual(lab.thread_role(100, 100, "anything"), "coord")
        self.assertEqual(lab.thread_role(100, 102, "mqttiumd-io-1"), "io")
        self.assertEqual(lab.thread_role(100, 101, "mqttiumd-accept"), "other")


def row(coord_ms: float, io_ms: list[float], deliveries: int = 1000, insn: float | None = None) -> dict:
    threads = [{"tid": 10, "comm": "b", "cpu_ms_per_s": coord_ms}]
    threads += [{"tid": 20 + i, "comm": f"mqttiumd-io-{i}", "cpu_ms_per_s": v} for i, v in enumerate(io_ms)]
    threads += [{"tid": 30, "comm": "mqttiumd-accept", "cpu_ms_per_s": 0.0}]
    r = {"window_deliveries": deliveries, "broker_threads_window": {"window_s": 2.0, "threads": threads}}
    if insn is not None:
        r["window_probe"] = {"threads": [
            {"tid": 10, "role": "coord", "counts": {"instructions:u": insn, "cycles:u": 2 * insn}},
            {"tid": 20, "role": "io", "counts": {"instructions:u": insn / 2, "cycles:u": insn}},
        ]}
    return r


class Metrics(unittest.TestCase):
    def test_cpu_split_per_delivery(self) -> None:
        m = lab.run_metrics(row(500.0, [100.0, 300.0]))
        # 500 ms/s over 2 s = 1000 ms for 1000 deliveries = 1000 µs per delivery.
        self.assertAlmostEqual(m["coord_us"], 1000.0)
        self.assertAlmostEqual(m["io_us"], 800.0)

    def test_no_io_threads(self) -> None:
        m = lab.run_metrics(row(500.0, []))
        self.assertIsNone(m["io_us"])

    def test_counters_per_delivery(self) -> None:
        m = lab.run_metrics(row(500.0, [100.0], insn=4000.0))
        self.assertAlmostEqual(m["coord_insn_u"], 4.0)
        self.assertAlmostEqual(m["coord_ipc_u"], 0.5)
        self.assertAlmostEqual(m["io_insn_u"], 2.0)


class DecisionRule(unittest.TestCase):
    def test_separated_distributions_are_real(self) -> None:
        a = [100.0, 101.0, 100.5, 99.8, 100.2, 100.9]
        b = [x - 3.0 for x in a]
        c = lab.compare(a, b, dict(enumerate(a)), dict(enumerate(b)))
        self.assertEqual(c["verdict"], "real")
        self.assertEqual(c["same_direction"], 6)
        self.assertLess(c["p"], 0.01)
        self.assertLess(c["delta_pct"], 0)

    def test_identical_distributions_are_within_the_floor(self) -> None:
        a = [100.0, 103.0, 98.0, 101.0, 99.0, 102.0]
        b = [101.0, 99.0, 102.0, 98.0, 103.0, 100.0]
        c = lab.compare(a, b, dict(enumerate(a)), dict(enumerate(b)))
        self.assertEqual(c["verdict"], "within the floor")

    def test_five_of_six_alone_is_not_enough(self) -> None:
        # Medians 2 % apart, five layouts of six in the same direction, but the spreads overlap.
        a = [100.0, 104.0, 96.0, 101.0, 99.0, 108.0]
        b = [98.0, 102.0, 94.0, 99.0, 97.0, 109.0]
        c = lab.compare(a, b, dict(enumerate(a)), dict(enumerate(b)))
        self.assertEqual(c["same_direction"], 5)
        self.assertNotEqual(c["verdict"], "real")

    def test_exact_permutation_p_of_full_separation(self) -> None:
        a = [1.0, 2.0, 3.0]
        b = [10.0, 11.0, 12.0]
        # Two of the twenty splits are as extreme: 2/20.
        self.assertAlmostEqual(lab.permutation_p(a, b), 0.1)


if __name__ == "__main__":
    unittest.main()
