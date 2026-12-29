"""Tests of ``run_loom.py``: its reading of libtest and cargo, and its runs.

Run from the repository root::

    python -B tools/formal/test_run_loom.py

A fake test binary (a script that answers ``--list`` and ``--exact`` as
libtest does) stands for the Loom binary, so no Rust build is needed.
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import run_loom  # noqa: E402

LISTING = """\
auth::pool::loom_tests::loom_auth_pool_stop_wakes_waiting_worker: test
auth::pool::loom_tests::loom_auth_pool_stop_notify_before_stopped_mutant_fails: test
events::line::tests::lines_are_in_order: test
net::loom_tests::loom_read_record_window_always_defers: test
wake::loom_tests::helper_named_loom_but_in_a_module: test

5 tests, 0 benchmarks
"""

FAKE = """\
#!{python}
import sys, time
NAMES = {names!r}
args = sys.argv[1:]
if args == ["--list"]:
    for name in NAMES:
        print(name + ": test")
    sys.exit(0)
name = args[args.index("--exact") + 1]
if "slow" in name:
    time.sleep(30)
panic = " - should panic" if name.endswith("_mutant_fails") else ""
verdict = "FAILED" if "broken" in name else "ok"
print("running 1 test")
print("test " + name + panic + " ... " + verdict)
passed, failed = (0, 1) if verdict == "FAILED" else (1, 0)
print("test result: " + ("FAILED" if failed else "ok") + ". "
      + str(passed) + " passed; " + str(failed) + " failed; 0 ignored; 0 measured")
sys.exit(101 if failed else 0)
"""


def fake_binary(directory: Path, names: list[str]) -> Path:
    path = directory / "mqttiumd-fake"
    path.write_text(FAKE.format(python=sys.executable, names=names), encoding="utf-8")
    path.chmod(0o755)
    return path


class Parsing(unittest.TestCase):
    def test_the_listing_gives_the_loom_harnesses_in_order(self) -> None:
        self.assertEqual(
            run_loom.harnesses(LISTING),
            [
                "auth::pool::loom_tests::loom_auth_pool_stop_wakes_waiting_worker",
                "auth::pool::loom_tests::loom_auth_pool_stop_notify_before_stopped_mutant_fails",
                "net::loom_tests::loom_read_record_window_always_defers",
            ],
        )

    def test_a_prefix_selects_by_path_or_by_function_name(self) -> None:
        names = run_loom.harnesses(LISTING)
        self.assertEqual(run_loom.select(names, ["net::"]), [names[2]])
        self.assertEqual(run_loom.select(names, ["loom_auth_pool_stop_n"]), [names[1]])
        self.assertEqual(run_loom.select(names, []), names)

    def test_libtest_verdicts_are_read_as_given(self) -> None:
        name = "a::loom_x"
        ok = f"test {name} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;"
        self.assertEqual(run_loom.judge(name, 0, ok), (False, "ok"))
        mutant = (
            f"test {name} - should panic ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;"
        )
        self.assertEqual(run_loom.judge(name, 0, mutant), (True, "ok"))
        failed = (
            f"test {name} - should panic ... FAILED\n"
            "test result: FAILED. 0 passed; 1 failed; 0 ignored;"
        )
        self.assertEqual(run_loom.judge(name, 101, failed), (True, "FAILED"))
        self.assertEqual(run_loom.judge(name, 0, "running 0 tests\n"), (False, "not run"))
        ignored = f"test {name} ... ignored\ntest result: ok. 0 passed; 0 failed; 1 ignored;"
        self.assertEqual(run_loom.judge(name, 0, ignored), (False, "ignored"))
        # A pass that the process does not confirm is not a pass.
        self.assertEqual(run_loom.judge(name, 134, ok), (False, "FAILED"))

    def test_the_library_alone_is_refused_by_its_guard_only(self) -> None:
        refusal = f"error: {run_loom.GUARD}\n"
        self.assertTrue(run_loom.guarded(101, refusal))
        self.assertFalse(run_loom.guarded(0, ""))
        self.assertFalse(run_loom.guarded(101, "error: another one\n"))
        source = run_loom.CRATE / "src" / "sync.rs"
        self.assertIn(f'compile_error!("{run_loom.GUARD}");', source.read_text(encoding="utf-8"))

    def test_the_test_binary_is_read_from_cargo_messages(self) -> None:
        def artifact(name: str, kind: list[str], test: bool, path: str | None) -> str:
            return json.dumps(
                {
                    "reason": "compiler-artifact",
                    "target": {"name": name, "kind": kind},
                    "profile": {"test": test},
                    "executable": path,
                }
            )

        messages = "\n".join(
            [
                artifact("loom", ["lib"], False, None),
                artifact("mqttiumd", ["lib"], False, None),
                artifact("mqttiumd", ["bin"], True, "/t/debug/deps/mqttiumd_bin-1"),
                artifact("mqttiumd", ["lib"], True, "/t/debug/deps/mqttiumd-2"),
                '{"reason": "build-finished", "success": true}',
            ]
        )
        self.assertEqual(run_loom.executable(messages), Path("/t/debug/deps/mqttiumd-2"))
        self.assertIsNone(run_loom.executable("not json\n"))


class Runs(unittest.TestCase):
    def run_main(self, names: list[str], *args: str) -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as scratch:
            binary = fake_binary(Path(scratch), names)
            out = io.StringIO()
            with (
                mock.patch.object(run_loom, "CRATE", Path(scratch)),
                contextlib.redirect_stdout(out),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                code = run_loom.main(["--binary", str(binary), *args])
            return code, out.getvalue()

    def test_each_harness_runs_alone_and_the_table_lists_it(self) -> None:
        code, out = self.run_main(
            ["m::loom_one", "m::loom_two_mutant_fails", "m::other"], "--bound", "20"
        )
        self.assertEqual(code, 0, out)
        self.assertRegex(out, r"m::loom_one\s+must pass\s+ok\s+\d+\.\d")
        self.assertRegex(out, r"m::loom_two_mutant_fails\s+should panic\s+ok\s+\d+\.\d")
        self.assertNotIn("m::other", out)
        self.assertIn("2 harnesses, 0 not ok", out)

    def test_a_failing_harness_fails_the_run(self) -> None:
        code, out = self.run_main(["m::loom_one", "m::loom_broken"], "--bound", "20")
        self.assertEqual(code, 1)
        self.assertRegex(out, r"m::loom_broken\s+must pass\s+FAILED")
        self.assertIn("2 harnesses, 1 not ok", out)

    def test_a_harness_over_its_bound_is_stopped_and_fails(self) -> None:
        code, out = self.run_main(["m::loom_slow", "m::loom_one"], "--bound", "1")
        self.assertEqual(code, 1)
        self.assertRegex(out, r"m::loom_slow\s+must pass\s+over bound\s+1\.\d")
        self.assertRegex(out, r"m::loom_one\s+must pass\s+ok")

    def test_list_and_prefix(self) -> None:
        code, out = self.run_main(["a::loom_one", "b::loom_two"], "--list", "--prefix", "b::")
        self.assertEqual((code, out), (0, "b::loom_two\n"))
        code, _ = self.run_main(["a::loom_one"], "--list", "--prefix", "z::")
        self.assertEqual(code, 1)

    def test_nothing_runs_under_a_variable_that_bounds_the_search(self) -> None:
        for name in run_loom.EXPLORATION:
            with (
                self.subTest(name),
                mock.patch.dict(run_loom.os.environ, {name: ""}),
                self.assertRaisesRegex(SystemExit, name),
            ):
                self.run_main(["m::loom_one"], "--bound", "20")
        with mock.patch.dict(run_loom.os.environ, {"LOOM_LOG": "trace"}):
            code, _ = self.run_main(["m::loom_one"], "--bound", "20")
        self.assertEqual(code, 0)

    def test_a_run_needs_a_bound(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            run_loom.main(["--binary", "x"])


if __name__ == "__main__":
    unittest.main()
