#!/usr/bin/env python3
"""Run and verify the mqttiumd Loom harness suite (ADR 0072).

Enforces four fail-closed checks:
0. No Loom exploration override is set: Loom 0.7.3 reads the variables in
   ``EXPLORATION_OVERRIDES`` to bound, cut short or resume its search, and a
   harness run under any of them can still report one passing test without
   having explored every interleaving. The runner refuses to start while one
   is present in its environment or in a Cargo configuration ``[env]`` table.
1. Non-test compilation under ``cfg(loom)`` must fail with the compile_error!
   guard in ``crates/mqttiumd/src/sync.rs``.
2. The compiled test binary's ``--list`` inventory for
   ``delivery_shard::loom_tests::``, ``wake::loom_tests::``,
   ``events::loom_tests::`` and ``events::queue::loom_tests::`` must
   match the explicit manifest below
   (no silently unverified or missing harnesses).
3. Each named harness executes explicitly with ``--exact`` and its output
   must confirm exactly ``1 passed; 0 failed; 0 ignored`` (and
   ``- should panic ... ok`` for mutant witnesses), so a misspelled filter
   that executes 0 tests can never pass vacuously.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

HARNESSES: tuple[tuple[str, bool], ...] = (
    ("delivery_shard::loom_tests::loom_inline_lease_stale_publish_rejected", False),
    ("delivery_shard::loom_tests::loom_inline_lease_missing_recheck_mutant_fails", True),
    ("delivery_shard::loom_tests::loom_inline_lease_concurrent_release_and_reuse", False),
    ("delivery_shard::loom_tests::loom_inline_lease_release_reuse_cap_mutant_fails", True),
    ("delivery_shard::loom_tests::loom_shard_stop_receive_drains_across_empty_and_budget", False),
    ("delivery_shard::loom_tests::loom_shard_stop_missing_redrain_mutant_fails", True),
    ("wake::loom_tests::loom_indefinite_wait_sees_a_publication", False),
    ("wake::loom_tests::loom_indefinite_wait_check_outside_lock_mutant_fails", True),
    ("wake::loom_tests::loom_reply_space_wakes_the_refused_writer", False),
    ("wake::loom_tests::loom_reply_space_late_registration_mutant_fails", True),
    ("wake::loom_tests::loom_request_space_wakes_the_refused_owner", False),
    ("wake::loom_tests::loom_request_space_late_registration_mutant_fails", True),
    ("events::loom_tests::loom_counters_two_counters_race_a_due_summary", False),
    ("events::loom_tests::loom_counters_a_counter_and_the_map_race_a_due_summary", False),
    ("events::loom_tests::loom_counters_emit_with_is_the_only_producer", False),
    ("events::loom_tests::loom_counters_no_signal_mutant_fails", True),
    ("events::loom_tests::loom_counters_late_clear_mutant_fails", True),
    ("events::loom_tests::loom_counters_first_counter_only_mutant_fails", True),
    ("events::queue::loom_tests::loom_queue_two_records_race_the_exchange", False),
    ("events::queue::loom_tests::loom_queue_late_clear_mutant_fails", True),
    ("events::queue::loom_tests::loom_queue_the_segment_changes_among_the_lines", False),
    ("events::queue::loom_tests::loom_queue_a_moved_file_is_left", False),
    ("events::queue::loom_tests::loom_queue_late_reopen_mutant_fails", True),
    ("events::queue::loom_tests::loom_queue_a_full_queue_and_its_return", False),
    ("events::queue::loom_tests::loom_queue_early_count_mutant_fails", True),
    ("events::queue::loom_tests::loom_queue_a_record_is_waited_for", False),
    ("events::queue::loom_tests::loom_queue_silent_line_mutant_fails", True),
    ("events::queue::loom_tests::loom_queue_a_stop_waits_for_the_last_lines", False),
    ("events::queue::loom_tests::loom_queue_a_stop_asks_for_a_try", False),
    ("events::queue::loom_tests::loom_queue_silent_stop_mutant_fails", True),
)

# The modules whose harnesses `--list` must show exactly as listed above.
MODULES: tuple[str, ...] = (
    "delivery_shard::loom_tests::",
    "wake::loom_tests::",
    "events::loom_tests::",
    "events::queue::loom_tests::",
)

# Every variable of Loom 0.7.3 (`loom::model::Builder::new`) that bounds,
# truncates or resumes the exploration. `LOOM_LOG` and `LOOM_LOCATION` only
# add diagnostics and are left alone.
EXPLORATION_OVERRIDES: tuple[str, ...] = (
    "LOOM_MAX_PERMUTATIONS",
    "LOOM_MAX_DURATION",
    "LOOM_MAX_PREEMPTIONS",
    "LOOM_MAX_BRANCHES",
    "LOOM_CHECKPOINT_FILE",
    "LOOM_CHECKPOINT_INTERVAL",
)

GUARD_MESSAGE = "`cfg(loom)` is test-only and forbidden in non-test builds (ADR 0072)"
SUMMARY_RE = re.compile(
    r"^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out;",
    re.MULTILINE,
)


def cargo_config_files(workspace: Path) -> list[Path]:
    """The Cargo configuration files a build in `workspace` reads."""
    cargo_home = Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo")
    bases = [directory / ".cargo" for directory in (workspace, *workspace.parents)]
    bases.append(cargo_home)
    return [
        base / name
        for base in bases
        for name in ("config.toml", "config")
        if (base / name).is_file()
    ]


def exploration_overrides(environ: dict[str, str], workspace: Path) -> list[str]:
    """Each Loom exploration override that would reach the harnesses."""
    found = [f"{name} (environment)" for name in EXPLORATION_OVERRIDES if name in environ]
    for path in cargo_config_files(workspace):
        try:
            table = tomllib.loads(path.read_text(encoding="utf-8")).get("env", {})
        except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
            found.append(f"unreadable Cargo configuration {path}: {error}")
            continue
        found.extend(f"{name} ({path} [env])" for name in EXPLORATION_OVERRIDES if name in table)
    return found


def refuse_exploration_overrides(environ: dict[str, str], workspace: Path) -> None:
    found = exploration_overrides(environ, workspace)
    if found:
        raise SystemExit(
            "FAIL: Loom exploration overrides would bound, cut short or resume the "
            "search, so a passing harness would not prove an exhaustive one; unset "
            "them and run again:\n  " + "\n  ".join(found)
        )
    print("OK  no Loom exploration override is set")


def loom_env() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("RUSTFLAGS", "").strip()
    if "--cfg loom" not in existing:
        env["RUSTFLAGS"] = f"{existing} --cfg loom".strip()
    # Optimised harnesses, with every assertion and overflow check kept: the
    # schedule space explored is the same.
    env["CARGO_PROFILE_TEST_OPT_LEVEL"] = "3"
    env["CARGO_PROFILE_TEST_DEBUG_ASSERTIONS"] = "true"
    env["CARGO_PROFILE_TEST_OVERFLOW_CHECKS"] = "true"
    return env


def run(cmd: list[str], *, cwd: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def check_non_test_guard(workspace: Path, env: dict[str, str]) -> None:
    proc = run(
        ["cargo", "check", "-p", "mqttiumd", "--lib", "--locked"],
        cwd=workspace,
        env=env,
    )
    if proc.returncode == 0:
        raise SystemExit("FAIL: non-test `cargo check` under cfg(loom) succeeded unexpectedly")
    combined = proc.stdout + "\n" + proc.stderr
    if GUARD_MESSAGE not in combined:
        raise SystemExit(
            f"FAIL: non-test `cargo check` under cfg(loom) did not report guard {GUARD_MESSAGE!r}:\n{combined}"
        )
    print(f"OK  non-test cfg(loom) guard rejected build ({GUARD_MESSAGE})")


def check_manifest(workspace: Path, env: dict[str, str]) -> None:
    proc = run(
        [
            "cargo",
            "test",
            "-p",
            "mqttiumd",
            "--lib",
            "--locked",
            "--",
            "--list",
            *MODULES,
        ],
        cwd=workspace,
        env=env,
    )
    if proc.returncode != 0:
        raise SystemExit(
            f"FAIL: listing loom tests failed (exit {proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )
    discovered = sorted(
        line.removesuffix(": test").strip()
        for line in proc.stdout.splitlines()
        if line.endswith(": test") and line.startswith(MODULES)
    )
    expected = sorted(name for name, _ in HARNESSES)
    if discovered != expected:
        raise SystemExit(
            "FAIL: loom harness manifest mismatch\n"
            f"  expected:   {expected}\n"
            f"  discovered: {discovered}"
        )
    print(f"OK  manifest matches {len(expected)} compiled loom harnesses")


def run_harness(workspace: Path, env: dict[str, str], name: str, should_panic: bool) -> None:
    proc = run(
        [
            "cargo",
            "test",
            "-p",
            "mqttiumd",
            "--lib",
            "--locked",
            "--",
            "--exact",
            name,
        ],
        cwd=workspace,
        env=env,
    )
    if proc.returncode != 0:
        raise SystemExit(
            f"FAIL: harness {name} exited {proc.returncode}:\n{proc.stdout}\n{proc.stderr}"
        )
    if "running 1 test\n" not in proc.stdout:
        raise SystemExit(
            f"FAIL: harness {name} did not run exactly 1 test:\n{proc.stdout}"
        )
    expected_line = (
        f"test {name} - should panic ... ok"
        if should_panic
        else f"test {name} ... ok"
    )
    if expected_line not in proc.stdout.splitlines():
        raise SystemExit(
            f"FAIL: harness {name} missing expected status line {expected_line!r}:\n{proc.stdout}"
        )
    if not SUMMARY_RE.search(proc.stdout):
        raise SystemExit(
            f"FAIL: harness {name} did not report `1 passed; 0 failed; 0 ignored`:\n{proc.stdout}"
        )
    tag = "mutant" if should_panic else "prod  "
    print(f"OK  [{tag}] {name}")


def main() -> int:
    workspace = Path(__file__).resolve().parent.parent
    refuse_exploration_overrides(dict(os.environ), workspace)
    env = loom_env()
    check_non_test_guard(workspace, env)
    check_manifest(workspace, env)
    for name, should_panic in HARNESSES:
        run_harness(workspace, env, name, should_panic)
    print(f"PASS: all {len(HARNESSES)} Loom harnesses and non-test guard verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
