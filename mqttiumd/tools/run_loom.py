#!/usr/bin/env python3
"""Run and verify the mqttiumd Loom harness suite (ADR 0072).

Enforces three fail-closed checks:
1. Non-test compilation under ``cfg(loom)`` must fail with the compile_error!
   guard in ``crates/mqttiumd/src/sync.rs``.
2. The compiled test binary's ``--list`` inventory for
   ``delivery_shard::loom_tests::`` must match the explicit manifest below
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
from pathlib import Path

HARNESSES: tuple[tuple[str, bool], ...] = (
    ("delivery_shard::loom_tests::loom_inline_lease_stale_publish_rejected", False),
    ("delivery_shard::loom_tests::loom_inline_lease_missing_recheck_mutant_fails", True),
    ("delivery_shard::loom_tests::loom_inline_lease_concurrent_release_and_reuse", False),
    ("delivery_shard::loom_tests::loom_inline_lease_release_reuse_cap_mutant_fails", True),
    ("delivery_shard::loom_tests::loom_shard_stop_receive_drains_across_empty_and_budget", False),
    ("delivery_shard::loom_tests::loom_shard_stop_missing_redrain_mutant_fails", True),
)

GUARD_MESSAGE = "`cfg(loom)` is test-only and forbidden in non-test builds (ADR 0072)"
SUMMARY_RE = re.compile(
    r"^test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out;",
    re.MULTILINE,
)


def loom_env() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("RUSTFLAGS", "").strip()
    if "--cfg loom" not in existing:
        env["RUSTFLAGS"] = f"{existing} --cfg loom".strip()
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
            "delivery_shard::loom_tests::",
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
        if line.endswith(": test") and line.startswith("delivery_shard::loom_tests::")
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
    env = loom_env()
    check_non_test_guard(workspace, env)
    check_manifest(workspace, env)
    for name, should_panic in HARNESSES:
        run_harness(workspace, env, name, should_panic)
    print(f"PASS: all {len(HARNESSES)} Loom harnesses and non-test guard verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
