"""Run the Loom harnesses of the mqttiumd runtime, each alone, and time them.

A Loom harness is a ``#[test]`` of the ``mqttiumd`` library whose function
name starts with ``loom_``; it exists only when the crate is compiled with
``RUSTFLAGS="--cfg loom"``. The runner builds that test binary once
(``cargo test -p mqttiumd --lib --no-run --locked``), lists its tests with libtest's
``--list``, and runs each selected harness in a process of its own
(``<binary> --exact <name> --test-threads 1``, from the crate's directory),
so that one harness's time is its own and a harness that does not end can
be stopped alone. A harness uses one processor: ``--jobs`` run at a time, as
many as there are processors by default. It prints one table, harness by
harness, and exits non-zero when a harness fails, runs no test, or exceeds
``--bound``.

How a harness is judged is the test's own business and the runner adds
nothing to it: libtest's verdict is the outcome. A mutant harness that must
fail is declared ``#[should_panic(expected = ...)]`` by its author, and
libtest reports it as passing only when it panics with that message; some
mutants run their scenario in a child process of the same test binary and
turn the child's report into that panic. The table's ``kind`` column says
``should panic`` when libtest announced the test so (``test NAME - should
panic ... ok``).

The harnesses set the bounds of Loom's search in code. The runner also refuses
to start while its environment, which it passes on unchanged, holds a variable
that Loom reads to bound, cut short or resume that search. When it builds, it
first checks that the library without its tests refuses ``--cfg loom``: no
program that ships can hold Loom's types.

Usage, from the repository root::

    python tools/formal/run_loom.py --bound 1500
    python tools/formal/run_loom.py --list
    python tools/formal/run_loom.py --bound 1500 --prefix auth::pool:: --prefix loom_counters_
    python tools/formal/run_loom.py --binary PATH --bound 1500  # an existing test binary

A prefix selects a harness whose path (``net::loom_tests::loom_...``) or
function name starts with it. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess  # nosec B404 - runs cargo and the built test binary only
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKSPACE = ROOT / "mqttiumd"
CRATE = WORKSPACE / "crates" / "mqttiumd"
PACKAGE = "mqttiumd"
PREFIX = "loom_"
# What Loom 0.7.3 reads to bound, cut short or resume its search.
EXPLORATION = (
    "LOOM_MAX_PERMUTATIONS",
    "LOOM_MAX_DURATION",
    "LOOM_MAX_PREEMPTIONS",
    "LOOM_MAX_BRANCHES",
    "LOOM_CHECKPOINT_FILE",
    "LOOM_CHECKPOINT_INTERVAL",
)
# The error of ``src/sync.rs`` for a build that is not a test.
GUARD = "`cfg(loom)` is test-only and forbidden in non-test builds (ADR 0072)"

_LISTED = re.compile(r"^(\S+): test$", re.MULTILINE)
_RAN = re.compile(r"^test (\S+)( - should panic)? \.\.\. (\w+)$", re.MULTILINE)
_RESULT = re.compile(
    r"^test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", re.MULTILINE
)


@dataclass(frozen=True, slots=True)
class Result:
    harness: str
    should_panic: bool
    outcome: str  # ok, FAILED, ignored, not run, over bound
    seconds: float
    output: str = ""

    @property
    def ok(self) -> bool:
        return self.outcome == "ok"


def harnesses(listing: str) -> list[str]:
    """The Loom harnesses in libtest's ``--list`` output, in its order."""
    return [
        name for name in _LISTED.findall(listing) if name.rsplit("::", 1)[-1].startswith(PREFIX)
    ]


def select(names: list[str], prefixes: list[str]) -> list[str]:
    if not prefixes:
        return names
    return [
        name
        for name in names
        if any(name.startswith(p) or name.rsplit("::", 1)[-1].startswith(p) for p in prefixes)
    ]


def judge(harness: str, returncode: int, output: str) -> tuple[bool, str]:
    """(should panic, outcome) of one harness's run, as libtest reported it."""
    should_panic = False
    outcome = "not run"
    for name, panic, verdict in _RAN.findall(output):
        if name == harness:
            should_panic = bool(panic)
            outcome = "ok" if verdict == "ok" else verdict
    result = _RESULT.search(output)
    if result is None or int(result.group(2)) + int(result.group(3)) != 1:
        return should_panic, "FAILED" if outcome == "ok" else outcome
    if outcome == "ok" and returncode != 0:
        return should_panic, "FAILED"
    return should_panic, outcome


def executable(messages: str) -> Path | None:
    """The test binary of the library in ``cargo --message-format=json`` output."""
    found = None
    for line in messages.splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if (
            isinstance(message, dict)
            and message.get("reason") == "compiler-artifact"
            and message.get("target", {}).get("name") == PACKAGE
            and "lib" in message.get("target", {}).get("kind", [])
            and message.get("profile", {}).get("test")
            and message.get("executable")
        ):
            found = Path(message["executable"])
    return found


def guarded(returncode: int, output: str) -> bool:
    """Whether a build under ``--cfg loom`` was refused by the guard."""
    return returncode != 0 and GUARD in output


def check_guard(environment: dict[str, str]) -> None:
    """The library without its tests does not build under ``--cfg loom``."""
    completed = subprocess.run(  # nosec B603 B607 - fixed argv, no shell
        ["cargo", "check", "-p", PACKAGE, "--lib", "--locked"],
        cwd=WORKSPACE,
        env=environment,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if not guarded(completed.returncode, completed.stderr):
        print(completed.stderr, file=sys.stderr)
        raise SystemExit("the library without its tests is not refused under --cfg loom")
    print("the library without its tests is refused under --cfg loom", file=sys.stderr)


def build(release: bool) -> Path:
    environment = dict(os.environ)
    environment["RUSTFLAGS"] = (environment.get("RUSTFLAGS", "") + " --cfg loom").strip()
    check_guard(environment)
    command = [
        "cargo",
        "test",
        "-p",
        PACKAGE,
        "--lib",
        "--no-run",
        "--locked",
        "--message-format=json",
    ]
    if release:
        command.append("--release")
    completed = subprocess.run(  # nosec B603 B607 - fixed argv, no shell
        command, cwd=WORKSPACE, env=environment, stdout=subprocess.PIPE, text=True, check=False
    )
    binary = executable(completed.stdout)
    if completed.returncode != 0 or binary is None:
        raise SystemExit(f"the Loom test binary was not built (cargo exit {completed.returncode})")
    return binary


def run_one(binary: Path, harness: str, bound: float | None) -> Result:
    """Run one harness alone; stop its process group at the bound."""
    started = time.monotonic()
    process = subprocess.Popen(  # nosec B603 - the built test binary, fixed argv
        [str(binary), "--exact", harness, "--test-threads", "1"],
        cwd=CRATE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        output, _ = process.communicate(timeout=bound)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        output, _ = process.communicate()
        seconds = time.monotonic() - started
        should_panic, _ = judge(harness, 1, output)
        return Result(harness, should_panic, "over bound", seconds, output)
    seconds = time.monotonic() - started
    should_panic, outcome = judge(harness, process.returncode, output)
    return Result(harness, should_panic, outcome, seconds, output)


def table(results: list[Result]) -> str:
    width = max([len("harness"), *(len(r.harness) for r in results)])
    lines = [f"{'harness':<{width}}  {'kind':<12}  {'outcome':<10}  {'seconds':>8}"]
    for r in results:
        kind = "should panic" if r.should_panic else "must pass"
        lines.append(f"{r.harness:<{width}}  {kind:<12}  {r.outcome:<10}  {r.seconds:>8.1f}")
    failed = sum(not r.ok for r in results)
    total = sum(r.seconds for r in results)
    lines.append(f"{len(results)} harnesses, {failed} not ok, {total:.1f} s in all")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--release", action="store_true", help="build and run the release profile")
    parser.add_argument("--binary", type=Path, help="an already built Loom test binary")
    parser.add_argument(
        "--prefix", action="append", default=[], help="select by path or function-name prefix"
    )
    parser.add_argument("--list", action="store_true", help="print the selected harnesses")
    parser.add_argument(
        "--bound", type=float, metavar="SECONDS", help="per-harness bound; over it, it fails"
    )
    parser.add_argument("--jobs", type=int, default=os.cpu_count() or 1, help="harnesses at a time")
    parser.add_argument("--verbose", action="store_true", help="print the output of a failure")
    args = parser.parse_args(argv)
    if not args.list and args.bound is None:
        parser.error("--bound is required to run the harnesses")
    if overrides := [name for name in EXPLORATION if name in os.environ]:
        raise SystemExit(f"these would bound Loom's search, unset them: {', '.join(overrides)}")
    binary = args.binary or build(args.release)
    listing = subprocess.run(  # nosec B603 - the built test binary, fixed argv
        [str(binary), "--list"], cwd=CRATE, capture_output=True, text=True, check=True
    ).stdout
    selected = select(harnesses(listing), args.prefix)
    if not selected:
        print("no Loom harness is selected", file=sys.stderr)
        return 1
    if args.list:
        print("\n".join(selected))
        return 0
    results = []
    with ThreadPoolExecutor(args.jobs) as pool:
        for result in pool.map(lambda harness: run_one(binary, harness, args.bound), selected):
            results.append(result)
            print(f"{result.outcome:<10} {result.seconds:8.1f} s  {result.harness}", flush=True)
            if not result.ok and args.verbose:
                print(result.output, file=sys.stderr)
    print(table(results))
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
