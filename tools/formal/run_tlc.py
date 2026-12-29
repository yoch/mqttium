"""Model-check every formal model against its declared expected outcome.

Each ``<Model>.json`` sidecar of the models directory (``formal/models/``
unless ``--models-dir`` selects another one) names one TLA+ module, the issues
and executable tests it is tied to, and one or more TLC configurations with the
outcome TLC must produce:

* ``pass`` -- exhaustive check, no invariant violation and no deadlock;
* ``violation`` -- TLC must report exactly the named invariant as violated;
* ``deadlock`` -- TLC must report a reachable deadlock;
* ``liveness`` -- TLC must report that the configuration's one temporal
  ``PROPERTY``, named by the sidecar, is violated.

A sidecar that declares ``"acceptance": 2`` (the ``mqttiumd`` models) is
also held to action coverage: each of its configurations whose ``kind`` is
``repaired`` runs with ``-coverage 1``, and the runner reads, from the last
coverage report TLC prints, how many times each action of the next-state
relation fired (states generated, distinct states found). It fails when, in
such a configuration, an action fires never and is not listed under the
entry's ``disabled_actions`` or the sidecar's ``mutant_actions``, when an
action so listed fires, and when an action that is not mutant-only fires in
none of the module's repaired configurations. The counts are printed.
``--coverage`` runs every configuration with coverage, for a measurement.

A ``violation`` expectation is how a model documents a defect: the
configuration describing the released behaviour must keep producing its
counterexample, and the configuration describing the repaired behaviour must
pass. A model that silently stops finding its counterexample is as much a
regression as one that starts failing.

TLC is fetched once from a pinned release and verified by SHA-256. It is a
maintainer tool only; mqttium keeps no runtime dependencies.

Usage::

    python tools/formal/run_tlc.py            # check every model
    python tools/formal/run_tlc.py Foo Bar    # check selected models
    python tools/formal/run_tlc.py --list     # print the model index
    python tools/formal/run_tlc.py --models-dir mqttiumd/models/m1
    python tools/formal/run_tlc.py --coverage ...  # coverage on every configuration

A campaign is refused, before TLC is looked up, when the models directory
does not exist or holds no sidecar, when a selected model holds no
configuration, or when a sidecar entry cannot be checked. A campaign that ran
no configuration is never a success.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import re
import shutil
import subprocess  # nosec B404 - runs the pinned, hash-verified TLC jar only
import sys
import tempfile
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MODELS = ROOT / "formal" / "models"

TLA2TOOLS_VERSION = "1.7.4"
TLA2TOOLS_URL = (
    f"https://github.com/tlaplus/tlaplus/releases/download/v{TLA2TOOLS_VERSION}/tla2tools.jar"
)
TLA2TOOLS_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"

# The budget of one configuration: TLC is stopped at it and the
# configuration fails (``timeout``), it is never counted as passed.
TIMEOUT_SECONDS = 900

EXPECTATIONS = frozenset({"pass", "violation", "deadlock", "liveness"})
STATUSES = frozenset({"refinement", "legacy-flag"})

_PASSED = "Model checking completed. No error has been found."
_INVARIANT = re.compile(r"^Error: Invariant (\w+) is violated", re.MULTILINE)
_DEADLOCK = "Error: Deadlock reached."
# TLC does not name the violated property, so a ``liveness`` configuration
# declares exactly one: the violation is then attributable to it.
_TEMPORAL = "Error: Temporal properties were violated."
_STATES = re.compile(r"^(\d+) states generated, (\d+) distinct states found", re.MULTILINE)
# ``-coverage 1``: TLC reports every minute and at the end; the last report is
# read. One line per action, ``<Name line L, col C to line L, col C of module
# M>: distinct:generated``, with `` (L C L C)`` before ``>`` when TLC locates a
# sub-expression; the predicate of the initial states comes first. An action
# TLC cannot name after an operator (a disjunct whose quantifier ranges over a
# variable) is reported under the name of the next-state relation once per
# disjunct: each is then keyed ``Name@L``, ``L`` the line where it starts.
_COVERAGE_START = "The coverage statistics"
_COVERAGE_ACTION = re.compile(
    r"^<(\w+) line \d+, col \d+ to line \d+, col \d+ of module (\w+)"
    r"(?: \((\d+) \d+ \d+ \d+\))?>: (\d+):(\d+)\s*$",
    re.MULTILINE,
)


@dataclass(frozen=True, slots=True)
class Check:
    model: str
    module: Path
    config: Path
    expect: str
    invariant: str | None
    property: str | None = None
    kind: str | None = None
    # Held to action coverage: a repaired configuration of an acceptance-2 sidecar.
    covered: bool = False
    # Run TLC with ``-coverage 1``: a covered configuration, or ``--coverage``.
    coverage: bool = False
    disabled: frozenset[str] = frozenset()
    mutant_only: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class Outcome:
    kind: str
    invariant: str | None
    distinct_states: int | None
    output: str
    # Action name -> (distinct states found, states generated), if reported.
    coverage: dict[str, tuple[int, int]] | None = None


class SidecarError(ValueError):
    """A sidecar that cannot be read, or an entry that cannot be checked."""


def load_sidecars(root: Path = MODELS) -> list[dict[str, object]]:
    sidecars = []
    for path in sorted(root.glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise SidecarError(f"{path.name}: not JSON: {error}") from error
        if not isinstance(data, dict):
            raise SidecarError(f"{path.name}: a sidecar is an object")
        data["_path"] = path
        sidecars.append(data)
    return sidecars


def checks_for(sidecar: dict[str, object]) -> list[Check]:
    path = sidecar["_path"]
    assert isinstance(path, Path)
    module = path.parent / str(sidecar["module"])
    configs = sidecar["configs"]
    assert isinstance(configs, list)
    accepted = sidecar.get("acceptance") == 2
    mutant_only = sidecar.get("mutant_actions", {})
    return [
        Check(
            model=path.stem,
            module=module,
            config=path.parent / entry["config"],
            expect=entry["expect"],
            invariant=entry.get("invariant"),
            property=entry.get("property"),
            kind=entry.get("kind"),
            covered=accepted and entry.get("kind") == "repaired",
            coverage=accepted and entry.get("kind") == "repaired",
            disabled=frozenset(entry.get("disabled_actions") or {}),
            mutant_only=frozenset(mutant_only if isinstance(mutant_only, dict) else {}),
        )
        for entry in configs
    ]


def _require_strings(where: str, holder: dict[str, object], keys: tuple[str, ...]) -> None:
    for key in keys:
        if key not in holder:
            raise SidecarError(f"{where}: names no {key!r}")
        if not isinstance(holder[key], str):
            raise SidecarError(f"{where}: {key!r} is not a string")


def validated_checks(sidecar: dict[str, object]) -> list[Check]:
    """Return the checks of a sidecar, or refuse it.

    Only what would make a campaign run nothing, or accept an outcome nobody
    declared, is refused here. The well-formedness of the project's own
    sidecars stays with ``tests/project/test_formal_models.py``.
    """
    path = sidecar["_path"]
    assert isinstance(path, Path)
    name = path.stem
    # The index prints the status and the summary: what a campaign accepts,
    # the index can print.
    _require_strings(name, sidecar, ("module", "status", "summary"))
    if not isinstance(sidecar.get("issues", []), list):
        raise SidecarError(f"{name}: 'issues' is not a list")
    if "configs" not in sidecar:
        raise SidecarError(f"{name}: names no 'configs'")
    configs = sidecar["configs"]
    if not isinstance(configs, list) or not all(isinstance(entry, dict) for entry in configs):
        raise SidecarError(f"{name}: 'configs' is not a list of entries")
    for entry in configs:
        _require_strings(name, entry, ("config", "expect"))
        for key in ("invariant", "property"):
            if key in entry and not isinstance(entry[key], str):
                raise SidecarError(f"{name}/{entry['config']}: {key!r} is not a string")
    checks = checks_for(sidecar)
    if not checks:
        raise SidecarError(f"{path.stem}: no configuration")
    for check in checks:
        where = f"{check.model}/{check.config.name}"
        if check.expect not in EXPECTATIONS:
            raise SidecarError(f"{where}: unknown expectation {check.expect!r}")
        if check.expect == "violation" and not check.invariant:
            raise SidecarError(f"{where}: a violation names no invariant")
        if check.expect == "liveness" and not check.property:
            raise SidecarError(f"{where}: a liveness violation names no property")
        for needed in (check.module, check.config):
            if not needed.is_file():
                raise SidecarError(f"{where}: {needed.name} does not exist")
    return checks


def _cache_dir() -> Path:
    base = os.environ.get("XDG_CACHE_HOME")
    return (Path(base) if base else Path.home() / ".cache") / "mqttium" / "formal"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def tla2tools_jar() -> Path:
    """Return the verified pinned TLC jar, downloading it on first use."""
    override = os.environ.get("MQTTIUM_TLA2TOOLS_JAR")
    jar = Path(override) if override else _cache_dir() / f"tla2tools-{TLA2TOOLS_VERSION}.jar"
    if not jar.exists():
        if override:
            raise SystemExit(f"MQTTIUM_TLA2TOOLS_JAR does not exist: {jar}")
        jar.parent.mkdir(parents=True, exist_ok=True)
        # Each of several first uses at once has a file of its own.
        with tempfile.TemporaryDirectory(dir=jar.parent) as directory:
            partial = Path(directory) / jar.name
            with urllib.request.urlopen(TLA2TOOLS_URL, timeout=120) as response:  # nosec B310
                with partial.open("wb") as handle:
                    shutil.copyfileobj(response, handle)
            partial.replace(jar)
    actual = _sha256(jar)
    if actual != TLA2TOOLS_SHA256:
        raise SystemExit(
            f"{jar} has SHA-256 {actual}; expected pinned {TLA2TOOLS_SHA256}. "
            "Delete it to download the pinned release again."
        )
    return jar


def parse_coverage(output: str, module: str) -> dict[str, tuple[int, int]] | None:
    """The last coverage report of ``module``: action -> (distinct, generated).

    ``None`` when TLC printed no report. The predicate of the initial states
    is left out: it is not an action of the next-state relation.
    """
    start = output.rfind(_COVERAGE_START)
    if start < 0:
        return None
    rows = [m for m in _COVERAGE_ACTION.finditer(output, start) if m.group(2) == module][1:]
    names = [m.group(1) for m in rows]
    counts: dict[str, tuple[int, int]] = {}
    for match in rows:
        name = match.group(1)
        if names.count(name) > 1 and match.group(3):
            name = f"{name}@{match.group(3)}"
        distinct, generated = int(match.group(4)), int(match.group(5))
        old = counts.get(name, (0, 0))
        counts[name] = (old[0] + distinct, old[1] + generated)
    return counts


def classify(output: str, module: str | None = None) -> Outcome:
    states = _STATES.search(output)
    distinct = int(states.group(2)) if states else None
    coverage = parse_coverage(output, module) if module else None
    invariant = _INVARIANT.search(output)
    if invariant:
        return Outcome("violation", invariant.group(1), distinct, output, coverage)
    if _DEADLOCK in output:
        return Outcome("deadlock", None, distinct, output, coverage)
    if _TEMPORAL in output:
        return Outcome("liveness", None, distinct, output, coverage)
    if _PASSED in output:
        return Outcome("pass", None, distinct, output, coverage)
    return Outcome("error", None, distinct, output, coverage)


def coverage_defects(check: Check, outcome: Outcome) -> list[str]:
    """What one covered configuration's counts refuse."""
    if outcome.coverage is None:
        return ["TLC printed no coverage report"]
    defects = []
    for action, (_, generated) in sorted(outcome.coverage.items()):
        if generated == 0 and action not in check.disabled | check.mutant_only:
            defects.append(f"action {action} never fires and is not in disabled_actions")
        elif generated and action in check.disabled:
            defects.append(f"action {action} is in disabled_actions and fires")
        elif generated and action in check.mutant_only:
            defects.append(f"action {action} is in mutant_actions and fires")
    for action in sorted((check.disabled | check.mutant_only) - set(outcome.coverage)):
        defects.append(f"action {action} is named by the sidecar and not reported by TLC")
    return defects


def module_coverage_defects(results: list[tuple[Check, Outcome]]) -> list[str]:
    """Across a module's repaired configurations, every action that is not
    mutant-only fires at least once."""
    fired: set[str] = set()
    known: set[str] = set()
    mutant_only: frozenset[str] = frozenset()
    for check, outcome in results:
        mutant_only = check.mutant_only
        for action, (_, generated) in (outcome.coverage or {}).items():
            known.add(action)
            if generated:
                fired.add(action)
    return [
        f"action {action} fires in none of the repaired configurations"
        for action in sorted(known - fired - mutant_only)
    ]


def _counts(coverage: dict[str, tuple[int, int]]) -> str:
    return " ".join(
        f"{action}={generated}/{distinct}" for action, (distinct, generated) in coverage.items()
    )


def run_check(check: Check, jar: Path, java: str) -> Outcome:
    with tempfile.TemporaryDirectory(prefix="mqttium-tlc-") as metadir:
        command = [
            java,
            "-XX:+UseParallelGC",
            "-cp",
            str(jar),
            "tlc2.TLC",
            # One worker keeps breadth-first order deterministic: with several,
            # a deadlock one level below a violation can be reported first, so
            # the declared outcome would depend on thread scheduling.
            "-workers",
            "1",
            *(["-coverage", "1"] if check.coverage else []),
            "-metadir",
            metadir,
            "-config",
            str(check.config),
            str(check.module),
        ]
        try:
            completed = subprocess.run(  # nosec B603 - fixed argv, no shell
                command,
                cwd=check.module.parent,
                capture_output=True,
                text=True,
                check=False,
                timeout=TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired as expired:
            # An interrupted exploration is inconclusive: it matches no
            # declared outcome, and the other configurations still run.
            # What it had printed comes as bytes, whatever `text` says.
            output = expired.output or ""
            if isinstance(output, bytes):
                output = output.decode(errors="replace")
            return Outcome("timeout", None, None, output)
    return classify(completed.stdout + completed.stderr, check.module.stem)


def matches(check: Check, outcome: Outcome) -> bool:
    if outcome.kind != check.expect:
        return False
    return check.expect != "violation" or outcome.invariant == check.invariant


def _describe(outcome: Outcome) -> str:
    detail = outcome.kind
    if outcome.invariant:
        detail += f" {outcome.invariant}"
    if outcome.distinct_states is not None:
        detail += f", {outcome.distinct_states} distinct states"
    return detail


def _expected(check: Check) -> str:
    named = check.invariant or check.property
    return check.expect + (f" {named}" if named else "")


def print_index(sidecars: list[dict[str, object]]) -> None:
    for sidecar in sidecars:
        path = sidecar["_path"]
        assert isinstance(path, Path)
        issues = ", ".join(f"#{number}" for number in sidecar.get("issues", []))  # type: ignore[union-attr]
        print(f"{path.stem} [{sidecar['status']}] {issues}")
        print(f"    {sidecar['summary']}")
        for check in checks_for(sidecar):
            print(f"    {check.config.name}: expect {_expected(check)}")


def run_campaign(
    checks: list[Check], jar: Path, java: str, *, verbose: bool, coverage: bool = False
) -> int:
    """Run the checks; succeed only if every one gave its declared outcome
    and every covered configuration its action coverage."""
    failures = 0
    covered: dict[str, list[tuple[Check, Outcome]]] = {}
    for check in checks:
        if coverage:
            check = dataclasses.replace(check, coverage=True)
        started = time.monotonic()
        outcome = run_check(check, jar, java)
        seconds = time.monotonic() - started
        ok = matches(check, outcome)
        failures += not ok
        expected = _expected(check)
        status = "ok  " if ok else "FAIL"
        print(
            f"{status} {check.model}/{check.config.name}: "
            f"expected {expected}, got {_describe(outcome)}, {seconds:.1f} s"
        )
        if not ok and (verbose or outcome.kind in ("error", "timeout")):
            print(outcome.output, file=sys.stderr)
        if outcome.coverage is not None:
            print(f"     coverage (generated/distinct): {_counts(outcome.coverage)}")
        if check.covered:
            covered.setdefault(check.model, []).append((check, outcome))
            for defect in coverage_defects(check, outcome):
                failures += 1
                print(f"FAIL {check.model}/{check.config.name}: coverage: {defect}")
    for model, results in covered.items():
        for defect in module_coverage_defects(results):
            failures += 1
            print(f"FAIL {model}: coverage: {defect}")
    if not checks:
        print("no configuration was run", file=sys.stderr)
        return 1
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    global TIMEOUT_SECONDS
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("models", nargs="*", help="model names (default: all)")
    parser.add_argument("--list", action="store_true", help="print the model index and exit")
    parser.add_argument("--verbose", action="store_true", help="print TLC output on mismatch")
    parser.add_argument(
        "--coverage", action="store_true", help="run every configuration with -coverage 1"
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=TIMEOUT_SECONDS,
        metavar="SECONDS",
        help=f"budget of one configuration; over it, it fails (default {TIMEOUT_SECONDS})",
    )
    parser.add_argument(
        "--models-dir",
        type=Path,
        default=MODELS,
        metavar="DIR",
        help="directory holding the sidecars (default: formal/models)",
    )
    args = parser.parse_args(argv)

    # Resolved: TLC runs from the module's directory, so a relative path
    # would no longer name the files once the working directory changed.
    root = args.models_dir.resolve()
    if not root.is_dir():
        parser.error(f"--models-dir is not a directory: {args.models_dir}")
    try:
        sidecars = load_sidecars(root)
    except SidecarError as refusal:
        parser.error(str(refusal))
    if not sidecars:
        parser.error(f"no model sidecar (*.json) in {root}")
    if args.models:
        wanted = set(args.models)
        sidecars = [s for s in sidecars if s["_path"].stem in wanted]  # type: ignore[union-attr]
        missing = wanted - {s["_path"].stem for s in sidecars}  # type: ignore[union-attr]
        if missing:
            parser.error(f"unknown models: {', '.join(sorted(missing))}")
    try:
        checks = [check for sidecar in sidecars for check in validated_checks(sidecar)]
    except SidecarError as refusal:
        parser.error(str(refusal))
    if args.list:
        print_index(sidecars)
        return 0

    TIMEOUT_SECONDS = args.timeout
    java = shutil.which("java")
    if java is None:
        print("java is required to run TLC", file=sys.stderr)
        return 2
    return run_campaign(checks, tla2tools_jar(), java, verbose=args.verbose, coverage=args.coverage)


if __name__ == "__main__":
    raise SystemExit(main())
