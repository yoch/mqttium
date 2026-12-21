#!/usr/bin/env python3
"""The shared runner of the Kani proofs of mqttiumd.

    proofs/run_proofs.py run TARGET [--coverage] [--mutants] [--out DIR] [--allow-host]
    proofs/run_proofs.py record TARGET [--out DIR] [--allow-host]
    proofs/run_proofs.py collect DIR... [--revision SHA]
    proofs/run_proofs.py targets

A target is a reviewed input pin, `proofs/pins/TARGET.json`, tracked in
git. It names the proof crate, the production functions it reaches, the
harnesses with their named witnesses (covers) and named checks, the
coverage demanded of each function, the mutants with the exact checks
each must fail, the links to model actions, and the SHA-256 of every
input the result depends on. A run writes a generated result manifest,
`DIR/TARGET.result.json`, which is never tracked.

`run` performs these steps; the first that fails ends the run with its code.

1. Preconditions (exit 4). No variable of the environment and no Cargo
   configuration file may change the flags of the build; the proof
   workspace's lock file names no package from a registry (an unknown
   dependency fails closed); the compiler that Kani brings must be the one
   `proofs/TOOLCHAIN` pins, and then `proofs/preflight.sh` must pass.
   `--allow-host` accepts another host (a development machine): the
   preflight is skipped and the manifest says the result is not claimable.
2. Pre-checks (exit 11): the commands of the pin's `pre_checks`, for
   example an oracle compared with its source.
3. Harnesses (exit 6, 7): Kani on the whole proof crate, with no filter
   and only the pin's arguments. The harnesses it reports must be exactly
   the pin's (none missing, none unlisted, none reported twice). Each must
   be verified with no failed check; its covers must be exactly the
   pin's, by name, each satisfied once; each named check must be present
   and hold.
4. Coverage (exit 8, with `--coverage`): every region of each pinned
   function is covered under its harness, except the regions the pin
   audits by name with a reason, which must be exactly the uncovered
   ones; no harness reaches a product file that is not a pinned input.
5. Mutants (exit 9, with `--mutants`): in a copy of the sources, each
   mutant's text must occur exactly once in its function; Kani must run
   every harness to a verdict, and the failed checks of each harness must
   be exactly the mutant's `kills`. A compilation failure, a timeout or a
   failure elsewhere is not a kill.
6. Inputs (exit 5), last: every pinned input has its pinned digest, and so
   does every pinned function body (from its signature to its matching
   closing brace, found by a lexer of Rust, not by column). For a pin with
   `known_answer`, the digests this runner computes must reproduce the
   recorded file of the pilot byte for byte, and the harnesses and cover
   counts its list.

`record` runs steps 1 to 4, then rewrites the digests of the pin, never
anything else: a body that is not proved is never recorded. The pin's
other fields are written by hand and reviewed.

`collect` reads the result manifests under the directories given (the
artefacts of a CI matrix) and refuses (exit 12) a missing, duplicated or
unknown target, a result of another revision than `--revision` (default:
`git rev-parse HEAD`), of a dirty tree, not claimable, whose pin, runner
or inputs differ from the current ones, that did not pass, or that lacks
the clean, coverage or mutant mode; and checks each pin's model links
against the verdicts of their harnesses.

Exit codes: 0 pass; 2 usage; 3 a pin is malformed; 4 a precondition;
5 an input differs from its pin; 6 the harnesses run are not the pinned
ones; 7 a harness is not verified with its witnesses and checks;
8 coverage; 9 a mutant is not killed exactly; 11 a pre-check failed;
12 the collected results are refused.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess  # nosec B404 - fixed argv only
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

PROOFS = Path(__file__).resolve().parent
PRODUCT = PROOFS.parent
PINS = Path("proofs/pins")
SCHEMA = 1

USAGE, PIN, PRECONDITION, INPUTS, HARNESSES, VERDICTS = 2, 3, 4, 5, 6, 7
COVERAGE, MUTANTS, PRE_CHECKS, COLLECT = 8, 9, 11, 12

# Variables that would change what is compiled or how.
FLAG_VARIABLES = (
    "RUSTFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "CARGO_BUILD_RUSTFLAGS",
    "RUSTC_WRAPPER",
    "RUSTC_WORKSPACE_WRAPPER",
    "CARGO_BUILD_RUSTC_WRAPPER",
    "CARGO_BUILD_TARGET",
    "RUSTC",
    "KANI_FLAGS",
    "CBMC_FLAGS",
)
FLAG_PREFIXES = ("CARGO_PROFILE_", "CARGO_TARGET_X86_64", "CARGO_TARGET_AARCH64")

# Every input of every target, besides the files the pin names itself.
COMMON_INPUTS = (
    "proofs/run_proofs.py",
    "proofs/Cargo.toml",
    "proofs/Cargo.lock",
    "proofs/TOOLCHAIN",
    "proofs/preflight.sh",
    "tools/install-tools.sh",
    "Cargo.toml",
    "Cargo.lock",
    "crates/mqttiumd-core/Cargo.toml",
    "crates/mqttiumd-contract/Cargo.toml",
)


class Refusal(Exception):
    """A step that fails, with the exit code of that step."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# --- Pins ------------------------------------------------------------------


def _no_duplicates(pairs: list[tuple[str, object]]) -> dict[str, object]:
    keys = [key for key, _ in pairs]
    repeated = sorted({key for key in keys if keys.count(key) > 1})
    if repeated:
        raise Refusal(PIN, f"a key is given twice: {', '.join(repeated)}")
    return dict(pairs)


def parse_json(text: str, where: str) -> dict:
    try:
        data = json.loads(text, object_pairs_hook=_no_duplicates)
    except Refusal as refusal:
        raise Refusal(PIN, f"{where}: {refusal}") from None
    except ValueError as error:
        raise Refusal(PIN, f"{where}: not JSON: {error}") from None
    if not isinstance(data, dict):
        raise Refusal(PIN, f"{where}: not an object")
    return data


def _unique(where: str, names: list[str], what: str) -> None:
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise Refusal(PIN, f"{where}: {what} named twice: {repeated}")


def _strings(where: str, value: object, what: str) -> list[str]:
    if not isinstance(value, list) or not all(isinstance(item, str) and item for item in value):
        raise Refusal(PIN, f"{where}: {what} is a list of names")
    _unique(where, value, what)
    return value


def validate_pin(pin: dict, where: str) -> dict:
    """Refuse a pin that is malformed, or names its evidence twice."""
    required = {"schema", "target", "package", "statement", "time_limit_seconds", "kani_args",
                "functions", "harnesses", "files", "inputs", "bodies"}
    known = required | {"coverage", "pre_checks", "mutants", "models", "known_answer"}
    missing, unknown = sorted(required - set(pin)), sorted(set(pin) - known)
    if missing or unknown:
        raise Refusal(PIN, f"{where}: fields missing {missing}, unknown {unknown}")
    if pin["schema"] != SCHEMA:
        raise Refusal(PIN, f"{where}: schema {pin['schema']!r}, this runner reads {SCHEMA}")
    if not isinstance(pin["kani_args"], list) or not all(isinstance(a, str) for a in pin["kani_args"]):
        raise Refusal(PIN, f"{where}: 'kani_args' is a list of arguments")
    functions = pin["functions"]
    if not isinstance(functions, list) or not functions:
        raise Refusal(PIN, f"{where}: 'functions' lists the production functions")
    for function in functions:
        if not isinstance(function, dict) or set(function) != {"name", "file", "signature"}:
            raise Refusal(PIN, f"{where}: a function is {{name, file, signature}}")
    _unique(where, [f["name"] for f in functions], "function")
    harnesses = pin["harnesses"]
    if not isinstance(harnesses, list) or not harnesses:
        raise Refusal(PIN, f"{where}: 'harnesses' lists the harnesses")
    for harness in harnesses:
        if not isinstance(harness, dict) or set(harness) != {"name", "covers", "checks"}:
            raise Refusal(PIN, f"{where}: a harness is {{name, covers, checks}}")
        _strings(f"{where}/{harness['name']}", harness["covers"], "cover")
        _strings(f"{where}/{harness['name']}", harness["checks"], "check")
    names = [h["name"] for h in harnesses]
    _unique(where, names, "harness")
    every_cover = [c for h in harnesses for c in h["covers"]]
    _unique(where, every_cover, "cover (across harnesses)")
    for entry in pin.get("coverage", []):
        if set(entry) != {"function", "harness", "uncovered"} or entry["harness"] not in names:
            raise Refusal(PIN, f"{where}: a coverage entry is {{function, harness, uncovered}} "
                               "for a pinned harness")
        if entry["function"] not in [f["name"] for f in functions]:
            raise Refusal(PIN, f"{where}: coverage of {entry['function']}, not a pinned function")
        for region in entry["uncovered"]:
            if set(region) != {"region", "reason"} or not str(region["reason"]).strip():
                raise Refusal(PIN, f"{where}: an uncovered region is {{region, reason}}")
    mutants = pin.get("mutants", [])
    for mutant in mutants:
        if set(mutant) != {"name", "intent", "function", "find", "replace", "kills"}:
            raise Refusal(PIN, f"{where}: a mutant is {{name, intent, function, find, replace, kills}}")
        if mutant["function"] not in [f["name"] for f in functions]:
            raise Refusal(PIN, f"{where}/{mutant['name']}: mutates {mutant['function']}, "
                               "not a pinned function")
        if not mutant["kills"] or not all(h in names for h in mutant["kills"]):
            raise Refusal(PIN, f"{where}/{mutant['name']}: kills name pinned harnesses")
        for harness, checks in mutant["kills"].items():
            _strings(f"{where}/{mutant['name']}/{harness}", checks, "killed check")
        if mutant["find"] == mutant["replace"]:
            raise Refusal(PIN, f"{where}/{mutant['name']}: the mutant changes nothing")
    _unique(where, [m["name"] for m in mutants], "mutant")
    for model in pin.get("models", []):
        if set(model) != {"model", "action", "config", "harness", "bound", "model_rev"}:
            raise Refusal(PIN, f"{where}: a model link is "
                               "{model, action, config, harness, bound, model_rev}")
        if model["harness"] not in names:
            raise Refusal(PIN, f"{where}: model link to {model['harness']}, not a pinned harness")
    _unique(where, [f"{m['model']}/{m['action']}" for m in pin.get("models", [])], "model action")
    answer = pin.get("known_answer")
    if answer is not None and (set(answer) != {"record", "harness_list", "files"}
                               or not isinstance(answer["files"], list)):
        raise Refusal(PIN, f"{where}: a known answer is {{record, harness_list, files}}")
    _strings(where, pin["files"], "file")
    return pin


def pin_path(target: str, product: Path = PRODUCT) -> Path:
    return product / PINS / f"{target}.json"


def load_pin(target: str, product: Path = PRODUCT) -> dict:
    path = pin_path(target, product)
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", target) or not path.is_file():
        raise Refusal(USAGE, f"no target {target!r} (no {PINS / (target + '.json')})")
    pin = parse_json(path.read_text(encoding="utf-8"), str(PINS / path.name))
    if pin.get("target") != target:
        raise Refusal(PIN, f"{path.name}: names target {pin.get('target')!r}")
    return validate_pin(pin, path.name)


def targets(product: Path = PRODUCT) -> list[str]:
    return sorted(path.stem for path in (product / PINS).glob("*.json"))


# --- Inputs ----------------------------------------------------------------


def input_files(pin: dict) -> list[str]:
    """Every input of a target, in a fixed order: the common ones, the
    pin's own files, the files of its functions, its linked models."""
    files = [*COMMON_INPUTS, f"{PINS.as_posix()}/{pin['target']}.json"]
    files += pin["files"]
    files += [f["file"] for f in pin["functions"]]
    for model in pin.get("models", []):
        directory, module = model["model"].split("/", 1)
        files += [f"models/{directory}/{module}.tla", f"models/{directory}/{model['config']}"]
    seen: list[str] = []
    for file in files:
        if file not in seen:
            seen.append(file)
    # The pin's own digest cannot be in itself.
    return [file for file in seen if file != f"{PINS.as_posix()}/{pin['target']}.json"]


def current_inputs(pin: dict, product: Path = PRODUCT) -> dict[str, str | None]:
    found: dict[str, str | None] = {}
    for file in input_files(pin):
        path = product / file
        found[file] = sha256(path.read_bytes()) if path.is_file() else None
    return found


def current_bodies(pin: dict, product: Path = PRODUCT) -> dict[str, str | None]:
    found: dict[str, str | None] = {}
    for function in pin["functions"]:
        path = product / function["file"]
        try:
            found[function["name"]] = sha256(
                item_text(path.read_text(encoding="utf-8"), function["signature"]).encode()
            )
        except (OSError, ValueError):
            found[function["name"]] = None
    return found


def input_differences(pin: dict, product: Path = PRODUCT) -> list[str]:
    """What differs between the pinned inputs and the current files."""
    differences = []
    pinned, current = pin["inputs"], current_inputs(pin, product)
    for file in sorted(set(pinned) | set(current)):
        if file not in current:
            differences.append(f"{file}: pinned, no longer an input of the target")
        elif file not in pinned:
            differences.append(f"{file}: an input whose digest is not pinned")
        elif current[file] is None:
            differences.append(f"{file}: missing")
        elif current[file] != pinned[file]:
            differences.append(f"{file}: digest {current[file]} differs from the pinned "
                               f"{pinned[file]}")
    bodies = current_bodies(pin, product)
    for name in sorted(set(pin["bodies"]) | set(bodies)):
        if pin["bodies"].get(name) != bodies.get(name):
            differences.append(f"body of {name}: {bodies.get(name)} differs from the pinned "
                               f"{pin['bodies'].get(name)}")
    return differences


def model_rev(directory: Path, module: str, config: str) -> str:
    """The digest of a model as a proof link reads it: its module, the
    configuration, and the modules of the same directory it extends,
    transitively."""
    names, queue = [], [module]
    while queue:
        name = queue.pop(0)
        if name in names or not (directory / f"{name}.tla").is_file():
            continue
        names.append(name)
        text = (directory / f"{name}.tla").read_text(encoding="utf-8")
        for line in re.findall(r"^EXTENDS\s+(.+)$", text, flags=re.M):
            queue += [part.strip() for part in line.split(",")]
    digest = hashlib.sha256()
    for name in sorted(names):
        digest.update(f"{name}.tla\0".encode() + (directory / f"{name}.tla").read_bytes())
    path = directory / config
    digest.update(f"{config}\0".encode() + (path.read_bytes() if path.is_file() else b"\0missing"))
    return digest.hexdigest()


# --- Rust items --------------------------------------------------------------


def _skip_literal(text: str, i: int) -> int:
    """The index after a comment, string or character literal at `i`, or `i`."""
    if text.startswith("//", i):
        end = text.find("\n", i)
        return len(text) if end < 0 else end
    if text.startswith("/*", i):
        depth, j = 1, i + 2
        while depth and j < len(text):
            if text.startswith("/*", j):
                depth, j = depth + 1, j + 2
            elif text.startswith("*/", j):
                depth, j = depth - 1, j + 2
            else:
                j += 1
        if depth:
            raise ValueError("an unterminated block comment")
        return j
    raw = re.match(r'b?r(#*)"', text[i:])
    if raw and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
        close = '"' + raw.group(1)
        end = text.find(close, i + raw.end())
        if end < 0:
            raise ValueError("an unterminated raw string")
        return end + len(close)
    if text[i] == '"' or text.startswith('b"', i) and not (i and text[i - 1].isalnum()):
        j = i + (2 if text[i] == "b" else 1)
        while j < len(text):
            if text[j] == "\\":
                j += 2
            elif text[j] == '"':
                return j + 1
            else:
                j += 1
        raise ValueError("an unterminated string")
    if text[i] == "'":
        if text.startswith("\\", i + 1):
            end = text.find("'", i + 3)
            if end < 0:
                raise ValueError("an unterminated character")
            return end + 1
        if i + 2 < len(text) and text[i + 2] == "'":
            return i + 3
        return i + 1  # a lifetime or a label
    return i


def item_span(text: str, signature: str) -> tuple[int, int]:
    """Where the item that starts with `signature` starts and ends: from
    the signature to the brace that closes its body, and the newline after
    it. Braces inside comments, strings and characters do not count; the
    item may be indented (a method)."""
    if text.count(signature) != 1:
        raise ValueError(f"`{signature}` occurs {text.count(signature)} times")
    start = text.index(signature)
    i, depth, opened = start, 0, False
    while i < len(text):
        after = _skip_literal(text, i)
        if after != i:
            i = after
            continue
        char = text[i]
        if char == "{":
            depth, opened = depth + 1, True
        elif char == "}":
            depth -= 1
            if depth < 0:
                raise ValueError("a closing brace before the body")
            if opened and depth == 0:
                end = i + 1
                return start, end + 1 if text.startswith("\n", end) else end
        elif char == ";" and not opened:
            raise ValueError(f"`{signature}` has no body")
        i += 1
    raise ValueError(f"the body of `{signature}` is not closed")


def item_text(text: str, signature: str) -> str:
    start, end = item_span(text, signature)
    return text[start:end]


# --- Running commands --------------------------------------------------------


@dataclass
class Ran:
    code: int | None  # None: the time limit was exceeded
    output: str
    seconds: float
    peak_kib: int


def run_bounded(command: list[str], cwd: Path, limit: float,
                env: dict[str, str] | None = None) -> Ran:
    """Run a command in a session of its own, kill the whole group on a
    timeout, and measure its wall time and the peak resident memory of the
    largest process of its tree."""
    began = time.monotonic()
    process = subprocess.Popen(  # nosec B603 - fixed argv
        command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        start_new_session=True, env=env,
    )
    expired = threading.Event()

    def kill() -> None:
        expired.set()
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    timer = threading.Timer(limit, kill)
    timer.start()
    try:
        assert process.stdout is not None
        output = process.stdout.read()
        _, status, usage = os.wait4(process.pid, 0)
    finally:
        timer.cancel()
    process.returncode = os.waitstatus_to_exitcode(status)
    if expired.is_set():
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    code = None if expired.is_set() else process.returncode
    return Ran(code, output, time.monotonic() - began, usage.ru_maxrss)


# --- Reading the tool --------------------------------------------------------


@dataclass
class Check:
    name: str
    status: str
    description: str


@dataclass
class Harness:
    verdict: str
    checks: list[Check] = field(default_factory=list)
    body: str = ""

    def covers(self) -> list[Check]:
        return [c for c in self.checks if ".cover." in c.name]

    def properties(self) -> list[Check]:
        return [c for c in self.checks if ".cover." not in c.name]

    def failed(self) -> list[str]:
        return sorted({c.description for c in self.properties() if c.status == "FAILURE"})


_HARNESS = re.compile(r"^Checking harness ([\w:]+)\.\.\.$", re.M)
_CHECK = re.compile(
    r'^Check \d+: (\S+)\n\t - Status: (\w+)\n\t - Description: "(.*)"$', re.M
)


def parse_kani(output: str) -> dict[str, Harness]:
    """Each harness the tool ran, by its own account. Refuses an output in
    which a harness is reported twice, has no verdict, or the total does
    not count the harnesses reported."""
    parts = _HARNESS.split(output)
    results: dict[str, Harness] = {}
    for path, body in zip(parts[1::2], parts[2::2]):
        name = path.rsplit("::", 1)[-1]
        if name in results:
            raise Refusal(HARNESSES, f"the tool reports a harness named {name} twice")
        if "\nVERIFICATION:- SUCCESSFUL" in body:
            verdict = "verified"
        elif "\nVERIFICATION:- FAILED" in body:
            verdict = "failed"
        else:
            raise Refusal(VERDICTS, f"{name}: the tool gives no verdict")
        # The tool quotes the message of an assertion a second time.
        checks = [Check(n, s, d[1:-1] if len(d) > 1 and d[0] == d[-1] == '"' else d)
                  for n, s, d in _CHECK.findall(body)]
        results[name] = Harness(verdict, checks, body)
    total = re.search(
        r"^Complete - (\d+) successfully verified harnesses, (\d+) failures, (\d+) total\.$",
        output, flags=re.M,
    )
    if total is None or int(total.group(3)) != len(results):
        raise Refusal(VERDICTS, "the tool's report is not complete: "
                                f"{len(results)} harnesses read, total "
                                f"{total.group(3) if total else 'missing'}")
    return results


def judge_harnesses(pin: dict, results: dict[str, Harness]) -> list[str]:
    """Refuse unless the tool ran exactly the pinned harnesses, each
    verified, with exactly its covers satisfied and its checks holding.
    Returns the lines of the report."""
    listed = [h["name"] for h in pin["harnesses"]]
    unlisted = sorted(set(results) - set(listed))
    missing = sorted(set(listed) - set(results))
    if unlisted or missing:
        raise Refusal(HARNESSES, "the harnesses the tool ran are not the pinned ones: "
                                 f"not pinned {unlisted}, not run {missing}")
    report = []
    for harness in pin["harnesses"]:
        name, result = harness["name"], results[harness["name"]]
        failed = [c.description for c in result.checks if c.status == "FAILURE"]
        if result.verdict != "verified" or failed:
            raise Refusal(VERDICTS, f"{name}: not verified; failed checks {failed}")
        covers = [c.description for c in result.covers()]
        repeated = sorted({c for c in covers if covers.count(c) > 1})
        if repeated:
            raise Refusal(VERDICTS, f"{name}: covers named twice {repeated}")
        if sorted(covers) != sorted(harness["covers"]):
            raise Refusal(VERDICTS, f"{name}: the covers are not the pinned ones: "
                                    f"not pinned {sorted(set(covers) - set(harness['covers']))}, "
                                    f"missing {sorted(set(harness['covers']) - set(covers))}")
        unsatisfied = [c.description for c in result.covers() if c.status != "SATISFIED"]
        if unsatisfied:
            raise Refusal(VERDICTS, f"{name}: witnesses not satisfied {unsatisfied}")
        properties = {}
        for check in result.properties():
            properties.setdefault(check.description, []).append(check.status)
        for named in harness["checks"]:
            statuses = properties.get(named)
            if not statuses:
                raise Refusal(VERDICTS, f"{name}: the named check {named!r} is not in the report")
            if any(status != "SUCCESS" for status in statuses):
                raise Refusal(VERDICTS, f"{name}: the named check {named!r} is {statuses}")
        report.append(f"  {name:<52} verified, {len(result.properties())} checks, "
                      f"{len(covers)} of {len(covers)} witnesses")
    return report


def coverage_sections(output: str) -> dict[str, str]:
    parts = _HARNESS.split(output)
    return {path.rsplit("::", 1)[-1]: body for path, body in zip(parts[1::2], parts[2::2])}


def judge_coverage(pin: dict, output: str, product: Path) -> list[str]:
    sections = coverage_sections(output)
    listed = sorted(h["name"] for h in pin["harnesses"])
    if sorted(sections) != listed:
        raise Refusal(COVERAGE, f"the coverage run reported {sorted(sections)}, not {listed}")
    report = []
    for entry in pin.get("coverage", []):
        found = re.search(
            rf"^\S+ \({re.escape(entry['function'])}\)\n((?: \* .*\n)+)",
            sections[entry["harness"]], flags=re.M,
        )
        regions = found.group(1).splitlines() if found else []
        uncovered = sorted(r[3:].rsplit(" ", 1)[0] for r in regions if not r.endswith(" COVERED"))
        audited = sorted(r["region"] for r in entry["uncovered"])
        if not regions or uncovered != audited:
            raise Refusal(COVERAGE, f"{entry['function']} under {entry['harness']}: "
                                    f"{len(regions)} regions, uncovered {uncovered}, "
                                    f"audited {audited}")
        report.append(f"  coverage {entry['function']}: {len(regions) - len(uncovered)} of "
                      f"{len(regions)} regions under {entry['harness']}"
                      + (f", {len(audited)} audited" if audited else ""))
    # The reviewed list of the pin, not the recorded digests: a file the pin
    # no longer names must be refused here even while its digest is kept.
    inputs = {(product / file).resolve() for file in input_files(pin)}
    reached = set()
    for section in sections.values():
        for path in re.findall(r"^(\S+\.rs) \(", section, flags=re.M):
            file = (product / "proofs" / path).resolve()
            # The standard library belongs to the tool's compiler, which
            # the preflight pins; every file of the product must be pinned.
            if product.resolve() in file.parents:
                reached.add(file)
    unpinned = sorted(str(f.relative_to(product.resolve())) for f in reached - inputs)
    if unpinned:
        raise Refusal(COVERAGE, f"the proof reaches product files that are not pinned inputs: "
                                f"{unpinned}")
    report.append(f"  reached  {len(reached)} product files, all pinned")
    return report


def judge_mutant(mutant: dict, results: dict[str, Harness], harnesses: list[str]) -> str | None:
    """None when the mutant is killed exactly, or why it is not."""
    if sorted(results) != sorted(harnesses):
        return f"the tool ran {sorted(results)}, not every pinned harness"
    problems = []
    for name in harnesses:
        failed = results[name].failed()
        if results[name].verdict == "failed" and not failed:
            problems.append(f"{name}: failed without a failed property")
        expected = sorted(mutant["kills"].get(name, []))
        if failed != expected:
            problems.append(f"{name}: failed {failed}, expected exactly {expected}")
    return "; ".join(problems) or None


# --- Preconditions -----------------------------------------------------------


def pinned_value(text: str, name: str) -> str | None:
    found = re.search(rf'^{name}="?([^"\n]*)"?$', text, flags=re.M)
    return found.group(1) if found else None


def toolchain_facts(product: Path) -> dict[str, str]:
    """What the tool on PATH is, and what it brings."""
    tool = shutil.which("cargo-kani")
    if tool is None:
        raise Refusal(PRECONDITION, "cargo-kani is not on PATH")
    version = pinned_value((product / "tools/install-tools.sh").read_text(), "KANI_VERSION")
    done = subprocess.run([tool, "kani", "--version"], capture_output=True, text=True,  # nosec B603
                          check=False)
    home = Path(os.environ.get("KANI_HOME", Path.home() / ".kani")) / f"kani-{version}"
    record = home / "rust-toolchain-version"
    return {
        "tool": tool,
        "tool_version": done.stdout.strip() if done.returncode == 0 else "",
        "toolchain": record.read_text().strip() if record.is_file() else "",
        "expected_version": f"Kani Rust Verifier {version} (cargo plugin)",
    }


def preconditions(product: Path, allow_host: bool) -> dict[str, object]:
    for name in FLAG_VARIABLES:
        if os.environ.get(name):
            raise Refusal(PRECONDITION, f"{name} is set: the flags of a proof are its pin's only")
    for name in os.environ:
        if name.startswith(FLAG_PREFIXES) and os.environ[name]:
            raise Refusal(PRECONDITION, f"{name} is set: the flags of a proof are its pin's only")
    cargo_home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    places = [cargo_home, *[d / ".cargo" for d in [product / "proofs", *(product / "proofs").parents]]]
    for place in places:
        for name in ("config", "config.toml"):
            if (place / name).is_file():
                raise Refusal(PRECONDITION, f"{place / name} may change the build; refused")
    lock = (product / "proofs/Cargo.lock").read_text()
    if re.search(r"^source = ", lock, flags=re.M):
        raise Refusal(PRECONDITION, "proofs/Cargo.lock names a package from a registry or git: "
                                    "an unknown dependency of a proof")
    facts = toolchain_facts(product)
    expected = pinned_value((product / "proofs/TOOLCHAIN").read_text(), "KANI_RUST_TOOLCHAIN")
    cbmc = pinned_value((product / "proofs/TOOLCHAIN").read_text(), "CBMC_VERSION")
    wanted = f"{facts['expected_version']}\nCBMC {cbmc}"
    if facts["tool_version"] != wanted:
        raise Refusal(PRECONDITION, f"{facts['tool']} reports {facts['tool_version']!r}, "
                                    f"the pinned tool {wanted!r}")
    claimable = facts["toolchain"] == expected
    if not claimable and not allow_host:
        raise Refusal(PRECONDITION, f"Kani brings {facts['toolchain'] or 'nothing'}, "
                                    f"proofs/TOOLCHAIN pins {expected}")
    if claimable:
        done = run_bounded([str(product / "proofs/preflight.sh")], product, 900,
                           {**os.environ, "PREFLIGHT_OUT": str(OUT / "preflight")})
        if done.code != 0:
            print(done.output, file=sys.stderr)
            raise Refusal(PRECONDITION, f"the preflight exited with {done.code}")
    return {**facts, "pinned_toolchain": expected, "claimable": claimable,
            "preflight": "passed" if claimable else "skipped: host differs from proofs/TOOLCHAIN"}


def revision(product: Path) -> tuple[str, bool]:
    head = subprocess.run(["git", "-C", str(product), "rev-parse", "HEAD"],  # nosec B603 B607
                          capture_output=True, text=True, check=False)
    if head.returncode != 0:
        return "unknown", True
    status = subprocess.run(["git", "-C", str(product), "status", "--porcelain", "--", "."],  # nosec
                            capture_output=True, text=True, check=False)
    return head.stdout.strip(), bool(status.stdout.strip()) or status.returncode != 0


# --- Steps -------------------------------------------------------------------

OUT = PROOFS / "target/proof-results"


def kani_command(pin: dict) -> list[str]:
    tool = shutil.which("cargo-kani") or "cargo-kani"
    return [tool, "kani", "-p", pin["package"], *pin["kani_args"]]


def copy_sources(destination: Path, product: Path) -> None:
    """The product workspace, the proof workspace, the models and the
    tools, without build output."""
    skip = shutil.ignore_patterns("target", "runs", "__pycache__")
    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
        shutil.copy2(product / name, destination / name)
    for name in ("crates", "proofs", "tools", "models", "contracts"):
        shutil.copytree(product / name, destination / name, ignore=skip)


def run_mutants(pin: dict, product: Path, limit: float, scratch: Path | None,
                peaks: list[int] | None = None) -> dict[str, str]:
    harnesses = [h["name"] for h in pin["harnesses"]]
    verdicts: dict[str, str] = {}
    files = {f["name"]: f for f in pin["functions"]}
    with tempfile.TemporaryDirectory(prefix="mqttiumd-mutants-", dir=scratch) as directory:
        copy = Path(directory)
        copy_sources(copy, product)
        for mutant in pin["mutants"]:
            function = files[mutant["function"]]
            path = copy / function["file"]
            original = path.read_text(encoding="utf-8")
            try:
                start, end = item_span(original, function["signature"])
            except ValueError as error:
                verdicts[mutant["name"]] = f"inconclusive: {error}"
                continue
            body = original[start:end]
            if body.count(mutant["find"]) != 1:
                verdicts[mutant["name"]] = (f"inconclusive: the text to mutate occurs "
                                            f"{body.count(mutant['find'])} times in the function")
                continue
            path.write_text(original[:start] + body.replace(mutant["find"], mutant["replace"])
                            + original[end:], encoding="utf-8")
            ran = run_bounded(kani_command(pin), copy / "proofs", limit)
            path.write_text(original, encoding="utf-8")
            if peaks is not None:
                peaks.append(ran.peak_kib)
            if ran.code is None:
                verdicts[mutant["name"]] = "inconclusive: timed out"
                continue
            try:
                results = parse_kani(ran.output)
            except Refusal as refusal:
                print(ran.output[-2000:], file=sys.stderr)
                verdicts[mutant["name"]] = f"inconclusive: {refusal} (a build failure is not a kill)"
                continue
            problem = judge_mutant(mutant, results, harnesses)
            verdicts[mutant["name"]] = "killed exactly" if problem is None else f"NOT KILLED: {problem}"
            print(f"  mutant {mutant['name']:<44} {verdicts[mutant['name']]} ({ran.seconds:.1f} s)")
    return verdicts


def known_answer(pin: dict, product: Path) -> None:
    """The record and the harness list of the pilot, reproduced exactly."""
    answer = pin.get("known_answer")
    if answer is None:
        return
    lines = []
    for file in answer["files"]:
        lines.append(f"file {sha256((product / file).read_bytes())} {file}")
        for function in pin["functions"]:
            if function["file"] == file:
                body = item_text((product / file).read_text(encoding="utf-8"), function["signature"])
                lines.append(f"body {sha256(body.encode())} {function['name'].rsplit('::', 1)[-1]}")
    computed = "\n".join(lines) + "\n"
    recorded = (product / answer["record"]).read_text(encoding="utf-8")
    if computed != recorded:
        changed = sorted(set(computed.splitlines()) ^ set(recorded.splitlines()))
        raise Refusal(INPUTS, f"the digests do not reproduce {answer['record']}: {changed}")
    listed = {}
    for line in (product / answer["harness_list"]).read_text().splitlines():
        if line and not line.startswith("#"):
            name, count = line.split()
            listed[name] = int(count)
    ours = {h["name"]: len(h["covers"]) for h in pin["harnesses"]}
    if ours != listed:
        raise Refusal(INPUTS, f"the harnesses and covers do not reproduce "
                              f"{answer['harness_list']}: {sorted(set(ours.items()) ^ set(listed.items()))}")


def run_target(target: str, coverage: bool, mutants: bool, record: bool, out: Path,
               allow_host: bool, scratch: Path | None, product: Path = PRODUCT) -> int:
    started = time.monotonic()
    pin = load_pin(target, product)
    out.mkdir(parents=True, exist_ok=True)
    global OUT
    OUT = out
    facts = preconditions(product, allow_host)
    limit = float(os.environ.get("PROOF_TIME_LIMIT_SECONDS", pin["time_limit_seconds"]))
    timings: dict[str, dict[str, float | int]] = {}

    for command in pin.get("pre_checks", []):
        ran = run_bounded([sys.executable if command[0] == "python3" else command[0], *command[1:]],
                          product, limit)
        (out / f"{target}.pre-check.log").write_text(ran.output)
        if ran.code != 0:
            raise Refusal(PRE_CHECKS, f"{' '.join(command)} exited with {ran.code}:\n"
                                      f"{ran.output[-1500:]}")

    ran = run_bounded(kani_command(pin), product / "proofs", limit)
    (out / f"{target}.harnesses.log").write_text(ran.output)
    timings["clean"] = {"seconds": round(ran.seconds, 1), "peak_kib": ran.peak_kib}
    if ran.code is None:
        raise Refusal(VERDICTS, f"the tool timed out after {limit:.0f} s")
    results = parse_kani(ran.output)
    report = judge_harnesses(pin, results)
    if ran.code != 0:
        raise Refusal(VERDICTS, f"the tool exited with {ran.code} although every harness is verified")
    print("\n".join(report))

    if coverage or record:
        ran = run_bounded([*kani_command(pin), "--coverage", "-Z", "source-coverage"],
                          product / "proofs", limit)
        (out / f"{target}.coverage.log").write_text(ran.output)
        timings["coverage"] = {"seconds": round(ran.seconds, 1), "peak_kib": ran.peak_kib}
        if ran.code != 0:
            raise Refusal(COVERAGE, f"the coverage run exited with {ran.code}")
        print("\n".join(judge_coverage(pin, ran.output, product)))

    mutant_verdicts: dict[str, str] = {}
    if mutants and not record:
        began = time.monotonic()
        peaks: list[int] = []
        mutant_verdicts = run_mutants(pin, product, limit, scratch, peaks)
        timings["mutants"] = {"seconds": round(time.monotonic() - began, 1),
                              "count": len(pin.get("mutants", [])),
                              "peak_kib": max(peaks, default=0)}
        missed = {n: v for n, v in mutant_verdicts.items() if v != "killed exactly"}
        if missed or len(mutant_verdicts) != len(pin.get("mutants", [])):
            raise Refusal(MUTANTS, f"mutants not killed exactly: {missed}")

    if record:
        path = pin_path(target, product)
        pin_text = path.read_text(encoding="utf-8")
        data = json.loads(pin_text)
        data["inputs"] = current_inputs(pin, product)
        data["bodies"] = current_bodies(pin, product)
        path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        pin = load_pin(target, product)

    known_answer(pin, product)
    differences = input_differences(pin, product)
    if differences:
        raise Refusal(INPUTS, "the inputs are not the pinned ones:\n  " + "\n  ".join(differences)
                      + "\nEverything else passed. Review the change, then run `record`.")

    rev, dirty = revision(product)
    manifest = {
        "schema": SCHEMA,
        "target": target,
        "revision": rev,
        "dirty": dirty,
        "claimable": bool(facts["claimable"]) and not dirty and rev != "unknown",
        "statement": pin["statement"],
        "tool": {k: facts[k] for k in ("tool_version", "toolchain", "pinned_toolchain", "preflight")},
        "command": kani_command(pin)[1:],
        "pin_sha256": sha256(pin_path(target, product).read_bytes()),
        "inputs": current_inputs(pin, product),
        "bodies": current_bodies(pin, product),
        "modes": sorted({"clean", *(["coverage"] if coverage else []),
                         *(["mutants"] if mutants and not record else [])}),
        "harnesses": {name: {"verdict": r.verdict,
                             "covers": sorted(c.description for c in r.covers()),
                             "checks": len(r.properties())} for name, r in results.items()},
        "mutants": mutant_verdicts,
        "timings": {**timings, "total_seconds": round(time.monotonic() - started, 1)},
        "verdict": "pass",
    }
    (out / f"{target}.result.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"proof {target}: PASS ({'claimable' if manifest['claimable'] else 'NOT claimable'}: "
          f"revision {rev}{', dirty' if dirty else ''}, toolchain {facts['toolchain']})")
    print(f"  manifest {out / (target + '.result.json')}")
    return 0


# --- Collection --------------------------------------------------------------

REQUIRED_MODES = ["clean", "coverage", "mutants"]


def collect(directories: list[Path], expected_revision: str | None,
            product: Path = PRODUCT) -> list[str]:
    """Defects of a set of result manifests, as a final gate."""
    defects: list[str] = []
    found: dict[str, list[tuple[Path, dict]]] = {}
    for directory in directories:
        for path in sorted(directory.rglob("*.result.json")):
            try:
                data = parse_json(path.read_text(encoding="utf-8"), str(path))
            except Refusal as refusal:
                defects.append(str(refusal))
                continue
            found.setdefault(str(data.get("target")), []).append((path, data))
    wanted = targets(product)
    if expected_revision is None:
        expected_revision, dirty = revision(product)
        if dirty:
            defects.append("the checkout that collects is dirty")
    for target in sorted(set(found) - set(wanted)):
        defects.append(f"{target}: a result for no pinned target")
    for target in wanted:
        results = found.get(target, [])
        if not results:
            defects.append(f"{target}: no result manifest")
            continue
        if len(results) > 1:
            defects.append(f"{target}: {len(results)} result manifests: "
                           f"{[str(p) for p, _ in results]}")
            continue
        _, data = results[0]
        pin = load_pin(target, product)
        checks = [
            (data.get("schema") == SCHEMA, f"schema {data.get('schema')!r}"),
            (data.get("revision") == expected_revision,
             f"revision {data.get('revision')}, expected {expected_revision}"),
            (data.get("dirty") is False, "run on a dirty tree"),
            (data.get("claimable") is True, "not claimable (another host, or no revision)"),
            (data.get("verdict") == "pass", f"verdict {data.get('verdict')!r}"),
            (data.get("pin_sha256") == sha256(pin_path(target, product).read_bytes()),
             "run against another pin"),
            (data.get("inputs") == current_inputs(pin, product), "run on other inputs"),
            (data.get("inputs") == pin["inputs"], "inputs other than the pinned ones"),
            (data.get("bodies") == pin["bodies"], "bodies other than the pinned ones"),
            (sorted(data.get("modes", [])) == REQUIRED_MODES,
             f"modes {data.get('modes')}, required {REQUIRED_MODES}"),
            (sorted(data.get("harnesses", {})) == sorted(h["name"] for h in pin["harnesses"]),
             "other harnesses than the pinned ones"),
            (all(r.get("verdict") == "verified" for r in data.get("harnesses", {}).values()),
             "a harness not verified"),
            (sorted(data.get("mutants", {})) == sorted(m["name"] for m in pin.get("mutants", []))
             and all(v == "killed exactly" for v in data.get("mutants", {}).values()),
             "mutants not all killed exactly"),
        ]
        defects += [f"{target}: {message}" for ok, message in checks if not ok]
        for harness in pin["harnesses"]:
            covers = data.get("harnesses", {}).get(harness["name"], {}).get("covers")
            if covers != sorted(harness["covers"]):
                defects.append(f"{target}/{harness['name']}: covers other than the pinned ones")
    defects += model_link_defects(product)
    return defects


def model_link_defects(product: Path) -> list[str]:
    """The model side of every pinned link, by the checker of the models."""
    import importlib.util

    spec = importlib.util.spec_from_file_location("check_models", product / "models/check_models.py")
    if spec is None or spec.loader is None:
        return ["models/check_models.py cannot be loaded"]
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    defects = []
    sidecars = sorted({m["model"] for t in targets(product) for m in load_pin(t, product).get("models", [])})
    for key in sidecars:
        directory, name = key.split("/", 1)
        path = product / "models" / directory / f"{name}.json"
        if not path.is_file():
            defects.append(f"{key}: a pin links a model that does not exist")
            continue
        sidecar = parse_json(path.read_text(encoding="utf-8"), str(path))
        text = (path.parent / f"{name}.tla").read_text(encoding="utf-8")
        defects += module.check_proved_by(name, sidecar, path.parent, text)
    return defects


# --- Command line ------------------------------------------------------------


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="proofs/run_proofs.py", add_help=True)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "record"):
        sub = commands.add_parser(name)
        sub.add_argument("target")
        sub.add_argument("--out", type=Path, default=OUT)
        sub.add_argument("--allow-host", action="store_true")
        sub.add_argument("--scratch", type=Path, default=None)
        if name == "run":
            sub.add_argument("--coverage", action="store_true")
            sub.add_argument("--mutants", action="store_true")
    sub = commands.add_parser("collect")
    sub.add_argument("directories", type=Path, nargs="+")
    sub.add_argument("--revision")
    commands.add_parser("targets")
    try:
        options = parser.parse_args(arguments)
    except SystemExit as exit_:
        return USAGE if exit_.code else 0
    try:
        if options.command == "targets":
            for target in targets():
                load_pin(target)
                print(target)
            return 0
        if options.command == "collect":
            defects = collect(options.directories, options.revision)
            for defect in defects:
                print(f"collect: {defect}", file=sys.stderr)
            if defects:
                return COLLECT
            print(f"collect: PASS, {len(targets())} targets at one revision")
            return 0
        return run_target(
            options.target,
            coverage=getattr(options, "coverage", False),
            mutants=getattr(options, "mutants", False),
            record=options.command == "record",
            out=options.out,
            allow_host=options.allow_host,
            scratch=options.scratch,
        )
    except Refusal as refusal:
        print(f"proof: FAIL: {refusal}", file=sys.stderr)
        return refusal.code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
