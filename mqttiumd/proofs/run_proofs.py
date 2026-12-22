#!/usr/bin/env python3
"""The shared runner of the Kani proofs of mqttiumd.

    proofs/run_proofs.py run TARGET [--coverage] [--mutants] [--out DIR] [--allow-host]
    proofs/run_proofs.py record TARGET [--out DIR] [--allow-host]
    proofs/run_proofs.py collect DIR... [--revision SHA]
    proofs/run_proofs.py targets

A target is a reviewed input pin, `proofs/pins/TARGET.json`, tracked in
git: the proof crate and its packages, the production functions, the
harnesses with their named witnesses (covers) and checks, the regions of
each function, the mutants with the exact checks each must fail, the
links to model actions, and the SHA-256 of every input. A run keeps the
transcript of each command, `DIR/TARGET.COMMAND.log`, and, when all of
them pass, a result manifest, `DIR/TARGET.result.json`; neither is
tracked. A run first removes the manifest an earlier run left there.

`run` performs these steps; the first that fails ends the run with its code.

1. Preconditions (exit 4). No variable of the environment and no Cargo
   configuration file may change the build; the tool has the pinned
   version; the locked packages, with their manifests, features and build
   targets, are exactly the pin's (a registry package or a build script is
   one it does not list); Kani brings the compiler `proofs/TOOLCHAIN` pins,
   and `proofs/preflight.sh` passes on that compiler's host.
   `--allow-host` accepts another host: the preflight is skipped and the
   result is not claimable.
2. Pre-checks (exit 11): the commands of the pin's `pre_checks`.
3. Harnesses (exit 6, 7): Kani on the whole proof crate. Its transcript
   must be complete and agree with itself: every check read, one verdict
   per harness, totals that count them. The harnesses are exactly the
   pin's; each is verified, its covers exactly the pin's and satisfied,
   each named check present once and holding.
4. Coverage (exit 8, with `--coverage`): the regions of each pinned
   function, in its file and under its harness, are exactly the pin's, the
   covered ones and the uncovered ones it audits with a reason; every file
   reached is a pinned input.
5. Mutants (exit 9, with `--mutants`): in a copy of the sources, each
   mutant's text occurs once in its function; Kani must end with its status
   for a failed verification, and the failed checks, by place and label,
   must be exactly the mutant's `kills`. A build error, a signal, a timeout
   or any other failure is not a kill.
6. Inputs (exit 5), last: every input and every function body (from its
   signature to its closing brace) has its pinned digest and did not change
   during the run. A `known_answer` must be reproduced byte for byte.

`record` runs steps 1 to 4, then rewrites the digests of the pin, never
anything else: a body that is not proved is never recorded.

`collect` reads the results under the directories given (the artefacts of
a CI matrix) in a clean checkout of `--revision` (default: `HEAD`), and
refuses (exit 12) unless there is one per target, of that revision and of
the current pins and inputs, with every command of steps 1 to 5. It
believes no summary: it judges the transcripts again, by the same rules,
and requires the summary to say what they say. Then it checks the model
links of the pins.

Exit codes: 0 pass; 2 usage; 3 a malformed pin; 12 the results are
refused; the others as above.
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
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

PROOFS = Path(__file__).resolve().parent
PRODUCT = PROOFS.parent
PINS = "proofs/pins"
SCHEMA = 2

USAGE, PIN, PRECONDITION, INPUTS, HARNESSES, VERDICTS = 2, 3, 4, 5, 6, 7
COVERAGE, MUTANTS, PRE_CHECKS, COLLECT = 8, 9, 11, 12

# Variables that would change what is compiled or how.
FLAG_VARIABLES = re.compile(
    r"(CARGO_ENCODED_|CARGO_BUILD_)?RUSTFLAGS|(CARGO_BUILD_)?RUSTC(_WORKSPACE)?(_WRAPPER)?"
    r"|CARGO_BUILD_TARGET|KANI_FLAGS|CBMC_FLAGS|CARGO_PROFILE_.*|CARGO_TARGET_(X86_64|AARCH64).*"
)
# The arguments a pin may give Kani: neither disables a check.
SAFE_ARGUMENT = re.compile(r"--default-unwind=\d+|--solver=(cadical|kissat|minisat)")
# The status of Kani when a harness fails; a build error may share it, a
# signal does not.
VERIFICATION_FAILED = 1

# The inputs of every target, besides its packages and what its pin names.
COMMON_INPUTS = (
    "proofs/run_proofs.py",
    "proofs/Cargo.toml",
    "proofs/Cargo.lock",
    "proofs/TOOLCHAIN",
    "proofs/preflight.sh",
    "tools/install-tools.sh",
    "rust-toolchain.toml",
    "Cargo.toml",
    "Cargo.lock",
)
PREFLIGHT_PACKAGE = "mqttiumd-proof-preflight"


class Refusal(Exception):
    """A step that fails, with the exit code of that step."""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code


def require(condition: object, code: int, message: str) -> None:
    if not condition:
        raise Refusal(code, message)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def repeated(names: Iterable[object]) -> list[str]:
    listed = [str(name) for name in names]
    return sorted({name for name in listed if listed.count(name) > 1})


# --- Pins ------------------------------------------------------------------

PIN_FIELDS = {"schema", "target", "package", "module", "statement", "time_limit_seconds",
              "kani_args", "packages", "functions", "harnesses", "coverage", "files", "inputs",
              "bodies"}
PIN_OPTIONAL = {"pre_checks", "mutants", "models", "known_answer"}
# The fields of the entries of each list, and what names one entry.
ENTRIES = {
    "functions": ({"name", "file", "signature"}, ("name",)),
    "harnesses": ({"name", "covers", "checks"}, ("name",)),
    "coverage": ({"function", "harness", "covered", "uncovered"}, ("function",)),
    "mutants": ({"name", "intent", "function", "find", "replace", "kills"}, ("name",)),
    "models": ({"model", "action", "config", "harness", "bound", "model_rev"},
               ("model", "action", "config")),
}


def parse_json(text: str, where: str) -> dict:
    def once(pairs: list[tuple[str, object]]) -> dict[str, object]:
        twice = repeated(key for key, _ in pairs)
        require(not twice, PIN, f"{where}: a key is given twice: {', '.join(twice)}")
        return dict(pairs)

    try:
        data = json.loads(text, object_pairs_hook=once)
    except ValueError as error:
        raise Refusal(PIN, f"{where}: not JSON: {error}") from None
    require(isinstance(data, dict), PIN, f"{where}: not an object")
    return data


def names_once(where: str, value: object, what: str) -> None:
    require(isinstance(value, list) and all(isinstance(item, str) and item for item in value),
            PIN, f"{where}: {what} is a list of names")
    require(not repeated(value), PIN, f"{where}: {what} named twice: {repeated(value)}")  # type: ignore[arg-type]


def link_witness(model: dict) -> str:
    """The cover that ties a harness to one action: the transcription of the
    action in the proof crate holds it, so only a harness that calls that
    transcription reports it."""
    return f"refines {model['model']} {model['action']} under {model['config']}"


def validate_pin(pin: dict, where: str) -> dict:
    """Refuse a pin that is malformed, names its evidence twice, or claims
    evidence that would show nothing."""
    absent, unknown = PIN_FIELDS - set(pin), set(pin) - PIN_FIELDS - PIN_OPTIONAL
    require(not absent and not unknown, PIN,
            f"{where}: fields missing {sorted(absent)}, unknown {sorted(unknown)}")
    require(pin["schema"] == SCHEMA, PIN, f"{where}: schema {pin['schema']!r}, not {SCHEMA}")
    for kind, (fields, key) in ENTRIES.items():
        entries = pin.get(kind, [])
        require(isinstance(entries, list) and all(isinstance(e, dict) and set(e) == fields
                                                  for e in entries),
                PIN, f"{where}: '{kind}' lists entries of {sorted(fields)}")
        twice = repeated(" ".join(entry[k] for k in key) for entry in entries)
        require(not twice, PIN, f"{where}: {kind} entry named twice: {twice}")
    unsafe = [a for a in pin["kani_args"] if not SAFE_ARGUMENT.fullmatch(a)]
    require(not unsafe, PIN, f"{where}: arguments that are not reviewed as safe: {unsafe}")
    names_once(where, pin["files"], "file")
    functions = {f["name"] for f in pin["functions"]}
    harnesses = {h["name"]: h for h in pin["harnesses"]}
    require(functions and harnesses, PIN, f"{where}: no function or no harness")
    for name, harness in harnesses.items():
        names_once(f"{where}/{name}", harness["covers"], "cover")
        names_once(f"{where}/{name}", harness["checks"], "check")
    names_once(where, [c for h in harnesses.values() for c in h["covers"]], "cover (across harnesses)")
    require({c["function"] for c in pin["coverage"]} == functions, PIN,
            f"{where}: 'coverage' does not hold every pinned function")
    for entry in pin["coverage"]:
        require(entry["harness"] in harnesses, PIN, f"{where}: coverage under no pinned harness")
        require(entry["covered"] and all(set(r) == {"region", "reason"} and str(r["reason"]).strip()
                                         for r in entry["uncovered"]),
                PIN, f"{where}: coverage lists the covered regions, and {{region, reason}} for the others")
        names_once(where, entry["covered"] + [r["region"] for r in entry["uncovered"]], "region")
    for mutant in pin.get("mutants", []):
        at, kills = f"{where}/{mutant['name']}", mutant["kills"]
        require(re.fullmatch(r"[a-z0-9-]+", mutant["name"]) and mutant["function"] in functions
                and mutant["find"] != mutant["replace"], PIN,
                f"{at}: a mutant changes the text of a pinned function")
        require(kills and set(kills) <= set(harnesses), PIN, f"{at}: kills name pinned harnesses")
        for name, labels in kills.items():
            names_once(f"{at}/{name}", labels, "killed check")
            require(labels and set(labels) <= set(harnesses[name]["checks"]), PIN,
                    f"{at}: kills of {name} are not named checks of it: {labels}")
    for model in pin.get("models", []):
        require(link_witness(model) in harnesses.get(model["harness"], {}).get("covers", []), PIN,
                f"{where}: the harness {model['harness']} has no cover {link_witness(model)!r}")
    digests = [*pin["inputs"].values(), *pin["bodies"].values()]
    require(all(isinstance(d, str) and re.fullmatch(r"[0-9a-f]{64}", d) for d in digests), PIN,
            f"{where}: a digest is not a SHA-256")
    return pin


def pin_path(target: str, product: Path = PRODUCT) -> Path:
    return product / PINS / f"{target}.json"


def load_pin(target: str, product: Path = PRODUCT) -> dict:
    path = pin_path(target, product)
    require(re.fullmatch(r"[a-z0-9][a-z0-9-]*", target) and path.is_file(), USAGE,
            f"no target {target!r} (no {PINS}/{target}.json)")
    pin = validate_pin(parse_json(path.read_text(encoding="utf-8"), path.name), path.name)
    require(pin["target"] == target, PIN, f"{path.name}: names target {pin['target']!r}")
    return pin


def targets(product: Path = PRODUCT) -> list[str]:
    return sorted(path.stem for path in (product / PINS).glob("*.json"))


# --- Inputs ----------------------------------------------------------------


def input_files(pin: dict) -> list[str]:
    """Every input of a target, in a fixed order; not the pin, which cannot
    hold its own digest (a result holds it)."""
    files = [*COMMON_INPUTS]
    for package in pin["packages"].values():
        files += [package["manifest"], *(t.split(" ", 1)[1] for t in package["targets"])]
    files += pin["files"] + [f["file"] for f in pin["functions"]]
    for model in pin.get("models", []):
        directory, module = model["model"].split("/", 1)
        files += [f"models/{directory}/{module}.tla", f"models/{directory}/{model['config']}"]
    return list(dict.fromkeys(files))


def digests(pin: dict, product: Path = PRODUCT) -> dict[str, dict[str, str | None]]:
    """The digest of every input and body; None for one that is not found."""
    inputs: dict[str, str | None] = {}
    for file in input_files(pin):
        path = product / file
        inputs[file] = sha256(path.read_bytes()) if path.is_file() else None
    bodies: dict[str, str | None] = {}
    for function in pin["functions"]:
        try:
            text = (product / function["file"]).read_text(encoding="utf-8")
            bodies[function["name"]] = sha256(item_text(text, function["signature"]).encode())
        except (OSError, ValueError):
            bodies[function["name"]] = None
    return {"inputs": inputs, "bodies": bodies}


def input_differences(pin: dict, product: Path = PRODUCT) -> list[str]:
    """What differs between the pinned digests and the current files."""
    differences = []
    for kind, current in digests(pin, product).items():
        for name in sorted(set(pin[kind]) | set(current)):
            if name not in pin[kind]:
                differences.append(f"{name}: an input whose digest is not pinned")
            elif name not in current:
                differences.append(f"{name}: pinned, no longer an input of the target")
            elif current[name] is None or current[name] != pin[kind][name]:
                differences.append(f"{'body of ' if kind == 'bodies' else ''}{name}: digest "
                                   f"{current[name]} differs from the pinned {pin[kind][name]}")
    return differences


STANDARD_MODULES = {"Bags", "FiniteSets", "Integers", "Naturals", "Reals", "RealTime",
                    "Sequences", "TLC", "TLCExt"}


def model_rev(directory: Path, module: str, config: str) -> str:
    """The digest of a model as a proof link reads it: its module, the
    modules of the same directory it extends or instantiates, transitively,
    and the configuration. A module that is neither there nor standard is
    refused."""
    names, queue = [], [module]
    while queue:
        name = queue.pop(0)
        path = directory / f"{name}.tla"
        if name in names or (name in STANDARD_MODULES and not path.is_file()):
            continue
        require(path.is_file(), INPUTS, f"{module}: module {name} is neither beside it nor standard")
        names.append(name)
        text = re.sub(r"\\\*.*", " ", path.read_text(encoding="utf-8"))
        while (stripped := re.sub(r"\(\*(?:(?!\(\*|\*\)).)*\*\)", " ", text, flags=re.S)) != text:
            text = stripped
        for listed in re.findall(r"\bEXTENDS\s+(\w+(?:\s*,\s*\w+)*)", text):
            queue += re.split(r"\s*,\s*", listed)
        queue += re.findall(r"\bINSTANCE\s+(\w+)", text)
    digest = hashlib.sha256()
    for file in [f"{name}.tla" for name in sorted(names)] + [config]:
        path = directory / file
        digest.update(f"{file}\0".encode() + (path.read_bytes() if path.is_file() else b"\0missing"))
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
    seconds: float = 0.0
    peak_kib: int = 0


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
    description: str
    name: str
    location: str
    status: str

    @property
    def cover(self) -> bool:
        return ".cover." in self.name

    @property
    def place(self) -> tuple[str, str, str]:
        return self.description, self.name, self.location


@dataclass
class Harness:
    verified: bool
    checks: list[Check]
    # Per block of the coverage report: file, function, regions by status.
    blocks: list[tuple[str, str, dict[str, bool]]] = field(default_factory=list)

    def failed(self) -> list[Check]:
        return [c for c in self.checks if c.status == "FAILURE"]


_CHECK = re.compile(r'Check (\d+): (.+)\n\t - Status: (\w+)\n\t - Description: "(.*)"\n'
                    r"(?:\t - Location: (.+)\n)?\n")
_BLOCK = re.compile(r"(.+?\.rs) \((.+)\)\n((?: \* \d+:\d+ - \d+:\d+ (?:UN)?COVERED\n)+)\n")
_TOTAL = re.compile(r"Complete - (\d+) successfully verified harnesses, (\d+) failures, (\d+) total\.\s*")


def between(text: str, start: str, end: str, what: str) -> str:
    parts = text.split(start)
    require(len(parts) == 2 and parts[1].count(end) == 1, VERDICTS, f"{what}: malformed or cut short")
    return parts[1].split(end)[0]


def in_sequence(pattern: re.Pattern[str], text: str, what: str) -> list[re.Match[str]]:
    """The matches of a pattern that must account for the whole text."""
    found, at = [], 0
    while at < len(text):
        match = pattern.match(text, at)
        require(match, VERDICTS, f"{what}: malformed at {text[at:at + 80]!r}")
        assert match is not None
        found.append(match)
        at = match.end()
    return found


def read_harness(path: str, text: str, coverage: bool) -> Harness:
    checks = []
    for number, match in enumerate(in_sequence(
            _CHECK, between(text, "\nRESULTS:\n", "\nSUMMARY:\n", path), path), start=1):
        index, name, status, description, location = match.groups()
        known = ("SATISFIED", "UNSATISFIABLE", "UNREACHABLE") if ".cover." in name else \
                ("SUCCESS", "FAILURE", "UNREACHABLE")
        require(int(index) == number and status in known, VERDICTS,
                f"{path}: check {index} ({status}) where check {number} is expected with one of {known}")
        # The tool quotes the message of an assertion a second time.
        if len(description) > 1 and description[0] == description[-1] == '"':
            description = description[1:-1]
        checks.append(Check(description, name, location or "", status))
    covers = [c for c in checks if c.cover]
    failures = sum(c.status == "FAILURE" for c in checks)
    verdicts = re.findall(r"^VERIFICATION:-.*$", text, flags=re.M)
    require(verdicts == ["VERIFICATION:- " + ("FAILED" if failures else "SUCCESSFUL")], VERDICTS,
            f"{path}: {failures} failed checks, and the verdicts are {verdicts}")
    counted = re.findall(r"^ \*\* (\d+) of (\d+) failed", text, flags=re.M)
    met = re.findall(r"^ \*\* (\d+) of (\d+) cover properties satisfied", text, flags=re.M)
    satisfied = sum(c.status == "SATISFIED" for c in covers)
    require(counted == [(str(failures), str(len(checks) - len(covers)))]
            and met == ([(str(satisfied), str(len(covers)))] if covers else []), VERDICTS,
            f"{path}: the summary {counted + met} does not count the checks read")
    harness = Harness(not failures, checks)
    if coverage:
        report = between(text, "\nSource-based code coverage results:\n\n", "Verification Time:", path)
        for block in in_sequence(_BLOCK, report, path):
            lines = [line[3:].rsplit(" ", 1) for line in block.group(3).splitlines()]
            require(not repeated(region for region, _ in lines), COVERAGE,
                    f"{path}: a region of {block.group(2)} is reported twice")
            harness.blocks.append((block.group(1), block.group(2),
                                   {region: status == "COVERED" for region, status in lines}))
    return harness


def read_kani(output: str, coverage: bool = False) -> dict[str, Harness]:
    """Each harness the tool ran, by its full path. Refuses a transcript
    that is not complete or does not agree with itself."""
    body, _, end = output.partition("\nManual Harness Summary:\n")
    total = re.fullmatch(r"(?:Verification failed for - .+\n)*" + _TOTAL.pattern, end)
    require(total, VERDICTS, "the tool's report is not complete: it does not end with one account")
    parts = re.split(r"^Checking harness (\S+)\.\.\.$", body, flags=re.M)
    twice = repeated(parts[1::2])
    require(not twice, HARNESSES, f"the tool reports a harness twice: {twice}")
    results = {path: read_harness(path, text, coverage) for path, text in zip(parts[1::2], parts[2::2])}
    verified = sum(h.verified for h in results.values())
    counts = (verified, len(results) - verified, len(results))
    assert total is not None
    require(tuple(map(int, total.groups())) == counts, VERDICTS,
            f"the tool's report is not complete: {counts} harnesses verified, failed and read, "
            f"and its account is {total.groups()}")
    return results


# --- Judging the evidence ------------------------------------------------------


def commands(pin: dict) -> dict[str, list[str]]:
    """The commands of a complete proof, by the name of their transcript."""
    kani = ["cargo-kani", "kani", "-p", pin["package"], *pin["kani_args"]]
    return {
        "packages": ["cargo", "metadata", "--quiet", "--locked", "--offline", "--format-version=1"],
        "preflight": ["proofs/preflight.sh"],
        **{f"pre-check-{n}": argv for n, argv in enumerate(pin.get("pre_checks", []), start=1)},
        "harnesses": kani,
        "coverage": [*kani, "--coverage", "-Z", "source-coverage"],
        **{f"mutant-{mutant['name']}": kani for mutant in pin.get("mutants", [])},
    }


def pinned_value(product: Path, file: str, name: str) -> str:
    found = re.search(rf'^{name}="?([^"\n]+)"?$', (product / file).read_text(), flags=re.M)
    require(found, PRECONDITION, f"{file} does not pin {name}")
    assert found is not None
    return found.group(1)


def pinned_tool(product: Path) -> dict[str, str]:
    return {"kani": pinned_value(product, "tools/install-tools.sh", "KANI_VERSION"),
            "cbmc": pinned_value(product, "proofs/TOOLCHAIN", "CBMC_VERSION"),
            "toolchain": pinned_value(product, "proofs/TOOLCHAIN", "KANI_RUST_TOOLCHAIN")}


class Evidence:
    """What the commands of a target show, judged one by one against its
    pin: as they run, and again from their transcripts on collection.
    `root` is where the product was when they ran."""

    def __init__(self, pin: dict, product: Path, root: Path) -> None:
        self.pin, self.product, self.root = pin, product, root
        self.clean: dict[str, Harness] = {}
        self.summary: dict = {"harnesses": {}, "coverage": {}, "mutants": {}}

    def add(self, name: str, ran: Ran) -> str:
        """Judge the transcript of one command; a line of the report."""
        kind, _, item = name.partition("-")
        if kind == "mutant":
            return self.mutant(item, ran)
        code = {"harnesses": VERDICTS, "coverage": COVERAGE, "pre": PRE_CHECKS}.get(kind, PRECONDITION)
        if kind == "harnesses" and ran.code == VERIFICATION_FAILED:
            self.harnesses(ran)  # refuses, and names what failed
        require(ran.code == 0, code, f"{name}: " + ("timed out" if ran.code is None else
                f"exited with {ran.code}:\n{ran.output[-1500:]}"))
        judge = {"packages": self.packages, "preflight": self.preflight, "harnesses": self.harnesses,
                 "coverage": self.coverage}.get(kind)
        return judge(ran) if judge else f"{name}: passed"

    def packages(self, ran: Ran) -> str:
        data = parse_json(ran.output, "cargo metadata")
        packages = {p["id"]: p for p in data["packages"]}
        nodes = {n["id"]: n for n in data["resolve"]["nodes"]}
        queue = [i for i, p in packages.items() if p["name"] in (self.pin["package"], PREFLIGHT_PACKAGE)]
        found: dict[str, dict] = {}
        while queue:
            node = nodes[queue.pop()]
            package = packages[node["id"]]
            queue += [d for d in node["dependencies"] if packages[d]["name"] not in found]
            found[package["name"]] = {
                "manifest": os.path.relpath(package["manifest_path"], self.root),
                "features": node["features"],
                "targets": [f"{'/'.join(t['kind'])} {os.path.relpath(t['src_path'], self.root)}"
                            for t in package["targets"]
                            if not set(t["kind"]) <= {"test", "example", "bench"}],
            }
        pinned = self.pin["packages"]
        differ = sorted(n for n in {*found, *pinned} if found.get(n) != pinned.get(n))
        require(not differ, PRECONDITION, "the packages are not the pinned ones: "
                + "; ".join(f"{n}: {found.get(n)}, pinned {pinned.get(n)}" for n in differ))
        return f"packages: {len(found)}, as pinned"

    def preflight(self, ran: Ran) -> str:
        tool = pinned_tool(self.product)
        said = dict(re.findall(r"^  (tool version|compiler|target) +(.+)$", ran.output, flags=re.M))
        toolchain = said.get("compiler", "").rpartition("[")[2].rstrip("]")
        host = tool["toolchain"].split("-", 4)[-1]
        require("preflight: PASS" in ran.output.splitlines()
                and said.get("tool version") == f"Kani Rust Verifier {tool['kani']} (cargo plugin), "
                                                f"CBMC {tool['cbmc']}"
                and toolchain == tool["toolchain"] and said.get("target") == host,
                PRECONDITION, f"the preflight does not report the pinned tool {tool} on {host}: {said}")
        return f"preflight: passed on {host}"

    def harnesses(self, ran: Ran) -> str:
        self.clean = self.verified(read_kani(ran.output))
        for path, result in self.clean.items():
            covers = sum(c.cover for c in result.checks)
            self.summary["harnesses"][path] = {"checks": len(result.checks) - covers, "witnesses": covers}
        return "\n  ".join(f"{path}: verified, {s['checks']} checks, {s['witnesses']} witnesses"
                           for path, s in self.summary["harnesses"].items())

    def verified(self, results: dict[str, Harness]) -> dict[str, Harness]:
        """Exactly the pinned harnesses, each verified with its evidence."""
        pinned = {f"{self.pin['module']}::{h['name']}": h for h in self.pin["harnesses"]}
        require(set(results) == set(pinned), HARNESSES,
                "the harnesses the tool ran are not the pinned ones: "
                f"not pinned {sorted(set(results) - set(pinned))}, not run {sorted(set(pinned) - set(results))}")
        for path, harness in pinned.items():
            result = results[path]
            require(result.verified, VERDICTS,
                    f"{path}: not verified; failed checks {[c.description for c in result.failed()]}")
            covers = [c.description for c in result.checks if c.cover]
            require(sorted(covers) == sorted(harness["covers"]), VERDICTS,
                    f"{path}: the covers are not the pinned ones: twice {repeated(covers)}, not pinned "
                    f"{sorted(set(covers) - set(harness['covers']))}, missing "
                    f"{sorted(set(harness['covers']) - set(covers))}")
            unmet = [c.description for c in result.checks if c.cover and c.status != "SATISFIED"]
            require(not unmet, VERDICTS, f"{path}: witnesses not satisfied {unmet}")
            for label in harness["checks"]:
                statuses = [c.status for c in result.checks if not c.cover and c.description == label]
                require(statuses == ["SUCCESS"], VERDICTS,
                        f"{path}: the named check {label!r} is {statuses}, not one SUCCESS")
        return results

    def coverage(self, ran: Ran) -> str:
        results = self.verified(read_kani(ran.output, coverage=True))
        reached = {self.file(file) for h in results.values() for file, _, _ in h.blocks}
        unpinned = sorted(reached - set(input_files(self.pin)))
        require(not unpinned, COVERAGE, f"the proof reaches files that are not pinned inputs: {unpinned}")
        files = {f["name"]: f["file"] for f in self.pin["functions"]}
        for entry in self.pin["coverage"]:
            name = entry["function"]
            blocks = [(self.file(file), regions) for file, function, regions
                      in results[f"{self.pin['module']}::{entry['harness']}"].blocks if function == name]
            expected = {**{r: True for r in entry["covered"]},
                        **{r["region"]: False for r in entry["uncovered"]}}
            require(blocks == [(files[name], expected)], COVERAGE,
                    f"{name} under {entry['harness']}: {len(blocks)} reports; regions not as pinned: "
                    f"{sorted(set(expected.items()) ^ {i for _, r in blocks for i in r.items()})}")
            self.summary["coverage"][name] = {
                "harness": entry["harness"], "regions": len(expected), "covered": len(entry["covered"]),
                "audited": entry["uncovered"]}
        self.summary["reached"] = sorted(reached)
        return "\n  ".join(f"coverage of {n}: {s['covered']} of {s['regions']} regions, "
                           f"{len(s['audited'])} audited" for n, s in self.summary["coverage"].items())

    def file(self, reported: str) -> str:
        """A path of the coverage report, from the product's directory."""
        return os.path.relpath(os.path.join(self.root, "proofs", reported), self.root)

    def mutant(self, name: str, ran: Ran) -> str:
        """Killed exactly: failed at the places the clean run gives to the
        checks the pin names, and nowhere else."""
        kills = next(m["kills"] for m in self.pin["mutants"] if m["name"] == name)
        try:
            require(ran.code == VERIFICATION_FAILED, MUTANTS, f"Kani exited with {ran.code}")
            results = read_kani(ran.output)
            require(set(results) == set(self.clean), MUTANTS, "not every pinned harness ran")
        except Refusal as refusal:
            raise Refusal(MUTANTS, f"mutant {name}: inconclusive, not a kill: {refusal}") from None
        for path, result in results.items():
            labels = kills.get(path.removeprefix(f"{self.pin['module']}::"), [])
            wanted = sorted(c.place for c in self.clean[path].checks if not c.cover and c.description in labels)
            failed = sorted(c.place for c in result.failed())
            require(failed == wanted, MUTANTS, f"mutant {name}: NOT KILLED as pinned: "
                    f"{path} failed {failed}, expected exactly {wanted}")
        self.summary["mutants"][name] = kills
        return f"mutant {name}: killed exactly"


# --- Running a target ----------------------------------------------------------


def check_environment(product: Path) -> None:
    flags = sorted(n for n, value in os.environ.items() if value and FLAG_VARIABLES.fullmatch(n))
    require(not flags, PRECONDITION, f"{flags} set: the flags of a proof are its pin's only")
    homes = [Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")),
             *(d / ".cargo" for d in (product / "proofs", *(product / "proofs").parents))]
    for file in (home / name for home in homes for name in ("config", "config.toml")):
        require(not file.is_file(), PRECONDITION, f"{file} may change the build; refused")


def installed_toolchain(product: Path) -> str:
    """The toolchain of the tool on PATH, which must have the pinned version."""
    pinned = pinned_tool(product)
    tool = shutil.which("cargo-kani")
    require(tool, PRECONDITION, "cargo-kani is not on PATH")
    done = subprocess.run([str(tool), "kani", "--version"], capture_output=True, text=True,  # nosec B603
                          check=False)
    wanted = f"Kani Rust Verifier {pinned['kani']} (cargo plugin)\nCBMC {pinned['cbmc']}"
    require(done.returncode == 0 and done.stdout.strip() == wanted, PRECONDITION,
            f"{tool} reports {done.stdout.strip()!r}, the pinned tool {wanted!r}")
    home = Path(os.environ.get("KANI_HOME", Path.home() / ".kani")) / f"kani-{pinned['kani']}"
    record = home / "rust-toolchain-version"
    return record.read_text().strip() if record.is_file() else ""


def revision(product: Path) -> tuple[str, bool]:
    """The commit of the checkout, and whether it is dirty."""
    def git(*arguments: str) -> str | None:
        done = subprocess.run(["git", "-C", str(product), *arguments],  # nosec B603 B607
                              capture_output=True, text=True, check=False)
        return done.stdout.strip() if done.returncode == 0 else None

    return git("rev-parse", "HEAD") or "unknown", git("status", "--porcelain", "--", ".") != ""


def copy_sources(destination: Path, product: Path) -> None:
    """What a proof reads, without build output."""
    skip = shutil.ignore_patterns("target", "runs", "__pycache__")
    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
        shutil.copy2(product / name, destination / name)
    for name in ("crates", "proofs", "tools", "models", "contracts"):
        shutil.copytree(product / name, destination / name, ignore=skip)


def mutate(pin: dict, mutant: dict, copy: Path) -> tuple[Path, str]:
    """Apply a mutant to the copy; the file and its original text."""
    function = next(f for f in pin["functions"] if f["name"] == mutant["function"])
    path = copy / function["file"]
    original = path.read_text(encoding="utf-8")
    body = item_text(original, function["signature"])
    require(body.count(mutant["find"]) == 1, MUTANTS, f"mutant {mutant['name']}: inconclusive: the text "
            f"to mutate occurs {body.count(mutant['find'])} times in the function")
    path.write_text(original.replace(body, body.replace(mutant["find"], mutant["replace"])), encoding="utf-8")
    return path, original


def known_answer(pin: dict, product: Path) -> None:
    """The record and the harness list of the pilot, reproduced exactly."""
    answer = pin.get("known_answer")
    if answer is None:
        return
    found, lines = digests({**pin, "files": pin["files"] + answer["files"]}, product), []
    for file in answer["files"]:
        lines.append(f"file {found['inputs'][file]} {file}")
        lines += [f"body {found['bodies'][f['name']]} {f['name'].rsplit('::', 1)[-1]}"
                  for f in pin["functions"] if f["file"] == file]
    recorded = (product / answer["record"]).read_text(encoding="utf-8")
    require("\n".join(lines) + "\n" == recorded, INPUTS, f"the digests do not reproduce {answer['record']}: "
            f"{sorted(set(lines) ^ set(recorded.splitlines()))}")
    listed = [line.split() for line in (product / answer["harness_list"]).read_text().splitlines()
              if line and not line.startswith("#")]
    ours = [[h["name"], str(len(h["covers"]))] for h in pin["harnesses"]]
    require(sorted(ours) == sorted(listed), INPUTS,
            f"the harnesses and covers do not reproduce {answer['harness_list']}")


def write_result(pin: dict, runs: dict[str, Ran], evidence: Evidence, out: Path,
                 at: tuple[str, bool], product: Path) -> dict:
    """The result manifest of commands that all passed, their transcripts
    already beside it."""
    complete = set(runs) == set(commands(pin))
    manifest = {
        "schema": SCHEMA, "target": pin["target"], "statement": pin["statement"],
        "revision": at[0], "dirty": at[1], "root": str(evidence.root),
        "claimable": complete and at[0] != "unknown" and not at[1],
        "tool": pinned_tool(product),
        "pin_sha256": sha256(pin_path(pin["target"], product).read_bytes()),
        **digests(pin, product),
        "runs": {name: {"argv": commands(pin)[name], "exit": ran.code,
                        "transcript_sha256": sha256(ran.output.encode()),
                        "seconds": round(ran.seconds, 1), "peak_kib": ran.peak_kib}
                 for name, ran in runs.items()},
        **evidence.summary,
    }
    (out / f"{pin['target']}.result.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def run_target(target: str, coverage: bool, mutants: bool, record: bool, out: Path,
               allow_host: bool, scratch: Path | None, product: Path = PRODUCT) -> None:
    pin = load_pin(target, product)
    out = out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{target}.result.json").unlink(missing_ok=True)
    check_environment(product)
    toolchain, pinned = installed_toolchain(product), pinned_tool(product)["toolchain"]
    require(toolchain == pinned or allow_host, PRECONDITION,
            f"Kani brings {toolchain or 'nothing'}, proofs/TOOLCHAIN pins {pinned}")
    before = digests(pin, product)
    lost = [name for kind in before.values() for name, digest in kind.items() if digest is None]
    require(not lost, INPUTS, f"inputs or function bodies not found: {lost}")
    limit = float(os.environ.get("PROOF_TIME_LIMIT_SECONDS", pin["time_limit_seconds"]))
    evidence, runs = Evidence(pin, product, product), {}

    def step(name: str, place: Path) -> None:
        argv = commands(pin)[name]
        if name.startswith("pre"):  # the preflight and the pre-checks
            place = product
        program = str(place / argv[0]) if "/" in argv[0] else (
            sys.executable if argv[0] == "python3" else shutil.which(argv[0]) or argv[0])
        ran = run_bounded([program, *argv[1:]], place, limit,
                          {**os.environ, "PREFLIGHT_OUT": str(out / "preflight")})
        (out / f"{target}.{name}.log").write_text(ran.output, encoding="utf-8")
        print(f"  {evidence.add(name, ran)} ({ran.seconds:.1f} s)", flush=True)
        runs[name] = ran

    skipped = {"preflight"} if toolchain != pinned else set()
    if not (coverage or record):
        skipped.add("coverage")
    for name in commands(pin):
        if name not in skipped and not name.startswith("mutant-"):
            step(name, product / "proofs")
    if mutants:
        with tempfile.TemporaryDirectory(prefix="mqttiumd-mutants-", dir=scratch) as directory:
            copy = Path(directory)
            copy_sources(copy, product)
            for mutant in pin.get("mutants", []):
                path, original = mutate(pin, mutant, copy)
                step(f"mutant-{mutant['name']}", copy / "proofs")
                path.write_text(original, encoding="utf-8")

    require(digests(pin, product) == before, INPUTS, "an input changed during the run")
    if record:
        path = pin_path(target, product)
        data = {**json.loads(path.read_text(encoding="utf-8")), **before}
        path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        pin = evidence.pin = load_pin(target, product)
    known_answer(pin, product)
    differences = input_differences(pin, product)
    require(not differences, INPUTS, "the inputs are not the pinned ones:\n  " + "\n  ".join(differences)
            + "\nEverything else passed. Review the change, then run `record`.")
    result = write_result(pin, runs, evidence, out, revision(product), product)
    print(f"proof {target}: PASS ({'' if result['claimable'] else 'NOT '}claimable: revision "
          f"{result['revision']}{', dirty' if result['dirty'] else ''}, toolchain {toolchain}, "
          f"{len(runs)} of {len(commands(pin))} commands)")


# --- Collection --------------------------------------------------------------


def result_defects(target: str, path: Path, data: dict, expected: str, product: Path) -> list[str]:
    """The defects of one result: its description, then its transcripts,
    judged again."""
    pin = load_pin(target, product)
    wanted = {
        "schema": SCHEMA, "statement": pin["statement"], "revision": expected, "dirty": False,
        "claimable": True, "tool": pinned_tool(product),
        "pin_sha256": sha256(pin_path(target, product).read_bytes()),
        "inputs": pin["inputs"], "bodies": pin["bodies"],
    }
    defects = [f"{target}: {key} is not the expected one: {str(data.get(key))[:80]}"
               for key, value in wanted.items() if data.get(key) != value]
    defects += [f"{target}: {difference}" for difference in input_differences(pin, product)]
    runs, argv = data.get("runs", {}), commands(pin)
    if {name: run.get("argv") for name, run in runs.items()} != argv:
        return [*defects, f"{target}: the commands are not those of a complete proof: "
                          f"{sorted(set(runs) ^ set(argv)) or 'other arguments'}"]
    evidence = Evidence(pin, product, Path(str(data.get("root"))))
    try:
        for name in argv:
            log = path.parent / f"{target}.{name}.log"
            require(log.is_file(), COLLECT, f"{name}: no transcript")
            text = log.read_bytes()
            require(sha256(text) == runs[name].get("transcript_sha256"), COLLECT, f"{name}: another transcript")
            evidence.add(name, Ran(runs[name].get("exit"), text.decode()))
    except Refusal as refusal:
        return [*defects, f"{target}: {refusal}"]
    return defects + [f"{target}: {key} is not what the transcripts say"
                      for key, value in evidence.summary.items() if data.get(key) != value]


def collect(directories: list[Path], expected: str, product: Path = PRODUCT) -> list[str]:
    """Defects of a set of results, as a final gate."""
    defects: list[str] = []
    found: dict[str, list[tuple[Path, dict]]] = {target: [] for target in targets(product)}
    for path in (p for d in directories for p in sorted(d.rglob("*.result.json"))):
        try:
            data = parse_json(path.read_text(encoding="utf-8"), str(path))
        except Refusal as refusal:
            defects.append(str(refusal))
            continue
        if data.get("target") in found:
            found[data["target"]].append((path, data))
        else:
            defects.append(f"{data.get('target')}: a result for no pinned target")
    for target, results in found.items():
        if len(results) == 1:
            defects += result_defects(target, *results[0], expected, product)
        else:
            defects.append(f"{target}: {len(results)} result manifests, not one")
    return defects + model_link_defects(product)


def model_link_defects(product: Path) -> list[str]:
    """The model side of every pinned link, by the checker of the models."""
    sys.path.insert(0, str(product / "models"))
    import check_models

    defects = []
    for key in sorted({m["model"] for t in targets(product) for m in load_pin(t, product).get("models", [])}):
        path = product / "models" / f"{key}.json"
        if not path.is_file():
            defects.append(f"{key}: a pin links a model that does not exist")
            continue
        sidecar = parse_json(path.read_text(encoding="utf-8"), str(path))
        module = path.with_suffix(".tla").read_text(encoding="utf-8")
        defects += check_models.check_proved_by(path.stem, sidecar, path.parent, module)
    return defects


# --- Command line ------------------------------------------------------------


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="proofs/run_proofs.py")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "record"):
        sub = subparsers.add_parser(name)
        sub.add_argument("target")
        sub.add_argument("--out", type=Path, default=PROOFS / "target/proof-results")
        sub.add_argument("--allow-host", action="store_true")
        sub.add_argument("--scratch", type=Path)
        if name == "run":
            sub.add_argument("--coverage", action="store_true")
            sub.add_argument("--mutants", action="store_true")
    sub = subparsers.add_parser("collect")
    sub.add_argument("directories", type=Path, nargs="+")
    sub.add_argument("--revision")
    subparsers.add_parser("targets")
    try:
        options = parser.parse_args(arguments)
    except SystemExit as exit_:
        return USAGE if exit_.code else 0
    try:
        if options.command == "targets":
            print("\n".join(load_pin(target)["target"] for target in targets()))
        elif options.command == "collect":
            head, dirty = revision(PRODUCT)
            expected = options.revision or head
            defects = collect(options.directories, expected)
            if dirty or head != expected:
                defects.append(f"the checkout is {head}{', dirty' if dirty else ''}, not a clean {expected}")
            require(not defects, COLLECT, "the results are refused:\n  " + "\n  ".join(defects))
            print(f"collect: PASS, {len(targets())} targets at {expected}")
        else:
            record = options.command == "record"
            run_target(options.target, not record and options.coverage, not record and options.mutants,
                       record, options.out, options.allow_host, options.scratch)
    except Refusal as refusal:
        print(f"proof: FAIL: {refusal}", file=sys.stderr)
        return refusal.code
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
