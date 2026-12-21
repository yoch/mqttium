#!/usr/bin/env python3
"""Discriminating tests of the shared proof runner: what its PASS is worth.

    python3 proofs/selftest.py [--only NAME] [--no-tool]

Each case breaks one thing the runner claims to check and expects the
refusal of that very check, by its exit code or its message. The cases
marked `tool` copy the sources to a temporary directory, break the copy
and run the runner of the copy with Kani; the others feed the runner's
own functions a pin, an output of the tool or a set of result manifests
built for the case. The production tree is never touched. Each family
has a control that must pass: a runner that refuses everything would pass
the other cases.

What is refused, by case: missing, duplicated or swapped evidence in a pin
(harnesses, covers, checks, mutants, kills); in the tool's output (a
harness reported twice, missing or unlisted; a cover missing, renamed,
duplicated, moved to another harness or unsatisfied; a named check missing
or failed; a report without a verdict or without its total); a mutant
whose failed checks are not exactly its kills (swapped between two
mutants, a subset, a superset, a failure elsewhere), whose text is absent,
or that does not build; an input that changed, a reached product file
that is not pinned, a body whose digest differs, a pilot record that is
not reproduced; a flag in the environment, a registry dependency; in the
collected results, a missing, duplicated or unknown target, another
revision, a dirty or unclaimable run, another pin, a missing mode.

When the compiler that Kani brings is not the one `proofs/TOOLCHAIN` pins
(a development machine), the tool cases pass `--allow-host` to the runner
and say so. Exit code: 0 when every case gives its expected verdict.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

HERE = Path(__file__).resolve().parent
PRODUCT = HERE.parent
sys.path.insert(0, str(HERE))
import run_proofs as rp  # noqa: E402

Problems = list[str]
CASES: list[tuple[str, bool, Callable[[], Problems]]] = []


def case(tool: bool = False) -> Callable[[Callable[[], Problems]], Callable[[], Problems]]:
    def register(function: Callable[[], Problems]) -> Callable[[], Problems]:
        CASES.append((function.__name__.removeprefix("case_"), tool, function))
        return function

    return register


def refused(action: Callable[[], object], code: int, needle: str = "") -> Problems:
    """The action raises the refusal of the step with `code`."""
    try:
        action()
    except rp.Refusal as refusal:
        problems = []
        if refusal.code != code:
            problems.append(f"refused with {refusal.code}, expected {code}: {refusal}")
        if needle not in str(refusal):
            problems.append(f"the refusal does not say {needle!r}: {refusal}")
        return problems
    return [f"not refused (expected exit {code})"]


# --- Synthetic outputs of the tool ---------------------------------------------

PIN = rp.load_pin("command")


def output(harnesses: dict[str, list[tuple[str, str, str]]], total: int | None = None,
           verdicts: dict[str, str] | None = None) -> str:
    """An output in the tool's format: per harness, its checks as (kind,
    status, description); kind is `cover` or `assertion`."""
    text = []
    for name, checks in harnesses.items():
        text.append(f"Checking harness harnesses::{name}...\nRESULTS:\n")
        for number, (kind, status, description) in enumerate(checks, start=1):
            quoted = f'"{description}"' if kind == "assertion" else description
            text.append(f"Check {number}: harnesses::{name}.{kind}.{number}\n"
                        f"\t - Status: {status}\n\t - Description: \"{quoted}\"\n"
                        f"\t - Location: src/lib.rs:1:1 in function harnesses::{name}\n\n")
        verdict = (verdicts or {}).get(name, "SUCCESSFUL")
        if verdict:
            text.append(f"\nVERIFICATION:- {verdict}\n")
    count = len(harnesses) if total is None else total
    text.append(f"Complete - {count} successfully verified harnesses, 0 failures, {count} total.\n")
    return "".join(text)


def passing(pin: dict = PIN) -> dict[str, list[tuple[str, str, str]]]:
    return {h["name"]: [("cover", "SATISFIED", c) for c in h["covers"]]
            + [("assertion", "SUCCESS", c) for c in h["checks"]]
            + [("assertion", "SUCCESS", "index out of bounds")] for h in pin["harnesses"]}


def judged(harnesses: dict, **kwargs: object) -> Callable[[], object]:
    return lambda: rp.judge_harnesses(PIN, rp.parse_kani(output(harnesses, **kwargs)))  # type: ignore[arg-type]


C1, DR = "c1_on_equals_the_registry_table", "m1a_deliver_result_refines"


@case()
def case_control_output_passes() -> Problems:
    """A complete, verified output with exactly the pinned evidence passes."""
    try:
        judged(passing())()
        return []
    except rp.Refusal as refusal:
        return [f"refused: {refusal}"]


@case()
def case_harness_reported_twice() -> Problems:
    """A harness the tool reports twice (two modules, one name)."""
    harnesses = passing()
    text = output(harnesses)
    first = text.index(f"Checking harness harnesses::{DR}")
    twice = text.replace("Complete - 4 successfully verified harnesses, 0 failures, 4 total.\n", "")
    twice += text[first:text.index("Checking harness", first + 1)].replace("harnesses::", "other::")
    twice += "Complete - 5 successfully verified harnesses, 0 failures, 5 total.\n"
    return refused(lambda: rp.parse_kani(twice), rp.HARNESSES, "twice")


@case()
def case_listed_harness_not_run() -> Problems:
    """A pinned harness the tool did not run."""
    harnesses = passing()
    del harnesses[DR]
    return refused(judged(harnesses), rp.HARNESSES, "not run ['m1a_deliver_result_refines']")


@case()
def case_unlisted_harness_run() -> Problems:
    """A harness the pin does not name."""
    harnesses = passing()
    harnesses["p99_unlisted"] = [("assertion", "SUCCESS", "x")]
    return refused(judged(harnesses), rp.HARNESSES, "not pinned ['p99_unlisted']")


@case()
def case_harness_without_verdict() -> Problems:
    """A harness whose section has no verdict."""
    return refused(judged(passing(), verdicts={DR: ""}), rp.VERDICTS, "no verdict")


@case()
def case_report_without_its_total() -> Problems:
    """A report whose total does not count the harnesses read."""
    return refused(judged(passing(), total=5), rp.VERDICTS, "not complete")


@case()
def case_cover_missing() -> Problems:
    """A pinned cover the tool does not report."""
    harnesses = passing()
    harnesses[C1] = [c for c in harnesses[C1] if c[2] != "B07: RejectedCertain, a replay with the same recipe"]
    return refused(judged(harnesses), rp.VERDICTS, "missing ['B07")


@case()
def case_cover_duplicated() -> Problems:
    """A cover reported twice in one harness."""
    harnesses = passing()
    harnesses[C1].append(("cover", "SATISFIED", harnesses[C1][0][2]))
    return refused(judged(harnesses), rp.VERDICTS, "covers named twice")


@case()
def case_covers_swapped_between_harnesses() -> Problems:
    """Two covers exchanged between two harnesses: the counts still match."""
    harnesses = passing()
    a = next(i for i, c in enumerate(harnesses[C1]) if c[0] == "cover")
    b = next(i for i, c in enumerate(harnesses[DR]) if c[0] == "cover")
    harnesses[C1][a], harnesses[DR][b] = harnesses[DR][b], harnesses[C1][a]
    return refused(judged(harnesses), rp.VERDICTS, "the covers are not the pinned ones")


@case()
def case_cover_unsatisfied() -> Problems:
    """A cover the solver cannot satisfy: a branch nobody reaches."""
    harnesses = passing()
    harnesses[C1][3] = ("cover", "UNSATISFIABLE", harnesses[C1][3][2])
    return refused(judged(harnesses), rp.VERDICTS, "witnesses not satisfied")


@case()
def case_named_check_missing() -> Problems:
    """A pinned check the report does not contain."""
    harnesses = passing()
    harnesses[DR] = [c for c in harnesses[DR] if not c[2].startswith("R3: a contradiction")]
    return refused(judged(harnesses), rp.VERDICTS, "is not in the report")


@case()
def case_named_check_unreachable() -> Problems:
    """A pinned check the tool reports unreachable: it proves nothing."""
    harnesses = passing()
    index = next(i for i, c in enumerate(harnesses[DR]) if c[2].startswith("R1:"))
    harnesses[DR][index] = ("assertion", "UNREACHABLE", harnesses[DR][index][2])
    return refused(judged(harnesses), rp.VERDICTS, "UNREACHABLE")


@case()
def case_failed_check() -> Problems:
    """A failed check, named or not."""
    harnesses = passing()
    harnesses[DR].append(("assertion", "FAILURE", "attempt to add with overflow"))
    return refused(judged(harnesses, verdicts={DR: "FAILED"}), rp.VERDICTS, "not verified")


# --- Pins --------------------------------------------------------------------


def pin_text(change: Callable[[dict], None]) -> str:
    data = copy.deepcopy(json.loads(rp.pin_path("command").read_text()))
    change(data)
    return json.dumps(data)


def validated(text: str) -> Callable[[], object]:
    return lambda: rp.validate_pin(rp.parse_json(text, "command.json"), "command.json")


@case()
def case_control_pins_load() -> Problems:
    """Every pin of the tree loads."""
    try:
        for target in rp.targets():
            rp.load_pin(target)
        return []
    except rp.Refusal as refusal:
        return [str(refusal)]


@case()
def case_pin_key_given_twice() -> Problems:
    """A JSON key given twice: the second would silently win."""
    text = rp.pin_path("command").read_text().replace('"kani_args": [],', '"kani_args": [],\n  "kani_args": ["--no-assertion-reach-checks"],', 1)
    return refused(validated(text), rp.PIN, "a key is given twice: kani_args")


@case()
def case_pin_harness_twice() -> Problems:
    """A harness pinned twice."""
    return refused(validated(pin_text(lambda d: d["harnesses"].append(d["harnesses"][1]))),
                   rp.PIN, "harness named twice")


@case()
def case_pin_cover_twice() -> Problems:
    """A cover pinned twice in one harness."""
    def change(d: dict) -> None:
        d["harnesses"][0]["covers"].append(d["harnesses"][0]["covers"][0])
    return refused(validated(pin_text(change)), rp.PIN, "cover named twice")


@case()
def case_pin_cover_in_two_harnesses() -> Problems:
    """One witness claimed by two harnesses."""
    def change(d: dict) -> None:
        d["harnesses"][1]["covers"].append(d["harnesses"][0]["covers"][0])
    return refused(validated(pin_text(change)), rp.PIN, "across harnesses")


@case()
def case_pin_mutant_twice() -> Problems:
    """A mutant pinned twice."""
    return refused(validated(pin_text(lambda d: d["mutants"].append(d["mutants"][0]))),
                   rp.PIN, "mutant named twice")


@case()
def case_pin_mutant_kills_no_harness() -> Problems:
    """A mutant whose kills name a harness the pin does not hold."""
    def change(d: dict) -> None:
        d["mutants"][0]["kills"] = {"p99_unlisted": ["x"]}
    return refused(validated(pin_text(change)), rp.PIN, "kills name pinned harnesses")


@case()
def case_pin_mutant_kills_empty() -> Problems:
    """A mutant that claims to be killed by nothing."""
    def change(d: dict) -> None:
        d["mutants"][0]["kills"] = {}
    return refused(validated(pin_text(change)), rp.PIN, "kills name pinned harnesses")


@case()
def case_pin_field_unknown_or_missing() -> Problems:
    """An unknown field, or a missing one."""
    return (refused(validated(pin_text(lambda d: d.update(stubs=[]))), rp.PIN, "unknown ['stubs']")
            + refused(validated(pin_text(lambda d: d.pop("bodies"))), rp.PIN, "missing ['bodies']"))


@case()
def case_pin_model_link_to_no_harness() -> Problems:
    """A model link to a harness the pin does not hold."""
    def change(d: dict) -> None:
        d["models"][0]["harness"] = "p99_unlisted"
    return refused(validated(pin_text(change)), rp.PIN, "not a pinned harness")


# --- Mutants -----------------------------------------------------------------


def mutant_results(kills: dict[str, list[str]]) -> dict[str, rp.Harness]:
    harnesses = passing()
    verdicts = {}
    for harness, checks in kills.items():
        harnesses[harness] += [("assertion", "FAILURE", c) for c in checks]
        verdicts[harness] = "FAILED"
    return rp.parse_kani(output(harnesses, verdicts=verdicts))


NAMES = [h["name"] for h in PIN["harnesses"]]


@case()
def case_control_mutant_killed_exactly() -> Problems:
    """Every pinned mutant, with exactly its kills, is killed exactly."""
    problems = []
    for mutant in PIN["mutants"]:
        verdict = rp.judge_mutant(mutant, mutant_results(mutant["kills"]), NAMES)
        if verdict is not None:
            problems.append(f"{mutant['name']}: {verdict}")
    return problems


@case()
def case_mutant_kills_swapped() -> Problems:
    """Two mutants whose kills are exchanged: each fails, but not as pinned."""
    a, b = PIN["mutants"][0], PIN["mutants"][2]
    problems = []
    for mutant, other in ((a, b), (b, a)):
        if rp.judge_mutant(mutant, mutant_results(other["kills"]), NAMES) is None:
            problems.append(f"{mutant['name']} accepted with the kills of {other['name']}")
    return problems


@case()
def case_mutant_kills_subset_superset_elsewhere() -> Problems:
    """Fewer failures than pinned, more, or a failure in another harness."""
    mutant = next(m for m in PIN["mutants"] if len(m["kills"]) == 2)
    first, second = list(mutant["kills"])
    variants = {
        "subset": {first: mutant["kills"][first]},
        "superset": {**mutant["kills"], first: [*mutant["kills"][first], "attempt to add with overflow"]},
        "elsewhere": {**mutant["kills"], "m1a_timeout_refines": ["R1: an enabled step of the model is a transition of the function"]},
    }
    return [f"{name}: accepted" for name, kills in variants.items()
            if rp.judge_mutant(mutant, mutant_results(kills), NAMES) is None]


@case()
def case_mutant_without_every_harness() -> Problems:
    """A mutant run in which a harness did not run to its verdict."""
    mutant = PIN["mutants"][0]
    results = mutant_results(mutant["kills"])
    del results["m1a_timeout_refines"]
    return [] if rp.judge_mutant(mutant, results, NAMES) else ["accepted"]


# --- Rust items, inputs, known answer ----------------------------------------


@case()
def case_item_span_reads_rust() -> Problems:
    """Braces in strings, raw strings, characters and comments do not count;
    a lifetime is not a character; a method may be indented."""
    text = (
        "impl X {\n"
        "    pub fn f<'a>(x: &'a str) -> char {\n"
        "        let _ = \"}\"; let _ = r#\"}\"#; let _ = '}'; let _ = '\\'';\n"
        "        // }\n        /* } /* } */ } */\n"
        "        if x.is_empty() { '{' } else { 'x' }\n"
        "    }\n"
        "    fn g() {}\n"
        "}\n"
    )
    start, end = rp.item_span(text, "pub fn f<'a>(")
    problems = []
    if not text[start:end].endswith("else { 'x' }\n    }\n"):
        problems.append(f"wrong span: {text[start:end]!r}")
    for signature in ("fn h(", "fn "):
        try:
            rp.item_span(text, signature)
            problems.append(f"{signature!r}: accepted")
        except ValueError:
            pass
    return problems


@case()
def case_known_answer_of_the_pilot() -> Problems:
    """The digests this runner computes reproduce the pilot's record."""
    try:
        rp.known_answer(rp.load_pin("credits"), PRODUCT)
        return []
    except rp.Refusal as refusal:
        return [str(refusal)]


def in_copy(action: Callable[[Path], Problems]) -> Problems:
    with tempfile.TemporaryDirectory(prefix="mqttiumd-proof-selftest-") as directory:
        product = Path(directory)
        rp.copy_sources(product, PRODUCT)
        return action(product)


def edit(product: Path, file: str, find: str, replace: str) -> None:
    path = product / file
    text = path.read_text(encoding="utf-8")
    if text.count(find) != 1:
        raise SystemExit(f"selftest: {find!r} occurs {text.count(find)} times in {file}")
    path.write_text(text.replace(find, replace), encoding="utf-8")


@case()
def case_known_answer_refuses_a_changed_body() -> Problems:
    """A changed body of the pilot's function is not reproduced."""
    def action(product: Path) -> Problems:
        edit(product, "crates/mqttiumd-core/src/credits.rs", "    if key != lease.key {\n",
             "    if lease.key != key {\n")
        return refused(lambda: rp.known_answer(rp.load_pin("credits", product), product),
                       rp.INPUTS, "do not reproduce")
    return in_copy(action)


@case()
def case_input_changes_are_listed() -> Problems:
    """A changed input, a changed body and a lock file are each listed."""
    def action(product: Path) -> Problems:
        edit(product, "crates/mqttiumd-core/src/command.rs", "    /// The verdict of the registry",
             "    /// The verdict, changed, of the registry")
        edit(product, "crates/mqttiumd-core/src/command.rs", "        use OutcomeClass as Class;\n",
             "        use OutcomeClass as Class; // changed\n")
        (product / "proofs/Cargo.lock").write_text((product / "proofs/Cargo.lock").read_text() + "\n")
        found = "\n".join(rp.input_differences(rp.load_pin("command", product), product))
        return [f"not listed: {item}" for item in
                ("crates/mqttiumd-core/src/command.rs: digest", "body of mqttiumd_core::command::CommandPhase::on",
                 "proofs/Cargo.lock: digest") if item not in found]
    return in_copy(action)


@case()
def case_oracle_differs_from_the_registry() -> Problems:
    """One cell of the oracle changed: the pre-check refuses it."""
    def action(product: Path) -> Problems:
        edit(product, "proofs/command/src/lib.rs", "/* Consumed */        [REJ, IGN, FLT,",
             "/* Consumed */        [REJ, IGN, IGN,")
        done = subprocess.run([sys.executable, str(product / "proofs/command/oracle.py")],
                              capture_output=True, text=True, check=False)
        problems = [] if done.returncode == 1 else [f"oracle exit {done.returncode}"]
        if "the oracle says IGNORE_STALE, the registry FAULT" not in done.stderr:
            problems.append(f"the cell is not named: {done.stderr}")
        return problems
    return in_copy(action)


# --- Preconditions and arguments -------------------------------------------------


@case()
def case_flags_in_the_environment() -> Problems:
    """A flag in the environment would change what is proved."""
    saved = os.environ.get("RUSTFLAGS")
    os.environ["RUSTFLAGS"] = "-C overflow-checks=off"
    try:
        return refused(lambda: rp.preconditions(PRODUCT, True), rp.PRECONDITION, "RUSTFLAGS")
    finally:
        if saved is None:
            del os.environ["RUSTFLAGS"]
        else:
            os.environ["RUSTFLAGS"] = saved


@case()
def case_registry_dependency() -> Problems:
    """A package from a registry in the proof workspace's lock file."""
    def action(product: Path) -> Problems:
        lock = product / "proofs/Cargo.lock"
        lock.write_text(lock.read_text() + '\n[[package]]\nname = "x"\nversion = "1.0.0"\n'
                        'source = "registry+https://github.com/rust-lang/crates.io-index"\n')
        return refused(lambda: rp.preconditions(product, True), rp.PRECONDITION, "registry")
    return in_copy(action)


@case()
def case_unknown_argument() -> Problems:
    """An unknown command or option is a usage error, not ignored."""
    codes = [rp.main(["frob"]), rp.main(["run", "command", "--recrod"]), rp.main(["run", "nothing"])]
    return [] if codes == [rp.USAGE] * 3 else [f"exit codes {codes}"]


@case()
def case_timeout_kills_the_whole_group() -> Problems:
    """A command that exceeds its limit is killed with its children."""
    marker = f"proof-selftest-orphan-{os.getpid()}"
    ran = rp.run_bounded(["sh", "-c", f"(exec -a {marker} sleep 60) & sleep 60"], HERE, 1)
    problems = [] if ran.code is None else [f"the timeout was not reported: {ran.code}"]
    left = subprocess.run(["pgrep", "-f", marker], capture_output=True, text=True, check=False)
    if left.stdout.split():
        problems.append(f"a child still runs: {left.stdout.split()}")
        subprocess.run(["pkill", "-f", marker], check=False)
    return problems


# --- Collection ----------------------------------------------------------------


def manifests(directory: Path, revision: str, change: Callable[[dict, str], None] | None = None) -> None:
    for target in rp.targets():
        pin = rp.load_pin(target)
        data = {
            "schema": rp.SCHEMA, "target": target, "revision": revision, "dirty": False,
            "claimable": True, "verdict": "pass",
            "pin_sha256": rp.sha256(rp.pin_path(target).read_bytes()),
            "inputs": rp.current_inputs(pin), "bodies": rp.current_bodies(pin),
            "modes": ["clean", "coverage", "mutants"],
            "harnesses": {h["name"]: {"verdict": "verified", "covers": sorted(h["covers"])}
                          for h in pin["harnesses"]},
            "mutants": {m["name"]: "killed exactly" for m in pin.get("mutants", [])},
        }
        if change:
            change(data, target)
        (directory / target).mkdir()
        (directory / target / f"{target}.result.json").write_text(json.dumps(data))


def collected(change: Callable[[dict, str], None] | None = None,
              extra: Callable[[Path], None] | None = None) -> list[str]:
    with tempfile.TemporaryDirectory(prefix="mqttiumd-proof-collect-") as directory:
        manifests(Path(directory), "0" * 40, change)
        if extra:
            extra(Path(directory))
        return rp.collect([Path(directory)], "0" * 40)


@case()
def case_control_collection_passes() -> Problems:
    """One passing manifest per target, at the revision expected."""
    return collected()


@case()
def case_collection_refusals() -> Problems:
    """Missing, duplicated or unknown targets; another revision, a dirty or
    unclaimable run, another pin, a missing mode, a mutant not killed."""
    def only(target: str, update: dict) -> Callable[[dict, str], None]:
        return lambda data, name: data.update(update) if name == target else None

    def duplicate(directory: Path) -> None:
        (directory / "again").mkdir()
        (directory / "again/command.result.json").write_text((directory / "command/command.result.json").read_text())

    def remove(directory: Path) -> None:
        (directory / "credits/credits.result.json").unlink()

    def unknown(directory: Path) -> None:
        (directory / "command/other.result.json").write_text(json.dumps({"target": "other"}))

    variants = {
        "missing": (None, remove, "credits: no result manifest"),
        "duplicated": (None, duplicate, "command: 2 result manifests"),
        "unknown": (None, unknown, "other: a result for no pinned target"),
        "revision": (only("command", {"revision": "1" * 40}), None, "command: revision 1111"),
        "dirty": (only("command", {"dirty": True}), None, "command: run on a dirty tree"),
        "unclaimable": (only("command", {"claimable": False}), None, "command: not claimable"),
        "pin": (only("command", {"pin_sha256": "0"}), None, "command: run against another pin"),
        "mode": (only("command", {"modes": ["clean", "coverage"]}), None, "command: modes"),
        "mutant": (only("command", {"mutants": {}}), None, "command: mutants not all killed"),
        "verdict": (only("lease-lighten", {"verdict": "fail"}), None, "lease-lighten: verdict"),
    }
    problems = []
    for name, (change, extra, needle) in variants.items():
        found = collected(change, extra)
        if not any(needle in defect for defect in found):
            problems.append(f"{name}: not refused as {needle!r}: {found}")
    return problems


# --- Runs of the tool on a copy ----------------------------------------------------

ALLOW: list[str] = []


def run_copy(product: Path, *arguments: str) -> tuple[int, str]:
    done = subprocess.run(
        [sys.executable, str(product / "proofs/run_proofs.py"), *arguments, *ALLOW,
         "--out", str(product / "out")],
        cwd=product, capture_output=True, text=True, check=False,
    )
    return done.returncode, done.stdout + done.stderr


def expect(code: int, text: str, expected: int, needle: str = "") -> Problems:
    problems = [] if code == expected else [f"exit {code}, expected {expected}"]
    if needle and needle not in text:
        problems.append(f"the output does not say {needle!r}")
    return problems + ([text[-1500:]] if problems else [])


@case(tool=True)
def case_tool_unmodified_copy_passes() -> Problems:
    """The unmodified copy passes, with coverage: the runner does not refuse everything."""
    return in_copy(lambda p: expect(*run_copy(p, "run", "command", "--coverage"), 0, "proof command: PASS"))


@case(tool=True)
def case_tool_unlisted_harness() -> Problems:
    """A harness the pin does not name, behind a second attribute."""
    def action(product: Path) -> Problems:
        edit(product, "proofs/command/src/lib.rs", "    #[kani::proof]\n    fn m1a_timeout_refines() {",
             "    #[kani::proof]\n    #[kani::unwind(2)]\n    pub fn p99_unlisted() {\n"
             "        assert!(kani::any::<u8>() < 255);\n    }\n\n"
             "    #[kani::proof]\n    fn m1a_timeout_refines() {")
        return expect(*run_copy(product, "run", "command"), rp.HARNESSES, "not pinned ['p99_unlisted']")
    return in_copy(action)


@case(tool=True)
def case_tool_listed_harness_missing() -> Problems:
    """A pinned harness the source no longer declares as one."""
    def action(product: Path) -> Problems:
        edit(product, "proofs/command/src/lib.rs", "    #[kani::proof]\n    fn m1a_timeout_refines() {",
             "    #[allow(dead_code)]\n    fn m1a_timeout_refines() {")
        return expect(*run_copy(product, "run", "command"), rp.HARNESSES, "not run ['m1a_timeout_refines']")
    return in_copy(action)


@case(tool=True)
def case_tool_witnesses_swapped() -> Problems:
    """Two covers of the source exchange their harnesses: the counts match."""
    def action(product: Path) -> Problems:
        lib = "proofs/command/src/lib.rs"
        edit(product, lib, '"S2: Submit is disabled"', '"tmp"')
        edit(product, lib, '"T3: Timeout is disabled"', '"S2: Submit is disabled"')
        edit(product, lib, '"tmp"', '"T3: Timeout is disabled"')
        return expect(*run_copy(product, "run", "command"), rp.VERDICTS, "the covers are not the pinned ones")
    return in_copy(action)


@case(tool=True)
def case_tool_check_labels_swapped() -> Problems:
    """Two assertions of one harness exchange their labels: the harness still
    passes, and the exact kills of the mutants refuse it."""
    def action(product: Path) -> Problems:
        lib = "proofs/command/src/lib.rs"
        edit(product, lib, '"C1-B09a: an open command commits"', '"tmp"')
        edit(product, lib, '"C1-B09b: an open command is rejected"', '"C1-B09a: an open command commits"')
        edit(product, lib, '"tmp"', '"C1-B09b: an open command is rejected"')
        path = rp.pin_path("command", product)
        data = json.loads(path.read_text())
        data["mutants"] = [m for m in data["mutants"] if m["name"] == "commit-lands-consumed"]
        path.write_text(json.dumps(data, indent=2))
        return expect(*run_copy(product, "run", "command", "--mutants"), rp.MUTANTS,
                      "expected exactly ['C1-B09a: an open command commits']")
    return in_copy(action)


@case(tool=True)
def case_tool_reached_file_not_pinned() -> Problems:
    """A product file the proof reaches is not a pinned input."""
    def action(product: Path) -> Problems:
        path = rp.pin_path("credits", product)
        data = json.loads(path.read_text())
        data["files"].remove("crates/mqttiumd-contract/src/ids.rs")
        path.write_text(json.dumps(data, indent=2))
        return expect(*run_copy(product, "run", "credits", "--coverage"), rp.COVERAGE,
                      "crates/mqttiumd-contract/src/ids.rs")
    return in_copy(action)


@case(tool=True)
def case_tool_input_changed() -> Problems:
    """A comment of the function's file changes: the proof passes, the inputs do not."""
    def action(product: Path) -> Problems:
        edit(product, "crates/mqttiumd-core/src/command.rs", "/// Where a command stands.",
             "/// Where a command stands (changed).")
        return expect(*run_copy(product, "run", "command"), rp.INPUTS,
                      "crates/mqttiumd-core/src/command.rs: digest")
    return in_copy(action)


@case(tool=True)
def case_tool_mutant_not_killed_as_pinned() -> Problems:
    """A mutant whose pinned kills are not the checks that fail, and one
    whose text is absent: each is refused, neither counts as killed."""
    def action(product: Path) -> Problems:
        path = rp.pin_path("command", product)
        data = json.loads(path.read_text())
        wrong = copy.deepcopy(data["mutants"][0])
        wrong["kills"] = data["mutants"][2]["kills"]
        absent = {**copy.deepcopy(data["mutants"][1]), "name": "absent", "find": "no such text"}
        data["mutants"] = [wrong, absent]
        path.write_text(json.dumps(data, indent=2))
        code, text = run_copy(product, "run", "command", "--mutants")
        return (expect(code, text, rp.MUTANTS, "NOT KILLED")
                + expect(code, text, rp.MUTANTS, "occurs 0 times"))
    return in_copy(action)


@case(tool=True)
def case_tool_record_after_a_failed_harness() -> Problems:
    """`record` on a body that is not proved records nothing."""
    def action(product: Path) -> Problems:
        before = rp.pin_path("command", product).read_text()
        edit(product, "crates/mqttiumd-core/src/command.rs", "(_, Submit) => Reject,",
             "(_, Submit) => Transition(Self::Submitted),")
        code, text = run_copy(product, "record", "command")
        problems = expect(code, text, rp.VERDICTS, "not verified")
        if rp.pin_path("command", product).read_text() != before:
            problems.append("the pin was rewritten for a body that is not proved")
        return problems
    return in_copy(action)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", help="run this case only (name without `case_`)")
    parser.add_argument("--no-tool", action="store_true", help="skip the cases that run Kani")
    arguments = parser.parse_args()
    selected = [c for c in CASES if arguments.only in (None, c[0]) and not (arguments.no_tool and c[1])]
    if not selected:
        print(f"selftest: no case is named {arguments.only}", file=sys.stderr)
        return 1
    if any(tool for _, tool, _ in selected):
        try:
            facts = rp.toolchain_facts(PRODUCT)
        except rp.Refusal as refusal:
            print(f"selftest: {refusal}", file=sys.stderr)
            return 1
        expected = rp.pinned_value((PRODUCT / "proofs/TOOLCHAIN").read_text(), "KANI_RUST_TOOLCHAIN")
        if facts["toolchain"] != expected:
            ALLOW.append("--allow-host")
            print(f"selftest: Kani brings {facts['toolchain']}, not {expected}: "
                  "the tool cases run with --allow-host")
    failed = 0
    for name, tool, function in selected:
        problems = function()
        mark = "ok  " if not problems else "FAIL"
        print(f"{mark}  {name}{' (tool)' if tool else ''}: {function.__doc__.splitlines()[0]}")
        for problem in problems:
            for line in str(problem).splitlines():
                print(f"        {line}")
        failed += bool(problems)
    print(f"selftest: {len(selected) - failed} of {len(selected)} cases as expected")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
