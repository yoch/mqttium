#!/usr/bin/env python3
"""Discriminating tests of the shared proof runner: what its PASS is worth.

    python3 proofs/selftest.py [--only TEXT] [--no-tool]

Each case breaks one thing the runner claims to check and expects the
refusal of that very check, by its exit code and its message. The tables
below hold the cases, by what they break: a pin, a transcript of the tool,
a result under collection, a copy of the sources. The transcripts and the
results are built from the reviewed pins, the results by the runner's own
serialiser; a control of each kind must pass, since a runner that refuses
everything would pass the other cases. The cases of `TOOL` run Kani on a
copy (`--no-tool` leaves them out); the production tree is never touched.

When the compiler that Kani brings is not the one `proofs/TOOLCHAIN` pins
(a development machine), those cases pass `--allow-host` to the runner and
say so. Exit code: 0 when every case gives its expected verdict.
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

Change = Callable[[dict], object]
Edits = list[tuple[str, str]]
PIN = rp.load_pin("command")
C1, RESULT, SUBMIT, TIMEOUT = (h["name"] for h in PIN["harnesses"])
COVERS, CHECKS = PIN["harnesses"][0]["covers"], PIN["harnesses"][0]["checks"]
MUTANT = PIN["mutants"][0]
LIB, COMMAND = "proofs/command/src/lib.rs", "crates/mqttiumd-core/src/command.rs"
FUNCTION = PIN["functions"][0]["name"]


def edited(text: str, edits: Edits) -> str:
    for find, replace in edits:
        if find not in text:
            raise SystemExit(f"selftest: {find!r} is not in the text to edit")
        text = text.replace(find, replace, 1)
    return text


def problems(action: Callable[[], object], code: int, needle: str) -> list[str]:
    """Why the action is not refused with this code and message."""
    try:
        action()
    except rp.Refusal as refusal:
        if refusal.code == code and needle in str(refusal):
            return []
        return [f"refused with {refusal.code}, expected {code} and {needle!r}: {refusal}"]
    return [] if code == 0 else [f"not refused, expected {code} and {needle!r}"]


# --- Transcripts built from a pin -----------------------------------------------


def kani(pin: dict, coverage: bool = False, kills: dict | None = None) -> rp.Ran:
    kills, text = kills or {}, []
    for harness in pin["harnesses"]:
        path = f"{pin['module']}::{harness['name']}"
        failing = kills.get(harness["name"], [])
        checks = [("cover", "SATISFIED", c) for c in harness["covers"]]
        checks += [("assertion", "FAILURE" if c in failing else "SUCCESS", f'"{c}"') for c in harness["checks"]]
        checks += [("pointer_dereference", "SUCCESS", "dereference failure: dead object")]
        text.append(f"Checking harness {path}...\nCBMC\n\nRESULTS:\n")
        text += [f'Check {n}: <{path} as T>::f.{kind}.{n}\n\t - Status: {status}\n\t - Description: "{label}"\n'
                 f"\t - Location: src/lib.rs:{n}:1 in function {path}\n\n"
                 for n, (kind, status, label) in enumerate(checks, start=1)]
        covers = len(harness["covers"])
        text.append(f"\nSUMMARY:\n ** {len(failing)} of {len(checks) - covers} failed\n\n")
        text.append(f" ** {covers} of {covers} cover properties satisfied\n\n" if covers else "")
        text.append(f"\nVERIFICATION:- {'FAILED' if failing else 'SUCCESSFUL'}\n")
        if coverage:
            text.append("\nSource-based code coverage results:\n\n")
            for entry in (e for e in pin["coverage"] if e["harness"] == harness["name"]):
                file = next(f["file"] for f in pin["functions"] if f["name"] == entry["function"])
                regions = [f" * {r} COVERED\n" for r in entry["covered"]]
                regions += [f" * {r['region']} UNCOVERED\n" for r in entry["uncovered"]]
                text.append(f"{PRODUCT / file} ({entry['function']})\n{''.join(regions)}\n")
        text.append("Verification Time: 1s\n\n")
    text.append("Manual Harness Summary:\n")
    text += [f"Verification failed for - {pin['module']}::{name}\n" for name in kills]
    total = len(pin["harnesses"])
    text.append(f"Complete - {total - len(kills)} successfully verified harnesses, {len(kills)} failures, "
                f"{total} total.\n")
    return rp.Ran(1 if kills else 0, "".join(text))


def transcripts(pin: dict) -> dict[str, rp.Ran]:
    """What every command of a complete, passing proof prints."""
    tool = rp.pinned_tool(PRODUCT)
    metadata = {
        "packages": [{"id": name, "name": name, "manifest_path": str(PRODUCT / p["manifest"]),
                      "targets": [{"kind": [t.split()[0]], "src_path": str(PRODUCT / t.split()[1])}
                                  for t in p["targets"]]} for name, p in pin["packages"].items()],
        "resolve": {"nodes": [{"id": name, "features": p["features"], "dependencies": list(pin["packages"])}
                              for name, p in pin["packages"].items()]},
    }
    preflight = (f"preflight: PASS\n  tool version    Kani Rust Verifier {tool['kani']} (cargo plugin), "
                 f"CBMC {tool['cbmc']}\n  compiler        rustc 1.0 [{tool['toolchain']}]\n"
                 f"  target          {tool['toolchain'].split('-', 4)[-1]}\n")
    runs = {name: rp.Ran(0, "") for name in rp.commands(pin)}
    runs |= {"packages": rp.Ran(0, json.dumps(metadata)), "preflight": rp.Ran(0, preflight),
             "harnesses": kani(pin), "coverage": kani(pin, coverage=True)}
    return runs | {f"mutant-{m['name']}": kani(pin, kills=m["kills"]) for m in pin.get("mutants", [])}


def judge(command: str, change: Change | None, edits: Edits, status: int | None) -> None:
    """Judge one transcript of the pin of `command`, built from a changed
    copy of that pin, then edited, after an unchanged clean run."""
    source = copy.deepcopy(PIN)
    if change:
        change(source)
    ran = transcripts(source)[command]
    evidence = rp.Evidence(PIN, PRODUCT, PRODUCT)
    if command not in ("harnesses", "packages", "preflight"):
        evidence.add("harnesses", kani(PIN))
    evidence.add(command, rp.Ran(ran.code if status is None else status, edited(ran.output, edits)))


def exchange(d: dict) -> None:
    a, b = d["harnesses"][0]["covers"], d["harnesses"][2]["covers"]
    a[0], b[0] = b[0], a[0]


def kills(index: int, labels: dict) -> Change:
    return lambda d: d["mutants"][index].update(kills=labels)


OK = "VERIFICATION:- SUCCESSFUL\n"
TOTAL = "Complete - 4 successfully verified harnesses, 0 failures, 4 total."
KILLED = f"mutant-{MUTANT['name']}"
V, H, C, M, P = rp.VERDICTS, rp.HARNESSES, rp.COVERAGE, rp.MUTANTS, rp.PRECONDITION
# name: command, change of the pin it is built from, edits of the text, exit
# status of the command, expected refusal and message.
TRANSCRIPTS: dict[str, tuple[str, Change | None, Edits, int | None, int, str]] = {
    "harness missing": ("harnesses", lambda d: d["harnesses"].pop(), [], None, H, f"not run ['harnesses::{TIMEOUT}']"),
    "harness unlisted": ("harnesses", lambda d: d["harnesses"].append({"name": "p99", "covers": [], "checks": []}),
                         [], None, H, "not pinned ['harnesses::p99']"),
    "harness twice": ("harnesses", lambda d: d["harnesses"].append(d["harnesses"][0]), [], None, H, "twice"),
    "harness of another module": ("harnesses", lambda d: d.update(module="other"), [], None, H,
                                  f"not pinned ['other::{C1}'"),
    "no verdict": ("harnesses", None, [(OK, "")], None, V, "the verdicts are []"),
    "a second, contradictory verdict": ("harnesses", None, [(OK, OK + "VERIFICATION:- FAILED\n")], None, V,
                                        "'VERIFICATION:- FAILED']"),
    "account of failures": ("harnesses", None, [(TOTAL, TOTAL.replace("4 succ", "0 succ").replace("0 fail", "4 fail"))],
                            None, V, "its account is ('0', '4', '4')"),
    "no account": ("harnesses", None, [(TOTAL, "")], None, V, "not complete"),
    "two accounts": ("harnesses", None, [(TOTAL, f"{TOTAL}\n{TOTAL}")], None, V, "not complete"),
    "check of unknown status": ("harnesses", None, [("Status: SUCCESS", "Status: UNDETERMINED")], None, V,
                                "(UNDETERMINED)"),
    "malformed check": ("harnesses", None, [("\t - Status: SUCCESS\n", "")], None, V, "malformed at 'Check"),
    "check left out": ("harnesses", None, [("Check 3:", "Check 4:")], None, V, "where check 3 is expected"),
    "summary that miscounts": ("harnesses", None, [(" ** 0 of 19 failed", " ** 0 of 18 failed")], None, V,
                               "does not count the checks read"),
    "failed check, status zero": ("harnesses", lambda d: d["harnesses"][0]["checks"].append("overflow"),
                                  [("Status: SUCCESS", "Status: FAILURE")], None, V, "1 failed checks"),
    "successful transcript, other status": ("harnesses", None, [], 1, V, "exited with 1"),
    "cover missing": ("harnesses", lambda d: d["harnesses"][0]["covers"].pop(6), [], None, V, f"missing [{COVERS[6]!r}]"),
    "cover twice": ("harnesses", lambda d: d["harnesses"][0]["covers"].append(COVERS[0]), [], None, V, f"twice [{COVERS[0]!r}]"),
    "covers exchanged": ("harnesses", exchange, [], None, V, "the covers are not the pinned ones"),
    "cover not satisfied": ("harnesses", None, [("Status: SATISFIED", "Status: UNSATISFIABLE"),
                                                ("** 18 of 18", "** 17 of 18")], None, V, f"not satisfied [{COVERS[0]!r}]"),
    "named check missing": ("harnesses", lambda d: d["harnesses"][0]["checks"].pop(), [], None, V, "is [], not one"),
    "named check unreachable": ("harnesses", None, [("Status: SUCCESS", "Status: UNREACHABLE")], None, V,
                                "is ['UNREACHABLE'], not one"),
    "named check at two places": ("harnesses", lambda d: d["harnesses"][0]["checks"].append(CHECKS[0]), [], None, V,
                                  "is ['SUCCESS', 'SUCCESS'], not one"),
    "coverage of no product file": ("coverage", None, [(str(PRODUCT / COMMAND), "/tmp/other.rs")], None, C,
                                    "not pinned inputs: ['../"),
    "coverage of a file with a space": ("coverage", None, [(str(PRODUCT / COMMAND), str(PRODUCT / "a b.rs"))], None, C,
                                        "not pinned inputs: ['a b.rs']"),
    "coverage in another pinned file": ("coverage", None, [(COMMAND, "crates/mqttiumd-core/src/lib.rs")], None, C,
                                        "1 reports; regions not as pinned: []"),
    "coverage cut to one region": ("coverage", lambda d: d["coverage"][0].update(covered=["87:5 - 91:27"]), [], None, C,
                                   "('94:41 - 94:68', True)"),
    "coverage region not covered": ("coverage", None, [(" COVERED\n", " UNCOVERED\n")], None, C, "('87:5 - 91:27', False)"),
    "coverage of the function twice": ("coverage", lambda d: d["coverage"].append(d["coverage"][0]), [], None, C, "2 reports"),
    "coverage without the function": ("coverage", None, [(FUNCTION, "other")], None, C, "0 reports"),
    "coverage region malformed": ("coverage", None, [(" COVERED\n", " PARTLY\n")], None, V, "malformed at"),
    "coverage run of a harness less": ("coverage", lambda d: d["harnesses"].pop(), [], None, H, "not run"),
    "mutant that survives": (KILLED, kills(0, {}), [], 1, M, "NOT KILLED"),
    "mutant with the kills of another": (KILLED, kills(0, PIN["mutants"][2]["kills"]), [], None, M, "NOT KILLED"),
    "mutant with fewer kills": (KILLED, kills(0, {C1: MUTANT["kills"][C1]}), [], None, M, f"{SUBMIT} failed []"),
    "mutant with more kills": (KILLED, kills(0, {**MUTANT["kills"], C1: CHECKS[:2]}), [], None, M, "NOT KILLED"),
    "mutant failing another place with the same label": (
        KILLED, None, [("Status: FAILURE\n\t - Description: \"\"C1-B01: a prepared command is submitted\"\"\n"
                        "\t - Location: src/lib.rs:", "Status: FAILURE\n\t - Description: \"\"C1-B01: a prepared "
                        "command is submitted\"\"\n\t - Location: src/lib.rs:9")], None, M, "NOT KILLED"),
    "mutant failing one label twice": (KILLED, None, [
        ('Status: SUCCESS\n\t - Description: "dereference failure: dead object"',
         f'Status: FAILURE\n\t - Description: "{CHECKS[0]}"'), ("** 1 of 19", "** 2 of 19")], None, M, "NOT KILLED"),
    "mutant that ends by a signal": (KILLED, None, [], -11, M, "exited with -11"),
    "mutant that exits with another status": (KILLED, None, [], 101, M, "exited with 101"),
    "mutant run with a harness less": (KILLED, lambda d: d["harnesses"].pop(), [], None, M, "not every pinned harness"),
    "mutant without a report": (KILLED, None, [(TOTAL.replace("4 succ", "2 succ").replace("0 fail", "2 fail"), "")],
                                None, M, "inconclusive"),
    "package with a build script": ("packages", lambda d: d["packages"]["mqttiumd-core"]["targets"].append(
        "custom-build crates/mqttiumd-core/build.rs"), [], None, P, "mqttiumd-core: "),
    "package with a feature": ("packages", lambda d: d["packages"]["mqttiumd-core"].update(features=["x"]), [], None, P,
                               "mqttiumd-core: "),
    "package that is not pinned": ("packages", lambda d: d["packages"].update(
        x={"manifest": "x/Cargo.toml", "features": [], "targets": []}), [], None, P, "x: {"),
    "preflight of another host": ("preflight", None, [("target          x86_64", "target          aarch64")], None, P,
                                  "does not report the pinned tool"),
    "preflight of another tool": ("preflight", None, [("Kani Rust Verifier ", "Kani Rust Verifier 9")], None, P,
                                  "does not report the pinned tool"),
    "pre-check that fails": ("pre-check-1", None, [], 1, rp.PRE_CHECKS, "exited with 1"),
}

# name: change of the pin, expected message.
PINS: dict[str, tuple[Change, str]] = {
    "harness twice": (lambda d: d["harnesses"].append(d["harnesses"][1]), "harnesses entry named twice"),
    "cover twice": (lambda d: d["harnesses"][0]["covers"].append(COVERS[0]), "cover named twice"),
    "cover in two harnesses": (lambda d: d["harnesses"][1]["covers"].append(COVERS[0]), "across harnesses"),
    "mutant twice": (lambda d: d["mutants"].append(d["mutants"][0]), "mutants entry named twice"),
    "mutant killed by nothing": (kills(0, {}), "kills name pinned harnesses"),
    "mutant with an empty kill list": (kills(0, {C1: []}), "are not named checks of it: []"),
    "mutant killed by no harness": (kills(0, {"p99": ["x"]}), "kills name pinned harnesses"),
    "mutant killed by an unnamed check": (kills(0, {C1: ["overflow"]}), "are not named checks of it"),
    "mutant that changes nothing": (lambda d: d["mutants"][0].update(replace=MUTANT["find"]), "changes the text"),
    "field unknown": (lambda d: d.update(stubs=[]), "unknown ['stubs']"),
    "field missing": (lambda d: d.pop("bodies"), "missing ['bodies']"),
    "function without coverage": (lambda d: d["coverage"].clear(), "does not hold every pinned function"),
    "coverage without a region": (lambda d: d["coverage"][0]["covered"].clear(), "lists the covered regions"),
    "arguments that disable checks": (lambda d: d["kani_args"].append("--no-default-checks"), "not reviewed as safe"),
    "digest null": (lambda d: d["bodies"].update({FUNCTION: None}), "not a SHA-256"),
    "link to no harness": (lambda d: d["models"][0].update(harness="p99"), "the harness p99 has no cover"),
    "link to the harness of another action": (lambda d: d["models"][0].update(harness=TIMEOUT),
                                              f"{TIMEOUT} has no cover 'refines m1/M1a Submit"),
    "link twice": (lambda d: d["models"].append(d["models"][0]), "models entry named twice"),
}


# --- Collection ----------------------------------------------------------------

REVISION = "0" * 40


def results(directory: Path) -> None:
    for target in rp.targets():
        pin, out = rp.load_pin(target), directory / target
        out.mkdir()
        runs, evidence = transcripts(pin), rp.Evidence(pin, PRODUCT, PRODUCT)
        for name, ran in runs.items():
            evidence.add(name, ran)
            (out / f"{target}.{name}.log").write_text(ran.output)
        rp.write_result(pin, runs, evidence, out, (REVISION, False), PRODUCT)


def manifest(change: Change, target: str = "command") -> Callable[[Path], None]:
    def action(directory: Path) -> None:
        path = directory / target / f"{target}.result.json"
        data = json.loads(path.read_text())
        change(data)
        path.write_text(json.dumps(data))
    return action


def transcript(name: str, edits: Edits, bind: bool) -> Callable[[Path], None]:
    """Edit a transcript; `bind` gives the manifest its new digest."""
    def action(directory: Path) -> None:
        path = directory / f"command/command.{name}.log"
        path.write_text(edited(path.read_text(), edits))
        if bind:
            manifest(lambda d: d["runs"][name].update(transcript_sha256=rp.sha256(path.read_bytes())))(directory)
    return action


def again(directory: Path) -> None:
    (directory / "again").mkdir()
    (directory / "again/command.result.json").write_text((directory / "command/command.result.json").read_text())


def put(**values: object) -> Callable[[Path], None]:
    return manifest(lambda d: d.update(values))


# name: change of the results, expected defect.
COLLECTED: dict[str, tuple[Callable[[Path], object], str]] = {
    "missing": (lambda d: (d / "credits/credits.result.json").unlink(), "credits: 0 result manifests"),
    "twice": (again, "command: 2 result manifests"),
    "unknown target": (put(target="other"), "other: a result for no pinned target"),
    "revision": (put(revision="1" * 40), "command: revision"),
    "dirty": (put(dirty=True), "command: dirty"),
    "not claimable": (put(claimable=False), "command: claimable"),
    "another pin": (put(pin_sha256="0"), "command: pin_sha256"),
    "another tool": (put(tool={}), "command: tool"),
    "another statement": (put(statement="anything"), "command: statement"),
    "other inputs": (put(inputs={}), "command: inputs"),
    "another command": (manifest(lambda d: d["runs"]["harnesses"].update(argv=["true"])), "command: the commands"),
    "a command left out": (manifest(lambda d: d["runs"].pop("coverage")), "a complete proof: ['coverage']"),
    "a summary of its own": (put(coverage={}), "command: coverage is not what the transcripts say"),
    "no transcript": (lambda d: (d / "command/command.coverage.log").unlink(), "coverage: no transcript"),
    "a changed transcript": (transcript("harnesses", [(OK, OK + "\n")], False), "harnesses: another transcript"),
    "a failed transcript": (transcript("harnesses", [(OK, "VERIFICATION:- FAILED\n")], True), "the verdicts are"),
    "a failed exit status": (manifest(lambda d: d["runs"]["harnesses"].update(exit=1)), "exited with 1"),
    "a mutant that survived": (manifest(lambda d: d["runs"][KILLED].update(exit=0)), "Kani exited with 0"),
}


def collected(change: Callable[[Path], object] | None, needle: str) -> list[str]:
    with tempfile.TemporaryDirectory(prefix="mqttiumd-proof-collect-") as directory:
        results(Path(directory))
        if change:
            change(Path(directory))
        found = rp.collect([Path(directory)], REVISION)
    if needle:
        return [] if any(needle in defect for defect in found) else [f"no defect says {needle!r}: {found}"]
    return found


# --- Copies of the sources ------------------------------------------------------

ALLOW: list[str] = []


def edit(product: Path, file: str, edits: Edits) -> None:
    path = product / file
    path.write_text(edited(path.read_text(encoding="utf-8") if path.is_file() else "", edits), encoding="utf-8")


def repin(target: str, change: Change) -> Callable[[Path], None]:
    def action(product: Path) -> None:
        path = rp.pin_path(target, product)
        data = json.loads(path.read_text())
        change(data)
        path.write_text(json.dumps(data, indent=2))
    return action


def source(*edits: tuple[str, str, str]) -> Callable[[Path], None]:
    def action(product: Path) -> None:
        for file, find, replace in edits:
            edit(product, file, [(find, replace)])
    return action


def both(*actions: Callable[[Path], None]) -> Callable[[Path], None]:
    def action(product: Path) -> None:
        for each in actions:
            each(product)
    return action


def swap(a: str, b: str) -> Callable[[Path], None]:
    return source((LIB, f'"{a}"', '"tmp"'), (LIB, f'"{b}"', f'"{a}"'), (LIB, '"tmp"', f'"{b}"'))


def in_copy(change: Callable[[Path], object], act: Callable[[Path], list[str]]) -> list[str]:
    with tempfile.TemporaryDirectory(prefix="mqttiumd-proof-selftest-") as directory:
        product = Path(directory).resolve()
        rp.copy_sources(product, PRODUCT)
        change(product)
        return act(product)


def only(name: str) -> Change:
    return lambda d: d.update(mutants=[m for m in d["mutants"] if m["name"] == name])


PROOF = "    #[kani::proof]\n    fn m1a_timeout_refines() {"
# name: change of the copy, command and arguments, expected exit, message.
TOOL: dict[str, tuple[Callable[[Path], object], str, int, str]] = {
    "control: the copy passes with coverage": (lambda p: None, "run command --coverage", 0, "proof command: PASS"),
    "harness that is not pinned": (
        source((LIB, PROOF, "    #[kani::proof]\n    #[kani::unwind(2)]\n    pub fn p99() {}\n\n" + PROOF)),
        "run command", H, "not pinned ['harnesses::p99']"),
    "harness no longer declared": (source((LIB, PROOF, PROOF.replace("#[kani::proof]", "#[allow(dead_code)]"))),
                                   "run command", H, f"not run ['harnesses::{TIMEOUT}']"),
    "witnesses exchanged": (swap("S2: Submit is disabled", "T3: Timeout is disabled"), "run command", V,
                            "the covers are not the pinned ones"),
    "check labels exchanged": (
        both(swap("C1-B09a: an open command commits", "C1-B09b: an open command is rejected"),
             repin("command", only("commit-lands-consumed"))), "run command --mutants", M, "NOT KILLED"),
    "reached file that is not pinned": (repin("credits", lambda d: d["files"].remove("crates/mqttiumd-contract/src/ids.rs")),
                                        "run credits --coverage", C, "['crates/mqttiumd-contract/src/ids.rs']"),
    "input changed": (source((COMMAND, "/// Where a command stands.", "/// Where it stands.")), "run command",
                      rp.INPUTS, f"{COMMAND}: digest"),
    "mutant that does not build": (repin("command", lambda d: (only(MUTANT["name"])(d), d["mutants"][0].update(replace="?"))),
                                   "run command --mutants", M, "inconclusive, not a kill"),
    "mutant whose text is absent": (repin("command", lambda d: d["mutants"][0].update(find="no such text")),
                                    "run command --mutants", M, "occurs 0 times"),
    "build script that no manifest names": (
        lambda p: (p / "crates/mqttiumd-core/build.rs").write_text("fn main() {}\n"), "run command", P, "custom-build"),
    "package the lock file does not name": (
        both(source(("crates/mqttiumd-core/Cargo.toml", "[dependencies]\n", '[dependencies]\nx = { path = "../x" }\n')),
             lambda p: (p / "crates/x/src").mkdir(parents=True),
             lambda p: (p / "crates/x/Cargo.toml").write_text('[package]\nname = "x"\n'),
             lambda p: (p / "crates/x/src/lib.rs").write_text("")), "run command", P, "packages: exited with 101"),
    "record of a body that is not proved": (
        source((COMMAND, "(_, Submit) => Reject,", "(_, Submit) => Transition(Self::Submitted),")),
        "record command", V, "not verified; failed checks"),
    "record of a function that is not found": (repin("command", lambda d: d["functions"][0].update(signature="fn no(")),
                                               "record command", rp.INPUTS, f"not found: ['{FUNCTION}']"),
}


def rule(number: int, **values: object) -> Callable[[Path], None]:
    """Change one rule of machine `command` in the registry."""
    def action(product: Path) -> None:
        path = product / "contracts/v1/p1.transitions.json"
        data = json.loads(path.read_text())
        [r for r in data["rules"] if r["machine"] == "command" and r["disposition"] != "DEFER"][number].update(values)
        path.write_text(json.dumps(data))
    return action


ORACLES: dict[str, tuple[Callable[[Path], object], str]] = {
    "one cell changed": (source((LIB, "/* Consumed */        [REJ, IGN, FLT,", "/* Consumed */        [REJ, IGN, IGN,")),
                         "the oracle says IGNORE_STALE, the registry FAULT"),
    "a phase named twice": (source((LIB, "RejectedCertain, Consumed, ReceiptClosed,\n    ];",
                                    "RejectedCertain, Committed, ReceiptClosed,\n    ];"),
                                   (LIB, "/* Consumed */", "/* Committed */")), "not the seven phases"),
    "a guard it does not read": (rule(0, guard_partition={"weather": ["fair"]}), "does not read"),
    "a phase it does not read": (rule(0, state_class="Lost"), "does not read"),
    "a fourth rule that defers": (rule(5, disposition="DEFER"), "not the three"),
}


def run_tool(product: Path, arguments: str, code: int, needle: str) -> list[str]:
    pin, out = rp.pin_path("command", product), product / "out"
    before = pin.read_text()
    out.mkdir()
    for target in ("command", "credits"):
        (out / f"{target}.result.json").write_text("{}")
    done = subprocess.run([sys.executable, str(product / "proofs/run_proofs.py"), *arguments.split(), *ALLOW,
                           "--out", str(out)], cwd=product, capture_output=True, text=True, check=False)
    text = done.stdout + done.stderr
    wrong = [] if done.returncode == code and needle in text else [
        f"exit {done.returncode}, expected {code} and {needle!r}: {text[-1500:]}"]
    if code and (out / f"{arguments.split()[1]}.result.json").exists():
        wrong.append("the result of an earlier run is still there")
    if pin.read_text() != before:
        wrong.append("the pin was rewritten")
    return wrong


def run_oracle(product: Path, needle: str) -> list[str]:
    done = subprocess.run([sys.executable, str(product / "proofs/command/oracle.py")], capture_output=True,
                          text=True, check=False)
    return [] if done.returncode == 1 and needle in done.stderr else [f"exit {done.returncode}: {done.stderr}"]


# --- The rest, one by one ---------------------------------------------------------


def rust_items() -> list[str]:
    """Braces in strings, characters and comments do not count; a lifetime
    is not a character; a method may be indented."""
    text = (
        "impl X {\n    pub fn f<'a>(x: &'a str) -> char {\n"
        "        let _ = \"}\"; let _ = r#\"}\"#; let _ = '}'; let _ = '\\'';\n"
        "        // }\n        /* } /* } */ } */\n"
        "        if x.is_empty() { '{' } else { 'x' }\n    }\n    fn g() {}\n}\n"
    )
    wrong = [] if rp.item_text(text, "pub fn f<'a>(").endswith("else { 'x' }\n    }\n") else ["wrong span"]
    for signature in ("fn h(", "fn "):
        try:
            rp.item_text(text, signature)
            wrong.append(f"{signature!r}: accepted")
        except ValueError:
            pass
    return wrong


def model_closure() -> list[str]:
    """A model's digest follows its imports, over lines, instances and
    comments, and refuses one it cannot find."""
    wrong = []
    with tempfile.TemporaryDirectory(prefix="mqttiumd-proof-model-") as directory:
        place = Path(directory)
        main = "EXTENDS Naturals, (* a (* nested *) comment *)\n  B \\* , Absent\nI == INSTANCE D WITH x <- 1\n"
        for name, text in (("A", main), ("B", "1"), ("D", "1")):
            (place / f"{name}.tla").write_text(text)
        for name in ("B", "D"):
            before = rp.model_rev(place, "A", "A.cfg")
            (place / f"{name}.tla").write_text("2")
            wrong += [f"{name} changed, the digest did not"] if rp.model_rev(place, "A", "A.cfg") == before else []
        (place / "D.tla").unlink()
        wrong += problems(lambda: rp.model_rev(place, "A", "A.cfg"), rp.INPUTS, "module D is neither")
    return wrong


def environment() -> list[str]:
    wrong = []
    for name in ("RUSTFLAGS", "RUSTC_WRAPPER", "CARGO_PROFILE_DEV_OVERFLOW_CHECKS"):
        os.environ[name] = "x"
        try:
            wrong += problems(lambda: rp.check_environment(PRODUCT), P, name)
        finally:
            del os.environ[name]
    return wrong


def timeout() -> list[str]:
    """A command that exceeds its limit is killed with its children."""
    marker = f"proof-selftest-orphan-{os.getpid()}"
    ran = rp.run_bounded(["bash", "-c", f"(exec -a {marker} sleep 60) & sleep 60"], HERE, 1)
    left = subprocess.run(["pgrep", "-f", marker], capture_output=True, text=True, check=False).stdout.split()
    return [] if ran.code is None and not left else [f"exit {ran.code}, still running {left}"]


def usage() -> list[str]:
    codes = [rp.main(["frob"]), rp.main(["run", "command", "--recrod"]), rp.main(["run", "nothing"])]
    return [] if codes == [rp.USAGE] * 3 else [f"exit codes {codes}"]


def changed_pilot(product: Path) -> list[str]:
    return problems(lambda: rp.known_answer(rp.load_pin("credits", product), product), rp.INPUTS, "do not reproduce")


def cases() -> dict[str, Callable[[], list[str]]]:
    found: dict[str, Callable[[], list[str]]] = {
        "pins: control": lambda: problems(lambda: [rp.load_pin(t) for t in rp.targets()], 0, ""),
        "pins: a key given twice": lambda: problems(
            lambda: rp.parse_json('{"kani_args": [], "kani_args": ["x"]}', "pin"), rp.PIN, "given twice: kani_args"),
        "collection: control": lambda: collected(None, ""),
        "inputs: the pilot's record is reproduced": lambda: problems(
            lambda: rp.known_answer(rp.load_pin("credits"), PRODUCT), 0, ""),
        "inputs: a changed body of the pilot": lambda: in_copy(source(
            ("crates/mqttiumd-core/src/credits.rs", "if key != lease.key {", "if lease.key != key {")), changed_pilot),
        "inputs: Rust items": rust_items, "inputs: the modules of a model": model_closure,
        "run: flags in the environment": environment, "run: a timeout kills the group": timeout,
        "run: unknown arguments": usage,
    }
    for name in rp.commands(PIN):
        found[f"transcripts: control, {name}"] = lambda n=name: problems(lambda: judge(n, None, [], None), 0, "")
    for name, (command, change, edits, status, code, needle) in TRANSCRIPTS.items():
        found[f"transcripts: {name}"] = lambda a=(command, change, edits, status), c=code, n=needle: problems(
            lambda: judge(*a), c, n)
    for name, (change, needle) in PINS.items():
        def validate(change: Change = change) -> None:
            pin = copy.deepcopy(PIN)
            change(pin)
            rp.validate_pin(pin, "pin")
        found[f"pins: {name}"] = lambda v=validate, n=needle: problems(v, rp.PIN, n)
    for name, row in COLLECTED.items():
        found[f"collection: {name}"] = lambda r=row: collected(*r)
    for name, (action, needle) in ORACLES.items():
        found[f"oracle: {name}"] = lambda a=action, n=needle: in_copy(a, lambda p: run_oracle(p, n))
    for name, (action, *rest) in TOOL.items():
        found[f"tool: {name}"] = lambda a=action, r=rest: in_copy(a, lambda p: run_tool(p, *r))
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", default="", help="run the cases whose name holds this text")
    parser.add_argument("--no-tool", action="store_true", help="leave out the cases that run Kani")
    options = parser.parse_args()
    selected = {name: act for name, act in cases().items()
                if options.only in name and not (options.no_tool and name.startswith("tool: "))}
    if any(name.startswith("tool: ") for name in selected):
        brings, pinned = rp.installed_toolchain(PRODUCT), rp.pinned_tool(PRODUCT)["toolchain"]
        if brings != pinned:
            ALLOW.append("--allow-host")
            print(f"selftest: Kani brings {brings}, not {pinned}: the tool cases run with --allow-host")
    failed = 0
    for name, act in selected.items():
        wrong = act()
        failed += bool(wrong)
        print("\n        ".join([f"{'FAIL' if wrong else 'ok  '}  {name}", *wrong]), flush=True)
    print(f"selftest: {len(selected) - failed} of {len(selected)} cases as expected")
    return 0 if selected and not failed else 1


if __name__ == "__main__":
    sys.exit(main())
