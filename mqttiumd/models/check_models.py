"""Check the model directories of mqttiumd without Java or TLC.

Run from ``mqttiumd/``::

    python models/check_models.py

Every directory under ``models/`` that holds a ``.tla``, ``.cfg`` or
``.json`` file is checked. The script exits with 1 and one line per defect
when:

* a ``.tla``, ``.cfg`` or ``.json`` file belongs to no sidecar, or a sidecar
  names a file that does not exist;
* the TLC runner would refuse the sidecar (``tools/formal/run_tlc.py``):
  the reading of a sidecar and the refusals are the runner's own code;
* a sidecar is not well formed beyond that: module name, status, issues,
  tests;
* a path listed in ``tests`` does not exist. The list holds only files that
  replay a counterexample of the model; a ``refinement`` model has at least
  one, a ``specification`` model may have none yet;
* a ``refinement`` model does not name, under ``replays``, the test
  functions that replay it, or one of them is not a function of a file
  listed in ``tests``;
* a configuration does not check what its sidecar entry declares. A passing
  entry states its ``invariants`` or its ``property``, and the list is the
  one of the ``.cfg``; a ``violation`` checks its invariant; a temporal
  check has exactly one property, whether it is written under ``PROPERTY``
  or ``PROPERTIES``; deadlock checking; a specification that states
  fairness; operators that the module defines;
* a property violated by a ``liveness`` configuration has no configuration
  that must satisfy it;
* the README of the directory has no correspondence table, or the table
  does not name every action of ``Next``, or a row does not say where the
  action is replayed;
* the README names, as ``Type::member`` between backticks, a type that no
  file under ``crates/`` defines, or a member that none declares. The check
  is by name: it finds a model that still cites code which was renamed or
  removed, and does not show that the member belongs to that type, nor that
  the code does what the row says.

* a ``proved_by`` link of a sidecar does not match the reviewed pin of the
  proof it names (``proofs/pins/<result_manifest>.json``, read by the shared
  proof runner's own code): an entry lacks one of ``action``, ``model_rev``,
  ``config``, ``crate``, ``harness``, ``bound``, ``result_manifest``, or names
  a pin, crate or harness that does not exist (missing); its ``model_rev`` is
  not the digest of the module, the configuration and the modules it
  extends (stale); its action is not one of ``Next``, or not the pin's
  (wrong action); its configuration is not a passing one of the sidecar, or
  not the pin's (wrong configuration); its bound is not the pin's (wrong
  bound); a pinned input of the proof changed since the pin was recorded,
  a reached Rust file for example (transitive change); a pin links a
  harness to the model and the sidecar does not name it (missing). The
  verdict of the harness belongs to the proof run: ``proofs/run_proofs.py
  collect`` checks it against the generated result manifest;

* a sidecar that declares ``"acceptance": 2`` breaks one of the acceptance
  rules below; a module whose sidecar does not declare it is legacy, and is
  then listed in ``acceptance-legacy.txt``.

Acceptance 2 (README.md, "Acceptance of a model", holds the reference):

* the ratchet. The legacy modules are printed. A module that is neither
  declared nor listed, a listed module that declares acceptance 2 or does
  not exist, and a listed module whose sidecar did not exist at
  ``LEGACY_ORIGIN`` (the list never grows) are refused;
* ``applies_to`` (``head`` or ``proposed``) on the sidecar, overridable per
  configuration; ``kind`` on every configuration: ``repaired`` expects
  ``pass``, ``released`` and ``guard`` do not, ``reach`` expects the
  violation of an invariant named ``No<Event>Witness``;
* ``fixed_by`` on every ``released`` configuration: a commit that ``git
  merge-base --is-ancestor`` finds in ``HEAD``; ``null`` only while
  ``proposed``;
* evidence: ``released`` and ``guard`` name ``replayed_by`` (test
  functions of files in ``tests``, found as for ``replays``) or
  ``verified_by`` (Loom test functions, found the same way); a ``guard``
  may instead name ``neighbour``: tests found as for ``replayed_by`` that
  catch the same mutation by another schedule, and ``differs``, how that
  schedule differs; never with ``pending``, and counted on the directory's
  summary line; a ``comparison`` may instead state ``non_product``;
  ``REPLAY-TEST-PENDING``
  in the sidecar or the README is refused under ``head``;
* deadlock: no ``repaired`` configuration sets ``CHECK_DEADLOCK FALSE``;
  any other that does states ``allow_deadlock``;
* ``disabled_actions`` (repaired only) and ``mutant_actions`` name actions
  of ``Next``, each with its reason; ``run_tlc.py`` judges the coverage;
* ``witnesses``: each property with ``~>`` that a configuration must
  satisfy lists at least one ``reach`` configuration per ``~>`` of its
  definition;
* the text heuristics of ``tla_lint.py`` (overlapping CASE guards, state
  written only by a mutation and read by an invariant), less the
  ``lint_exceptions`` that name a rule, a subject and a reason; an
  exception that matches no finding is refused.

What cannot be checked is never passed silently. Outside a git checkout, or
in a shallow clone that lacks a commit, ``fixed_by`` and the legacy origin
are reported as ``SKIPPED`` on stdout; with ``MQTTIUM_MODELS_GATE=1`` a skip
is a defect and ``proposed`` is refused. A dated ``pending`` replay stands in
for evidence only with ``MQTTIUM_MODELS_ALLOW_PENDING=1`` and never under
the gate; it is printed as ``PENDING``.

``invariants`` is a member of the sidecar entries of mqttiumd; the runner
ignores it.

What is shared with the client, and how. Imported from the runner:
``EXPECTATIONS``, ``load_sidecars``, ``validated_checks``, ``SidecarError``.
Copied from ``tests/project/test_formal_models.py``, which is a pytest file
and cannot be imported here: the module header pattern, the operator
pattern, and the rules on ``CHECK_DEADLOCK``, on the single property and on
its repaired configuration. A change to one of them there is made here too.
Two differences are deliberate:

* statuses. The client knows ``refinement`` and ``legacy-flag``
  (``docs/formal-models.md``). Here: ``refinement``, with the same meaning
  and at least one test, and ``specification``: the actions encode the
  predicates of the specification and of the decision records, and no
  implementation exists yet to refine. ``legacy-flag`` is not accepted;
* fairness. The client's test looks for ``WF_``, ``SF_`` or ``Fairness`` in
  the specification; here a conjunct whose name starts with ``Fair`` counts
  too, since the specifications name their fairness (``FairBroker``).

It uses the standard library only. TLC itself is run by the runner with
``--models-dir``.
"""

from __future__ import annotations

import functools
import importlib.util
import json
import os
import re
import subprocess  # nosec B404 - runs git with a fixed argv only
import sys
from pathlib import Path

MODELS = Path(__file__).resolve().parent
REPOSITORY = MODELS.parents[1]
CRATES = MODELS.parent / "crates"

# Types of the standard library and of dependencies that a README names with
# a member: they are not looked for under ``crates/``.
EXTERNAL_TYPES = frozenset({"Shutdown", "TransactionBehavior"})

# Where ``fixed_by`` commits and the legacy list's origin are looked up.
GIT_ROOT = REPOSITORY
# The legacy list may only name modules whose sidecar existed here.
LEGACY_ORIGIN = "ae54e8a4a989d02de6e1c1983a89c1bd26c96c76"
LEGACY_LIST = "acceptance-legacy.txt"
# Set by the gate: a skipped check and "proposed" are defects, "pending" is refused.
GATE = "MQTTIUM_MODELS_GATE"
# Set off the gate only: a dated "pending" stands in for a replay.
ALLOW_PENDING = "MQTTIUM_MODELS_ALLOW_PENDING"

KINDS = frozenset({"repaired", "released", "guard", "comparison", "reach"})
APPLIES_TO = frozenset({"head", "proposed"})
LINT_RULES = frozenset({"case-guards", "mutant-only-state"})
_WITNESS = re.compile(r"^No\w+Witness$")
_SHA = re.compile(r"^[0-9a-f]{7,40}$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

sys.path.insert(0, str(MODELS))
import tla_lint  # noqa: E402

_SPEC = importlib.util.spec_from_file_location(
    "run_tlc", REPOSITORY / "tools" / "formal" / "run_tlc.py"
)
assert _SPEC is not None and _SPEC.loader is not None
run_tlc = importlib.util.module_from_spec(_SPEC)
sys.modules["run_tlc"] = run_tlc
_SPEC.loader.exec_module(run_tlc)

_PROOFS_SPEC = importlib.util.spec_from_file_location(
    "run_proofs", MODELS.parent / "proofs" / "run_proofs.py"
)
assert _PROOFS_SPEC is not None and _PROOFS_SPEC.loader is not None
run_proofs = importlib.util.module_from_spec(_PROOFS_SPEC)
sys.modules["run_proofs"] = run_proofs
_PROOFS_SPEC.loader.exec_module(run_proofs)

PROVED_BY_KEYS = ("action", "model_rev", "config", "crate", "harness", "bound", "result_manifest")

STATUSES = frozenset({"specification", "refinement"})
MODEL_SUFFIXES = frozenset({".tla", ".cfg", ".json"})

# Every keyword of a TLC configuration file. The names that follow one, up
# to the next keyword, belong to it, on the same line or on later ones.
_CFG_KEYWORDS = frozenset(
    {
        "SPECIFICATION",
        "INIT",
        "NEXT",
        "INVARIANT",
        "INVARIANTS",
        "PROPERTY",
        "PROPERTIES",
        "CONSTANT",
        "CONSTANTS",
        "CONSTRAINT",
        "CONSTRAINTS",
        "ACTION_CONSTRAINT",
        "ACTION_CONSTRAINTS",
        "SYMMETRY",
        "VIEW",
        "ALIAS",
        "POSTCONDITION",
        "CHECK_DEADLOCK",
    }
)
_SAME_SECTION = {
    "INVARIANTS": "INVARIANT",
    "PROPERTIES": "PROPERTY",
    "CONSTRAINTS": "CONSTRAINT",
    "CONSTANTS": "CONSTANT",
    "ACTION_CONSTRAINTS": "ACTION_CONSTRAINT",
}

_MODULE_HEADER = re.compile(r"^-{4,}\s*MODULE\s+(\w+)\s*-{4,}", re.MULTILINE)
_OPERATOR = r"^{name}\s*(?:\([^)]*\))?\s*=="
_DEFINITION = r"^{name}\s*==(.*?)(?=^\S|\Z)"
_CORRESPONDENCE = re.compile(r"^## Correspondence\b.*?$(.*?)(?=^## |\Z)", re.MULTILINE | re.DOTALL)
_CODE_SPAN = re.compile(r"`([^`\n]+)`")
_CODE_PATH = re.compile(r"\b([A-Z][A-Za-z0-9]*)::([A-Za-z_][A-Za-z0-9_]*)")
_TYPE = re.compile(r"\b(?:struct|enum|trait|type|union)\s+([A-Za-z_]\w*)")
_MEMBER = re.compile(
    r"\b(?:fn|const|static)\s+([A-Za-z_]\w*)"  # functions and constants
    r"|^\s*(?:pub(?:\([^)]*\))?\s+)?([a-z_]\w*)\s*:"  # fields
    r"|^\s*([A-Z]\w*)\s*(?:[({,=]|$)",  # variants
    re.MULTILINE,
)


def read_config(text: str) -> dict[str, list[str]]:
    """The tokens of each section of a TLC configuration, plurals merged."""
    text = re.sub(r"\(\*.*?\*\)", " ", text, flags=re.DOTALL)
    text = re.sub(r"\\\*.*", " ", text)
    sections: dict[str, list[str]] = {}
    current: list[str] | None = None
    for token in re.findall(r"[A-Za-z_]\w*|\S", text):
        if token in _CFG_KEYWORDS:
            current = sections.setdefault(_SAME_SECTION.get(token, token), [])
        elif current is not None:
            current.append(token)
    return sections


def _defines(module_text: str, operator: str) -> bool:
    return (
        re.search(_OPERATOR.format(name=re.escape(operator)), module_text, re.MULTILINE) is not None
    )


def _definition(module_text: str, operator: str) -> str | None:
    found = re.search(
        _DEFINITION.format(name=re.escape(operator)), module_text, re.MULTILINE | re.DOTALL
    )
    return found.group(1) if found else None


def actions_of(module_text: str) -> list[str]:
    """The operators that ``Next`` is made of, in order of appearance."""
    body = _definition(module_text, "Next")
    if body is None:
        return []
    names: list[str] = []
    # The sets that a quantifier ranges over are not actions.
    body = re.sub(r"\\in\s+\w+", "", body)
    for name in re.findall(r"\b([A-Z]\w*)\b", body):
        if name not in names and _defines(module_text, name):
            names.append(name)
    return names


def check_correspondence(directory: Path, module_text: str) -> list[str]:
    readme = directory / "README.md"
    if not readme.is_file():
        return [f"{directory.name}: no README.md with a correspondence table"]
    section = _CORRESPONDENCE.search(readme.read_text(encoding="utf-8"))
    if section is None:
        return [f"{directory.name}/README.md: no '## Correspondence' section"]
    rows = [
        [cell.strip() for cell in line.strip().strip("|").split("|")]
        for line in section.group(1).splitlines()
        if line.lstrip().startswith("|")
    ]
    if len(rows) < 3 or rows[0][0] != "Model action" or rows[0][-1] != "Replay":
        return [
            f"{directory.name}/README.md: the correspondence table starts with "
            "'Model action' and ends with 'Replay'"
        ]
    defects = []
    named: set[str] = set()
    for row in rows[2:]:
        named.update(re.findall(r"`(\w+)`", row[0]))
        if len(row) != len(rows[0]) or not row[-1]:
            defects.append(f"{directory.name}/README.md: row '{row[0]}' does not say its replay")
    for action in actions_of(module_text):
        if action not in named:
            defects.append(
                f"{directory.name}/README.md: the correspondence table does not name {action}"
            )
    return defects


@functools.cache
def code_names(crates: Path = CRATES) -> tuple[frozenset[str], frozenset[str]]:
    """The types the crates define, and every name one of them declares as a
    function, a constant, a field or a variant."""
    types: set[str] = set()
    members: set[str] = set()
    for path in sorted(crates.rglob("*.rs")):
        text = path.read_text(encoding="utf-8")
        types.update(_TYPE.findall(text))
        for found in _MEMBER.findall(text):
            members.update(name for name in found if name)
    return frozenset(types), frozenset(members)


def check_code_names(directory: Path) -> list[str]:
    """Every ``Type::member`` the README writes as code exists in the crates."""
    readme = directory / "README.md"
    if not readme.is_file():
        return []
    types, members = code_names()
    defects = []
    cited: set[tuple[str, str]] = set()
    for span in _CODE_SPAN.findall(readme.read_text(encoding="utf-8")):
        cited.update(_CODE_PATH.findall(span))
    for owner, member in sorted(cited):
        if owner in EXTERNAL_TYPES:
            continue
        if owner not in types:
            defects.append(
                f"{directory.name}/README.md: names {owner}::{member}; no type {owner} under crates/"
            )
        elif member not in members and member not in types:
            defects.append(
                f"{directory.name}/README.md: names {owner}::{member}; "
                f"nothing under crates/ declares {member}"
            )
    return defects


def check_config(
    name: str, entry: dict[str, object], directory: Path, module_text: str
) -> list[str]:
    """One entry the runner accepts, against its configuration file."""
    config = str(entry["config"])
    where = f"{name}/{config}"
    expect = entry["expect"]
    defects = []
    if ("invariant" in entry) != (expect == "violation"):
        defects.append(f"{where}: 'invariant' is named by a violation and by nothing else")
    if "property" in entry and expect not in ("liveness", "pass"):
        defects.append(f"{where}: 'property' is named by a temporal check only")
    stated = entry.get("invariants")
    if stated is not None and (
        not isinstance(stated, list) or not all(isinstance(item, str) for item in stated)
    ):
        return [*defects, f"{where}: 'invariants' is a list of names"]
    sections = read_config((directory / config).read_text(encoding="utf-8"))
    specification = sections.get("SPECIFICATION", [])
    if len(specification) != 1:
        return [*defects, f"{where}: exactly one SPECIFICATION is required"]
    invariants = sections.get("INVARIANT", [])
    properties = sections.get("PROPERTY", [])
    if expect == "pass" and not stated and "property" not in entry:
        defects.append(f"{where}: a passing configuration states its invariants or its property")
    if expect == "pass" or stated is not None:
        # What the configuration checks is what the entry states, no less.
        if sorted(invariants) != sorted(stated or []):
            defects.append(
                f"{where}: INVARIANT {sorted(invariants)} differs from the sidecar's "
                f"{sorted(stated or [])}"
            )
    if expect == "violation" and entry.get("invariant") not in invariants:
        defects.append(f"{where}: the declared invariant is not checked by the configuration")
    declared = [entry["property"]] if "property" in entry else []
    if properties != declared:
        defects.append(f"{where}: PROPERTY {properties} differs from the sidecar's {declared}")
    defects.extend(check_running(where, str(expect), sections, module_text))
    return defects


def check_running(
    where: str, expect: str, sections: dict[str, list[str]], module_text: str
) -> list[str]:
    """Deadlock checking, fairness and the operators a configuration names."""
    defects = []
    specification = sections["SPECIFICATION"]
    properties = sections.get("PROPERTY", [])
    no_deadlock = sections.get("CHECK_DEADLOCK") == ["FALSE"]
    if expect == "liveness" and not no_deadlock:
        defects.append(f"{where}: a liveness violation sets CHECK_DEADLOCK FALSE")
    if expect == "pass" and no_deadlock:
        defects.append(f"{where}: a passing configuration keeps deadlock checking on")
    if properties:
        body = _definition(module_text, specification[0])
        if body is None or not re.search(r"\b[WS]F_|Fair", body):
            defects.append(f"{where}: {specification[0]} states no fairness")
    named = [*specification, *sections.get("INVARIANT", []), *properties]
    for operator in [*named, *sections.get("CONSTRAINT", [])]:
        if not _defines(module_text, operator):
            defects.append(f"{where}: {operator} is not defined in the module")
    return defects


def check_sidecar(sidecar: dict[str, object]) -> list[str]:
    path = sidecar["_path"]
    assert isinstance(path, Path)
    name = path.stem
    try:
        run_tlc.validated_checks(sidecar)
    except run_tlc.SidecarError as refusal:
        return [str(refusal)]
    defects = check_metadata(name, sidecar)
    configs = sidecar["configs"]
    assert isinstance(configs, list)
    module_text = path.with_suffix(".tla").read_text(encoding="utf-8")
    header = _MODULE_HEADER.search(module_text)
    if header is None or header.group(1) != name:
        defects.append(f"{name}: the module header does not name {name}")
    for entry in configs:
        defects.extend(check_config(name, entry, path.parent, module_text))
    violated = {e.get("property") for e in configs if e["expect"] == "liveness"}
    satisfied = {e.get("property") for e in configs if e["expect"] == "pass"}
    for missing in sorted(str(item) for item in violated - satisfied):
        defects.append(f"{name}: no configuration must satisfy the property {missing}")
    defects.extend(check_correspondence(path.parent, module_text))
    defects.extend(check_proved_by(name, sidecar, path.parent, module_text))
    if sidecar.get("acceptance") == 2:
        defects.extend(check_acceptance(name, sidecar, path.parent, module_text))
    return defects


def check_metadata(name: str, sidecar: dict[str, object]) -> list[str]:
    defects = []
    if sidecar["module"] != f"{name}.tla":
        defects.append(f"{name}: 'module' is {name}.tla")
    status = sidecar["status"]
    if status not in STATUSES:
        defects.append(f"{name}: unknown status {status!r}")
    if not str(sidecar["summary"]).strip():
        defects.append(f"{name}: 'summary' is a sentence")
    issues = sidecar.get("issues")
    if (
        not isinstance(issues, list)
        or not issues
        or not all(isinstance(number, int) and number > 0 for number in issues)
    ):
        defects.append(f"{name}: 'issues' lists at least one issue or pull request number")
    tests = sidecar.get("tests")
    if not isinstance(tests, list) or not all(isinstance(test, str) for test in tests):
        defects.append(f"{name}: 'tests' is a list of paths")
        tests = []
    for test in tests:
        if not (REPOSITORY / test).is_file():
            defects.append(f"{name}: test {test} does not exist")
    if status == "refinement" and not tests:
        defects.append(f"{name}: a refinement model names the tests that replay it")
    defects.extend(check_replays(name, sidecar, tests))
    return defects


def check_replays(name: str, sidecar: dict[str, object], tests: list[str]) -> list[str]:
    """Each replay names a test function that exists in a file of 'tests'."""
    replays = sidecar.get("replays")
    if replays is None:
        if sidecar["status"] == "refinement":
            return [f"{name}: a refinement model names the test functions that replay it"]
        return []
    if not isinstance(replays, list) or not all(
        isinstance(item, dict)
        and isinstance(item.get("file"), str)
        and isinstance(item.get("test"), str)
        for item in replays
    ):
        return [f"{name}: 'replays' is a list of {{file, test}}"]
    defects = []
    for item in replays:
        file, test = item["file"], item["test"]
        if file not in tests:
            defects.append(f"{name}: replay file {file} is not in 'tests'")
            continue
        path = REPOSITORY / file
        text = path.read_text(encoding="utf-8") if path.is_file() else ""
        if not re.search(rf"^\s*(?:pub\s+)?fn\s+{re.escape(test)}\s*\(", text, re.MULTILINE):
            defects.append(f"{name}: replay {test} is not a test of {file}")
    return defects


# --- Proof links ------------------------------------------------------------


def _pins(product: Path) -> dict[str, dict[str, object] | str]:
    """Every reviewed pin of the proofs, or why it cannot be read."""
    found: dict[str, dict[str, object] | str] = {}
    for target in run_proofs.targets(product):
        try:
            found[target] = run_proofs.load_pin(target, product)
        except run_proofs.Refusal as refusal:
            found[target] = str(refusal)
    return found


def check_proved_by(
    name: str, sidecar: dict[str, object], directory: Path, module_text: str
) -> list[str]:
    """Each ``proved_by`` link against the pin of its proof, and each link of
    a pin to this model against the sidecar."""
    product = directory.parent.parent
    key = f"{directory.name}/{name}"
    links = sidecar.get("proved_by", [])
    if not isinstance(links, list) or not all(isinstance(link, dict) for link in links):
        return [f"{name}: 'proved_by' is a list of links"]
    pins = _pins(product)
    passing = {str(e["config"]) for e in sidecar["configs"] if e.get("expect") == "pass"}  # type: ignore[union-attr]
    actions = actions_of(module_text)
    defects: list[str] = []
    named: set[tuple[str, str, str]] = set()
    twice = run_proofs.repeated(f"{link.get('action')} under {link.get('config')}" for link in links)
    if twice:
        defects.append(f"{name}: proved_by links an action twice: {twice}")
    for link in links:
        absent = [k for k in PROVED_BY_KEYS if not isinstance(link.get(k), str) or not link[k]]
        unknown = sorted(set(link) - set(PROVED_BY_KEYS))
        if absent or unknown:
            defects.append(f"{name}: proved_by {link.get('harness')}: missing {absent}, unknown {unknown}")
            continue
        where = f"{name}: proved_by {link['action']} by {link['harness']}"
        named.add((str(link["result_manifest"]), str(link["harness"]), str(link["action"])))
        pin = pins.get(str(link["result_manifest"]))
        if pin is None:
            defects.append(f"{where}: missing: no pin proofs/pins/{link['result_manifest']}.json")
            continue
        if isinstance(pin, str):
            defects.append(f"{where}: the pin is refused: {pin}")
            continue
        if pin["package"] != link["crate"]:
            defects.append(f"{where}: missing: crate {link['crate']} is not the pin's {pin['package']}")
        harnesses = [h["name"] for h in pin["harnesses"]]  # type: ignore[union-attr]
        if link["harness"] not in harnesses:
            defects.append(f"{where}: missing: no harness {link['harness']} in the pin")
            continue
        if link["action"] not in actions:
            defects.append(f"{where}: wrong action: {link['action']} is not an action of Next")
        if link["config"] not in passing:
            defects.append(f"{where}: wrong config: {link['config']} is not a passing configuration")
        try:
            current = run_proofs.model_rev(directory, name, str(link["config"]))
        except run_proofs.Refusal as refusal:
            defects.append(f"{where}: missing: {refusal}")
            continue
        if link["model_rev"] != current:
            defects.append(f"{where}: stale: model_rev {link['model_rev'][:12]}, the model is now {current[:12]}")
        pinned = [m for m in pin.get("models", []) if m["model"] == key and m["harness"] == link["harness"]]  # type: ignore[union-attr]
        if not pinned:
            defects.append(f"{where}: missing: the pin links no model action to {link['harness']}")
            continue
        model = pinned[0]
        if model["action"] != link["action"]:
            defects.append(f"{where}: wrong action: the pin proves {model['action']}")
        if model["config"] != link["config"]:
            defects.append(f"{where}: wrong config: the pin proves {model['config']}")
        if model["bound"] != link["bound"]:
            defects.append(f"{where}: wrong bound: the pin's bound is {model['bound']!r}")
        if model["model_rev"] != current:
            defects.append(f"{where}: stale: the pin was recorded on model {model['model_rev'][:12]}")
        changed = run_proofs.input_differences(pin, product)
        if changed:
            defects.append(
                f"{where}: transitive change: inputs of the proof differ from its pin: "
                + "; ".join(changed)
            )
    for target, pin in sorted(pins.items()):
        if isinstance(pin, str):
            continue
        for model in pin.get("models", []):  # type: ignore[union-attr]
            if model["model"] == key and (target, model["harness"], model["action"]) not in named:
                defects.append(
                    f"{name}: missing: pin {target} proves {model['action']} by "
                    f"{model['harness']}, and no proved_by names it"
                )
    return defects


# --- Acceptance 2 -----------------------------------------------------------

# What a run could not check (no git, a shallow clone, a pending replay):
# printed on stdout as SKIPPED or PENDING, a defect under the gate.
SKIPPED: list[str] = []
# The guards whose evidence is a neighbouring test (``neighbour``), as
# ``Module/config``: counted on each directory's summary line.
NEIGHBOURS: list[str] = []


def _switch(name: str) -> bool:
    return os.environ.get(name) == "1"


def _skip(message: str) -> list[str]:
    """A check that could not run: a defect under the gate, else printed."""
    if _switch(GATE):
        return [f"{message} (a skipped check fails under {GATE}=1)"]
    SKIPPED.append(f"SKIPPED {message}")
    return []


def _git(*args: str) -> subprocess.CompletedProcess[str] | None:
    try:
        return subprocess.run(  # nosec B603 B607 - fixed argv, no shell
            ["git", "-C", str(GIT_ROOT), *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None


def commit_state(sha: str) -> str:
    """``ancestor``, ``not-ancestor``, ``absent``, or why it cannot be told."""
    return _commit_state(str(GIT_ROOT), sha)


@functools.cache
def _commit_state(root: str, sha: str) -> str:
    inside = _git("rev-parse", "--is-inside-work-tree")
    if inside is None or inside.returncode != 0 or inside.stdout.strip() != "true":
        return "skip: not a git checkout"
    if _git("cat-file", "-e", f"{sha}^{{commit}}").returncode != 0:  # type: ignore[union-attr]
        shallow = _git("rev-parse", "--is-shallow-repository")
        if shallow is not None and shallow.stdout.strip() == "true":
            return "skip: absent from a shallow clone"
        return "absent"
    ancestor = _git("merge-base", "--is-ancestor", sha, "HEAD")
    return "ancestor" if ancestor is not None and ancestor.returncode == 0 else "not-ancestor"


def _test_function(file: str, test: str) -> bool:
    path = REPOSITORY / file
    text = path.read_text(encoding="utf-8") if path.is_file() else ""
    return re.search(rf"^\s*(?:pub\s+)?fn\s+{re.escape(test)}\s*\(", text, re.MULTILINE) is not None


def _evidence(where: str, key: str, items: object, tests: list[str]) -> list[str]:
    """``replayed_by`` (a file of 'tests') or ``verified_by``: functions that exist."""
    if (
        not isinstance(items, list)
        or not items
        or not all(
            isinstance(item, dict)
            and isinstance(item.get("file"), str)
            and isinstance(item.get("test"), str)
            for item in items
        )
    ):
        return [f"{where}: '{key}' is a non-empty list of {{file, test}}"]
    defects = []
    for item in items:
        file, test = item["file"], item["test"]
        if key in ("replayed_by", "neighbour") and file not in tests:
            defects.append(f"{where}: {key} file {file} is not in 'tests'")
        elif not _test_function(file, test):
            defects.append(f"{where}: {key} {test} is not a test of {file}")
    return defects


def _neighbour(where: str, kind: str, entry: dict[str, object], tests: list[str]) -> list[str]:
    """``neighbour``: a guard's test that catches the same mutation by another
    schedule, with ``differs`` saying how that schedule differs."""
    if kind != "guard":
        return [f"{where}: 'neighbour' belongs to a guard configuration, not a {kind} one"]
    if "pending" in entry:
        return [f"{where}: 'neighbour' and 'pending' exclude each other"]
    value = entry["neighbour"]
    if not isinstance(value, dict):
        return [f"{where}: 'neighbour' is {{tests: [{{file, test}}], differs}}"]
    differs = value.get("differs")
    defects = []
    if not (isinstance(differs, str) and differs.strip()):
        defects.append(f"{where}: 'neighbour' says how its schedule differs ('differs')")
    defects.extend(_evidence(where, "neighbour", value.get("tests"), tests))
    return defects


def _reasons(value: object) -> bool:
    return isinstance(value, dict) and all(
        isinstance(name, str) and isinstance(reason, str) and reason.strip()
        for name, reason in value.items()
    )


def _pending(where: str, value: object) -> list[str]:
    if (
        not isinstance(value, dict)
        or not isinstance(value.get("date"), str)
        or not _DATE.match(value["date"])
        or not isinstance(value.get("reason"), str)
        or not value["reason"].strip()
    ):
        return [f"{where}: 'pending' is {{date: YYYY-MM-DD, reason}}"]
    if _switch(GATE) or not _switch(ALLOW_PENDING):
        return [
            f"{where}: 'pending' replay since {value['date']} is refused; "
            f"it is accepted only with {ALLOW_PENDING}=1 and never under {GATE}=1"
        ]
    SKIPPED.append(f"PENDING {where}: since {value['date']}: {value['reason']}")
    return []


def _kind_rules(where: str, kind: str, entry: dict[str, object]) -> list[str]:
    expect = entry["expect"]
    if kind == "repaired" and expect != "pass":
        return [f"{where}: a repaired configuration expects pass"]
    if kind in ("released", "guard") and expect == "pass":
        return [f"{where}: a {kind} configuration keeps a counterexample, it does not pass"]
    if kind == "reach" and (
        expect != "violation" or not _WITNESS.match(str(entry.get("invariant")))
    ):
        return [f"{where}: a reach configuration expects a violation of a No<Event>Witness"]
    return []


def _deadlock_rules(
    where: str, kind: str, entry: dict[str, object], sections: dict[str, list[str]]
) -> list[str]:
    no_deadlock = sections.get("CHECK_DEADLOCK") == ["FALSE"]
    allow = entry.get("allow_deadlock")
    if no_deadlock and kind == "repaired":
        return [f"{where}: a repaired configuration keeps deadlock checking on"]
    if no_deadlock and not (isinstance(allow, str) and allow.strip()):
        return [f"{where}: CHECK_DEADLOCK FALSE needs 'allow_deadlock' with its reason"]
    if not no_deadlock and allow is not None:
        return [f"{where}: 'allow_deadlock' on a configuration that checks deadlock"]
    return []


def _disabled_rules(
    where: str, kind: str, entry: dict[str, object], actions: list[str]
) -> list[str]:
    disabled = entry.get("disabled_actions")
    if disabled is None:
        return []
    if kind != "repaired":
        return [f"{where}: 'disabled_actions' belongs to a repaired configuration"]
    if not _reasons(disabled):
        return [f"{where}: 'disabled_actions' maps each action to its reason"]
    assert isinstance(disabled, dict)
    return [
        f"{where}: disabled action {action} is not an action of Next"
        for action in sorted(disabled)
        if not _is_action(action, actions)
    ]


def _is_action(name: str, actions: list[str]) -> bool:
    """An operator of ``Next``, or ``Name@L``: how coverage reports a disjunct
    of ``Name`` starting on line ``L`` that TLC cannot name otherwise."""
    found = re.fullmatch(r"(\w+)@\d+", name)
    return name in actions or (found is not None and found.group(1) == "Next")


def _fixed_by_rules(where: str, kind: str, entry: dict[str, object], applies: str) -> list[str]:
    if kind != "released":
        if "fixed_by" in entry:
            return [f"{where}: 'fixed_by' belongs to a released configuration"]
        return []
    fixed_by = entry.get("fixed_by", "")
    if fixed_by is None:
        if applies != "proposed":
            return [f"{where}: 'fixed_by' is null only while applies_to is proposed"]
        return []
    if not isinstance(fixed_by, str) or not _SHA.match(fixed_by):
        return [f"{where}: 'fixed_by' names the commit of the repair"]
    state = commit_state(fixed_by)
    if state.startswith("skip"):
        return _skip(f"{where}: fixed_by {fixed_by}: {state[6:]}")
    if state == "absent":
        return [f"{where}: fixed_by {fixed_by} is not a commit"]
    if state == "not-ancestor":
        return [f"{where}: fixed_by {fixed_by} is not an ancestor of HEAD"]
    return []


def _evidence_rules(where: str, kind: str, entry: dict[str, object], tests: list[str]) -> list[str]:
    defects = []
    evidence = [key for key in ("replayed_by", "verified_by") if key in entry]
    for key in evidence:
        defects.extend(_evidence(where, key, entry[key], tests))
    if "non_product" in entry:
        reason = entry["non_product"]
        if kind != "comparison":
            defects.append(f"{where}: 'non_product' belongs to a comparison configuration")
        elif not (isinstance(reason, str) and reason.strip()):
            defects.append(f"{where}: 'non_product' states its reason")
        else:
            evidence.append("non_product")
    if "neighbour" in entry:
        found = _neighbour(where, kind, entry, tests)
        defects.extend(found)
        if not found:
            evidence.append("neighbour")
            NEIGHBOURS.append(where)
    if "pending" in entry and "neighbour" not in entry:
        found = _pending(where, entry["pending"])
        defects.extend(found)
        if not found:
            evidence.append("pending")
    if kind in ("released", "guard", "comparison") and not evidence:
        accepted = "replayed_by or verified_by"
        if kind == "comparison":
            accepted += " or non_product"
        if kind == "guard":
            accepted += " or neighbour"
        defects.append(f"{where}: a {kind} configuration names its evidence: {accepted}")
    return defects


def check_entry(
    name: str,
    entry: dict[str, object],
    applies: str,
    sections: dict[str, list[str]],
    actions: list[str],
    tests: list[str],
) -> list[str]:
    """The fields of one configuration of an acceptance-2 sidecar."""
    where = f"{name}/{entry['config']}"
    kind = entry.get("kind")
    if not isinstance(kind, str) or kind not in KINDS:
        return [f"{where}: 'kind' is one of {', '.join(sorted(KINDS))}"]
    return [
        *_kind_rules(where, kind, entry),
        *_deadlock_rules(where, kind, entry, sections),
        *_disabled_rules(where, kind, entry, actions),
        *_fixed_by_rules(where, kind, entry, applies),
        *_evidence_rules(where, kind, entry, tests),
    ]


def _leads_to(module_text: str, property_name: str) -> int:
    body = _definition(module_text, property_name) or ""
    return body.count("~>")


def check_witnesses(name: str, sidecar: dict[str, object], module_text: str) -> list[str]:
    """Every leads-to property that must hold has its reach configurations."""
    configs = sidecar["configs"]
    assert isinstance(configs, list)
    kinds = {str(e["config"]): e.get("kind") for e in configs}
    witnesses = sidecar.get("witnesses", {})
    if not isinstance(witnesses, dict) or not all(
        isinstance(v, list) and all(isinstance(c, str) for c in v) for v in witnesses.values()
    ):
        return [f"{name}: 'witnesses' maps a property to a list of reach configurations"]
    defects = []
    needed = {
        str(e["property"])
        for e in configs
        if e["expect"] == "pass" and "property" in e and _leads_to(module_text, str(e["property"]))
    }
    for prop in sorted(needed):
        listed = witnesses.get(prop, [])
        clauses = _leads_to(module_text, prop)
        if len(set(listed)) < clauses:
            defects.append(
                f"{name}: property {prop} has {clauses} leads-to clause(s) and "
                f"{len(set(listed))} reach configuration(s) under 'witnesses'"
            )
    for prop, listed in sorted(witnesses.items()):
        if prop not in needed:
            defects.append(
                f"{name}: 'witnesses' names {prop}, no leads-to property checked to pass"
            )
        for config in listed:
            if kinds.get(config) != "reach":
                defects.append(f"{name}: witness {config} of {prop} is not a reach configuration")
    return defects


def check_lints(
    name: str, sidecar: dict[str, object], module_text: str, invariants: set[str]
) -> list[str]:
    """The static findings on the module, less the reasoned exceptions."""
    found = [("case-guards", *f) for f in tla_lint.case_findings(module_text)]
    found += [
        ("mutant-only-state", *f) for f in tla_lint.mutant_only_findings(module_text, invariants)
    ]
    exceptions = sidecar.get("lint_exceptions", [])
    if not isinstance(exceptions, list) or not all(
        isinstance(e, dict)
        and e.get("rule") in LINT_RULES
        and isinstance(e.get("subject"), str)
        and isinstance(e.get("reason"), str)
        and e["reason"].strip()
        for e in exceptions
    ):
        return [f"{name}: 'lint_exceptions' is a list of {{rule, subject, reason}}"]
    excused = {(e["rule"], e["subject"]) for e in exceptions}
    defects = [
        f"{name}: {rule}: {message}"
        for rule, subject, message in found
        if (rule, subject) not in excused
    ]
    for rule, subject in sorted(excused - {(rule, subject) for rule, subject, _ in found}):
        defects.append(f"{name}: lint exception {rule} {subject} matches no finding")
    return defects


def check_acceptance(
    name: str, sidecar: dict[str, object], directory: Path, module_text: str
) -> list[str]:
    """The rules a sidecar declaring ``"acceptance": 2`` is held to."""
    defects = []
    applies = sidecar.get("applies_to")
    if applies not in APPLIES_TO:
        defects.append(f"{name}: 'applies_to' is head or proposed")
        applies = "head"
    elif applies == "proposed" and _switch(GATE):
        defects.append(f"{name}: applies_to is proposed; the gate accepts head only")
    actions = actions_of(module_text)
    mutant_actions = sidecar.get("mutant_actions", {})
    if not _reasons(mutant_actions):
        defects.append(f"{name}: 'mutant_actions' maps each action to its reason")
    else:
        for action in sorted(a for a in mutant_actions if not _is_action(a, actions)):  # type: ignore[union-attr]
            defects.append(f"{name}: mutant action {action} is not an action of Next")
    tests = sidecar.get("tests")
    tests = tests if isinstance(tests, list) else []
    configs = sidecar["configs"]
    assert isinstance(configs, list)
    invariants: set[str] = set()
    head = False
    for entry in configs:
        sections = read_config((directory / str(entry["config"])).read_text(encoding="utf-8"))
        entry_applies = entry.get("applies_to", applies)
        if entry_applies not in APPLIES_TO:
            defects.append(f"{name}/{entry['config']}: 'applies_to' is head or proposed")
            entry_applies = "head"
        elif entry_applies == "proposed" and _switch(GATE):
            defects.append(
                f"{name}/{entry['config']}: applies_to is proposed; the gate accepts head only"
            )
        head = head or entry_applies == "head"
        defects.extend(check_entry(name, entry, str(entry_applies), sections, actions, tests))
        if entry.get("kind") != "reach":
            invariants.update(sections.get("INVARIANT", []))
    if applies == "head" or head:
        path = sidecar["_path"]
        assert isinstance(path, Path)
        for source in (path, directory / "README.md"):
            if source.is_file() and "REPLAY-TEST-PENDING" in source.read_text(encoding="utf-8"):
                defects.append(
                    f"{name}: {source.name} says REPLAY-TEST-PENDING under applies_to head"
                )
    defects.extend(check_witnesses(name, sidecar, module_text))
    defects.extend(check_lints(name, sidecar, module_text, invariants))
    return defects


def check_legacy(root: Path, sidecars: dict[str, dict[str, object]]) -> tuple[list[str], list[str]]:
    """The ratchet: (defects, legacy modules). ``sidecars`` is keyed by dir/Module."""
    listed_path = root / LEGACY_LIST
    if not listed_path.is_file():
        return [f"{LEGACY_LIST}: missing"], []
    listed = [
        line.strip()
        for line in listed_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    defects = []
    for key in sorted(set(listed)):
        sidecar = sidecars.get(key)
        if sidecar is None:
            defects.append(f"{LEGACY_LIST}: {key} names no module; remove the line")
        elif sidecar.get("acceptance") == 2:
            defects.append(f"{LEGACY_LIST}: {key} declares acceptance 2; remove the line")
        else:
            state = _legacy_origin(key)
            if state.startswith("skip"):
                defects.extend(_skip(f"{LEGACY_LIST}: {key}: {state[6:]}"))
            elif state != "present":
                defects.append(
                    f"{LEGACY_LIST}: {key} did not exist at {LEGACY_ORIGIN[:9]}: "
                    'the list never grows; declare "acceptance": 2'
                )
    for key, sidecar in sorted(sidecars.items()):
        value = sidecar.get("acceptance")
        if value is not None and value != 2:
            defects.append(f"{key}: 'acceptance' is 2 or absent")
        elif value is None and key not in listed:
            defects.append(f'{key}: declares no "acceptance": 2 and is not in {LEGACY_LIST}')
    legacy = sorted(
        key for key in set(listed) if key in sidecars and sidecars[key].get("acceptance") != 2
    )
    return defects, legacy


def _legacy_origin(key: str) -> str:
    """Whether the sidecar of ``dir/Module`` existed at the list's origin."""
    return _origin_has(str(GIT_ROOT), key)


@functools.cache
def _origin_has(root: str, key: str) -> str:
    state = commit_state(LEGACY_ORIGIN)
    if state.startswith("skip") or state == "absent":
        return state
    found = _git("cat-file", "-e", f"{LEGACY_ORIGIN}:mqttiumd/models/{key}.json")
    return "present" if found is not None and found.returncode == 0 else "absent"


def check_directory(directory: Path) -> list[str]:
    try:
        sidecars = run_tlc.load_sidecars(directory)
    except run_tlc.SidecarError as refusal:
        return [f"{directory.name}/{refusal}"]
    defects = []
    claimed: set[str] = set()
    for sidecar in sidecars:
        path = sidecar["_path"]
        assert isinstance(path, Path)
        defects.extend(check_sidecar(sidecar))
        claimed.add(path.name)
        claimed.add(str(sidecar.get("module")))
        configs = sidecar.get("configs")
        if isinstance(configs, list):
            claimed.update(str(e.get("config")) for e in configs if isinstance(e, dict))
    present = {path.name for path in directory.iterdir() if path.suffix in MODEL_SUFFIXES}
    for name in sorted(present - claimed):
        defects.append(f"{directory.name}/{name}: belongs to no sidecar")
    for name in sorted(claimed - present):
        defects.append(f"{directory.name}/{name}: named by a sidecar, does not exist")
    defects.extend(check_code_names(directory))
    return defects


def model_directories(root: Path) -> list[Path]:
    """Every directory that holds a model file, with or without a sidecar."""
    return sorted(
        path
        for path in root.iterdir()
        if path.is_dir() and any(item.suffix in MODEL_SUFFIXES for item in path.iterdir())
    )


def all_sidecars(directories: list[Path]) -> dict[str, dict[str, object]]:
    """Every readable sidecar, keyed ``directory/Module``."""
    found: dict[str, dict[str, object]] = {}
    for directory in directories:
        try:
            sidecars = run_tlc.load_sidecars(directory)
        except run_tlc.SidecarError:
            continue  # reported by check_directory
        for sidecar in sidecars:
            path = sidecar["_path"]
            assert isinstance(path, Path)
            found[f"{directory.name}/{path.stem}"] = sidecar
    return found


def main(root: Path = MODELS) -> int:
    SKIPPED.clear()
    NEIGHBOURS.clear()
    directories = model_directories(root)
    if not directories:
        print(f"no model directory under {root}", file=sys.stderr)
        return 1
    defects = [defect for directory in directories for defect in check_directory(directory)]
    ratchet, legacy = check_legacy(root, all_sidecars(directories))
    defects.extend(ratchet)
    print(f"legacy modules ({len(legacy)}, not held to acceptance 2): {', '.join(legacy)}")
    for line in SKIPPED:
        print(line)
    for defect in defects:
        print(defect, file=sys.stderr)
    if defects:
        return 1
    for directory in directories:
        sidecars = sorted(path.stem for path in directory.glob("*.json"))
        held = sum(where.split("/", 1)[0] in sidecars for where in NEIGHBOURS)
        tail = f", {held} guards with neighbouring evidence" if held else ""
        print(f"{directory.name}: {', '.join(sidecars)} consistent{tail}")
    return 0


if __name__ == "__main__":
    # ``--directories``: the model directories as a JSON list, one CI job each.
    if sys.argv[1:] == ["--directories"]:
        print(json.dumps([directory.name for directory in model_directories(MODELS)]))
        raise SystemExit(0)
    raise SystemExit(main())
