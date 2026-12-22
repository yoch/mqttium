#!/usr/bin/env python3
"""The oracle of the proof of CommandPhase::on equals the registry.

    python3 proofs/command/oracle.py

`proofs/command/src/lib.rs` holds `ORACLE`, the verdict of each of the 56
cells (seven phases, eight events), between the markers `oracle:begin`
and `oracle:end`. This script reads that table, and the order of its rows
and columns, out of the source, and derives the same table from the rules
of machine `command` in `contracts/v1/p1.transitions.json`: a rule names a
phase, an event and, for a result or a replay, the outcomes or recipes it
covers. Three rules, exactly, hand the input back before the command moves
(DEFER: a lack of effect capacity, which the owner tests); they are not
verdicts of the phase machine and are left out.

Exit code 0 when the source has exactly the seven phases and the eight
events, every cell is decided by exactly one rule, no rule carries a guard
this script does not read, and the two tables are equal; 1 otherwise, with
each defect.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

PRODUCT = Path(__file__).resolve().parents[2]
SOURCE = PRODUCT / "proofs/command/src/lib.rs"
REGISTRY = PRODUCT / "contracts/v1/p1.transitions.json"

PHASES = ("Prepared", "Submitted", "Indeterminate", "Committed", "RejectedCertain", "Consumed",
          "ReceiptClosed")
# The events of the source, as the registry classes and guards them.
EVENT_OF_SOURCE = {
    "Submit": ("Submit", None),
    "StoreResult(OutcomeClass::Committed)": ("StoreResult", ("outcome", "committed")),
    "StoreResult(OutcomeClass::RejectedCertain)": ("StoreResult", ("outcome", "rejected_certain")),
    "StoreResult(OutcomeClass::Unknown)": ("StoreResult", ("outcome", "unknown")),
    "StoreResult(OutcomeClass::Retired)": ("StoreResult", ("outcome", "retired")),
    "ResultTimeout": ("ResultTimeout", None),
    "Replay { same_recipe: true }": ("Replay", ("recipe", "same")),
    "Replay { same_recipe: false }": ("Replay", ("recipe", "different")),
}
# Every guard a rule may carry, by class of event, with its values.
CAPACITY = {"effect_capacity": {"sufficient", "insufficient"}}
GUARDS = {
    "Submit": CAPACITY,
    "StoreResult": {"outcome": {"committed", "rejected_certain", "unknown", "retired"}},
    "ResultTimeout": CAPACITY,
    "Replay": {"recipe": {"same", "different"}},
}
# The rules left out: the owner hands the input back for lack of capacity.
DEFERRED = [(phase, event, {"effect_capacity": ["insufficient"]}) for phase, event in (
    ("Prepared", "Submit"), ("Submitted", "ResultTimeout"), ("Indeterminate", "ResultTimeout"))]
VERDICT_OF_SOURCE = {"IGN": "IGNORE_STALE", "REJ": "REJECT", "FLT": "FAULT", "UNR": "UNREACHABLE"}


def source_table(text: str) -> tuple[list[str], list[str], dict[tuple[str, str], str]]:
    found = re.search(r"// oracle:begin\n(.*?)// oracle:end", text, flags=re.S)
    if found is None:
        raise SystemExit("oracle: no oracle:begin/oracle:end block in the source")
    block = found.group(1)
    phases = re.search(r"const PHASES: \[CommandPhase; 7\] = \[(.*?)\];", block, flags=re.S)
    events = re.search(r"const EVENTS: \[CommandEvent; 8\] = \[(.*?)\];", block, flags=re.S)
    if phases is None or events is None:
        raise SystemExit("oracle: PHASES or EVENTS is not in the block")
    phase_names = [p.strip() for p in phases.group(1).split(",") if p.strip()]
    event_names = [e.strip() for e in re.split(r",\s*\n", events.group(1)) if e.strip()]
    event_names = [e.rstrip(",") for e in event_names]
    rows = re.findall(r"^\s*/\* (\w+) \*/\s*\[(.*)\],\s*$", block, flags=re.M)
    table = {}
    if [name for name, _ in rows] != phase_names:
        raise SystemExit(f"oracle: the rows {[n for n, _ in rows]} are not PHASES {phase_names}")
    for phase, cells in rows:
        values = [c.strip() for c in re.split(r",\s*(?![^()]*\))", cells)]
        if len(values) != len(event_names):
            raise SystemExit(f"oracle: row {phase} has {len(values)} cells")
        for event, value in zip(event_names, values):
            moved = re.fullmatch(r"to\((\w+)\)", value)
            table[(phase, event)] = f"TRANSITION {moved.group(1)}" if moved else VERDICT_OF_SOURCE[value]
    return phase_names, event_names, table


def registry_table(registry: dict) -> tuple[dict[tuple[str, str], str], list[str]]:
    table: dict[tuple[str, str], str] = {}
    problems, deferred = [], []
    for rule in registry["rules"]:
        if rule["machine"] != "command":
            continue
        phase, event_class, guards = rule["state_class"], rule["event_class"], rule["guard_partition"]
        known = GUARDS.get(event_class, {})
        if phase not in PHASES or event_class not in GUARDS or not all(
            values and set(values) <= known.get(guard, set()) for guard, values in guards.items()
        ):
            problems.append(f"{rule['id']}: a phase, an event or a guard this script does not read")
            continue
        if rule["disposition"] == "DEFER":
            deferred.append((phase, event_class, guards))
            continue
        if guards.get("effect_capacity", ["sufficient"]) != ["sufficient"]:
            problems.append(f"{rule['id']}: a verdict without effect capacity")
        verdict = rule["disposition"]
        if verdict == "TRANSITION":
            verdict = f"TRANSITION {rule['next_state_class']}"
        for event, (name, guard) in EVENT_OF_SOURCE.items():
            if name != event_class or (guard and guard[1] not in guards.get(guard[0], [guard[1]])):
                continue
            if (phase, event) in table:
                problems.append(f"{(phase, event)}: decided by two rules ({rule['id']})")
            table[(phase, event)] = verdict
    if sorted(deferred, key=str) != sorted(DEFERRED, key=str):
        problems.append(f"the deferred inputs are not the three this script leaves out: {deferred}")
    return table, problems


def main() -> int:
    phases, events, ours = source_table(SOURCE.read_text(encoding="utf-8"))
    theirs, problems = registry_table(json.loads(REGISTRY.read_text(encoding="utf-8")))
    if sorted(phases) != sorted(PHASES):
        problems.append(f"PHASES of the source are not the seven phases: {phases}")
    if sorted(events) != sorted(EVENT_OF_SOURCE):
        problems.append(f"EVENTS of the source are not the eight events: {events}")
    for cell in ((phase, event) for phase in PHASES for event in EVENT_OF_SOURCE):
        if cell not in theirs:
            problems.append(f"{cell}: no rule of the registry decides it")
        elif ours.get(cell) != theirs[cell]:
            problems.append(f"{cell}: the oracle says {ours.get(cell)}, the registry {theirs[cell]}")
    for problem in problems:
        print(f"oracle: {problem}", file=sys.stderr)
    if problems:
        return 1
    print(f"oracle: {len(ours)} cells equal the {len(theirs)} cells of the registry")
    return 0


if __name__ == "__main__":
    sys.exit(main())
