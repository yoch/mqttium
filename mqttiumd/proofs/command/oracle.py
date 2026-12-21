#!/usr/bin/env python3
"""The oracle of the proof of CommandPhase::on equals the registry.

    python3 proofs/command/oracle.py

`proofs/command/src/lib.rs` holds `ORACLE`, the verdict of each of the 56
cells (seven phases, eight events), between the markers `oracle:begin`
and `oracle:end`. This script reads that table, and the order of its rows
and columns, out of the source, and derives the same table from the rules
of machine `command` in `contracts/v1/p1.transitions.json`: a rule names a
phase, an event and, for a result or a replay, the outcomes or recipes it
covers. Rules whose disposition is DEFER hand the input back before the
command moves (a lack of effect capacity, which the owner tests); they are
not verdicts of the phase machine and are left out.

Exit code 0 when the two tables are equal and every cell is decided by
exactly one rule; 1 otherwise, with each differing cell.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

PRODUCT = Path(__file__).resolve().parents[2]
SOURCE = PRODUCT / "proofs/command/src/lib.rs"
REGISTRY = PRODUCT / "contracts/v1/p1.transitions.json"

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


def registry_table(registry: dict, phases: list[str], events: list[str]) -> tuple[dict, list[str]]:
    table: dict[tuple[str, str], str] = {}
    problems = []
    for rule in registry["rules"]:
        if rule["machine"] != "command" or rule["disposition"] == "DEFER":
            continue
        for event in events:
            event_class, guard = EVENT_OF_SOURCE[event]
            if rule["event_class"] != event_class or rule["state_class"] not in phases:
                continue
            partition = rule["guard_partition"]
            if guard is not None and guard[0] in partition and guard[1] not in partition[guard[0]]:
                continue
            verdict = rule["disposition"]
            if verdict == "TRANSITION":
                verdict = f"TRANSITION {rule['next_state_class']}"
            cell = (rule["state_class"], event)
            if cell in table:
                problems.append(f"{cell}: decided by two rules ({rule['id']})")
            table[cell] = verdict
    return table, problems


def main() -> int:
    if set(EVENT_OF_SOURCE) != set(source_table(SOURCE.read_text(encoding="utf-8"))[1]):
        print("oracle: EVENTS of the source are not the eight events this script reads",
              file=sys.stderr)
        return 1
    phases, events, ours = source_table(SOURCE.read_text(encoding="utf-8"))
    theirs, problems = registry_table(json.loads(REGISTRY.read_text(encoding="utf-8")), phases, events)
    for phase in phases:
        for event in events:
            cell = (phase, event)
            if cell not in theirs:
                problems.append(f"{cell}: no rule of the registry decides it")
            elif ours.get(cell) != theirs[cell]:
                problems.append(f"{cell}: the oracle says {ours.get(cell)}, the registry {theirs[cell]}")
    for problem in problems:
        print(f"oracle: {problem}", file=sys.stderr)
    if problems:
        return 1
    print(f"oracle: {len(ours)} cells equal the {len({c for c in theirs})} cells of the registry")
    return 0


if __name__ == "__main__":
    sys.exit(main())
