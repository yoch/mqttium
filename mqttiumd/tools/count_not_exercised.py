#!/usr/bin/env python3
"""Count the frozen cases a reception run did not exercise.

Usage: count_not_exercised.py RECEPTION_OUTPUT_DIRECTORY

Scans every top receipt.json or result.json below the directory for records whose status is
NOT_EXERCISED (tests/system/tcp_probe.py: not_exercised), writes
not-exercised.json beside them and prints one line per case. The exit status
does not depend on the count: such a case is neither a pass nor a failure.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys


def records(value):
    if isinstance(value, dict):
        # A frozen case's own record names its reason; a receipt whose verdict
        # is NOT_EXERCISED only repeats the record of its single case.
        if value.get("status") == "NOT_EXERCISED" and "not_exercised" in value:
            yield value
        for item in value.values():
            yield from records(item)
    elif isinstance(value, list):
        for item in value:
            yield from records(item)


NAMES = ("receipt.json", "result.json")


def collect(root: Path) -> list[dict]:
    """Records of every top receipt: a receipt.json or result.json below a
    directory that already holds one repeats its parent's records."""
    files = sorted(path for name in NAMES for path in root.rglob(name))
    holders = {path.parent for path in files}
    found = []
    for path in files:
        if any(parent in holders for parent in path.parent.parents if parent != root.parent
               and root in (parent, *parent.parents)):
            continue
        for record in records(json.loads(path.read_text())):
            found.append({"receipt": str(path.relative_to(root)), **record})
    return found


def main() -> int:
    root = Path(sys.argv[1]).resolve()
    found = collect(root)
    (root / "not-exercised.json").write_text(json.dumps(
        {"format": "mqttiumd.reception-not-exercised", "schema_version": 1,
         "count": len(found), "cases": found}, indent=2, sort_keys=True) + "\n")
    print(f"NOT EXERCISED: {len(found)} frozen case(s), see not-exercised.json")
    for record in found:
        print(f"NOT EXERCISED {record['receipt']} {record['criterion']}: {record['not_exercised']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
