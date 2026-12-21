#!/usr/bin/env python3
"""Verify the production LeaseTable::lighten and require its accounting mutant to fail.

    python3 proofs/lease-lighten/run.py [--allow-host]

The proof runs under the shared runner, `proofs/run_proofs.py`, against its
reviewed pin `proofs/pins/lease-lighten.json`: the harness verified with its
eight named witnesses and its named checks, the coverage of `lighten` (every
region covered but the three defensive ones the pin audits), every product
file the proof reaches pinned, the accounting mutant failing exactly the
total-credit check, and the digests of every input. Logs and the result
manifest are written to `proofs/target/proof-lease-lighten` or the directory
in `LIGHTEN_PROOF_OUT`. The exit code is the shared runner's.
"""

import os
import sys
from pathlib import Path

PROOFS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROOFS))
import run_proofs  # noqa: E402


def main(arguments: list[str]) -> int:
    if arguments not in ([], ["--allow-host"]):
        print("usage: proofs/lease-lighten/run.py [--allow-host]", file=sys.stderr)
        return run_proofs.USAGE
    out = os.environ.get("LIGHTEN_PROOF_OUT", str(PROOFS / "target/proof-lease-lighten"))
    return run_proofs.main(["run", "lease-lighten", "--coverage", "--mutants", "--out", out,
                            *arguments])


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
