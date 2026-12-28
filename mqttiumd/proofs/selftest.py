#!/usr/bin/env python3
"""What could make `prove.py` lie, each tried with Kani on a copy.

    python3 proofs/selftest.py
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROOFS = Path(__file__).resolve().parent
sys.path.insert(0, str(PROOFS))
import prove  # noqa: E402

SOURCE = "crates/mqttiumd-core/src/command.rs"
HARNESSES = "proofs/command/src/lib.rs"
LIST = "proofs/command/proof.toml"
MUTANT = 'replace = "(_, Submit) => Transition(Self::Submitted),"'
# What is broken: file, text, replacement, what the runner must say.
CASES = {
    "a proof that fails": (
        SOURCE, "(_, Submit) => Reject,", "(_, Submit) => IgnoreStale,",
        "FAIL c1_on_equals_the_registry_table: failed ['C1-B03"),
    "a cover that is not satisfied": (
        HARNESSES, 'kani::cover!(step == Step::Disabled, "S2', 'kani::cover!(step == Step::Fault, "S2',
        "FAIL m1a_submit_refines: 1 of 2 covers satisfied"),
    "a listed harness that did not run": (
        HARNESSES, "#[kani::proof]\n    fn m1a_timeout_refines", "#[allow(dead_code)]\n    fn m1a_timeout_refines",
        "FAIL m1a_timeout_refines: listed, did not run"),
    "a mutant that survives": (
        LIST, MUTANT, 'replace = "(_, Submit) => Verdict::Reject,"', "mutant resubmission-accepted: not a kill: exit code 0"),
    "a mutant that does not build": (
        LIST, MUTANT, 'replace = "(_, Submit) => Nothing,"', "mutant resubmission-accepted: not a kill: exit code 1, no"),
}


def leaves_nothing() -> bool:
    """`prove.py` told to stop takes along Kani, which has a session of its
    own, and what Kani started."""
    tool = subprocess.Popen([sys.executable, str(PROOFS / "prove.py"), "command"])
    children = Path(f"/proc/{tool.pid}/task/{tool.pid}/children")
    kani: list[int] = []
    while not kani:
        time.sleep(0.05)
        kani = [int(child) for child in children.read_text().split() if os.getsid(int(child)) == int(child)]
    time.sleep(1)
    tool.terminate()
    tool.wait()
    time.sleep(0.5)
    try:
        os.killpg(kani[0], 0)
    except ProcessLookupError:
        return True
    return False


def main() -> int:
    failed = 0
    for name, (file, find, replace, expected) in CASES.items():
        with tempfile.TemporaryDirectory(prefix="mqttiumd-prove-selftest-") as directory:
            copy = Path(directory)
            prove.copy_sources(copy)
            shutil.copytree(PROOFS.parent / "contracts", copy / "contracts")
            # One mutant is enough here.
            head, *mutants = (copy / LIST).read_text().split("[[mutants]]")
            kept = next(m for m in mutants if '"resubmission-accepted"' in m)
            (copy / LIST).write_text(f"{head}[[mutants]]{kept}")
            text = (copy / file).read_text()
            assert text.count(find) == 1, (name, text.count(find))
            (copy / file).write_text(text.replace(find, replace))
            done = subprocess.run([sys.executable, str(copy / "proofs/prove.py"), "command"],
                                  capture_output=True, text=True, check=False)
        output = done.stdout + done.stderr
        refused = done.returncode == 1 and expected in output
        failed += not refused
        print(f"{'ok  ' if refused else 'FAIL'} {name}" + ("" if refused else f"\n{output[-2000:]}"), flush=True)
    ended = leaves_nothing()
    failed += not ended
    print(f"{'ok  ' if ended else 'FAIL'} a run that is told to stop")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
