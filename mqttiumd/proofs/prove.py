#!/usr/bin/env python3
"""Run the Kani proof of a crate, then its mutants.

    python3 proofs/prove.py command
    python3 proofs/prove.py lease-lighten

`proofs/CRATE/proof.toml` lists the harnesses and the mutants. The run
passes when Kani verifies exactly those harnesses with every cover
satisfied, and when each mutant, applied to a copy of the sources, builds
and makes the checks it names fail. A build error, a timeout or a signal
is not a kill. When the crate has an `oracle.py`, it runs first. The
transcripts are left in `proofs/target/prove`.
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

PROOFS = Path(__file__).resolve().parent
LIMIT_SECONDS = 900


def run_bounded(command: list[str], cwd: Path) -> tuple[int | None, str, float]:
    """Exit code (None on a timeout), combined output, seconds. The children
    that the tool started end with the call, also when it is interrupted: a
    solver left alone takes all the memory of the machine."""
    began = time.monotonic()
    process = subprocess.Popen(
        command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        start_new_session=True,
    )
    try:
        output, _ = process.communicate(timeout=LIMIT_SECONDS)
        return process.returncode, output, time.monotonic() - began
    except BaseException as stopped:
        os.killpg(process.pid, signal.SIGKILL)
        output, _ = process.communicate()
        if not isinstance(stopped, subprocess.TimeoutExpired):
            raise
        return None, output or "", time.monotonic() - began


def parse_kani(output: str) -> dict[str, dict]:
    """What Kani reports for each harness it ran. Nothing when a harness has
    no verdict or the total is missing."""
    parts = re.split(r"^Checking harness harnesses::(\w+)\.\.\.$", output, flags=re.M)
    results = {}
    for name, body in zip(parts[1::2], parts[2::2]):
        verdict = re.search(r"VERIFICATION:- (SUCCESSFUL|FAILED)", body)
        if verdict is None:
            return {}
        covers = re.search(r"^ \*\* (\d+) of (\d+) cover properties satisfied", body, flags=re.M)
        checks = re.search(r"^ \*\* \d+ of (\d+) failed", body, flags=re.M)
        results[name] = {
            "verified": verdict[1] == "SUCCESSFUL",
            "failed": sorted(set(re.findall(r'^Failed Checks: "?(.*?)"?$', body, flags=re.M))),
            "covers": (int(covers[1]), int(covers[2])) if covers else (0, 0),
            "checks": int(checks[1]) if checks else 0,
        }
    total = re.search(r"^Complete - .* (\d+) total\.$", output, flags=re.M)
    return results if total and int(total[1]) == len(results) else {}


def copy_sources(destination: Path) -> None:
    """The product, the proofs and the tools, without build output."""
    skip = shutil.ignore_patterns("target", "runs", "__pycache__")
    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
        shutil.copy2(PROOFS.parent / name, destination / name)
    for name in ("crates", "proofs", "tools"):
        shutil.copytree(PROOFS.parent / name, destination / name, ignore=skip)


def kani(
    crate: str,
    proofs: Path,
    log: Path,
    extra_flags: list[str] | None = None,
    harnesses: list[str] | None = None,
) -> tuple[int | None, dict[str, dict], float]:
    """Exit code (None on a timeout), what Kani says of each harness (none
    when its report is not complete), seconds."""
    command = ["cargo", "kani", *(extra_flags or []), "-p", f"mqttiumd-proof-{crate}"]
    for harness in harnesses or []:
        command += ["--harness", harness]
    code, output, seconds = run_bounded(command, proofs)
    log.write_text(output)
    return code, parse_kani(output), seconds


def proof_defects(listed: list[str], code: int | None, results: dict[str, dict]) -> list[str]:
    if not results:
        return [f"no complete report, exit code {code}"]
    defects = [f"{name}: listed, did not run" for name in listed if name not in results]
    defects += [f"{name}: ran, not listed" for name in results if name not in listed]
    for name, result in results.items():
        satisfied, covers = result["covers"]
        if not result["verified"]:
            defects.append(f"{name}: failed {result['failed']}")
        elif satisfied != covers:
            defects.append(f"{name}: {satisfied} of {covers} covers satisfied")
    return defects or ([] if code == 0 else [f"exit code {code}"])


def mutant_defect(mutant: dict, code: int | None, results: dict[str, dict]) -> str | None:
    # 1 is the exit code of a failed verification, and of a build error,
    # which leaves no report.
    if code != 1 or not results:
        return f"not a kill: exit code {code}, {'a' if results else 'no'} complete report"
    expected_harnesses = mutant.get("harnesses", [])
    missing_harnesses = [h for h in expected_harnesses if h not in results]
    if missing_harnesses:
        return f"aimed harness did not run: {missing_harnesses}"
    failed = {check for result in results.values() for check in result["failed"]}
    missed = [check for check in mutant["fails"] if check not in failed]
    return f"survived {missed}, failed {sorted(failed)}" if missed else None


def main(arguments: list[str]) -> int:
    crates = sorted(path.parent.name for path in PROOFS.glob("*/proof.toml"))
    if len(arguments) != 1 or arguments[0] not in crates:
        print(f"usage: proofs/prove.py {{{','.join(crates)}}}", file=sys.stderr)
        return 2
    # Told to stop, it ends as on Ctrl-C: with its children.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    crate = arguments[0]
    proof = tomllib.loads((PROOFS / crate / "proof.toml").read_text())
    extra_flags = proof.get("kani_flags", [])
    logs = PROOFS / "target/prove"
    logs.mkdir(parents=True, exist_ok=True)

    oracle = PROOFS / crate / "oracle.py"
    if oracle.is_file() and subprocess.run([sys.executable, str(oracle)], check=False).returncode:
        return 1
    code, results, seconds = kani(crate, PROOFS, logs / f"{crate}.log", extra_flags=extra_flags)
    defects = proof_defects(proof["harnesses"], code, results)
    for name, result in results.items():
        verdict = "verified" if result["verified"] else "failed"
        print(f"{name}: {verdict}, {result['checks']} checks, {result['covers'][0]} covers")
    print(f"{crate}: {seconds:.0f} s")
    if defects:
        print("\n".join(f"FAIL {defect}" for defect in defects), file=sys.stderr)
        if not results:  # What the build or the tool said last.
            print(*(logs / f"{crate}.log").read_text().splitlines()[-20:], sep="\n", file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory(prefix="mqttiumd-prove-") as directory:
        copy = Path(directory)
        copy_sources(copy)
        default_source = proof["source"]
        for mutant in proof["mutants"]:
            source = copy / mutant.get("source", default_source)
            original = source.read_text()
            name, found = mutant["name"], original.count(mutant["find"])
            mutant_harnesses = mutant.get("harnesses")
            unknown = [h for h in (mutant_harnesses or []) if h not in proof["harnesses"]]
            if unknown:
                defect = f"unknown harness(es) {unknown}"
            else:
                defect = f"its text occurs {found} times" if found != 1 else None
            if defect is None:
                try:
                    source.write_text(original.replace(mutant["find"], mutant["replace"]))
                    code, results, seconds = kani(
                        crate,
                        copy / "proofs",
                        logs / f"{crate}.{name}.log",
                        extra_flags=extra_flags,
                        harnesses=mutant_harnesses,
                    )
                    defect = mutant_defect(mutant, code, results)
                finally:
                    source.write_text(original)
            print(f"mutant {name}: {defect or f'killed, {seconds:.0f} s'}", flush=True)
            defects += [name] if defect else []
    print(f"{crate}: {'FAIL' if defects else 'PASS'}, {len(proof['mutants']) - len(defects)} of "
          f"{len(proof['mutants'])} mutants killed")
    return 1 if defects else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
