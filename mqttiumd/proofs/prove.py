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

import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

PROOFS = Path(__file__).resolve().parent
sys.path.insert(0, str(PROOFS / "credits"))
import prooflib  # noqa: E402

LIMIT_SECONDS = 900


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
    code, output, seconds = prooflib.run_bounded(command, proofs, LIMIT_SECONDS)
    log.write_text(output)
    return code, prooflib.parse_kani(output) or {}, seconds


def proof_defects(listed: list[str], code: int | None, results: dict[str, dict]) -> list[str]:
    if not results:
        return [f"no complete report, exit code {code}"]
    defects = [f"{name}: listed, did not run" for name in listed if name not in results]
    defects += [f"{name}: ran, not listed" for name in results if name not in listed]
    for name, result in results.items():
        satisfied, covers = result["covers"]
        if result["verdict"] != "verified":
            defects.append(f"{name}: failed {result['failed'] + result['other']}")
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
    failed = {check for result in results.values() for check in result["failed"] + result["other"]}
    missed = [check for check in mutant["fails"] if check not in failed]
    return f"survived {missed}, failed {sorted(failed)}" if missed else None


def main(arguments: list[str]) -> int:
    crates = sorted(path.parent.name for path in PROOFS.glob("*/proof.toml"))
    if len(arguments) != 1 or arguments[0] not in crates:
        print(f"usage: proofs/prove.py {{{','.join(crates)}}}", file=sys.stderr)
        return 2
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
        print(f"{name}: {result['verdict']}, {result['checks']} checks, {result['covers'][0]} covers")
    print(f"{crate}: {seconds:.0f} s")
    if defects:
        print("\n".join(f"FAIL {defect}" for defect in defects), file=sys.stderr)
        return 1

    with tempfile.TemporaryDirectory(prefix="mqttiumd-prove-") as directory:
        copy = Path(directory)
        prooflib.copy_sources(copy, PROOFS.parent)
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
