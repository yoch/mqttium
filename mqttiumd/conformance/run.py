#!/usr/bin/env python3
"""Certify conformance claims: play each claim's witness on the product built
from HEAD, then on that product with the claim's own mutant, and write a
receipt of what happened.

    python3 mqttiumd/conformance/run.py --only 5.0:MQTT-3.1.2-28 --verify-mutants --out DIR \\
        [--reference PATH] [--target-root DIR] [--clean-builds]

A claim is keyed (version, statement, witness, assertion) in `claims.json`.
It is certified only when all of these hold, each recorded in its receipt:

1. the baseline (HEAD, unmodified, in a detached worktree) builds, and its
   witness reaches its guard and passes its assertion;
2. the mutant (`mutants/<file>.mutant`, applied with `git apply` in another
   detached worktree of HEAD, never in the working tree; it may touch product
   source only, never a test, a witness or this runner) builds cleanly, its
   witness reaches the same guard, and fails at the claim's own assertion:
   for a wire witness, the check fails with the reason of that assertion (a
   broken rule, not a timeout, a crash or another field); for a native
   witness, exactly one test runs and it panics with
   `conformance-assert: <assertion>` (any other panic, a timeout or a crash
   is not a kill).

The witness and its judge always come from HEAD; only the product changes.
A wire witness is also played against the pinned Mosquitto when
`--reference` is given; its result is recorded beside the claim and certifies
nothing. The receipt names HEAD, the git tree of `mqttiumd/crates` and of
`Cargo.lock`, the sha256 of the witness, the mutant, this runner and the
helpers it imports, the build commands and `rustc -Vv`: `check.py --receipts
DIR` refuses a certified register row whose receipt is missing, not
certified by these rules, or stale against the current tree.

Exit status 0 when every selected claim is certified, 1 otherwise, 2 for a
wrong command line. One build at a time; the receipts and the raw artifacts
(transcripts, test output, build logs) go under `--out`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
MQ = HERE.parent
REPO = MQ.parent
sys.path.insert(0, str(HERE))
import wire_witness  # noqa: E402

COMPAT = MQ / "tests" / "compat"
CLAIMS = HERE / "claims.json"
SCHEMA = "mqttiumd-conformance-receipt/1"
# What a mutant may change: product source of the broker's crates, never a
# test module, an integration test, a witness or the gate itself.
PRODUCT = re.compile(r"mqttiumd/crates/[a-z0-9-]+/src/.+\.rs\Z")
NOT_PRODUCT = re.compile(r"(^|/)(tests?\.rs|[a-z0-9_]*_tests?\.rs|tests/.*)\Z")
HELPERS = ("conformance/run.py", "conformance/wire_witness.py", "tests/compat/harness.py",
           "tests/compat/mqttwire.py", "tests/compat/dsl.py", "tests/compat/expectations.py")
NATIVE_TIMEOUT = 600


def sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def git(*args, cwd=REPO) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def claim_key(claim: dict) -> str:
    return f"{claim['version']}:{claim['statement']}:{witness_id(claim)}:{claim['assertion']}"


def witness_id(claim: dict) -> str:
    witness = claim["witness"]
    if witness["kind"] == "wire":
        return witness["scenario"]
    return f"{witness['file']}::{witness['test']}"


def load_claims() -> list[dict]:
    data = json.loads(CLAIMS.read_text(encoding="utf-8"))
    if data.get("schema") != "mqttiumd-conformance-claims/1":
        raise SystemExit("claims.json: unknown schema")
    return data["claims"]


def mutant_paths(patch: str) -> list[str]:
    paths = []
    for line in patch.splitlines():
        if line.startswith(("--- ", "+++ ")):
            name = line[4:].split("\t")[0]
            if name != "/dev/null":
                paths.append(name[2:] if name[:2] in ("a/", "b/") else name)
    return sorted(set(paths))


def check_mutant(patch: str) -> list[str]:
    """Why a mutant patch is not a product-only change (empty when it is)."""
    paths = mutant_paths(patch)
    if not paths:
        return ["the mutant changes no file"]
    return [f"{path} is not product source" for path in paths
            if not PRODUCT.match(path) or NOT_PRODUCT.search(path)]


def digests(claim: dict, root: Path = REPO) -> dict:
    """What a receipt is valid for: the product tree at HEAD (the git trees of
    `mqttiumd/crates` and `Cargo.lock`), the witness, the mutant, the claim
    itself, and the runner with its helpers."""
    witness = claim["witness"]
    return {
        "crates_tree": git("rev-parse", "HEAD:mqttiumd/crates", cwd=root),
        "cargo_lock": git("rev-parse", "HEAD:mqttiumd/Cargo.lock", cwd=root),
        "witness": sha256(root / witness["file"]),
        "mutant": sha256(root / claim["mutant"]),
        "claims_entry": hashlib.sha256(json.dumps(claim, sort_keys=True).encode()).hexdigest(),
        "helpers": {name: sha256(root / "mqttiumd" / name) for name in HELPERS},
    }


# -- verdicts (pure, tested by test_gate.py) -----------------------------------

def native_verdict(output: str, returncode: int | None, test: str, assertion: str, timed_out=False) -> dict:
    """The result of one `cargo test -- --exact` run of a native witness."""
    if timed_out:
        return {"result": "timeout", "detail": f"no result within {NATIVE_TIMEOUT} s"}
    if returncode is not None and returncode < 0:
        return {"result": "crash", "detail": f"killed by signal {-returncode}"}
    ran = re.findall(r"^test (\S+) \.\.\. (ok|FAILED|ignored)\s*$", output, re.M)
    mine = [(name, status) for name, status in ran if name == test or name.endswith("::" + test)]
    if len(ran) != 1 or len(mine) != 1:
        return {"result": "not-exactly-one-test", "detail": f"tests run: {ran}"}
    status = mine[0][1]
    if status == "ok":
        return {"result": "passed", "detail": "ok"}
    if status == "ignored":
        return {"result": "skipped", "detail": "ignored"}
    named = re.findall(r"conformance-(assert|guard): ([A-Za-z0-9._-]+)", output)
    panicked = re.search(r"panicked at [^\n]*\n([^\n]*)", output)
    detail = panicked.group(1).strip() if panicked else "no panic message"
    if ("assert", assertion) in named:
        return {"result": "failed-at-assertion", "detail": detail}
    if any(kind == "guard" for kind, _ in named):
        return {"result": "guard-not-reached", "detail": detail}
    return {"result": "unrelated-failure", "detail": detail}


def wire_verdict(verdict: dict, incidents: list, assertion_rule: str | None) -> dict:
    """The result of one play of a wire witness, from its `Verdict`."""
    if incidents:
        return {"result": "crash", "detail": f"broker incident {incidents}"}
    if not verdict["guard"]:
        return {"result": "guard-not-reached", "detail": verdict["reason"]}
    if verdict["passed"]:
        return {"result": "passed", "detail": verdict["observed"]}
    own = verdict["reason"] == assertion_rule
    return {"result": "failed-at-assertion" if own else "unrelated-failure",
            "detail": f"{verdict['reason']}: {verdict['observed']}"}


def certified(receipt: dict) -> tuple[bool, str]:
    """Recomputed from the recorded results, never from a flag."""
    baseline, mutant = receipt.get("baseline", {}), receipt.get("mutant", {})
    if not baseline.get("build_ok"):
        return False, "the baseline did not build"
    if baseline.get("result") != "passed":
        return False, f"the baseline did not pass: {baseline.get('result')}"
    if not mutant.get("applied"):
        return False, "the mutant did not apply"
    if mutant.get("scope_errors"):
        return False, f"the mutant is not product-only: {mutant['scope_errors']}"
    if not mutant.get("build_ok"):
        return False, "the mutant did not build cleanly"
    if mutant.get("result") == "passed":
        return False, "the mutant survived"
    if mutant.get("result") != "failed-at-assertion":
        return False, f"the mutant was not killed at its assertion: {mutant.get('result')}"
    return True, "certified"


# -- builds and plays ------------------------------------------------------------

class Builder:
    def __init__(self, out: Path, target_root: Path, clean: bool):
        self.out, self.target_root, self.clean = out, target_root, clean
        self.log = []

    def target(self, label: str) -> Path:
        return self.target_root / (label if self.clean else "shared")

    def run(self, label: str, tree: Path, argv: list[str]) -> tuple[bool, float]:
        log = self.out / "builds" / f"{label}.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        env = {k: v for k, v in os.environ.items() if k not in ("CARGO_TARGET_DIR", "CARGO_ENCODED_RUSTFLAGS",
                                                                 "RUSTFLAGS")}
        started = time.monotonic()
        with log.open("w") as handle:
            done = subprocess.run(argv, cwd=tree / "mqttiumd", env=env, stdout=handle, stderr=subprocess.STDOUT)
        seconds = round(time.monotonic() - started, 1)
        self.log.append({"label": label, "argv": argv, "seconds": seconds, "ok": done.returncode == 0})
        return done.returncode == 0, seconds


def worktree(base: Path, name: str) -> Path:
    path = base / name
    git("worktree", "add", "--detach", str(path), "HEAD")
    return path


def play_wire(claim, tree: Path, label: str, builder: Builder, out: Path, reference: Path | None = None):
    witness = wire_witness.load(REPO / claim["witness"]["file"])
    if witness.name != claim["witness"]["scenario"]:
        raise SystemExit(f"{claim['witness']['file']} defines {witness.name}")
    assertion = witness.assertions[claim["assertion"]]
    target = builder.target(label)
    argv = ["cargo", "build", "--release", "-p", "mqttiumd", "--bin", "mqttiumd", "--locked",
            "--target-dir", str(target)]
    ok, seconds = builder.run(label, tree, argv)
    result = {"build_ok": ok, "build_seconds": seconds, "build": argv}
    if not ok:
        return result
    binary = target / "release" / "mqttiumd"
    result["binary_sha256"] = sha256(binary)
    sys.path.insert(0, str(COMPAT))
    import harness  # noqa: PLC0415

    with tempfile.TemporaryDirectory(prefix=f"conformance-{label}-") as scratch:
        transcript, running = harness.run_scenario(witness.scenario, harness.BROKER, binary, Path(scratch))
    (out / "transcripts").mkdir(parents=True, exist_ok=True)
    (out / "transcripts" / f"{label}.raw.json").write_text(json.dumps(transcript, indent=1))
    verdict = wire_witness.evaluate(witness, assertion, transcript).as_dict()
    rule = f"rule:{assertion.fields['rule']}" if assertion.check == "outbound-aliases" else "property-present"
    result.update(verdict=verdict, **wire_verdict(verdict, running.incidents(), rule))
    if reference is not None and label == "baseline":
        with tempfile.TemporaryDirectory(prefix="conformance-reference-") as scratch:
            ref_transcript, ref_running = harness.run_scenario(
                witness.scenario, harness.REFERENCE, harness.reference_binary(reference), Path(scratch))
        (out / "transcripts" / "reference.raw.json").write_text(json.dumps(ref_transcript, indent=1))
        result["reference"] = {
            "version": harness.reference_version(harness.reference_binary(reference)),
            "verdict": wire_witness.evaluate(witness, assertion, ref_transcript).as_dict(),
            "incidents": ref_running.incidents(),
            "certifies": False,
        }
    return result


def play_native(claim, tree: Path, label: str, builder: Builder, out: Path):
    witness = claim["witness"]
    target = builder.target(label)
    base = ["cargo", "test", "-p", witness["package"], "--lib", "--locked", "--target-dir", str(target)]
    ok, seconds = builder.run(label, tree, [*base, "--no-run"])
    result = {"build_ok": ok, "build_seconds": seconds, "build": [*base, "--no-run"],
              "test_file_sha256": sha256(tree / witness["file"])}
    if not ok:
        return result
    argv = [*base, "--", "--exact", witness["path"], "--nocapture", "--test-threads", "1"]
    try:
        done = subprocess.run(argv, cwd=tree / "mqttiumd", capture_output=True, text=True, timeout=NATIVE_TIMEOUT)
        output, code, timed_out = done.stdout + done.stderr, done.returncode, False
    except subprocess.TimeoutExpired as expired:
        output, code, timed_out = (expired.stdout or "") + (expired.stderr or ""), None, True
    (out / "tests").mkdir(parents=True, exist_ok=True)
    (out / "tests" / f"{label}.txt").write_text(output if isinstance(output, str) else output.decode())
    result.update(run=argv, **native_verdict(output, code, witness["test"], claim["assertion"], timed_out))
    return result


def certify(claim, args, out: Path, builder: Builder, base: Path) -> dict:
    key = claim_key(claim)
    receipt = {"schema": SCHEMA, "claim": key, "version": claim["version"], "statement": claim["statement"],
               "witness": witness_id(claim), "assertion": claim["assertion"], "head": git("rev-parse", "HEAD"),
               "digests": digests(claim), "rustc": subprocess.run(["rustc", "-Vv"], cwd=MQ, capture_output=True,
                                                                  text=True).stdout,
               "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    slug = re.sub(r"[^A-Za-z0-9.-]+", "_", f"{claim['version']}_{claim['statement']}_{claim['assertion']}")
    work = out / slug
    work.mkdir(parents=True, exist_ok=True)
    play = play_wire if claim["witness"]["kind"] == "wire" else play_native
    extra = {"reference": args.reference} if claim["witness"]["kind"] == "wire" else {}
    baseline_tree = base / "baseline"
    if not baseline_tree.exists():
        worktree(base, "baseline")
    receipt["baseline"] = play(claim, baseline_tree, "baseline", builder, work, **extra)
    patch = (REPO / claim["mutant"]).read_text(encoding="utf-8")
    mutant = {"patch": claim["mutant"], "files": mutant_paths(patch), "scope_errors": check_mutant(patch)}
    receipt["mutant"] = mutant
    if args.verify_mutants and not mutant["scope_errors"]:
        tree = worktree(base, f"mutant-{slug}")
        try:
            applied = subprocess.run(["git", "apply", "--index", str(REPO / claim["mutant"])], cwd=tree,
                                     capture_output=True, text=True)
            mutant["applied"] = applied.returncode == 0
            if not mutant["applied"]:
                mutant["apply_error"] = applied.stderr.strip()
            else:
                if claim["witness"]["kind"] == "native":
                    witness_file = claim["witness"]["file"]
                    if sha256(tree / witness_file) != sha256(baseline_tree / witness_file):
                        mutant["scope_errors"].append("the mutant changed the witness test file")
                mutant.update(play(claim, tree, f"mutant-{slug}", builder, work, **{}))
                stats = git("diff", "--cached", "--numstat", cwd=tree)
                mutant["numstat"] = stats.splitlines()
        finally:
            if not args.keep_worktrees:
                git("worktree", "remove", "--force", str(tree))
    ok, why = certified(receipt)
    receipt["certified"], receipt["why"] = ok, why
    receipt["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    (out / "receipts").mkdir(parents=True, exist_ok=True)
    (out / "receipts" / f"{slug}.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", action="append", required=True, metavar="VERSION:STATEMENT")
    parser.add_argument("--verify-mutants", action="store_true", help="build and play each claim's mutant")
    parser.add_argument("--out", required=True, type=Path, help="a new directory for receipts and artifacts")
    parser.add_argument("--reference", type=Path, help="the pinned Mosquitto, played beside wire witnesses")
    parser.add_argument("--target-root", type=Path, help="cargo target directories (default under --out)")
    parser.add_argument("--clean-builds", action="store_true", help="a fresh target directory for every build")
    parser.add_argument("--keep-worktrees", action="store_true")
    args = parser.parse_args(argv)
    if args.out.exists() and any(args.out.iterdir()):
        parser.error(f"{args.out} is not empty")
    selected = []
    for claim in load_claims():
        if f"{claim['version']}:{claim['statement']}" in args.only:
            selected.append(claim)
    missing = set(args.only) - {f"{c['version']}:{c['statement']}" for c in selected}
    if missing:
        parser.error(f"no claim for {sorted(missing)}")
    args.out.mkdir(parents=True, exist_ok=True)
    out = args.out.resolve()
    builder = Builder(out, (args.target_root or out / "target").resolve(), args.clean_builds)
    base = Path(tempfile.mkdtemp(prefix="conformance-worktrees-"))
    results = []
    try:
        for claim in selected:
            receipt = certify(claim, args, out, builder, base)
            results.append(receipt)
            print(f"{receipt['claim']}: {'CERTIFIED' if receipt['certified'] else 'NOT CERTIFIED'} "
                  f"({receipt['why']}); baseline {receipt['baseline'].get('result')}, "
                  f"mutant {receipt['mutant'].get('result', '-')}", flush=True)
    finally:
        for path in base.glob("*"):
            if not args.keep_worktrees:
                subprocess.run(["git", "worktree", "remove", "--force", str(path)], cwd=REPO, capture_output=True)
        if not args.keep_worktrees:
            shutil.rmtree(base, ignore_errors=True)
        (out / "builds.json").write_text(json.dumps(builder.log, indent=2) + "\n")
    return 0 if results and all(r["certified"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
