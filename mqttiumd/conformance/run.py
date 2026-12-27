#!/usr/bin/env python3
"""Certify conformance claims: play each claim's witness on the product, then
under the claim's own mutant, and write a receipt of what happened.

    python3 mqttiumd/conformance/run.py --only 5.0:MQTT-3.1.2-28 --verify-mutants --out DIR
    python3 mqttiumd/conformance/run.py --all --verify-mutants --out DIR [--target-dir DIR]

A claim of `claims.json` is keyed (version, statement, witness, assertion).
Its mutant is one of two kinds:

- `{"runtime": NAME}`: a named deviation of the runtime crate, compiled in
  by the test-only feature `mutants` (`crates/mqttiumd-wire/src/mutant.rs`) and
  selected when the process starts with `MQTTIUMD_MUTANT=NAME`. One build of
  the product and one build with the feature serve every such claim.
- `{"diff": PATH}`: a product-only patch (`mutants/*.mutant`), applied in a
  detached worktree of HEAD, never in the working tree, and built there. It
  is the only kind a pure crate can have: `mqttiumd-core` and
  `mqttiumd-contract` admit no feature (`crates/mqttiumd-lab/tests/boundary.rs`).

A claim is certified only when all of these hold, each recorded in its
receipt (`certified()` recomputes it from the results, never from a flag):

1. the witness passes on the product as built from the checkout, without
   any feature (`baseline`), and, for a runtime mutant, on the mutants build
   with no mutant selected (`switched_off`), where no mutant is reached;
2. the mutant builds cleanly, is reached (a runtime mutant writes
   `mqttiumd mutant reached: NAME` on standard error; a diff mutant is
   reached by construction), and the witness fails at the claim's own
   assertion: a wire witness with that assertion's reason, a native witness
   with exactly one test run and a panic naming `conformance-assert:
   ASSERTION`. A timeout, a crash, a guard not reached, another assertion or
   a skipped test is not a kill.

The witness and its judge are those of the checkout; only the product
changes. The receipt names HEAD, the git trees of `mqttiumd/crates` and
`Cargo.lock`, the sha256 of the witness, of a diff mutant, of the claim, of
this runner and its helpers, the build commands, `rustc -Vv`, and the
seconds every build and play took (`cost.json` sums them). `check.py
--check --receipts DIR` refuses a certified register row whose receipt is
missing, not certified by these rules, or stale against the tree. The
checkout's `mqttiumd/` must be clean: a receipt names committed content only.

Exit status 0 when every selected claim is certified, 1 otherwise, 2 for a
wrong command line. Builds run one at a time in a target directory.
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
MQ = HERE.parent
REPO = MQ.parent
sys.path.insert(0, str(HERE))
import review_hashes  # noqa: E402
import wire_witness  # noqa: E402

COMPAT = MQ / "tests" / "compat"
CLAIMS = HERE / "claims.json"
CLAIMS_SCHEMA = "mqttiumd-conformance-claims/3"
SCHEMA = "mqttiumd-conformance-receipt/2"
MUTANT_SOURCE = "mqttiumd/crates/mqttiumd-wire/src/mutant.rs"
REACHED = "mqttiumd mutant reached: "
# What a diff mutant may change: product source of the broker's crates,
# never a test module, an integration test, a witness or the gate itself.
PRODUCT = re.compile(r"mqttiumd/crates/[a-z0-9-]+/src/.+\.rs\Z")
NOT_PRODUCT = re.compile(r"(^|/)(tests?\.rs|[a-z0-9_]*_tests?\.rs|tests/.*)\Z")
HELPERS = ("conformance/run.py", "conformance/wire_witness.py", "conformance/review_hashes.py",
           "crates/mqttiumd-lab/examples/review_tokens.rs",
           "tests/compat/harness.py", "tests/compat/mqttwire.py", "tests/compat/dsl.py",
           "tests/compat/expectations.py")
NATIVE_TIMEOUT = 600


def sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def git(*args, cwd=REPO) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def witness_id(claim: dict) -> str:
    witness = claim["witness"]
    if witness["kind"] == "wire":
        return witness["scenario"]
    return f"{witness['file']}::{witness['test']}"


def claim_key(claim: dict) -> str:
    return f"{claim['version']}:{claim['statement']}:{witness_id(claim)}:{claim['assertion']}"


def receipt_slug(claim: dict) -> str:
    """The file name (without `.json`) of a claim's receipt and the name of
    its work directory: readable, and distinct for every distinct claim key,
    since two claims may share version, statement and assertion (the same
    assertion name in two witnesses) or statement and assertion (one claim
    per protocol version)."""
    readable = re.sub(r"[^A-Za-z0-9.-]+", "_", f"{claim['version']}_{claim['statement']}_{claim['assertion']}")
    return f"{readable}_{hashlib.sha256(claim_key(claim).encode()).hexdigest()[:12]}"


def mutant_kind(claim: dict) -> str:
    mutant = claim.get("mutant")
    if isinstance(mutant, dict) and set(mutant) == {"runtime"} and isinstance(mutant["runtime"], str):
        return "runtime"
    if isinstance(mutant, dict) and set(mutant) == {"diff"} and isinstance(mutant["diff"], str):
        return "diff"
    raise ValueError('a mutant is {"runtime": NAME} or {"diff": PATH}')


def load_claims(path: Path = CLAIMS) -> list[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("schema") != CLAIMS_SCHEMA:
        raise SystemExit(f"{path.name}: unknown schema")
    return data["claims"]


def runtime_mutants(root: Path = REPO) -> set[str]:
    """The mutant names the runtime crate defines (shared parser with review_hashes)."""
    return review_hashes.runtime_mutant_names(root)


def mutant_paths(patch: str) -> list[str]:
    paths = []
    for line in patch.splitlines():
        if line.startswith(("--- ", "+++ ")):
            name = line[4:].split("\t")[0]
            if name != "/dev/null":
                paths.append(name[2:] if name[:2] in ("a/", "b/") else name)
    return sorted(set(paths))


def check_mutant(patch: str) -> list[str]:
    """Why a diff mutant is not a product-only change (empty when it is)."""
    paths = mutant_paths(patch)
    if not paths:
        return ["the mutant changes no file"]
    return [f"{path} is not product source" for path in paths
            if not PRODUCT.match(path) or NOT_PRODUCT.search(path)]


def digests(claim: dict, root: Path = REPO) -> dict:
    """What a receipt is valid for: the product tree at HEAD (the git trees of
    `mqttiumd/crates`, which holds every runtime mutant, and `Cargo.lock`),
    the witness, a diff mutant, the claim itself, and the runner with its
    helpers."""
    witness = claim["witness"]
    out = {
        "crates_tree": git("rev-parse", "HEAD:mqttiumd/crates", cwd=root),
        "cargo_lock": git("rev-parse", "HEAD:mqttiumd/Cargo.lock", cwd=root),
        "cargo_toml": git("rev-parse", "HEAD:mqttiumd/Cargo.toml", cwd=root),
        "rust_toolchain": sha256(root / "mqttiumd/rust-toolchain.toml"),
        "witness": sha256(root / witness["file"]),
        "claims_entry": hashlib.sha256(json.dumps(claim, sort_keys=True).encode()).hexdigest(),
        "helpers": {name: sha256(root / "mqttiumd" / name) for name in HELPERS},
    }
    if mutant_kind(claim) == "diff":
        out["mutant"] = sha256(root / claim["mutant"]["diff"])
    return out


# -- verdicts (pure, tested by test_gate.py) -----------------------------------

def reached(output: str, name: str | None) -> bool:
    """Whether the output says that `name` (any mutant when None) was reached."""
    return f"{REACHED}{name}" in output if name else REACHED in output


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
    # Require the selected test thread's own terminal panic (never a caught
    # worker thread panic) and match the marker strictly as that panic's own
    # assertion/guard label (not embedded inside another guard's diagnostic value).
    test_thread = mine[0][0]
    panics = re.findall(
        r"thread '([^']+)' (?:\(\d+\) )?panicked at [^\n]*\n(.*?)(?=\n(?:thread '[^']+' (?:\(\d+\) )?panicked at |note: run with |test [^\n]* \.\.\. |failures:|\n\n|\Z))",
        output,
        re.S,
    )
    own_panics = [payload for thread_name, payload in panics if thread_name == test_thread]
    if len(own_panics) != 1:
        detail = own_panics[-1].splitlines()[0].strip() if own_panics else "no panic on test thread"
        return {"result": "unrelated-failure", "detail": detail}
    panic_text = own_panics[0]
    first_line = panic_text.splitlines()[0].strip() if panic_text.strip() else "no panic message"
    # Rust `assert!` / `expect` / `panic!` puts the message on line 1;
    # `assert_eq!` / `assert_ne!` with a custom message puts
    # `assertion \`left == right\` failed: <msg>` on line 1. Never scan
    # subsequent Debug-formatted `left:`/`right:` diagnostic lines.
    label = re.match(
        r"^(?:assertion `[^`]+` failed:\s*)?conformance-(assert|guard): ([A-Za-z0-9._-]+)(?![A-Za-z0-9._-])",
        first_line,
    )
    if label is not None:
        kind, name = label.group(1), label.group(2)
        if kind == "guard":
            return {"result": "guard-not-reached", "detail": first_line}
        if kind == "assert" and name == assertion:
            return {"result": "failed-at-assertion", "detail": first_line}
    return {"result": "unrelated-failure", "detail": first_line}


def wire_verdict(verdict: dict, incidents: list, assertion_reason: str) -> dict:
    """The result of one play of a wire witness, from its `Verdict`."""
    if incidents:
        return {"result": "crash", "detail": f"broker incident {incidents}"}
    if not verdict["guard"]:
        return {"result": "guard-not-reached", "detail": verdict["reason"]}
    if verdict["passed"]:
        return {"result": "passed", "detail": verdict["observed"]}
    own = verdict["reason"] == assertion_reason
    return {"result": "failed-at-assertion" if own else "unrelated-failure",
            "detail": f"{verdict['reason']}: {verdict['observed']}"}


def certified(receipt: dict) -> tuple[bool, str]:
    """Recomputed from the recorded results, never from a flag."""
    if receipt.get("dirty", True):
        return False, "the checkout was not clean"
    baseline, mutant = receipt.get("baseline", {}), receipt.get("mutant", {})
    if not baseline.get("build_ok"):
        return False, "the baseline did not build"
    if baseline.get("result") != "passed":
        return False, f"the baseline did not pass: {baseline.get('result')}"
    kind = mutant.get("kind")
    if kind not in ("runtime", "diff"):
        return False, "the mutant has no kind"
    if kind == "runtime":
        off = receipt.get("switched_off", {})
        if not off.get("build_ok") or off.get("result") != "passed":
            return False, f"the mutants build with no mutant selected did not pass: {off.get('result')}"
        if off.get("reached", True):
            return False, "a mutant was reached with none selected"
        if not mutant.get("defined"):
            return False, "the runtime mutant is not defined in this build"
    else:
        if not mutant.get("applied"):
            return False, "the mutant did not apply"
        if mutant.get("scope_errors", ["unknown"]):
            return False, f"the mutant is not product-only: {mutant.get('scope_errors')}"
    if not mutant.get("build_ok"):
        return False, "the mutant did not build cleanly"
    if mutant.get("result") == "passed":
        return False, "the mutant survived"
    if kind == "runtime" and not mutant.get("reached"):
        return False, "the mutant was not reached"
    if mutant.get("result") != "failed-at-assertion":
        return False, f"the mutant was not killed at its assertion: {mutant.get('result')}"
    return True, "certified"


# -- builds and plays ------------------------------------------------------------

def clean_env(**extra) -> dict:
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in (
            "CARGO_TARGET_DIR",
            "CARGO_ENCODED_RUSTFLAGS",
            "RUSTFLAGS",
            "RUSTUP_TOOLCHAIN",
            "MQTTIUMD_MUTANT",
            "MQTTIUMD_TEST_BROKER_ARGS",
        )
    }
    env.update(extra)
    return env


# What the name of the target directory of the mutants build adds to that of
# the product.
MUTANTS_TARGET = "-runtime-mutants"


class Builder:
    """Runs cargo commands, one at a time in a target directory and each once
    per label, and keeps the log and the seconds of each."""

    def __init__(self, out: Path, target: Path):
        self.out, self.base_target = out, target
        self.log: list[dict] = []
        self.done: dict = {}
        self.one_at_a_time: defaultdict = defaultdict(threading.Lock)

    def target(self, tree: Path, features: list[str]) -> Path:
        """The checkout and the mutant worktrees never share a target directory:
        cargo names a workspace crate's artifacts without its path, so a
        build in one tree can leave the other's fingerprint fresh over the
        other's artifact (seen on 30 November 2026: a core baseline that ran
        the mutated test binary). Nor do the product and the mutants build:
        cargo puts the executable of both at one path, where a witness of one
        would find that of the other."""
        if tree != REPO:
            return self.base_target.with_name(f"{self.base_target.name}-{tree.name}")
        if "mutants" in features:
            return self.base_target.with_name(self.base_target.name + MUTANTS_TARGET)
        return self.base_target

    def run(self, label: str, tree: Path, argv: list[str], features: list[str]) -> tuple[bool, float]:
        with self.one_at_a_time[self.target(tree, features)]:
            return self._run(label, tree, argv, features)

    def _run(self, label: str, tree: Path, argv: list[str], features: list[str]) -> tuple[bool, float]:
        key = (label, str(tree), tuple(argv))
        if key in self.done:
            return self.done[key], 0.0
        log = self.out / "builds" / f"{label}.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        started = time.monotonic()
        with log.open("w") as handle:
            done = subprocess.run([*argv, "--target-dir", str(self.target(tree, features))], cwd=tree / "mqttiumd",
                                  env=clean_env(), stdout=handle, stderr=subprocess.STDOUT)
        # What the build wrote reaches the disk before a witness is played.
        # While the kernel writes gigabytes of linked artifacts back, an
        # fsync of a few kilobytes waits for it: up to 25 s measured on the
        # SSD of the reference machine on 1 December 2026, where a broker
        # then exceeded its startup deadline and a baseline failed.
        os.sync()
        seconds = round(time.monotonic() - started, 1)
        ok = done.returncode == 0
        self.log.append({"label": label, "argv": argv, "tree": str(tree), "seconds": seconds, "ok": ok})
        self.done[key] = ok
        return ok, seconds

    def binary(self, label: str, tree: Path, features: list[str]) -> tuple[Path | None, dict]:
        """The broker executable of `tree` built with `features`, copied under
        `--out/bin/LABEL` so that a later build cannot replace it."""
        argv = ["cargo", "build", "-p", "mqttiumd", "--bin", "mqttiumd", "--locked"]
        if features:
            argv += ["--features", ",".join(features)]
        kept = self.out / "bin" / label / "mqttiumd"
        fresh = (f"bin-{label}", str(tree), tuple(argv)) not in self.done
        ok, seconds = self.run(f"bin-{label}", tree, argv, features)
        info = {"build_ok": ok, "build_seconds": seconds, "build": argv}
        if not ok:
            return None, info
        if fresh:
            kept.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(self.target(tree, features) / "debug" / "mqttiumd", kept)
        info["binary_sha256"] = sha256(kept)
        return kept, info


def play_wire(claim, binary: Path | None, build: dict, label: str, work: Path, mutant: str | None) -> dict:
    result = dict(build)
    if binary is None:
        return result
    witness = wire_witness.load(REPO / claim["witness"]["file"])
    if witness.name != claim["witness"]["scenario"]:
        raise SystemExit(f"{claim['witness']['file']} defines {witness.name}")
    assertion = witness.assertions[claim["assertion"]]
    if str(COMPAT) not in sys.path:
        sys.path.insert(0, str(COMPAT))
    import harness  # noqa: PLC0415

    saved = os.environ.pop("MQTTIUMD_MUTANT", None)
    if mutant:
        os.environ["MQTTIUMD_MUTANT"] = mutant
    started = time.monotonic()
    try:
        with tempfile.TemporaryDirectory(prefix=f"conformance-{label}-") as scratch:
            transcript, running = harness.run_scenario(witness.scenario, harness.BROKER, binary, Path(scratch))
    finally:
        os.environ.pop("MQTTIUMD_MUTANT", None)
        if saved is not None:
            os.environ["MQTTIUMD_MUTANT"] = saved
    result["play_seconds"] = round(time.monotonic() - started, 2)
    (work / "transcripts").mkdir(parents=True, exist_ok=True)
    (work / "transcripts" / f"{label}.raw.json").write_text(json.dumps(transcript, indent=1))
    (work / "transcripts" / f"{label}.broker.log").write_text(running.log_tail)
    verdict = wire_witness.evaluate(witness, assertion, transcript).as_dict()
    result.update(verdict=verdict, **wire_verdict(verdict, running.incidents(), wire_witness.reason(assertion)))
    result["reached"] = reached(running.log_tail, mutant)
    return result


def play_reference(claim, reference: Path, work: Path) -> dict:
    """The witness against the pinned Mosquitto: a diagnostic kept apart,
    which certifies nothing (agreement with the reference is no evidence)."""
    witness = wire_witness.load(REPO / claim["witness"]["file"])
    assertion = witness.assertions[claim["assertion"]]
    if str(COMPAT) not in sys.path:
        sys.path.insert(0, str(COMPAT))
    import harness  # noqa: PLC0415

    binary = harness.reference_binary(reference)
    with tempfile.TemporaryDirectory(prefix="conformance-reference-") as scratch:
        transcript, running = harness.run_scenario(witness.scenario, harness.REFERENCE, binary, Path(scratch))
    (work / "transcripts").mkdir(parents=True, exist_ok=True)
    (work / "transcripts" / "reference.raw.json").write_text(json.dumps(transcript, indent=1))
    return {"version": harness.reference_version(binary), "certifies": False,
            "verdict": wire_witness.evaluate(witness, assertion, transcript).as_dict(),
            "incidents": running.incidents()}


# The product features a native witness may declare (`witness.features`).
WITNESS_FEATURES = ("test-hooks",)


def witness_features(claim: dict) -> list[str]:
    """The features the claim's witness declares; refused unless native and known."""
    features = claim["witness"].get("features", [])
    if features and claim["witness"].get("kind") != "native":
        raise ValueError("only a native witness declares features")
    unknown = [feature for feature in features if feature not in WITNESS_FEATURES]
    if unknown or len(set(features)) != len(features):
        raise ValueError(f"a witness declares features among {list(WITNESS_FEATURES)}, once each: {features}")
    return list(features)


def native_argv(witness: dict, features: list[str]) -> list[str]:
    argv = ["cargo", "test", "-p", witness["package"], "--locked"]
    target = witness.get("target", "lib")
    argv += ["--lib"] if target == "lib" else ["--test", target]
    if features:
        argv += ["--features", ",".join(features)]
    return argv


def play_native(claim, tree: Path, label: str, builder: Builder, work: Path, features: list[str],
                mutant: str | None) -> dict:
    witness = claim["witness"]
    base = native_argv(witness, features)
    ok, seconds = builder.run(f"test-{label}", tree, [*base, "--no-run"], features)
    result = {"build_ok": ok, "build_seconds": seconds, "build": [*base, "--no-run"],
              "test_file_sha256": sha256(tree / witness["file"])}
    if not ok:
        return result
    run = [*base, "--", "--exact", witness["path"], "--nocapture", "--test-threads", "1"]
    argv = [*base, "--target-dir", str(builder.target(tree, features)), *run[len(base):]]
    env = clean_env(**({"MQTTIUMD_MUTANT": mutant} if mutant else {}))
    started = time.monotonic()
    try:
        done = subprocess.run(argv, cwd=tree / "mqttiumd", capture_output=True, text=True, timeout=NATIVE_TIMEOUT,
                              env=env)
        output, code, timed_out = done.stdout + done.stderr, done.returncode, False
    except subprocess.TimeoutExpired as expired:
        output = "".join(part.decode() if isinstance(part, bytes) else (part or "")
                         for part in (expired.stdout, expired.stderr))
        code, timed_out = None, True
    result["play_seconds"] = round(time.monotonic() - started, 2)
    (work / "tests").mkdir(parents=True, exist_ok=True)
    (work / "tests" / f"{label}.txt").write_text(output)
    result.update(run=run, **native_verdict(output, code, witness["test"], claim["assertion"], timed_out))
    result["reached"] = reached(output, mutant)
    return result


class Gate:
    def __init__(self, args, out: Path):
        self.args, self.out = args, out
        self.builder = Builder(out, (args.target_dir or out / "target").resolve())
        self.base = out / "worktrees"
        # Two builds of the broker at a time, for four witnesses.
        self.trees: queue.SimpleQueue = queue.SimpleQueue()
        for number in range(max(args.jobs // 2, 1)):
            self.trees.put(self.base / f"mutant-{number}")
        self.patched: dict[Path, tuple[Path, dict]] = {}
        self.adding = threading.Lock()
        self.defined = runtime_mutants()
        self.dirty = bool(git("status", "--porcelain", "--untracked-files=no", "--", "mqttiumd"))

    def play(self, claim, tree: Path, build: str, label: str, work: Path, features: list[str],
             mutant: str | None):
        # A native witness may need a test facility of the product (the
        # broker's `test-hooks`): every build of its claim then carries it.
        features = [*features, *witness_features(claim)]
        if claim["witness"]["kind"] == "wire":
            binary, info = self.builder.binary(build, tree, features)
            return play_wire(claim, binary, info, label, work, mutant)
        return play_native(claim, tree, f"{build}-{claim['witness']['package']}", self.builder, work, features,
                           mutant) | {"label": label}

    def mutant_tree(self, tree: Path, patch: Path) -> dict:
        """Makes `tree` the checkout of HEAD with `patch`, unless it is."""
        held, info = self.patched.get(tree, (None, {}))
        if held == patch:
            return info
        with self.adding:
            if not tree.exists():
                self.base.mkdir(parents=True, exist_ok=True)
                git("worktree", "add", "--detach", str(tree), "HEAD")
        git("reset", "--hard", "-q", git("rev-parse", "HEAD"), cwd=tree)
        applied = subprocess.run(["git", "apply", "--index", str(patch)], cwd=tree, capture_output=True, text=True)
        info = {"applied": applied.returncode == 0}
        if applied.returncode != 0:
            info["apply_error"] = applied.stderr.strip()
        else:
            info["numstat"] = git("diff", "--cached", "--numstat", cwd=tree).splitlines()
        self.patched[tree] = (patch, info)
        return info

    def certify_each(self, claims: list[dict]) -> list[dict]:
        """Those of one patch, in a worktree that nobody else has meanwhile."""
        if "diff" not in claims[0]["mutant"]:
            return [self.certify(claim, REPO) for claim in claims]
        tree = self.trees.get()
        try:
            return [self.certify(claim, tree) for claim in claims]
        finally:
            self.trees.put(tree)

    def certify(self, claim, tree: Path) -> dict:
        kind = mutant_kind(claim)
        receipt = {"schema": SCHEMA, "claim": claim_key(claim), "version": claim["version"],
                   "statement": claim["statement"], "witness": witness_id(claim), "assertion": claim["assertion"],
                   "head": git("rev-parse", "HEAD"), "dirty": self.dirty, "digests": digests(claim),
                   "rustc": subprocess.run(
                       ["rustc", "-Vv"], cwd=MQ, capture_output=True, text=True, check=True, env=clean_env()
                   ).stdout,
                   "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        slug = receipt_slug(claim)
        work = self.out / slug
        work.mkdir(parents=True, exist_ok=True)
        receipt["baseline"] = self.play(claim, REPO, "product", "baseline", work, [], None)
        if self.args.reference is not None and claim["witness"]["kind"] == "wire":
            receipt["reference"] = play_reference(claim, self.args.reference, work)
        mutant: dict = {"kind": kind}
        receipt["mutant"] = mutant
        if kind == "runtime":
            name = claim["mutant"]["runtime"]
            mutant["name"] = name
            mutant["defined"] = name in self.defined
            receipt["switched_off"] = self.play(claim, REPO, "mutants", "switched-off", work, ["mutants"], None)
            if self.args.verify_mutants and mutant["defined"]:
                mutant.update(self.play(claim, REPO, "mutants", "mutant", work, ["mutants"], name))
        else:
            patch = REPO / claim["mutant"]["diff"]
            text = patch.read_text(encoding="utf-8")
            mutant.update(patch=claim["mutant"]["diff"], files=mutant_paths(text), scope_errors=check_mutant(text))
            if self.args.verify_mutants and not mutant["scope_errors"]:
                mutant.update(self.mutant_tree(tree, patch))
                if mutant["applied"]:
                    witness_file = claim["witness"]["file"]
                    if sha256(tree / witness_file) != sha256(REPO / witness_file):
                        mutant["scope_errors"].append("the mutant changed the witness file")
                    mutant.update(self.play(claim, tree, f"diff-{slug}", "mutant", work, [], None))
        ok, why = certified(receipt)
        receipt["certified"], receipt["why"] = ok, why
        receipt["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        (self.out / "receipts").mkdir(parents=True, exist_ok=True)
        (self.out / "receipts" / f"{slug}.json").write_text(json.dumps(receipt, indent=2) + "\n")
        return receipt

    def close(self):
        for tree in self.base.glob("mutant-*"):
            if not self.args.keep_worktrees:
                subprocess.run(["git", "worktree", "remove", "--force", str(tree)], cwd=REPO, capture_output=True)


def shares_nothing(claim: dict) -> bool:
    """Whether a claim can be certified beside others: a wire witness is played
    with the environment of this process, and a build with a feature of its
    own puts its executable where the others' is."""
    return claim["witness"]["kind"] == "native" and not witness_features(claim)


def by_patch(claims: list[dict]) -> list[list[dict]]:
    """A claim alone, or those that one diff mutant shows, for one build. These
    are the last: who waits for a worktree keeps nobody else waiting."""
    groups: dict[str, list[dict]] = {}
    for claim in claims:
        groups.setdefault(claim["mutant"].get("diff", claim_key(claim)), []).append(claim)
    return sorted(groups.values(), key=lambda group: "diff" in group[0]["mutant"])


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--only", action="append", metavar="VERSION:STATEMENT")
    which.add_argument("--all", action="store_true", help="every claim of claims.json")
    parser.add_argument("--verify-mutants", action="store_true", help="build and play each claim's mutant")
    parser.add_argument("--out", required=True, type=Path, help="a new directory for receipts and artifacts")
    parser.add_argument("--target-dir", type=Path, help="the cargo target directory (default under --out)")
    parser.add_argument("--reference", type=Path, help="the pinned Mosquitto, played beside wire witnesses")
    parser.add_argument("--keep-worktrees", action="store_true")
    parser.add_argument("--jobs", type=int, default=1, metavar="N",
                        help="certify N claims at a time, those that share nothing (default 1)")
    args = parser.parse_args(argv)
    if args.out.exists() and any(args.out.iterdir()):
        parser.error(f"{args.out} is not empty")
    claims = load_claims()
    if args.all:
        selected = claims
    else:
        selected = [c for c in claims if f"{c['version']}:{c['statement']}" in args.only]
        missing = set(args.only) - {f"{c['version']}:{c['statement']}" for c in selected}
        if missing:
            parser.error(f"no claim for {sorted(missing)}")
    args.out.mkdir(parents=True, exist_ok=True)
    gate = Gate(args, args.out.resolve())
    results = []
    started = time.monotonic()
    together = [claim for claim in selected if shares_nothing(claim)]
    apart = [claim for claim in selected if not shares_nothing(claim)]
    try:
        with ThreadPoolExecutor(max(args.jobs, 1)) as pool:
            beside = pool.map(gate.certify_each, by_patch(together))
            alone = map(gate.certify_each, by_patch(apart))
            for receipt in itertools.chain.from_iterable(itertools.chain(beside, alone)):
                results.append(receipt)
                print(f"{receipt['claim']}: {'CERTIFIED' if receipt['certified'] else 'NOT CERTIFIED'} "
                      f"({receipt['why']}); baseline {receipt['baseline'].get('result')}, "
                      f"mutant {receipt['mutant'].get('result', '-')}", flush=True)
    finally:
        gate.close()
        total = round(time.monotonic() - started, 1)
        builds = gate.builder.log
        plays = [r[part].get("play_seconds", 0) for r in results for part in ("baseline", "switched_off", "mutant")
                 if part in r]
        cost = {"total_seconds": total, "build_seconds": round(sum(b["seconds"] for b in builds), 1),
                "play_seconds": round(sum(plays), 2), "claims": len(results), "builds": builds}
        (gate.out / "cost.json").write_text(json.dumps(cost, indent=2) + "\n")
        print(f"{len(results)} claims in {total} s: builds {cost['build_seconds']} s, plays {cost['play_seconds']} s")
    return 0 if results and all(r["certified"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
