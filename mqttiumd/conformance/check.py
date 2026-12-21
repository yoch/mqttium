#!/usr/bin/env python3
"""Check the broker's register of server-side normative statements.

The register `server-statements.json` says, for every numbered normative
statement of MQTT 3.1.1 and MQTT 5.0, whether it binds a server and what
evidence the broker has for it. This script keeps that register honest
where a machine can: the statement set, the fields, and every citation.

    python3 mqttiumd/conformance/check.py             # check, rewrite SUMMARY.md
    python3 mqttiumd/conformance/check.py --check     # check only (what CI runs)
    python3 mqttiumd/conformance/check.py --selftest  # the checker refuses bad input
    python3 mqttiumd/conformance/check.py --check --receipts DIR  # certified rows, against run.py's receipts

The review digests of the claims are read with one example of the lab crate,
built first from mqttiumd/ with `cargo build --locked -p mqttiumd-lab --example
review_tokens`, and need the full git history; the rest is the standard library.
Without `--receipts` it runs no test and proves no
behaviour: it shows that each cited test and file exists, not that the test
passes or that it is sufficient. A row marked `certification: "certified"`
must cite, for every piece of its evidence, a claim of `claims.json` keyed
(version, statement, witness, assertion) whose witness defines that
assertion and whose mutant is a product-only patch; `--receipts DIR` then
requires, for each such claim, a receipt written by `conformance/run.py
--verify-mutants` for the current tree that shows the baseline passing, the
guard reached on both runs and the mutant failing at that assertion.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path, PurePosixPath

REGISTER = "mqttiumd/conformance/server-statements.json"
SUMMARY = "mqttiumd/conformance/SUMMARY.md"
SOURCES = {
    "5.0": "docs/spec/mqtt-v5.0-statements.json",
    "3.1.1": "docs/spec/mqtt-v3.1.1-statements.json",
}
STATUSES = (
    "covered",
    "implemented-untested",
    "profile-refused",
    "open",
    "not-applicable",
)
# Statuses whose claim rests on a place in the code.
NEEDS_CODE = ("implemented-untested", "profile-refused")
ENTRY_KEYS = {
    "id",
    "feature",
    "applies_to_server",
    "status",
    "evidence",
    "evidence_kind",
    "certification",
    "code",
    "note",
}
REQUIRED_KEYS = ENTRY_KEYS - {"code", "evidence_kind", "certification"}
# What a reader who compared the cited tests with the statement found:
# they assert the statement on its own precondition (direct), or part of
# it, or something it has to be inferred from (partial). A covered row
# without a kind has not been read that way.
EVIDENCE_KINDS = ("direct", "partial")
EVIDENCE_KEYS = {"file", "test"}
# Certification evidence: a native test with the assertion it names in a
# `conformance-assert:` message, or a wire witness and one of its assertions.
NATIVE_KEYS = {"file", "test", "assertion"}
WIRE_KEYS = {"wire", "assertion"}
CERTIFIED = "certified"
# A direct row whose claims were all witnessed and killed, but at least one
# of whose claims nobody has compared with the statement's text: the
# witness may test a weaker or another requirement than the clause.
KILLED_UNREVIEWED = "killed-unreviewed"
GRADES = (CERTIFIED, KILLED_UNREVIEWED)
# A claim's `review`: what a reader who compared its witness and mutant with
# the statement's text found. Only "sound" lets a row be certified; the
# others name what the witness misses and keep the row killed-unreviewed.
REVIEW_VERDICTS = ("sound", "weaker", "different", "off-target")
REVIEW_KEYS = {"verdict", "source", "note"}
# Review is a condition of the grade, not an audit after it: a claim backs a
# certified row only when it also records `excludes`, one sentence naming the
# violating behaviour its witness rules out ("a broker that ... would fail
# this"), and `reviewed`, who compared the witness with the clause text, at
# which revision, and the SHA-256 digests of its witness and mutant. Editing
# the witness or mutant invalidates `reviewed` and demotes the claim until an
# independent reader reviews it again.
REVIEWED_KEYS = {"by", "at", "witness", "mutant"}
SHA256 = re.compile(r"[0-9a-f]{64}\Z")
# What a claim still needs under the written bar (README, *Certified*): `A`,
# a correction (the witness misses the precondition, observes a proxy, or
# its mutant sits beside the decision), `B`, a completion (a parametric
# clause exercised at one value or on one path), or `review`, a reading
# under the bar that nobody has made yet. `A` and `B` carry the reviewer's
# `finding`. A claim its author fixed replaces `needs` with `fixed`: the
# commit and the violating behaviour the new witness rules out; only an
# independent reader then certifies it.
NEEDS = ("A", "B", "review")
FIXED_KEYS = {"at", "excludes"}
# The review status of a claim, as SUMMARY.md counts it.
CLAIM_STATUSES = ("certified", "needs-A", "needs-B", "fixed, awaiting review", "unreviewed")
REVISION = re.compile(r"[0-9a-f]{7,40}\Z")
CLAIMS = "mqttiumd/conformance/claims.json"
CLAIMS_SCHEMA = "mqttiumd-conformance-claims/3"
# Schema 2 recorded review digests of scheme v4; it is read only from history.
HISTORY_CLAIMS_SCHEMAS = ("mqttiumd-conformance-claims/2", CLAIMS_SCHEMA)
# The reviews recorded under the v4 digests were carried to v5 at one
# revision, where every one of them still held. The ledger maps each carried
# review from its v4 pair to its v5 pair; the checker regenerates it from that
# revision and from history on every run.
MIGRATION = "mqttiumd/conformance/review-migration.json"
MIGRATION_SCHEMA = "mqttiumd-conformance-review-migration/1"
MIGRATION_BASE = "2e1d25de10f9ee3a9a3269aaf65d91885f382f95"
WITNESSES = "mqttiumd/conformance/witnesses"
# Frozen receptions (ADR 0044) are not maintained against the runtime:
# they may be named in a note, never counted as evidence.
FROZEN = "mqttiumd/tests/system/"
# A Rust test function is `fn name(` with `#[test]` among the attribute
# lines just above it.
ATTRIBUTE_WINDOW = 4
FEATURE = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*\Z")
SYMBOL = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


class Refused(Exception):
    """The register, or what it cites, is not acceptable."""

    def __init__(self, errors: list[str]):
        super().__init__("\n".join(errors))
        self.errors = errors


def repository_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _no_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key {key!r}")
        result[key] = value
    return result


def read_json(path: Path, errors: list[str], what: str):
    try:
        with path.open(encoding="utf-8") as handle:
            return json.load(handle, object_pairs_hook=_no_duplicate_keys)
    except FileNotFoundError:
        errors.append(f"{what}: {path} does not exist")
    except (ValueError, UnicodeDecodeError) as error:
        errors.append(f"{what}: {path} is not valid JSON: {error}")
    return None


def source_ids(root: Path, errors: list[str]) -> dict[str, list[str]]:
    """Statement identifiers of the two source registers, in their order."""
    result: dict[str, list[str]] = {}
    for version, relative in SOURCES.items():
        document = read_json(root / relative, errors, f"source register {version}")
        if document is None:
            continue
        try:
            ids = [statement["id"] for statement in document["statements"]]
        except (KeyError, TypeError):
            errors.append(f"source register {version}: {relative} has no statement list")
            continue
        if len(set(ids)) != len(ids):
            errors.append(f"source register {version}: {relative} repeats an id")
            continue
        result[version] = ids
    return result


def repo_file(root: Path, relative, errors: list[str], where: str) -> Path | None:
    """A repository-relative path that names an existing file."""
    if not isinstance(relative, str) or not relative:
        errors.append(f"{where}: a file must be a non-empty repository-relative path")
        return None
    pure = PurePosixPath(relative)
    if pure.is_absolute() or ".." in pure.parts or "\\" in relative:
        errors.append(f"{where}: {relative!r} is not a repository-relative path")
        return None
    path = root / pure
    if not path.is_file():
        errors.append(f"{where}: file {relative} does not exist")
        return None
    return path


def _lines(path: Path) -> list[str]:
    try:
        return path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return []


def _follows_test_attribute(lines: list[str], index: int) -> bool:
    """`#[test]` above line `index`, separated by attributes and comments only."""
    for previous in reversed(lines[max(0, index - ATTRIBUTE_WINDOW) : index]):
        stripped = previous.strip()
        if stripped == "#[test]":
            return True
        if stripped and not stripped.startswith(("#[", "//")):
            return False
    return False


def has_test(path: Path, name: str) -> bool:
    """Whether `path` defines a test function called exactly `name`."""
    if path.suffix == ".py":
        lines = _lines(path)
        definition = re.compile(r"\s*(async\s+)?def\s+" + re.escape(name) + r"\s*\(")
        return any(definition.match(line) for line in lines)
    if path.suffix != ".rs":
        return False
    conformance_dir = Path(__file__).resolve().parent
    sys.path.insert(0, str(conformance_dir))
    try:
        import review_hashes  # noqa: PLC0415
    finally:
        sys.path.pop(0)
    return review_hashes.has_rust_test(path, name)


def has_symbol(path: Path, symbol: str) -> bool:
    word = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(symbol) + r"(?![A-Za-z0-9_])")
    return any(word.search(line) for line in _lines(path))


def check_fields(entry: dict, where: str, errors: list[str]) -> bool:
    """The shape of one entry. False when the rest cannot be checked."""
    unknown = set(entry) - ENTRY_KEYS
    missing = REQUIRED_KEYS - set(entry)
    if unknown:
        errors.append(f"{where}: unknown field(s) {sorted(unknown)}")
    if missing:
        errors.append(f"{where}: missing field(s) {sorted(missing)}")
        return False
    status = entry["status"]
    if status not in STATUSES:
        errors.append(f"{where}: invalid status {status!r}; expected one of {list(STATUSES)}")
        return False
    if not isinstance(entry["applies_to_server"], bool):
        errors.append(f"{where}: applies_to_server must be true or false")
    elif not entry["applies_to_server"] and status != "not-applicable":
        errors.append(
            f"{where}: a statement that does not bind a server is not-applicable, not {status}"
        )
    if not isinstance(entry["feature"], str) or not FEATURE.match(entry["feature"]):
        errors.append(f"{where}: feature must be a lower-case slug such as 'topic-alias'")
    if not isinstance(entry["note"], str) or not entry["note"].strip():
        errors.append(f"{where}: note must be a non-empty sentence")
    if "evidence_kind" in entry:
        kind = entry["evidence_kind"]
        if kind not in EVIDENCE_KINDS:
            errors.append(
                f"{where}: evidence_kind {kind!r}; expected one of {list(EVIDENCE_KINDS)}"
            )
        if status != "covered":
            errors.append(
                f"{where}: only a covered statement has an evidence_kind, not a {status} one"
            )
    if "certification" in entry:
        if entry["certification"] not in GRADES:
            errors.append(f"{where}: certification is one of {list(GRADES)} or absent")
        elif status != "covered" or entry.get("evidence_kind") != "direct":
            errors.append(f"{where}: only a covered direct statement is certified")
    return True


def check_citation(root: Path, item, where: str, errors: list[str]) -> tuple | None:
    """One evidence entry. Returns its key when well formed: (wire witness,
    assertion), or (file, test) with the assertion of a certified native
    citation, so that one native witness may support a row through several
    of its named assertions."""
    if isinstance(item, dict) and set(item) == WIRE_KEYS:
        if not all(isinstance(item[k], str) and item[k] for k in WIRE_KEYS):
            errors.append(f"{where}: a wire citation names a witness and an assertion")
            return None
        return item["wire"], item["assertion"]
    if isinstance(item, dict) and set(item) == NATIVE_KEYS:
        if not isinstance(item["assertion"], str) or not item["assertion"]:
            errors.append(f"{where}: a native certified citation names its assertion")
            return None
        assertion = item["assertion"]
        item = {"file": item["file"], "test": item["test"]}
    else:
        assertion = None
    if not isinstance(item, dict) or set(item) != EVIDENCE_KEYS:
        errors.append(f'{where}: an evidence entry is {{"file": ..., "test": ...}}')
        return None
    path = repo_file(root, item["file"], errors, where)
    test = item["test"]
    if not isinstance(test, str) or not SYMBOL.match(test):
        errors.append(f"{where}: {test!r} is not a test function name")
        return None
    if path is None:
        return None
    if item["file"].startswith(FROZEN):
        errors.append(
            f"{where}: {item['file']} is a frozen reception; name it in the note, not as evidence"
        )
    elif not has_test(path, test):
        errors.append(f"{where}: {item['file']} has no test function named {test}")
    return (item["file"], test) if assertion is None else (item["file"], test, assertion)


def check_evidence(root: Path, entry: dict, where: str, errors: list[str]) -> None:
    evidence = entry["evidence"]
    if not isinstance(evidence, list):
        errors.append(f"{where}: evidence must be a list")
        return
    if entry["status"] == "covered" and not evidence:
        errors.append(f"{where}: a covered statement names at least one test")
    if entry["status"] != "covered" and evidence:
        errors.append(
            f"{where}: only a covered statement carries evidence; say the rest in the note"
        )
    seen = set()
    for item in evidence:
        pair = check_citation(root, item, where, errors)
        if pair is not None and pair in seen:
            errors.append(f"{where}: evidence {'::'.join(pair[:2])}{'#' + pair[2] if len(pair) > 2 else ''} is listed twice")
        seen.add(pair)


def check_code(root: Path, entry: dict, where: str, errors: list[str]) -> None:
    code = entry.get("code", [])
    if not isinstance(code, list):
        errors.append(f'{where}: code must be a list of "path:symbol" strings')
        return
    if entry["status"] in NEEDS_CODE and not code:
        errors.append(f"{where}: a {entry['status']} statement cites the code it rests on")
    for citation in code:
        if not isinstance(citation, str):
            errors.append(f'{where}: a code citation is a "path:symbol" string')
            continue
        relative, _, symbol = citation.partition(":")
        path = repo_file(root, relative, errors, where)
        if path is None:
            continue
        if symbol and (not SYMBOL.match(symbol) or not has_symbol(path, symbol)):
            errors.append(f"{where}: {relative} does not contain {symbol!r}")


def _gate(root: Path):
    """The runner, witness loader and review-digest helper of the tree being checked."""
    sys.path.insert(0, str(root / "mqttiumd" / "conformance"))
    try:
        import review_hashes  # noqa: PLC0415
        import run as gate_run  # noqa: PLC0415
        import wire_witness  # noqa: PLC0415
    finally:
        sys.path.pop(0)
    return gate_run, wire_witness, review_hashes


def review_digests(root: Path, claim: dict) -> tuple[str | None, str | None]:
    """Current `(witness_sha256, mutant_sha256)` for one claim."""
    _, _, review_hashes = _gate(root)
    return review_hashes.DigestIndex(root).for_claim(claim)


def load_claims(root: Path, errors: list[str]) -> list[dict]:
    path = root / CLAIMS
    if not path.is_file():
        return []
    data = read_json(path, errors, "claims")
    if data is None:
        return []
    if not isinstance(data, dict) or data.get("schema") != CLAIMS_SCHEMA:
        errors.append(f"claims: {CLAIMS} has an unknown schema")
        return []
    return data.get("claims", [])


def claim_witness(claim: dict) -> str:
    witness = claim.get("witness", {})
    if witness.get("kind") == "wire":
        return witness.get("scenario", "")
    return f"{witness.get('file')}::{witness.get('test')}"


def _git_commit_exists(root: Path, revision: str) -> bool:
    proc = subprocess.run(
        ["git", "cat-file", "-e", f"{revision}^{{commit}}"],
        cwd=root,
        capture_output=True,
        check=False,
    )
    return proc.returncode == 0


def _load_claim_list_at(root: Path, revision: str) -> list[dict] | None:
    """The claims of `CLAIMS` at git commit `revision`, in their order."""
    proc = subprocess.run(
        ["git", "show", f"{revision}:{CLAIMS}"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    try:
        data = json.loads(proc.stdout)
    except ValueError:
        return None
    if (
        not isinstance(data, dict)
        or data.get("schema") not in HISTORY_CLAIMS_SCHEMAS
        or not isinstance(data.get("claims"), list)
    ):
        return None
    return [
        item
        for item in data["claims"]
        if isinstance(item, dict) and all(k in item for k in ("version", "statement", "witness", "assertion"))
    ]


def _load_claims_at(root: Path, revision: str) -> dict | None:
    """Load `CLAIMS` from git commit `revision`, keyed by `(version, statement, witness, assertion)`."""
    items = _load_claim_list_at(root, revision)
    if items is None:
        return None
    keyed: dict = {}
    for item in items:
        key = (item["version"], item["statement"], claim_witness(item), item["assertion"])
        keyed[key] = item
    return keyed


class History:
    """Digest indexes and claims of git revisions, each computed once per run."""

    def __init__(self, root: Path, review_hashes):
        self.root = root
        self.review_hashes = review_hashes
        self._indexes: dict = {}
        self._claims: dict = {}
        self._full: dict = {}
        self._ancestor: dict = {}

    def index(self, revision: str | None, scheme: str = "v5"):
        key = (revision, scheme)
        if key not in self._indexes:
            self._indexes[key] = self.review_hashes.DigestIndex(self.root, revision=revision, scheme=scheme)
        return self._indexes[key]

    def claims(self, revision: str) -> dict | None:
        if revision not in self._claims:
            self._claims[revision] = _load_claims_at(self.root, revision)
        return self._claims[revision]

    def full(self, revision: str) -> str | None:
        """The full commit id of `revision`, or `None` when it is not in history."""
        if revision not in self._full:
            proc = subprocess.run(
                ["git", "rev-parse", "--verify", "--quiet", f"{revision}^{{commit}}"],
                cwd=self.root,
                capture_output=True,
                text=True,
                check=False,
            )
            self._full[revision] = proc.stdout.strip() if proc.returncode == 0 else None
        return self._full[revision]

    def at_or_before(self, revision: str, base: str) -> bool:
        """Whether `revision` is `base` or one of its ancestors."""
        key = (revision, base)
        if key not in self._ancestor:
            proc = subprocess.run(
                ["git", "merge-base", "--is-ancestor", revision, base],
                cwd=self.root,
                capture_output=True,
                check=False,
            )
            self._ancestor[key] = proc.returncode == 0
        return self._ancestor[key]


def _selectors(review_hashes, claim: dict) -> dict:
    return {
        "witness": json.loads(review_hashes._canonical_witness_selector(claim)),
        "mutant": json.loads(review_hashes._canonical_mutant_selector(claim)),
    }


def migration_rows(history: History, errors: list[str]) -> list[dict]:
    """The rows of the migration ledger, regenerated from `MIGRATION_BASE` and
    history: for every claim reviewed at the base, the stored v4 pair must be
    what v4 computes both at the base and at the reviewed commit, and v5 must
    give one pair at both. Every failure is an error; nothing falls back."""
    review_hashes = history.review_hashes
    base = MIGRATION_BASE
    items = _load_claim_list_at(history.root, base)
    if items is None:
        errors.append(f"migration: {CLAIMS} cannot be read at the base {base}")
        return []
    rows: list[dict] = []
    seen: set = set()
    for claim in items:
        reviewed = claim.get("reviewed")
        if reviewed is None:
            continue
        key = (claim["version"], claim["statement"], claim_witness(claim), claim["assertion"])
        where = f"migration {':'.join(key)}"
        if key in seen:
            errors.append(f"{where}: claimed twice at the base")
            continue
        seen.add(key)
        if not _reviewed_well_formed(reviewed):
            errors.append(f"{where}: a malformed reviewed record at the base")
            continue
        at = history.full(reviewed["at"])
        if at is None:
            errors.append(f"{where}: reviewed commit {reviewed['at']} is not in git history; fetch full history")
            continue
        at_claims = history.claims(at)
        old = at_claims.get(key) if at_claims is not None else None
        if old is None or _selectors(review_hashes, old) != _selectors(review_hashes, claim):
            errors.append(f"{where}: the claim had another selector, or none, at its reviewed commit {at}")
            continue
        stored = (reviewed["witness"], reviewed["mutant"])
        bad = False
        for revision, version_of_claim in ((base, claim), (at, old)):
            if history.index(revision, "v4").for_claim(version_of_claim) != stored:
                errors.append(f"{where}: the stored v4 digests are not what v4 computes at {revision}")
                bad = True
        new_base = history.index(base).for_claim(claim)
        new_at = history.index(at).for_claim(old)
        if None in new_base or new_base != new_at:
            errors.append(f"{where}: the v5 digests at the base and at {at} are not one pair")
            bad = True
        elif new_base[1] != stored[1]:
            errors.append(f"{where}: the mutant digest changed with the witness scheme")
            bad = True
        if bad:
            continue
        rows.append({
            "claim": list(key),
            "by": reviewed["by"],
            "at": at,
            "selectors": _selectors(review_hashes, claim),
            "old": {"witness": stored[0], "mutant": stored[1]},
            "new": {"witness": new_base[0], "mutant": new_base[1]},
        })
    rows.sort(key=lambda row: row["claim"])
    return rows


def migration_document(rows: list[dict]) -> dict:
    return {
        "schema": MIGRATION_SCHEMA,
        "_comment": (
            "Generated by check.py --write-migration and regenerated by every check: each review recorded "
            "at or before the base under the v4 witness digest, with the v5 digest it carries. See README.md."
        ),
        "base": MIGRATION_BASE,
        "from": "v4",
        "to": "v5",
        "rows": rows,
    }


def check_migration(history: History, errors: list[str]) -> dict | None:
    """Compare the committed ledger with the one the base and history give.
    Returns the regenerated rows keyed by claim, or `None` when the base is
    not in this clone's history (then no review can be carried)."""
    path = history.root / MIGRATION
    if history.full(MIGRATION_BASE) is None:
        if path.is_file():
            errors.append(f"migration: the base {MIGRATION_BASE} is not in git history; fetch full history")
        return None
    regenerated: list[str] = []
    rows = migration_rows(history, regenerated)
    errors.extend(regenerated)
    if not path.is_file():
        errors.append(f"migration: {MIGRATION} is missing")
    else:
        committed = read_json(path, errors, "migration")
        if committed is not None and committed != migration_document(rows):
            errors.append(f"migration: {MIGRATION} is not the ledger the base and history give")
    return {tuple(row["claim"]): row for row in rows}


def _assertion_pattern(assertion: str) -> re.Pattern[str]:
    return re.compile(rf"conformance-assert:\s*{re.escape(assertion)}(?![A-Za-z0-9._-])")


def check_claims(
    root: Path,
    claims: list[dict],
    errors: list[str],
    digests_out: dict | None = None,
    history_bad_out: set | None = None,
) -> dict:
    """Every claim of `claims.json`: its witness defines the assertion for
    the statement, and its mutant is a product-only patch. Returns the
    claims keyed (version, statement, witness, assertion)."""
    keyed: dict = {}
    if not claims:
        return keyed
    gate_run, wire_witness, review_hashes = _gate(root)
    history = History(root, review_hashes)
    digest_index = history.index(None)
    ledger = check_migration(history, errors)
    git_claims: dict[str, dict | None] = {}
    commit_present: dict[str, bool] = {}
    for index, claim in enumerate(claims):
        where = f"claim {index + 1}"
        try:
            version, statement, assertion = claim["version"], claim["statement"], claim["assertion"]
            witness, mutant = claim["witness"], claim["mutant"]
        except (KeyError, TypeError):
            errors.append(f"{where}: a claim has version, statement, witness, assertion and mutant")
            continue
        key = (version, statement, claim_witness(claim), assertion)
        where = f"claim {':'.join(key)}"
        actual = digest_index.for_claim(claim)
        if digests_out is not None:
            digests_out[key] = actual
        history_ok = True
        reviewed = claim.get("reviewed")
        if _reviewed_well_formed(reviewed):
            rev_at = reviewed["at"]
            if rev_at not in commit_present:
                commit_present[rev_at] = _git_commit_exists(root, rev_at)
            if not commit_present[rev_at]:
                history_ok = False
                if history_bad_out is not None:
                    history_bad_out.add(key)
                errors.append(
                    f"{where}: reviewed commit {rev_at} is not in git history; fetch full history"
                )
            else:
                if rev_at not in git_claims:
                    git_claims[rev_at] = history.claims(rev_at)
                old_by_key = git_claims[rev_at]
                old_claim = old_by_key.get(key) if old_by_key is not None else None
                if (
                    old_claim is None
                    or review_hashes._canonical_witness_selector(old_claim)
                    != review_hashes._canonical_witness_selector(claim)
                    or review_hashes._canonical_mutant_selector(old_claim)
                    != review_hashes._canonical_mutant_selector(claim)
                ):
                    history_ok = False
                    if history_bad_out is not None:
                        history_bad_out.add(key)
                    errors.append(
                        f"{where}: claim selector did not exist with the same binding at reviewed commit {rev_at}"
                    )
                else:
                    at_actual = history.index(rev_at).for_claim(old_claim)
                    bad_at = _reviewed_stale(reviewed, at_actual)
                    if bad_at:
                        history_ok = False
                        if history_bad_out is not None:
                            history_bad_out.add(key)
                        errors.append(
                            f"{where}: reviewed hashes do not match commit {rev_at} "
                            f"({', '.join(bad_at)} differed at {rev_at}); do not backfill hashes under an older commit"
                        )
                carried = _carried_review_errors(history, ledger, key, claim, reviewed)
                if carried:
                    history_ok = False
                    if history_bad_out is not None:
                        history_bad_out.add(key)
                    errors.extend(f"{where}: {problem}" for problem in carried)
        check_review(claim, where, errors, actual=actual)
        check_needs(claim, where, errors, actual=actual, history_ok=history_ok)
        if key in keyed:
            errors.append(f"{where}: claimed twice")
        keyed[key] = claim
        path = repo_file(root, witness.get("file"), errors, where)
        if path is None:
            continue
        try:
            gate_run.witness_features(claim)
        except ValueError as error:
            errors.append(f"{where}: {error}")
        if witness.get("kind") == "wire":
            try:
                loaded = wire_witness.load(path)
            except wire_witness.WitnessError as error:
                errors.append(f"{where}: {error}")
                continue
            if loaded.name != witness.get("scenario"):
                errors.append(f"{where}: {witness['file']} defines {loaded.name}, not {witness.get('scenario')}")
            found = loaded.assertions.get(assertion)
            if found is None or found.statement != statement or loaded.version != version:
                errors.append(f"{where}: the witness has no assertion {assertion} for MQTT {version} {statement}")
        elif witness.get("kind") == "native":
            if not has_test(path, witness.get("test", "")):
                errors.append(f"{where}: {witness['file']} has no test function named {witness.get('test')}")
            else:
                reachable_text = digest_index.witness_reachable_text(claim)
                if reachable_text is None:
                    errors.append(
                        f"{where}: {witness['file']}::{witness.get('test')} could not be resolved uniquely "
                        f"(qualified path mismatch, ambiguous test name, or unresolved module dependency)"
                    )
                elif not _assertion_pattern(assertion).search(reachable_text):
                    errors.append(
                        f"{where}: {witness['file']}::{witness.get('test')} (and its reachable helpers) "
                        f"never names conformance-assert: {assertion}"
                    )
        else:
            errors.append(f"{where}: a witness is wire or native")
        try:
            kind = gate_run.mutant_kind(claim)
        except ValueError as error:
            errors.append(f"{where}: {error}")
            continue
        if kind == "runtime":
            if mutant["runtime"] not in gate_run.runtime_mutants(root):
                errors.append(f"{where}: no runtime mutant {mutant['runtime']!r} in {gate_run.MUTANT_SOURCE}")
            elif sum(1 for other in claims if other.get("mutant") == mutant) > 1:
                errors.append(f"{where}: runtime mutant {mutant['runtime']!r} serves more than one claim")
            continue
        patch = repo_file(root, mutant["diff"], errors, where)
        if patch is not None:
            for problem in gate_run.check_mutant(patch.read_text(encoding="utf-8")):
                errors.append(f"{where}: mutant {mutant['diff']}: {problem}")
    return keyed


def _carried_review_errors(history: History, ledger: dict | None, key: tuple, claim: dict, reviewed: dict) -> list[str]:
    """A review at or before the migration base is one the ledger carried, and
    holds the v5 pair the ledger maps it to; a later one is a new review."""
    if ledger is None or not history.at_or_before(reviewed["at"], MIGRATION_BASE):
        return []
    row = ledger.get(key)
    if row is None or row["at"] != history.full(reviewed["at"]) or row["by"] != reviewed["by"]:
        return [f"a review at or before {MIGRATION_BASE[:10]} has no entry in {MIGRATION}"]
    problems = []
    if _selectors(history.review_hashes, claim) != row["selectors"]:
        problems.append("the claim's selector is not the one its carried review was given for")
    if (reviewed["witness"], reviewed["mutant"]) != (row["new"]["witness"], row["new"]["mutant"]):
        problems.append(f"a carried review holds the digests {MIGRATION} maps it to")
    return problems


def _reviewed_well_formed(reviewed) -> bool:
    return (
        isinstance(reviewed, dict)
        and set(reviewed) == REVIEWED_KEYS
        and isinstance(reviewed.get("by"), str)
        and bool(reviewed["by"].strip())
        and isinstance(reviewed.get("at"), str)
        and bool(REVISION.match(reviewed["at"]))
        and isinstance(reviewed.get("witness"), str)
        and bool(SHA256.match(reviewed["witness"]))
        and isinstance(reviewed.get("mutant"), str)
        and bool(SHA256.match(reviewed["mutant"]))
    )


def _reviewed_stale(reviewed: dict, actual: tuple[str | None, str | None] | None) -> list[str]:
    if actual is None:
        return ["witness (unverified)", "mutant (unverified)"]
    actual_witness, actual_mutant = actual
    stale: list[str] = []
    if actual_witness is None:
        stale.append("witness (unavailable)")
    elif reviewed["witness"] != actual_witness:
        stale.append("witness")
    if actual_mutant is None:
        stale.append("mutant (unavailable)")
    elif reviewed["mutant"] != actual_mutant:
        stale.append("mutant")
    return stale


def check_review(
    claim: dict,
    where: str,
    errors: list[str],
    actual: tuple[str | None, str | None] | None = None,
) -> None:
    """A claim's review (a verdict and who gave it), its `excludes` and its
    `reviewed` record, each well formed and matching the current witness and mutant."""
    excludes, reviewed, review = claim.get("excludes"), claim.get("reviewed"), claim.get("review")
    if excludes is not None and not (isinstance(excludes, str) and excludes.strip()):
        errors.append(f"{where}: excludes is one sentence naming the violating behaviour the witness rules out")
    if reviewed is not None:
        if not _reviewed_well_formed(reviewed):
            errors.append(
                f"{where}: reviewed is {{by: who compared the witness with the clause, "
                f"at: the commit they read, witness: sha256, mutant: sha256}}"
            )
        else:
            stale = _reviewed_stale(reviewed, actual)
            if stale:
                errors.append(
                    f"{where}: reviewed is stale ({', '.join(stale)} changed since {reviewed['at']}); "
                    f"remove reviewed or re-review"
                )
        if review is None:
            errors.append(f"{where}: a reviewed claim records the reviewer's verdict in review")
    if review is None:
        return
    if not isinstance(review, dict) or not set(review) <= REVIEW_KEYS:
        errors.append(f"{where}: a review has only {sorted(REVIEW_KEYS)}")
        return
    if review.get("verdict") not in REVIEW_VERDICTS:
        errors.append(f"{where}: review verdict is one of {list(REVIEW_VERDICTS)}")
    if not isinstance(review.get("source"), str) or not review["source"]:
        errors.append(f"{where}: a review names its source")
    elif review.get("verdict") == "sound" and not excludes:
        errors.append(f"{where}: a sound review states the violating behaviour it excludes")


def check_needs(
    claim: dict,
    where: str,
    errors: list[str],
    actual: tuple[str | None, str | None] | None = None,
    history_ok: bool = True,
) -> None:
    """A claim's `needs`, `finding` and `fixed`, each well formed."""
    needs, finding, fixed = claim.get("needs"), claim.get("finding"), claim.get("fixed")
    if needs is not None and needs not in NEEDS:
        errors.append(f"{where}: needs is one of {list(NEEDS)}")
    if needs in ("A", "B") and not (isinstance(finding, str) and finding.strip()):
        errors.append(f"{where}: a claim that needs {needs} carries the reviewer's finding")
    if finding is not None and needs not in ("A", "B") and fixed is None:
        errors.append(f"{where}: a finding sits on a claim that needs A or B, or that was fixed")
    if fixed is not None:
        if needs is not None:
            errors.append(f"{where}: fixed replaces needs")
        if (
            not isinstance(fixed, dict)
            or set(fixed) != FIXED_KEYS
            or not isinstance(fixed.get("at"), str)
            or not REVISION.match(fixed["at"])
            or not isinstance(fixed.get("excludes"), str)
            or not fixed["excludes"].strip()
        ):
            errors.append(f"{where}: fixed is {{at: the fixing commit, excludes: the violating behaviour "
                          f"the new witness rules out}}")
    if (needs is not None or fixed is not None) and is_reviewed_sound(claim, actual=actual, history_ok=history_ok):
        errors.append(f"{where}: a claim that needs work or awaits review carries no sound review")


def claim_status(
    claim: dict,
    actual: tuple[str | None, str | None] | None = None,
    history_ok: bool = True,
) -> str:
    """certified, needs-A, needs-B, fixed (awaiting review) or unreviewed."""
    if is_sound(claim, actual=actual, history_ok=history_ok):
        return "certified"
    if claim.get("fixed") is not None:
        return "fixed, awaiting review"
    if claim.get("needs") in ("A", "B"):
        return f"needs-{claim['needs']}"
    return "unreviewed"


def is_sound(
    claim: dict,
    actual: tuple[str | None, str | None] | None = None,
    history_ok: bool = True,
) -> bool:
    """Whether the claim may back a certified row: reviewed sound by an
    independent reader who recorded what the witness excludes and whose
    witness/mutant hashes still match, and nothing left to do on it."""
    return (
        is_reviewed_sound(claim, actual=actual, history_ok=history_ok)
        and claim.get("needs") is None
        and claim.get("fixed") is None
    )


def is_reviewed_sound(
    claim: dict,
    actual: tuple[str | None, str | None] | None = None,
    history_ok: bool = True,
) -> bool:
    review = claim.get("review")
    reviewed = claim.get("reviewed")
    return (
        history_ok
        and isinstance(review, dict)
        and review.get("verdict") == "sound"
        and isinstance(claim.get("excludes"), str)
        and bool(claim["excludes"].strip())
        and _reviewed_well_formed(reviewed)
        and not _reviewed_stale(reviewed, actual)
    )


def certified_claims(version: str, entry: dict, keyed: dict, where: str, errors: list[str]) -> list[dict]:
    """The claims behind a certified row, one per piece of evidence."""
    found = []
    for item in entry.get("evidence", []):
        if not isinstance(item, dict) or "assertion" not in item:
            # A plain citation stays as complementary evidence: it certifies nothing.
            continue
        witness = item["wire"] if "wire" in item else f"{item.get('file')}::{item.get('test')}"
        claim = keyed.get((version, entry["id"], witness, item["assertion"]))
        if claim is None:
            errors.append(f"{where}: no claim in {CLAIMS} for {witness} {item['assertion']}")
        else:
            found.append(claim)
    if not found:
        errors.append(f"{where}: a certified statement cites at least one claim (a citation with its assertion)")
    return found


def check_entry(
    root: Path,
    version: str,
    entry,
    errors: list[str],
    keyed=None,
    certified=None,
    digests=None,
    history_bad=None,
) -> None:
    if not isinstance(entry, dict):
        errors.append(f"{version}: an entry is not an object")
        return
    where = f"{version} {entry.get('id', '<no id>')}"
    if check_fields(entry, where, errors):
        check_evidence(root, entry, where, errors)
        check_code(root, entry, where, errors)
        cited = [item for item in entry.get("evidence", []) if isinstance(item, dict) and "assertion" in item]
        if entry.get("certification") in GRADES and entry["status"] == "covered":
            claims = certified_claims(version, entry, keyed or {}, where, errors)
            if keyed and claims:
                sound = all(
                    is_sound(
                        claim,
                        actual=digests.get((claim["version"], claim["statement"], claim_witness(claim), claim["assertion"]))
                        if digests is not None
                        else None,
                        history_ok=(
                            (claim["version"], claim["statement"], claim_witness(claim), claim["assertion"])
                            not in history_bad
                            if history_bad is not None
                            else True
                        ),
                    )
                    for claim in claims
                )
                if entry["certification"] == CERTIFIED and not sound:
                    errors.append(f"{where}: a certified row has only claims a review found sound, "
                                  f"each with excludes and reviewed; the others make it {KILLED_UNREVIEWED}")
                if entry["certification"] == KILLED_UNREVIEWED and sound:
                    errors.append(f"{where}: every claim of the row was reviewed sound: it is {CERTIFIED}")
            if certified is not None:
                certified.extend(claims)
        elif cited and entry["status"] == "covered" and entry.get("evidence_kind") == "partial":
            # A witnessed claim on a partial row: kept to its receipt like a
            # certified one, and the row stays partial (its note names the
            # case no claim covers).
            claims = certified_claims(version, entry, keyed or {}, where, errors)
            if certified is not None:
                certified.extend(claims)
        elif cited:
            errors.append(f"{where}: an assertion-keyed citation is certification evidence; "
                          f"the row is neither certified nor a covered partial row")


def check_receipts(root: Path, claims: list[dict], directory: Path, errors: list[str]) -> None:
    """Each claim of a certified row has a receipt of run.py for this tree."""
    gate_run, _, _ = _gate(root)
    dirty = subprocess.run(
        [
            "git",
            "status",
            "--porcelain",
            "--",
            "mqttiumd/crates",
            "mqttiumd/Cargo.lock",
            "mqttiumd/Cargo.toml",
            "mqttiumd/rust-toolchain.toml",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if dirty.returncode != 0:
        errors.append("receipts: could not verify working-tree cleanliness via git status")
    elif dirty.stdout.strip():
        errors.append(
            "receipts: working tree has uncommitted changes in mqttiumd/crates, Cargo.lock, Cargo.toml or rust-toolchain.toml; "
            "receipts certify committed HEAD only"
        )
    receipts = {}
    for path in sorted(directory.glob("receipts/*.json")) + sorted(directory.glob("*.json")):
        data = read_json(path, errors, "receipt")
        if isinstance(data, dict) and data.get("schema") == gate_run.SCHEMA:
            receipts[data.get("claim")] = data
    for claim in claims:
        key = f"{claim['version']}:{claim['statement']}:{claim_witness(claim)}:{claim['assertion']}"
        receipt = receipts.get(key)
        if receipt is None:
            errors.append(f"receipt {key}: missing from {directory}")
            continue
        ok, why = gate_run.certified(receipt)
        if not ok:
            errors.append(f"receipt {key}: not certified: {why}")
        try:
            current = gate_run.digests(claim, root=root)
        except (OSError, subprocess.CalledProcessError) as error:
            errors.append(f"receipt {key}: cannot compute the current digests: {error}")
            continue
        if receipt.get("digests") != current:
            stale = sorted(k for k in current if receipt.get("digests", {}).get(k) != current[k])
            errors.append(f"receipt {key}: stale ({', '.join(stale)} changed since it was written)")


def check_statement_set(version: str, ids: list, expected: list[str], errors: list[str]) -> None:
    """Every identifier of the source register exactly once, in its order."""
    known = set(expected)
    counted: dict = {}
    for identifier in ids:
        counted[identifier] = counted.get(identifier, 0) + 1
    before = len(errors)
    for identifier in expected:
        if identifier not in counted:
            errors.append(f"{version} {identifier}: missing from the register")
    for identifier, count in counted.items():
        if identifier not in known:
            errors.append(f"{version} {identifier}: not a statement of {SOURCES[version]}")
        elif count > 1:
            errors.append(f"{version} {identifier}: appears {count} times")
    if len(errors) == before and ids != expected:
        first = next(index for index in range(len(ids)) if ids[index] != expected[index])
        errors.append(
            f"{version}: statements are not in the order of {SOURCES[version]}; "
            f"position {first} holds {ids[first]}, expected {expected[first]}"
        )


def validate(
    root: Path,
    receipts: Path | None = None,
    status_out: dict | None = None,
) -> tuple[dict, list[str]]:
    """Read and check the register. Returns it with every error found."""
    errors: list[str] = []
    sources = source_ids(root, errors)
    register = read_json(root / REGISTER, errors, "register")
    if register is None or errors:
        return {}, errors
    versions = register.get("versions") if isinstance(register, dict) else None
    if not isinstance(versions, dict):
        return {}, ["register: no 'versions' object"]
    for version in sorted(set(versions) - set(SOURCES)):
        errors.append(f"register: unknown protocol version {version!r}")
    for version, expected in sources.items():
        entries = versions.get(version)
        if not isinstance(entries, list):
            errors.append(f"register: no statement list for protocol version {version}")
            continue
        ids = [entry.get("id") if isinstance(entry, dict) else None for entry in entries]
        check_statement_set(version, ids, expected, errors)
    digests_by_key: dict = {}
    history_bad: set = set()
    claims_list = load_claims(root, errors)
    keyed = check_claims(
        root,
        claims_list,
        errors,
        digests_out=digests_by_key,
        history_bad_out=history_bad,
    )
    if status_out is not None:
        status_out["claims"] = claims_list
        status_out["digests"] = digests_by_key
        status_out["history_bad"] = history_bad
    certified: list[dict] = []
    for version in sources:
        for entry in versions.get(version) or []:
            check_entry(root, version, entry, errors, keyed, certified, digests_by_key, history_bad)
    if receipts is not None:
        check_receipts(root, certified, receipts, errors)
    return register, errors


def cell(text: str) -> str:
    return " ".join(text.split()).replace("|", "\\|")


def count(entries: list[dict], status: str) -> int:
    return sum(1 for entry in entries if entry["status"] == status)


def count_kind(entries: list[dict], kind: str | None) -> int:
    """Covered rows whose evidence has that kind; None counts those without one."""
    return sum(
        1
        for entry in entries
        if entry["status"] == "covered" and entry.get("evidence_kind") == kind
    )


def count_certified(entries: list[dict], grade: str = CERTIFIED) -> int:
    return sum(1 for entry in entries if entry.get("certification") == grade)


SECTIONS = (
    (
        "open",
        "Open",
        "Applies to a server, and either no implementation and no deliberate "
        "refusal was found, or the behaviour looks non-conformant. The note says which.",
    ),
    (
        "profile-refused",
        "Refused by the profile",
        "The broker deliberately rejects or does not offer the feature today. "
        "The note says what a client observes.",
    ),
)


def render_counts(versions: dict) -> list[str]:
    lines = [
        "## Counts",
        "",
        "| Status | " + " | ".join(f"MQTT {version}" for version in SOURCES) + " |",
        "| - | " + " | ".join("-:" for _ in SOURCES) + " |",
    ]
    for status in STATUSES:
        counts = [str(count(versions[version], status)) for version in SOURCES]
        lines.append(f"| `{status}` | " + " | ".join(counts) + " |")
        if status != "covered":
            continue
        for label, kind in (
            *((f"of which `{kind}`", kind) for kind in EVIDENCE_KINDS),
            ("not reviewed", None),
        ):
            counts = [str(count_kind(versions[version], kind)) for version in SOURCES]
            lines.append(f"| {label} | " + " | ".join(counts) + " |")
            if kind == "direct":
                certified = [count_certified(versions[version]) for version in SOURCES]
                unreviewed = [count_certified(versions[version], KILLED_UNREVIEWED) for version in SOURCES]
                pending = [
                    count_kind(versions[version], "direct") - certified[index] - unreviewed[index]
                    for index, version in enumerate(SOURCES)
                ]
                lines.append(
                    "| `direct`, certified (killed mutant, claims reviewed against the clause) | "
                    + " | ".join(map(str, certified))
                    + " |"
                )
                lines.append(
                    "| `direct`, killed-unreviewed (killed mutant, a claim not reviewed against the clause) | "
                    + " | ".join(map(str, unreviewed))
                    + " |"
                )
                lines.append(
                    "| `direct`, pending certification | " + " | ".join(map(str, pending)) + " |"
                )
    totals = [str(len(versions[version])) for version in SOURCES]
    binding = [
        str(sum(1 for entry in versions[version] if entry["applies_to_server"]))
        for version in SOURCES
    ]
    lines.append("| statements | " + " | ".join(totals) + " |")
    lines.append("| of which bind a server | " + " | ".join(binding) + " |")
    return lines


def render_section(versions: dict, status: str, title: str, meaning: str) -> list[str]:
    rows: dict[str, list[tuple[str, dict]]] = {}
    for version in SOURCES:
        for entry in versions[version]:
            if entry["status"] == status:
                rows.setdefault(entry["feature"], []).append((version, entry))
    total = sum(len(group) for group in rows.values())
    with_code = status == "profile-refused"
    lines = ["", f"## {title} ({total})", "", meaning]
    for feature in sorted(rows):
        lines += ["", f"### {feature} ({len(rows[feature])})", ""]
        if with_code:
            lines += ["| MQTT | Statement | Code | Note |", "| - | - | - | - |"]
        else:
            lines += ["| MQTT | Statement | Note |", "| - | - | - |"]
        for version, entry in rows[feature]:
            columns = [version, f"`{entry['id']}`"]
            if with_code:
                columns.append("<br>".join(f"`{cell(item)}`" for item in entry.get("code", [])))
            columns.append(cell(entry["note"]))
            lines.append("| " + " | ".join(columns) + " |")
    return lines


def render_claim_counts(
    claims: list[dict],
    digests: dict | None = None,
    history_bad: set | None = None,
) -> list[str]:
    """The claims of `claims.json` by their review status under the bar."""
    lines = [
        "",
        "## Claims by review status",
        "",
        "Each claim of `claims.json`, under the bar of `README.md` (*Certified*):",
        "certified by an independent reader; needing a correction (A: precondition,",
        "observed effect or mutant) or a completion (B: a second value or path of a",
        "parametric clause), with the reviewer's finding in the claim; fixed by its",
        "author and awaiting an independent review; or not read under the bar.",
        "",
        "| Review status | " + " | ".join(f"MQTT {version}" for version in SOURCES) + " |",
        "| - | " + " | ".join("-:" for _ in SOURCES) + " |",
    ]
    def _status(claim: dict) -> str:
        key = (
            (claim["version"], claim["statement"], claim_witness(claim), claim["assertion"])
            if "statement" in claim and "assertion" in claim
            else None
        )
        actual = digests.get(key) if digests is not None and key is not None else None
        ok_hist = key not in history_bad if history_bad is not None and key is not None else True
        return claim_status(claim, actual=actual, history_ok=ok_hist)

    for status in CLAIM_STATUSES:
        counts = [
            str(sum(1 for claim in claims if claim.get("version") == version and _status(claim) == status))
            for version in SOURCES
        ]
        lines.append(f"| {status} | " + " | ".join(counts) + " |")
    totals = [str(sum(1 for claim in claims if claim.get("version") == version)) for version in SOURCES]
    lines.append("| claims | " + " | ".join(totals) + " |")
    return lines


def render_summary(
    register: dict,
    claims: list[dict] | None = None,
    digests: dict | None = None,
    history_bad: set | None = None,
) -> str:
    versions = register["versions"]
    lines = [
        "# Server-side conformance register: summary",
        "",
        "Generated by `python3 mqttiumd/conformance/check.py` from",
        "`server-statements.json`; do not edit. A `covered` row names a test that",
        "exercises the statement. It is not a proof of conformance: see `README.md`.",
        "",
        "The covered rows are counted by the kind of their evidence where someone",
        "compared the cited tests with the statement: `direct` when they assert it on",
        "its own precondition, `partial` when they assert part of it or something it",
        "is inferred from. The others are not reviewed, which is not a third kind.",
        "A `direct` row is certified only when each of its citations is a claim of",
        "`claims.json` whose witness passes and whose own mutant fails at its",
        "assertion (`conformance/run.py --verify-mutants`), and an independent",
        "reader compared each claim with the statement's text, found it sound and",
        "recorded it in the claim (`excludes`: the violating behaviour its witness",
        "rules out; `reviewed`: by whom and at which commit). A row whose mutants",
        "are killed but one of whose claims lacks such a review is",
        "`killed-unreviewed`; the others are pending certification.",
        "",
    ]
    lines += render_counts(versions)
    if claims:
        lines += render_claim_counts(claims, digests=digests, history_bad=history_bad)
    for status, title, meaning in SECTIONS:
        lines += render_section(versions, status, title, meaning)
    return "\n".join(lines) + "\n"


def run(root: Path, check_only: bool, out=sys.stdout, receipts: Path | None = None) -> int:
    validated: dict = {}
    register, errors = validate(root, receipts, status_out=validated)
    if errors:
        raise Refused(errors)
    claims = validated.get("claims", [])
    digests = validated.get("digests", {})
    history_bad = validated.get("history_bad", set())
    summary = render_summary(register, claims, digests=digests, history_bad=history_bad)
    path = root / SUMMARY
    current = path.read_text(encoding="utf-8") if path.is_file() else None
    if check_only and current != summary:
        raise Refused([f"{SUMMARY} is not up to date; run python3 mqttiumd/conformance/check.py"])
    if current != summary:
        path.write_text(summary, encoding="utf-8")
        print(f"wrote {SUMMARY}", file=out)
    for version in SOURCES:
        entries = register["versions"][version]
        counts = ", ".join(f"{status} {count(entries, status)}" for status in STATUSES)
        print(f"MQTT {version}: {len(entries)} statements: {counts}", file=out)
        kinds = ", ".join(f"{kind} {count_kind(entries, kind)}" for kind in EVIDENCE_KINDS)
        print(
            f"MQTT {version}: evidence of the covered rows: {kinds}, "
            f"not reviewed {count_kind(entries, None)}; certified {count_certified(entries)}, "
            f"killed-unreviewed {count_certified(entries, KILLED_UNREVIEWED)}",
            file=out,
        )
    for version in SOURCES:
        statuses = [
            claim_status(
                claim,
                actual=digests.get((claim["version"], claim["statement"], claim_witness(claim), claim["assertion"])),
                history_ok=(claim["version"], claim["statement"], claim_witness(claim), claim["assertion"])
                not in history_bad,
            )
            for claim in claims
            if claim.get("version") == version
        ]
        counts = ", ".join(f"{status} {statuses.count(status)}" for status in CLAIM_STATUSES)
        print(f"MQTT {version}: claims: {counts}", file=out)
    if receipts is not None:
        print(f"receipts: every certified claim has a current receipt in {receipts}", file=out)
    return 0


def write_migration(root: Path, out=sys.stdout) -> int:
    """Generate the ledger from the base and history, require each row's v5
    pair at this checkout too, then write the ledger and carry each review of
    `claims.json` from its v4 pair to its v5 pair. Aborts, writing nothing,
    on any mismatch, missing or duplicate row."""
    _, _, review_hashes = _gate(root)
    history = History(root, review_hashes)
    if history.full(MIGRATION_BASE) is None:
        raise Refused([f"migration: the base {MIGRATION_BASE} is not in git history; fetch full history"])
    errors: list[str] = []
    rows = migration_rows(history, errors)
    path = root / CLAIMS
    data = read_json(path, errors, "claims")
    if errors:
        raise Refused(errors)
    if not isinstance(data, dict) or data.get("schema") not in HISTORY_CLAIMS_SCHEMAS:
        raise Refused([f"claims: {CLAIMS} has an unknown schema"])
    by_key = {tuple(row["claim"]): row for row in rows}
    current = history.index(None)
    carried = 0
    for claim in data.get("claims", []):
        key = (claim["version"], claim["statement"], claim_witness(claim), claim["assertion"])
        reviewed = claim.get("reviewed")
        row = by_key.get(key)
        if row is None or not _reviewed_well_formed(reviewed):
            continue
        if history.full(reviewed["at"]) != row["at"] or reviewed["by"] != row["by"]:
            continue  # reviewed again since the base: not a carried review
        pair = (reviewed["witness"], reviewed["mutant"])
        old = (row["old"]["witness"], row["old"]["mutant"])
        new = (row["new"]["witness"], row["new"]["mutant"])
        if pair not in (old, new):
            errors.append(f"migration {':'.join(key)}: the recorded digests are neither the v4 nor the v5 pair")
            continue
        if current.for_claim(claim) != new:
            errors.append(f"migration {':'.join(key)}: the v5 digests at this checkout are not the ledger's")
            continue
        reviewed["witness"], reviewed["mutant"] = new
        carried += 1
    if errors:
        raise Refused(errors)
    data["schema"] = CLAIMS_SCHEMA
    (root / MIGRATION).write_text(json.dumps(migration_document(rows), indent=2) + "\n", encoding="utf-8")
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {MIGRATION}: {len(rows)} rows; {carried} reviews of {CLAIMS} carry their v5 digests", file=out)
    return 0


# ----- self-test: the checker refuses what it claims to check -----

DEMO = "mqttiumd/crates/demo/src/"


def _fixture(root: Path) -> dict:
    """A two-statement repository the checker accepts."""
    for version, relative in SOURCES.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        statements = [{"id": "MQTT-1.0.0-1"}, {"id": "MQTT-1.0.0-2"}]
        path.write_text(json.dumps({"mqtt_version": version, "statements": statements}))
    rust = root / DEMO / "lib.rs"
    rust.parent.mkdir(parents=True)
    rust.write_text(
        "fn refuse() {}\n\n#[cfg(test)]\nmod tests {\n    #[test]\n"
        '    #[cfg(feature = "x")]\n    fn a_real_test() {}\n\n'
        "    fn a_helper() {}\n}\n"
    )
    frozen = root / FROZEN / "test_frozen.py"
    frozen.parent.mkdir(parents=True)
    frozen.write_text("def test_frozen():\n    pass\n")
    python = root / "mqttiumd/tools/test_demo.py"
    python.parent.mkdir(parents=True)
    python.write_text("class T:\n    def test_python(self):\n        pass\n")

    def entries():
        return [
            {
                "id": "MQTT-1.0.0-1",
                "feature": "demo",
                "applies_to_server": True,
                "status": "covered",
                "evidence": [
                    {"file": DEMO + "lib.rs", "test": "a_real_test"},
                    {"file": "mqttiumd/tools/test_demo.py", "test": "test_python"},
                ],
                "evidence_kind": "direct",
                "note": "Exercised.",
            },
            {
                "id": "MQTT-1.0.0-2",
                "feature": "demo",
                "applies_to_server": True,
                "status": "profile-refused",
                "evidence": [],
                "code": [DEMO + "lib.rs:refuse"],
                "note": "Refused.",
            },
        ]

    return {"versions": {version: entries() for version in SOURCES}}


def _install(root: Path, register: dict, summary: bool = True) -> None:
    path = root / REGISTER
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(register, indent=2))
    if summary:
        (root / SUMMARY).write_text(render_summary(register))


def _first(register: dict) -> dict:
    return register["versions"]["5.0"][0]


def _second(register: dict) -> dict:
    return register["versions"]["5.0"][1]


def _set(entry, key: str, value):
    def mutate(register: dict) -> None:
        entry(register)[key] = value

    return mutate


def _drop(entry, key: str):
    def mutate(register: dict) -> None:
        del entry(register)[key]

    return mutate


def _evidence(key: str, value: str):
    def mutate(register: dict) -> None:
        _first(register)["evidence"][0][key] = value

    return mutate


# Each case damages the valid fixture in one way and names the refusal expected.
CASES = (
    (
        "a missing id",
        lambda r: r["versions"]["5.0"].pop(),
        "MQTT-1.0.0-2: missing from the register",
    ),
    (
        "a duplicate id",
        lambda r: r["versions"]["5.0"].append(dict(_first(r))),
        "MQTT-1.0.0-1: appears 2 times",
    ),
    ("an unknown id", _set(_second, "id", "MQTT-9.9.9-9"), "MQTT-9.9.9-9: not a statement of"),
    (
        "another order",
        lambda r: r["versions"]["3.1.1"].reverse(),
        "statements are not in the order of",
    ),
    (
        "a cited test that does not exist",
        _evidence("test", "a_test_that_does_not_exist"),
        "has no test function named a_test_that_does_not_exist",
    ),
    (
        "a helper cited as a test",
        _evidence("test", "a_helper"),
        "has no test function named a_helper",
    ),
    (
        "a cited file that does not exist",
        _evidence("file", DEMO + "gone.rs"),
        "gone.rs does not exist",
    ),
    ("an invalid status", _set(_first, "status", "done"), "invalid status 'done'"),
    (
        "covered without evidence",
        _set(_first, "evidence", []),
        "a covered statement names at least one test",
    ),
    (
        "a frozen reception as evidence",
        _set(_first, "evidence", [{"file": FROZEN + "test_frozen.py", "test": "test_frozen"}]),
        "is a frozen reception",
    ),
    (
        "a refusal without code",
        _drop(_second, "code"),
        "a profile-refused statement cites the code",
    ),
    (
        "a code file that does not exist",
        _set(_second, "code", [DEMO + "gone.rs:refuse"]),
        "gone.rs does not exist",
    ),
    (
        "a code symbol that does not exist",
        _set(_second, "code", [DEMO + "lib.rs:accept"]),
        "does not contain 'accept'",
    ),
    ("a missing field", _drop(_first, "note"), "missing field(s) ['note']"),
    (
        "a client statement with a server status",
        _set(_first, "applies_to_server", False),
        "does not bind a server is not-applicable",
    ),
    (
        "evidence on a refusal",
        lambda r: _second(r).update(evidence=list(_first(r)["evidence"])),
        "only a covered statement carries evidence",
    ),
    (
        "an evidence kind that is not direct or partial",
        _set(_first, "evidence_kind", "indirect"),
        "evidence_kind 'indirect'; expected one of ['direct', 'partial']",
    ),
    (
        "an evidence kind on a statement that is not covered",
        _set(_second, "evidence_kind", "partial"),
        "only a covered statement has an evidence_kind",
    ),
)


def _stale_summary(root: Path, good: dict, quiet) -> list[str]:
    """A stale summary is refused by --check and repaired by the default mode."""
    _install(root, good)
    (root / SUMMARY).write_text("stale\n")
    try:
        run(root, check_only=True, out=quiet)
        return ["a stale summary: --check accepted it"]
    except Refused as error:
        if "not up to date" not in str(error):
            return [f"a stale summary: unexpected refusal {error}"]
    run(root, check_only=False, out=quiet)
    try:
        run(root, check_only=True, out=quiet)
    except Refused as error:
        return [f"the rewritten summary was refused: {error}"]
    return []


def _evidence_kind_counts(good: dict) -> list[str]:
    """The summary counts the covered rows by the kind of their evidence."""
    register = json.loads(json.dumps(good))
    summary = render_summary(register)
    wanted = ["| of which `direct` | 1 | 1 |", "| of which `partial` | 0 | 0 |", "| not reviewed | 0 | 0 |"]
    _first(register)["evidence_kind"] = "partial"
    del register["versions"]["3.1.1"][0]["evidence_kind"]
    changed = render_summary(register)
    wanted_changed = ["| of which `direct` | 0 | 0 |", "| of which `partial` | 1 | 0 |", "| not reviewed | 0 | 1 |"]
    return [
        f"the counts by evidence kind: the summary has no line {line!r}"
        for text, lines in ((summary, wanted), (changed, wanted_changed))
        for line in lines
        if line not in text.splitlines()
    ]


def _claim_statuses() -> list[str]:
    """The summary counts the claims by review status, and a claim's `needs`,
    `finding` and `fixed` are refused when malformed or beside a sound review."""
    digest = "a" * 64
    sound = {
        "version": "5.0",
        "statement": "MQTT-1.0.0-1",
        "witness": {"kind": "wire", "scenario": "demo/s"},
        "assertion": "ok",
        "review": {"verdict": "sound", "source": "audit:demo"},
        "excludes": "A broker that does otherwise would fail this.",
        "reviewed": {"by": "an independent reader", "at": "a8eafed7", "witness": digest, "mutant": digest},
    }
    needs_a = {"version": "5.0", "review": {"verdict": "weaker", "source": "audit:demo"},
               "needs": "A", "finding": "A broker that ... passes => fix"}
    needs_b = {"version": "3.1.1", "needs": "B", "finding": "One value only => add a boundary"}
    fixed = {"version": "3.1.1", "fixed": {"at": "a8eafed7", "excludes": "A broker that ... would fail this."}}
    unread = {"version": "3.1.1", "needs": "review"}
    claims = [sound, needs_a, needs_b, fixed, unread, {"version": "3.1.1"}]
    sound_key = ("5.0", "MQTT-1.0.0-1", "demo/s", "ok")
    verified_digests = {sound_key: (digest, digest)}
    failures = []
    # Without verified digests, `claim_status` must fail closed (never certified).
    if claim_status(sound) == "certified":
        failures.append("claim_status(sound) without digests returned certified")
    wanted = ["| certified | 1 | 0 |", "| needs-A | 1 | 0 |", "| needs-B | 0 | 1 |",
              "| fixed, awaiting review | 0 | 1 |", "| unreviewed | 0 | 2 |", "| claims | 2 | 4 |"]
    lines = render_claim_counts(claims, digests=verified_digests)
    failures += [f"the claim counts: no line {line!r} in {lines}" for line in wanted if line not in lines]
    for claim in claims:
        errors: list[str] = []
        actual = (digest, digest) if claim is sound else None
        check_needs(claim, "demo", errors, actual=actual)
        if errors:
            failures.append(f"a well-formed claim was refused: {errors}")
    bad = (
        ("an unknown need", {"needs": "C"}, "needs is one of"),
        ("a need without its finding", {"needs": "A"}, "carries the reviewer's finding"),
        ("a finding on a claim that needs nothing", {"finding": "x"}, "a finding sits on"),
        ("fixed beside needs", {"needs": "B", "finding": "x", "fixed": fixed["fixed"]}, "fixed replaces needs"),
        ("a fixed without its excludes", {"fixed": {"at": "a8eafed7"}}, "fixed is {at:"),
        ("a sound review on a claim that needs work", dict(sound, needs="B", finding="x"), "carries no sound review"),
    )
    for name, claim, expected in bad:
        errors = []
        actual = (digest, digest) if "reviewed" in claim else None
        check_needs(claim, "demo", errors, actual=actual)
        if not any(expected in error for error in errors):
            failures.append(f"{name}: expected {expected!r}, got {errors}")
        if is_sound(claim, actual=actual):
            failures.append(f"{name}: counted as certified")
    return failures


def _selftest_failures(root: Path, quiet) -> list[str]:
    failures = []
    good = _fixture(root)
    _install(root, good)
    try:
        run(root, check_only=True, out=quiet)
    except Refused as error:
        failures.append(f"the valid fixture was refused: {error}")
    failures += _evidence_kind_counts(good)
    failures += _claim_statuses()
    for name, mutate, expected in CASES:
        register = json.loads(json.dumps(good))
        mutate(register)
        _install(root, register, summary=False)
        _, errors = validate(root)
        if not any(expected in error for error in errors):
            failures.append(f"{name}: expected {expected!r}, got {errors}")
    failures += _stale_summary(root, good, quiet)
    # A register with a repeated JSON key is not silently collapsed.
    (root / REGISTER).write_text('{"versions": {}, "versions": {}}')
    _, errors = validate(root)
    if not any("duplicate key" in error for error in errors):
        failures.append(f"a repeated JSON key: got {errors}")
    return failures


def selftest() -> int:
    scratch = Path(tempfile.mkdtemp(prefix="mqttiumd-conformance-selftest-"))
    try:
        root = scratch / "repo"
        root.mkdir()
        with open(scratch / "out.txt", "w", encoding="utf-8") as quiet:
            failures = _selftest_failures(root, quiet)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    for failure in failures:
        print(f"selftest FAILED: {failure}", file=sys.stderr)
    if failures:
        return 1
    print("selftest: the valid fixture passes, and the checker refuses:")
    for name in [name for name, _, _ in CASES] + ["a stale summary", "a repeated JSON key"]:
        print(f"  - {name}")
    print("selftest: the summary counts the covered rows by the kind of their evidence")
    print("selftest: the summary counts the claims by review status; a malformed needs, finding or fixed is refused")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check", action="store_true", help="verify only; fail when SUMMARY.md is stale"
    )
    mode.add_argument(
        "--selftest", action="store_true", help="show that the checker refuses bad input"
    )
    mode.add_argument(
        "--write-migration",
        action="store_true",
        help=f"regenerate {MIGRATION} from the base and history and carry the reviews it maps",
    )
    parser.add_argument(
        "--receipts",
        type=Path,
        metavar="DIR",
        help="also require a current receipt of conformance/run.py for every certified claim",
    )
    arguments = parser.parse_args(argv)
    if arguments.selftest:
        return selftest()
    _, _, review_hashes = _gate(repository_root())
    try:
        if arguments.write_migration:
            return write_migration(repository_root())
        return run(repository_root(), check_only=arguments.check, receipts=arguments.receipts)
    except review_hashes.ReviewTokensUnavailable as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    except Refused as refused:
        for error in refused.errors:
            print(f"error: {error}", file=sys.stderr)
        print(f"{len(refused.errors)} error(s) in {REGISTER}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
