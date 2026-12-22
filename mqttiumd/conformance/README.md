# Server-side conformance register

`server-statements.json` lists every numbered normative statement of
MQTT 5.0 and MQTT 3.1.1 and says, for the broker under `mqttiumd/`, whether
the statement binds a server and what stands behind it today: a test, code
without a test, a deliberate refusal, or nothing.

The statements themselves are not copied here. Their identifiers and texts
are those of the vendored indexes of the OASIS specifications,
`docs/spec/mqtt-v5.0-statements.json` (251 statements) and
`docs/spec/mqtt-v3.1.1-statements.json` (139 statements); read a statement
there by its `id`.

| File | Role |
| - | - |
| `server-statements.json` | The register. Maintained by hand |
| `check.py` | Checks the register and every citation in it; rewrites `SUMMARY.md` |
| `SUMMARY.md` | Generated: counts (the `covered` rows also by the kind of their evidence), then the `open` and `profile-refused` rows by feature. These two lists are the conformance backlog of version 0.1 |
| `claims.json` | The certification claims: each keyed (version, statement, witness, assertion), with its mutant. Maintained by hand |
| `witnesses/*.toml` | Wire witnesses, a strict TOML subset compiled into the compatibility bench's steps by `wire_witness.py` (its docstring is the format) |
| `mutants/*.mutant` | Product-only patches, for claims whose decision point is in a pure crate, which admits no feature. The runtime crate's mutants are named deviations of its test-only feature `mutants` (`crates/mqttiumd/src/mutant.rs`) |
| `run.py` | Plays a claim's witness on the product, on the mutants build with no mutant selected and under its mutant, and writes a receipt |
| `review_hashes.py` | The digests that bind an independent review to its witness and mutant |
| `review-migration.json` | Generated: the reviews carried from the former witness digest to the present one. Regenerated and compared by every check |
| `test_gate.py` | Selftests of the loader, the checks, the runner's verdicts and the checker's certification rules |

## What it is not

It is a map of evidence, not a proof of conformance.

- A `covered` row says that a named test exercises the statement. It does
  not say that every case of the statement is tested, and the note of the
  row often names the case that is not.
- Most `covered` rows have no `evidence_kind`: nobody has yet compared
  their tests with the statement a second time. An independent audit of
  commit `8e4303d` sampled 30 of the 209 rows then covered and found 16
  direct, 11 partial, and 3 whose test did not exercise the precondition
  of the statement at all. The rows that were not sampled have not been
  read that way, and nothing suggests that they would fare better.
- The checker shows that each cited test and file exists. It runs no test
  and cannot tell whether a test is sufficient, or still asserts what the
  note says.
- A row was classified by reading the code and the tests at the revision
  recorded in `reviewed_at`. Code that changed since may have made a row
  wrong without making the checker fail. The whole register was read at
  `1ded4117`; at `81acd13`, the revision recorded now, only the rows that
  an independent audit of `8e4303d` named and the rows whose note
  describes a behaviour that changed since that commit (Keep Alive, six
  refusals of SUBSCRIBE, UNSUBSCRIBE and CONNECT) were read again.
- A `not-applicable` or `profile-refused` row is not a conformance claim
  either: it says why the statement asks nothing of the broker, or what the
  broker refuses instead.
- Nothing here was measured against another broker. The differential
  scenarios against Mosquitto that ADR 0044 calls for are a separate body
  of evidence.

## An entry

```json
{
  "id": "MQTT-3.10.4-4",
  "feature": "unsubscribe",
  "applies_to_server": true,
  "status": "open",
  "evidence": [],
  "code": ["mqttiumd/crates/mqttiumd/src/codec.rs:subscribe"],
  "note": "One or two precise sentences."
}
```

Entries are grouped by protocol version under `versions`, in the order of
the source index.

| Field | Meaning |
| - | - |
| `id` | Identifier of the statement in the source index of that protocol version |
| `feature` | A lower-case slug that groups rows in `SUMMARY.md`, such as `will`, `topic-alias` or `shared-subscriptions`. Reuse an existing slug when one fits |
| `applies_to_server` | `false` when the statement only binds a client; the note says so, and the status is then `not-applicable`. It follows the reading recorded in `docs/spec/applicability.json` (`client` there is `false` here); a row that departs from it says why in its note |
| `status` | One of the five values below |
| `evidence` | For `covered` only: a list of `{"file", "test"}`, a repository-relative path and the exact name of a test function in it. Empty for every other status |
| `evidence_kind` | Optional, for `covered` only: `direct` or `partial`, the result of comparing the cited tests with the statement (see below). Absent when the row has not been reviewed that way |
| `certification` | Optional, on a `covered` `direct` row whose claims were witnessed end to end (see *Certification*): `"certified"` when every one of those claims was also reviewed against the statement's text and found sound, `"killed-unreviewed"` otherwise. A `direct` row without it is pending certification |
| `code` | A list of `"path:symbol"`: a repository-relative file and a function or constant in it. Required for `implemented-untested` and `profile-refused`, optional elsewhere. The symbol may be omitted |
| `note` | What the test asserts, what it leaves out, or what a client observes |

## Statuses

| Status | Exact meaning |
| - | - |
| `covered` | The behaviour the statement asks of a server is exercised by at least one named automated test of the maintained suites, at the component that decides it. The test would fail if that behaviour changed |
| `implemented-untested` | The code clearly does it, at the cited `file:function`, but no test was found that would fail if it did not |
| `profile-refused` | The broker deliberately rejects the feature, or does not offer it. `code` cites the place that refuses and the note says what a client observes |
| `open` | The statement binds a server and either no implementation and no deliberate refusal was found, or the behaviour looks non-conformant. The note says which |
| `not-applicable` | The statement asks nothing of this broker: it binds the client only (`applies_to_server` is `false`), or its condition cannot arise here and the note says why |

The register is deliberately conservative. Between `covered` and
`implemented-untested`, choose the latter; between `implemented-untested`
and `open`, choose `open`. One known non-conformant case makes a row
`open`, even when the ordinary case is tested; the note then says both.

### Direct and partial evidence

`covered` says that a test exists; `evidence_kind` says how far it goes,
for the rows where someone read the statement and the cited tests side by
side.

| Kind | Meaning |
| - | - |
| `direct` | A cited test sets up the precondition of the statement and asserts the behaviour it requires, at the component that decides it. Nothing has to be inferred |
| `partial` | The cited tests assert part of the statement (some of its cases, one protocol version where the code is shared, a wide duration where the statement gives a bound), or the statement follows from what they assert by an inference. The note says what is asserted and what is inferred |
| absent | Not reviewed. `SUMMARY.md` counts these rows apart; they are not a weaker or a stronger claim |

A test that does not reach the precondition of the statement is not
partial evidence: the row is `implemented-untested`, or `open`. Set the
kind when a row is added to `covered` or read again, and remove it when
the cited tests change and the row was not read again.

### What counts as evidence

- A test of the Rust workspace or a Python test of the maintained tools:
  `crates/mqttiumd` (codec, runtime, network), `crates/mqttiumd-core`,
  `crates/mqttiumd-contract`, the stores and the lab.
- The test may sit below the wire. Routing, sessions, QoS exchanges,
  retained messages and Wills are decided in the core and the store, and a
  test there counts; the note then says "core level" or "store level" and
  what was not observed on a socket.
- The MQTT 3.1.1 rows have few tests of their own: the runtime tests drive
  MQTT 5 connections. A 3.1.1 row cites such a test only where the deciding
  code is shared by both versions, and says so. Where the runtime has a
  3.1.1 branch of its own that no test takes, the row is
  `implemented-untested`.
- The system receptions under `mqttiumd/tests/system/` are frozen
  (ADR 0044). They may be named in a note and are refused as evidence.
- A compatibility scenario under `mqttiumd/tests/compat/` is not a test
  function: what it observes on a socket, and the expectations it carries,
  may be named in a note and are not cited as evidence. A wire witness of
  `witnesses/` is cited only as a certified claim (see *Certification*).
- Cite only a test that was read, and that would fail without the
  behaviour. A test whose name sounds right is not evidence.

## Certification

`direct` records a reading; it is not evidence that the cited test would
fail without the behaviour. A row is **certified** only when, for at least
one of its citations, a claim of `claims.json` keyed (version, statement,
witness, assertion) was witnessed end to end by `run.py --verify-mutants`:

1. the clean checkout, built without any feature: the witness reaches its
   guard (the stimulus was sent as declared, and the packets or the
   transition it judges were reached and decoded) and passes its assertion;
   for a runtime mutant, the build with the feature `mutants` and no mutant
   selected passes too, and reaches no mutant;
2. the claim's own mutant builds cleanly, is reached, reaches the same guard
   and fails at that assertion: for a wire witness its check fails for the
   reason of that assertion (not a timeout, a crash, a guard not reached or
   another field); for a native witness exactly one test runs and panics
   with `conformance-assert: <assertion>`.

### Certified

A claim is **certified** when an independent reader, comparing its witness
and mutant with the clause text, finds that it meets this bar:

> (1) the witness sets up the precondition that makes the clause bite;
> (2) its assertion observes the effect the clause obliges, not a proxy
> (precision: a second packet from the test that can itself cause the
> observed closure does not establish that the first packet caused it —
> use passive EOF/reset); (3) the mutant deviates at the decision the
> clause is about and is killed on that assertion; (4) a parametric or
> quantified clause ("any other value", "every", "minimum of", both
> directions) is exercised at two or more distinct values of the parameter
> the clause names, including a boundary, and on each path the clause
> names. NOT required: excluding a broker whose violation depends on a
> condition the clause does not mention.

This is the text proposed for the owner's decision record. A full pass of
an independent reader judged the 299 claims of revision `ff3547fe` against
it; each claim records the outcome:

| Field | Meaning |
| - | - |
| `review`, `excludes`, `reviewed` | Certified: the verdict `sound`, the violating behaviour the witness rules out, and who read it at which commit |
| `needs: "A"`, `finding` | A correction: the witness misses (1), (2) or (3). `finding` is the reviewer's "violating broker => fix" |
| `needs: "B"`, `finding` | A completion: the claim meets (1) to (3) and misses only (4) |
| `needs: "review"` | Not judged under the bar (added after the pass); an earlier reading may be kept in `review.note` |
| `fixed: {"at", "excludes"}` | Replaces `needs` once the author fixed the claim: the fixing commit and the violating behaviour the new witness rules out. It stays killed-unreviewed until an independent reader certifies it |
| `severity` | The reviewer's rating of the gap: `S` (serious) or `L` (low); absent when the reviewer gave none |

`check.py` refuses a `needs` or `fixed` beside a sound review, a need
without its finding, and a malformed `fixed`, and `SUMMARY.md` counts the
claims as certified, needs-A, needs-B, fixed awaiting review, and
unreviewed.

A killed mutant shows that the witness fails without one behaviour; it does
not show that the witness tests what the statement requires. Review is
therefore a condition of the grade. A claim may carry:

- `review`: the reader's `verdict` (`sound`, `weaker`, `different` or
  `off-target`), its `source` (an audit, `audit:<name>`, or the change that
  fixed the claim) and an optional `note`;
- `excludes`: one sentence naming the violating behaviour the witness rules
  out, in the reviews' form ("a broker that ... would fail this"); required
  with a sound verdict; the witness's author may write it;
- `reviewed`: `{"by": ..., "at": "<commit>", "witness": "<sha256>", "mutant": "<sha256>"}`,
  who compared the witness and mutant with the clause text, at which revision,
  and the content digests of that witness and mutant. The witness digest covers
  a wire file and the evaluator of its assertion, or a native `#[test]`
  function together with all shared non-test helpers in the enclosing test file
  or `#[cfg(test)]` module, the sibling tests it names and the files it includes
  (see *What a review is bound to*). The mutant digest covers its diff patch, or
  its runtime mutant declaration, transitive helpers in `mutant.rs` and
  `#[cfg(feature = "mutants")]` sites. Changing the code of the witness, or the
  mutant, invalidates `reviewed` and demotes the claim until an independent
  reader reviews it again. Only an independent reader records it, never the
  author of the witness.

#### What a review is bound to

The witness digest follows the code of the witness, not its comments:

- the Rust source it covers is read as tokens. Ordinary comments,
  documentation written as prose (`///`, `//!`, `/** */`, `/*! */` or
  `#[doc = "..."]`) and spacing that leaves the tokens unchanged do not count;
  every identifier, literal, operator, attribute and path does, and so does
  the order of the items;
- documentation a macro can read as data counts: inside a macro's input, on or
  inside an item under a derive, an attribute macro or `cfg_attr`, and
  `doc(hidden)` or a computed `doc = ...`;
- a file read by `include_str!` or `include_bytes!` is bound byte for byte,
  also when the same file is compiled as code;
- a wire file is bound by its values in their order, and the evaluator of its
  assertion as it is written, comments included.

The digest binds the selected test, the `#[cfg(test)]` module that holds it (the
whole file when there is none) without the other tests it does not refer to,
the `#[cfg(test)]` modules of the same file it names, the files these declare or
include, and the `mod` declarations and manifest entry that lead to the file. It
does not bind, and an edit there leaves the review standing:

- the rest of the file: a helper reached through `use super::*`, an import, a
  `macro_rules!` that takes the name of a standard one, an inner attribute such
  as `#![cfg(...)]`;
- the items of another module (`crate::...`) or of another crate;
- a built-in attribute replaced through a glob import, a macro or another file;
- a file named by a `mod` inside a `macro_rules!`, or read while the test runs;
- for a wire witness, the loader of scenarios (`load`, `reason` and `Assertion`
  in `wire_witness.py`) and the player in `tests/compat/`.

The execution receipts cover part of that: they are made again on every change,
from the whole tree, and a claim keeps its grade only if its witness fails at its
own assertion under its mutant. An edit outside the selection that disarms the
assertion leaves the mutant alive, and the gate refuses the claim. One that
narrows what the witness checks and still kills that mutant passes both; only
the review of the change can see it.

Anything that cannot be read, resolved or parsed has no digest, and the claim
is stale. That includes a `mod` or an `include!` under an attribute that may be
a macro, and a built-in attribute whose name the same file binds to something
else. The mutant digest and the execution receipts are exact: an edited
comment needs another run of the gate, not another review.

The register therefore does not vouch for comments. An author keeps them, and
`excludes`, consistent with what the witness asserts, and a change to either is
read like any other. The verdict of a witness must not depend on the position
of its source (`line!()`) or on the wording of its documentation; the digest
cannot detect that.

Reviews recorded at or before `2e1d25de1` were bound to the text of the
witness, comments included. `review-migration.json` maps each one to its present digest.
The checker regenerates it from history, and refuses a clone that does not hold
that revision: the former digests must hold at that
revision and at the reviewed one, and the present digest must be the same at
both. The reader and the revision stay those of the original review. A review
at or before that revision which the ledger does not carry is refused; a later
one records the present digest directly.

A row is `certified` only when every claim it cites has a sound verdict,
`excludes` and `reviewed`, and neither `needs` nor `fixed`; a row whose claims are all killed but one of them
lacks any of these is `killed-unreviewed`, and `check.py` refuses either
grade where the other holds. A claim fixed by its author therefore stays
killed-unreviewed until an independent review records it. `SUMMARY.md`
counts the two apart.

A mutant is of one of two kinds. A **runtime mutant** (`{"runtime":
"<name>"}`) is a named deviation at one decision point of the runtime crate,
a statement under `#[cfg(feature = "mutants")]`; the process takes it when
started with `MQTTIUMD_MUTANT=<name>`, stops on an unknown name, and writes
`mqttiumd mutant reached: <name>` on standard error the first time it takes
it, which the runner requires. Without the feature the module does not
exist, so no mutation point can be compiled into the product, and a build
without debug assertions refuses the feature (`compile_error!`): no release
or `dist` executable can carry one. One product build and one mutants build
serve every runtime claim. A **diff mutant** (`{"diff": "<path>"}`) is a
product-only patch, applied with `git apply` in a detached worktree of HEAD
(never in the working tree; product source only, never a test, a witness or
the gate) and built there, in a target directory of its own; it is the only
kind the pure crates can have, since `crates/mqttiumd-lab/tests/boundary.rs`
admits no feature and no `cfg` on an item there. One runtime mutant serves
one claim.

The witness and the judge always come from the checkout. A certified row cites its
claims as `{"wire": "<scenario>", "assertion": "..."}` or `{"file": ...,
"test": ..., "assertion": "..."}`; other citations may stay beside them as
complementary evidence and certify nothing. The pinned Mosquitto may be
played beside a wire witness (`--reference`); agreement with it, a
normalized transcript and an entry of `expectations-open.json` never certify
a row.

The checker and its selftests need the tokeniser of the review digests, built
once with `cargo build --locked -p mqttiumd-lab --example review_tokens` from
`mqttiumd/`. They look for it under `CARGO_TARGET_DIR`, else `mqttiumd/target`,
or where `MQTTIUMD_REVIEW_TOKENS` says, and refuse one built from another source or another `Cargo.lock`.
They also need the full git history.

```bash
python3 mqttiumd/conformance/run.py --only 5.0:MQTT-3.1.2-28 --verify-mutants --out /tmp/certify
python3 mqttiumd/conformance/run.py --all --verify-mutants --out /tmp/certify-all
python3 mqttiumd/conformance/check.py --check --receipts /tmp/certify-all
python3 -m unittest discover -s mqttiumd/conformance -p "test_*.py"
```

A receipt (`<out>/receipts/*.json`, beside the raw transcripts, test output
and build logs) records HEAD, the git trees of `mqttiumd/crates` and
`Cargo.lock`, the sha256 of the witness, the mutant, the claim, `run.py`,
the helpers it imports and the tokeniser's source, the build commands and `rustc -Vv`, and every
result with the seconds it took (`<out>/cost.json` sums the builds and the
plays). `check.py --receipts DIR` recomputes the certification from those
results (a hand-edited success flag is never read) and refuses a receipt
that is missing, not certified, or stale against the current tree. Without
`--receipts`, `check.py --check` verifies the claims statically: each
certified citation has a claim, each claim's witness defines that assertion
for that statement, and each mutant is product-only. Receipts are artifacts
of a run, not committed; a product change makes them stale.

## Updating it

Run the two commands from the repository root after any change, with the
tokeniser of the review digests built (see *Certification*):

```bash
python3 mqttiumd/conformance/check.py           # check, rewrite SUMMARY.md
python3 mqttiumd/conformance/check.py --check   # what CI runs
```

Commit `server-statements.json` and `SUMMARY.md` together; `--check` fails
when the summary is stale.

- **A test is added.** Find the rows it exercises, usually
  `implemented-untested` ones of its feature. Add the test to `evidence`,
  set `covered`, and rewrite the note to say what is now asserted and what
  still is not. Keep `code` if it helps a reader.
- **A test is renamed, moved or removed.** The checker fails on the stale
  citation. Fix the citation, or downgrade the row if nothing exercises
  the statement any more.
- **A feature is added** (for example shared subscriptions). Its
  `profile-refused` rows become `open`, `implemented-untested` or `covered`
  one by one, each on its own evidence. Do not move a whole feature at
  once.
- **A defect is fixed.** The broker's rule is test first: the row goes from
  `open` to `covered` with the discriminating test as evidence.
- **Behaviour changes** in a file a row cites. Read the rows that cite it
  again; update `reviewed_at` when the whole register was read again.
- **The source indexes change.** `check.py` fails on a missing or unknown
  identifier; add or remove the rows in the order of the index.

`python3 mqttiumd/conformance/check.py --selftest` shows that the checker
refuses what it claims to check: a missing, repeated or unknown identifier,
an invalid status, a cited test or file that does not exist, a helper
function cited as a test, a frozen reception cited as evidence, a refusal
without a code location, an evidence kind that is not one of the two or
sits on a row that is not covered, and a stale summary. It also shows that
the summary counts the covered rows by kind.

## What `--check` verifies

- every identifier of the two source indexes appears exactly once, in the
  order of its index, and no other identifier appears;
- every entry has the required fields, a valid status, and
  `applies_to_server: false` only together with `not-applicable`;
- a `covered` entry has evidence and no other entry has any;
- an `evidence_kind` is `direct` or `partial` and sits on a `covered`
  entry;
- every evidence file exists, is not a frozen reception, and contains a
  test function of exactly that name: for Rust, `fn name(` with `#[test]`
  among the attribute lines just above it; for Python, `def name(`;
- every `implemented-untested` and `profile-refused` entry cites code, and
  every cited file exists and contains the cited symbol;
- `SUMMARY.md` is what the register generates;
- every `reviewed` record holds the digests of the witness and mutant both now
  and at the reviewed commit, and `review-migration.json` is what history gives;
- a `certification` sits on a `covered` `direct` row that cites at least one
  claim, every citation with an assertion matches a claim of `claims.json`,
  each claim's witness defines that assertion for its statement and protocol
  version, and each mutant touches product source only; with `--receipts`,
  every such claim has a current receipt that certifies it.
