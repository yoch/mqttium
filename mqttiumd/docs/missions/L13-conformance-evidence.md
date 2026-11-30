# Lot 13: conformance evidence — start here

Sequencing revised on 29 November 2026: see
[the missions index](README.md#sequencing-revised-on-29-november-2026).

Status: design, challenged by an independent reviewer on 29 November 2026;
run in slices 1 to 5, a closing wave and two remainder waves (branch
`lot13/remainder`), reported in
[0052](../reports/0052-lot13-conformance-evidence.md); not done: what is
owed is in that report, section 8.

Mission for the lot that turns the server conformance register from a map
of citations into evidence that a test would fail without the behaviour
it cites. It says why, the rule a certified row must meet, what already
exists, the slices with their acceptance and size, and the constraints the
reviewer set on the design. The per-statement tables and the ten witness
designs are in the annex, [L13-annex-regrade.md](L13-annex-regrade.md).
Read this file, then [`../../conformance/README.md`](../../conformance/README.md),
[`../../tests/compat/README.md`](../../tests/compat/README.md) and
[`../../AGENTS.md`](../../AGENTS.md).

Revision references below were checked at `49d056c8`
(`perf/lot12-cpu-profile`).

## Why

The register [`server-statements.json`](../../conformance/server-statements.json)
at `49d056c8`:

| Version | covered | implemented-untested | profile-refused | not-applicable | open |
| - | -: | -: | -: | -: | -: |
| MQTT 5.0 | 149 | 41 | 28 | 33 | 0 |
| MQTT 3.1.1 | 84 | 30 | 8 | 17 | 0 |

Of the 233 `covered` rows, 44 had been graded (20 direct, 24 partial) and
189 had no `evidence_kind`. The reviewer read the 189 against their cited
tests at `7d334bd8` (360 references to 115 tests; no test run):

| Version | Rows | Direct | Partial | Wrong |
| - | -: | -: | -: | -: |
| MQTT 5.0 | 126 | 69 | 44 | 13 |
| MQTT 3.1.1 | 63 | 18 | 44 | 1 |
| Both | 189 | 87 | 88 | 14 |

A wrong citation is a test that never reaches the condition the statement
is about. The 14 are of three kinds:

| Kind | Rows | Cause |
| - | -: | - |
| Encoder fixture standing for a negotiated limit | 10 | The Reason String / User Property omission rules of CONNACK, PUBACK, PUBREC, SUBACK and DISCONNECT (MQTT 5.0 `3.2.2-19/20`, `3.4.2-2/3`, `3.5.2-2/3`, `3.9.2-1/2`, `3.14.2-3/4`) are cited to standalone encoder tests that take no peer Maximum Packet Size |
| Encoder fixture standing for a CONNECT request | 2 | MQTT 5.0 `3.1.2-28` (Request Response Information) and `3.3.2-11` (Topic Alias Maximum): no client sends the property |
| Wrong phase | 2 | `3.10.4-3` in both versions: the delivery is first claimed after the UNSUBSCRIBE, so no transmission had started when the filter was removed |

The tooling cannot see this. `check.py` checks that a cited file and test
name exist (`check_citation`, `EVIDENCE_KEYS = {"file", "test"}` in
[`../../conformance/check.py`](../../conformance/check.py)); it runs no
test. A compatibility scenario under `tests/compat/` may not be cited as
evidence at all (register guide, "What counts as evidence"). The 71
`implemented-untested` rows (41 + 30) have no test that would fail.

## The rule

1. **A row is certified `direct` only with a witness whose
   statement-scoped mutant fails it.** All four must hold: the witness
   passes on the unmodified tree; the mutant applies and builds cleanly;
   under the mutant the witness fails at the assertion named for that
   statement; and that failure is not a timeout, a crash, an unrelated
   failure, or a skipped guard. A mutant that kills a row must
   distinguish that row's clause; where one kill leaves another clause
   untouched, split the mutant.
2. **Two kinds of witness, one standard.** Wire steps are written in the
   spec format and run by the compatibility harness. Store inspection,
   write receipts and exact clocks stay in native Rust witnesses. A claim
   that spans a durable boundary needs both. A Rust-only citation meets
   the same mutation rule as a wire one.
3. **Mosquitto is a diagnostic; the MQTT statement decides.** A
   difference against the pinned Mosquitto is classified and kept
   separately. Agreement with Mosquitto, normalised bytes, or an exemption
   in `tests/compat/expectations-open.json` never certifies a row.
4. **Partial stays partial.** A partial row remains reportable with its
   missing case named. CI refuses its promotion to `direct` without every
   required witness and kill.
5. **Historical grades are pending.** The 87 direct grades of the regrade
   and the 20 direct rows graded earlier go into a certification queue;
   only witnessed kills make them certified direct. New or changed claims
   are gated at once.
6. **The 14 wrong citations leave `covered`** at migration, until a
   witness replaces them. The original keys are kept for counting.

The rule changes what the register accepts as evidence, its schema and its
guide. **It needs a decision record** (the owner's) that decides: the two
witness kinds and their citation forms, the certification receipt and what
it hashes, the four kill conditions, the state of a historical grade, and
whether a compatibility scenario becomes citable.

## What already exists

| Piece | Where | Role in this lot |
| - | - | - |
| Wire codec, stdlib only | [`../../tests/compat/mqttwire.py`](../../tests/compat/mqttwire.py) | Decodes what the broker sends |
| Scenario DSL | [`../../tests/compat/dsl.py`](../../tests/compat/dsl.py) (`Scenario`, `scenario`, the area list `AREAS`) | Spec files compile into these steps |
| Player and launcher | [`../../tests/compat/harness.py`](../../tests/compat/harness.py) (`Player.play`, `run_scenario`; pinned Mosquitto 2.1.4 from `build-reference.sh`) | Runs one scenario against mqttiumd or the reference; raw records carry `wire_bytes` and the decoded RETAIN |
| Raw-transcript predicates | [`../../tests/compat/expectations.py`](../../tests/compat/expectations.py) (`Expectation`) | Judges the raw mqttiumd transcript |
| Normaliser, classifier | `normalize.py`, `classify.py`, `divergences.json` in `tests/compat/` | Differential comparison only (rule 3) |
| Mutants as kept diffs | [`../../tests/mutants/loop/`](../../tests/mutants/loop/), [`../../tools/run_loop_mutants.sh`](../../tools/run_loop_mutants.sh) | The model for statement mutants: a `*.mutant` diff applied in a detached temporary worktree, never in the current tree |
| Register checker | [`../../conformance/check.py`](../../conformance/check.py) | Gains the new citation forms, the receipt check and selftests |

## Constraints the reviewer set on the design

The designer proposed a declarative engine: TOML specs under
`conformance/specs/`, a loader and runner reusing `tests/compat/`, a lock
file of verified kills, and lints in `check.py`. The reviewer kept the
reuse of `tests/compat/` and the diff-based mutants, and required:

- **A strict TOML subset compiled into the existing helpers.** The
  designer's first example did not parse with `tomllib`; its scenario
  names (`conformance/...`) fail the area check of `dsl.scenario`;
  `connect` and `subscribe` expand into primitive steps, so a mark belongs
  on the record they produce; filters are (topic, options byte) pairs.
  The loader rejects unknown fields, duplicate marks, unsupported
  operators and actions at the wrong protocol level.
- **No vacuous predicate.** "Property absent" passes when the wrong packet
  was decoded or its properties were dropped. Every assertion names the
  packet type, direction, protocol level, packet identifier where one
  applies, and requires a decoded property list or a legal short form.
  The CONNECT stimulus is recorded with its response.
- **The mutant must reach the observation it claims.** The designer's
  oversized-PUBACK mutant is stopped by the existing send-size guard
  (`peer.max_packet_bytes()` in
  [`../../crates/mqttiumd/src/runtime/sink.rs`](../../crates/mqttiumd/src/runtime/sink.rs)):
  the witness then times out, which shows a missing PUBACK, not an
  oversized one reaching the peer. Require the intended semantic
  observation.
- **Ordering needs a barrier.** A FIFO backlog drain cannot show ACK order
  under reversed commit completion: `do_drain` in `harness.py` answers each
  QoS 1 PUBLISH at once. Ordering claims use the runtime's barriers
  (`--features test-hooks`).
- **No lint in place of a witness.** A keyword ban on codec citations
  misses wrong direction, wrong phase and absent preconditions.
- **The receipt covers what can change the result.** Hashing only the spec
  and the patch survives a change to the decoder, a helper or the broker.
  CI regenerates the evidence for the candidate source tree, its build
  options, the runner and helpers, the witness and the patch.

Not adopted: the designer's figures for mutant cost (a speed-up factor and
a time for 100 mutants), a dedicated Cargo profile (a change to the shared
`Cargo.toml`), and a 12.5-day total. They were not measured; slice 1
measures one clean and one incremental mutant build before the rest is
scheduled.

## Slices

Sizes are the reviewer's, in engineer-days, before product repairs. One
scenario may support several rows; every promoted row needs a mutant of
its own clause.

### Slice 1. Prove the gate (3–5 days)

Two of the ten designs of the annex, one of each witness kind:

- **Design 10, MQTT 5.0 wire, one spec with independently named claims.**
  CONNECT with Request Response Information 0 and the subscriber's Topic
  Alias Maximum absent, 0, 1 and 2; then repeated and changing topics at
  QoS 0 and 1. Resolve aliases independently and compare payloads.
  Mutants: Response Information inserted in CONNACK (`3.1.2-28`); alias 1
  emitted under an absent or zero maximum (`3.1.2-27`); alias 0 emitted
  under a positive maximum (`3.3.2-8`); alias 2 under maximum 1
  (`3.3.2-11`). Each mutant reaches its packet and fails its own field
  assertion.
- **Design 5, native core.** After a negative PUBREC(7) is written,
  resubmit identifier 7 with DUP clear and set; require a new admission
  and a successful PUBREC. Mutant (`4.3.3-9`): the receiver reuses the
  old rejection. Assert the first refusal and its write before grading the
  second operation.

Implementation:

- A loader and a thin runner over `harness.run_scenario` and the raw
  `Expectation`. Claims are keyed by (version, statement, witness,
  assertion). First entry point:
  `conformance/run.py --only 5.0:MQTT-3.1.2-28 --verify-mutants --out <dir>`,
  with explicit product and pinned-reference binaries.
- Schema, guide, `SUMMARY.md` and `check_citation` accept wire evidence
  (spec, expectation) and native evidence (file, test, assertion).
  Reference differences are classified and kept apart.
- Baseline and product-only patches run in detached worktrees, one build
  at a time on the Pi, with tests and judge unchanged. A native run
  requires exactly one matching test executed.
- The raw stimulus, the reached mark, expected and observed fields and the
  mutant's assertion failure are kept as CI artifacts. A hand-edited
  success flag is no evidence.
- Migration: the regrade is imported; the 14 wrong citations leave
  `covered`; supported partials keep their gaps.

Acceptance: two wrong and three partial rows witnessed end to end; the
checker and runner selftests refuse a timeout, a crash, an unrelated
failure, a skipped guard, a stale receipt and a surviving mutant; a human
reviews clause coverage; the cost of one clean and one incremental mutant
build is recorded.

### Slices 2 to 5

| Slice | Work and mutants | Acceptance |
| - | - | - |
| 2. Packet budgets (3–5) | Designs 3 and 4. Negotiate 24/23-byte CONNACK and 19/20-filter SUBACK boundaries; seed established-peer limits for PUBACK, PUBREC and DISCONNECT. For each packet/property pair the mutant inserts the specific Reason String or User Property and lets the oversized frame through on that path | Ten wrong and two partial rows. Actual bytes and property asserted at exact fit, closure where required. Negotiated and seeded limits recorded as such |
| 3. Delivery ownership (7–12) | Designs 1, 2, 6 to 9. Mutate the replay phase or identifier, delete a started claim at UNSUBSCRIBE, prepare PUBREL after a negative PUBREC, block controls at zero quota, clean the other ClientID, suppress the PUBCOMP after expiry | Both protocol versions where they apply. Original identifiers and durable state asserted before and after ACK. Two wrong and 25 partial rows; with slices 1 and 2 this completes the 44 rows of the ten designs |
| 4. The other 58 audited partials (8–15) | The 88 partials minus the 30 above (listed below). Group by retained/RAP and routing, then CONNECT and refusals, then framing, UTF-8 and limits. Exercise the legacy wire separately. Add held-first-result ACK/PUBREL order witnesses in the normal and sharded configurations where supported | 58 unique keys reconciled. The ordering rows graded before the regrade are recorded separately. Every residual partial names its unexercised branch |
| 5. The 71 implemented-untested (10–18) | By feature: session, CONNECT, authentication, Keep Alive (23); publish, QoS, expiry, retained, Will, identifiers (23); subscriptions, topics, strings (25). Look for existing uncited tests first | 41 MQTT 5.0 and 30 MQTT 3.1.1 rows accounted for: each has certified evidence, a precise partial, a reproduced product gap, a justified profile classification, or an explicit untested case with its code location |

Total by these ranges: 31 to 55 engineer-days. A defect a witness exposes
is fixed test first and is not counted here; the row is `open` meanwhile
(annex, "Register procedure").

**Release check.** The original 173 keys (14 wrong, 88 partial, 71
implemented-untested) reconciled once each; compatibility and checker
selftests pass; `SUMMARY.md` regenerated and `check.py --check` passes;
the full mutation ledger replayed on the release candidate; the
certification queue, the remaining gaps and the measured runner cost
published.

## Tables for the implementer

### The 44 rows of the ten designs

| Design | Slice | Witness kind (rule 2) | MQTT 5.0 rows | MQTT 3.1.1 rows |
| - | - | - | - | - |
| 10. Response Information and Topic Alias | 1 | Wire | wrong `3.1.2-28`, `3.3.2-11`; partial `3.1.2-27`, `3.3.2-8` | — |
| 5. Reuse of an identifier after negative PUBREC | 1 | Native (core) | partial `4.3.3-9` | — |
| 3. Negotiated size on CONNACK and SUBACK | 2 | Wire | wrong `3.2.2-19`, `3.2.2-20`, `3.9.2-1`, `3.9.2-2`; partial `3.1.2-24` | — |
| 4. Small ACK and DISCONNECT limits | 2 | Native (seeded writer limit) | wrong `3.4.2-2`, `3.4.2-3`, `3.5.2-2`, `3.5.2-3`, `3.14.2-3`, `3.14.2-4`; partial `4.13.2-1` | — |
| 1. Sender's QoS 1/2 phases across resume | 3 | Wire and native (store) | partial `4.3.2-2`, `4.3.3-1`, `4.3.3-3`, `4.3.3-6`, `4.4.0-1` | partial `2.3.1-6`, `3.1.2-5`, `4.3.3-1`, `4.4.0-1` |
| 2. UNSUBSCRIBE between first send and ACK | 3 | Wire and native (store) | wrong `3.10.4-3`; partial `3.10.4-2`, `3.10.4-5`, `3.11.3-2` | wrong `3.10.4-3`; partial `3.10.4-2`, `3.10.4-5` |
| 6. Negative PUBACK/PUBREC retire the delivery | 3 | Wire and native (store) | partial `4.4.0-2` | — |
| 7. Controls at zero send quota | 3 | Wire and native (store) | partial `3.3.4-10`, `4.9.0-3` | — |
| 8. Legacy clean session and isolation | 3 | Wire and native (store) | — | partial `3.1.2-6`, `3.1.3-2`, `3.1.4-3`, `3.2.2-1`, `3.2.2-2`, `3.2.2-3`, `4.1.0-1` |
| 9. Last QoS 2 acknowledgement after expiry | 3 | Native (core) | partial `4.3.3-13` | — |

The witness kind is derived from rule 2 and the steps of each design
(designs 1, 2, 6, 7 and 8 inspect the SQLite store). The annex places each
design's test in an existing file; where the evidence is on the wire, the
spec format replaces that location for the wire half.

### The 58 partials of slice 4

- MQTT 5.0 (27): `1.5.4-1`, `2.1.3-1`, `2.2.2-1`, `3.1.2-2`, `3.1.2-8`,
  `3.1.2-9`, `3.1.4-1`, `3.2.2-1`, `3.2.2-8`, `3.2.2-12`, `3.3.1-6`,
  `3.3.1-11`, `3.3.1-12`, `3.3.1-13`, `3.3.2-1`, `3.3.2-2`, `3.3.2-3`,
  `3.3.2-4`, `3.3.2-20`, `3.5.2-1`, `3.6.1-1`, `3.7.2-1`, `3.14.2-1`,
  `4.7.0-1`, `4.7.3-2`, `4.7.3-3`, `4.7.3-4`.
- MQTT 3.1.1 (31): `1.5.3-1`, `1.5.3-2`, `1.5.3-3`, `2.2.2-1`, `2.2.2-2`,
  `2.3.1-1`, `3.1.2-2`, `3.1.2-11`, `3.1.2-13`, `3.1.2-15`, `3.1.3-5`,
  `3.1.3-8`, `3.1.3-9`, `3.1.4-4`, `3.2.0-1`, `3.2.2-5`, `3.3.1-5`,
  `3.3.1-8`, `3.3.1-10`, `3.3.2-3`, `3.3.4-1`, `3.6.1-1`, `3.8.4-3`,
  `3.9.3-2`, `3.12.4-1`, `3.14.4-3`, `4.3.2-2`, `4.7.1-1`, `4.7.3-3`,
  `4.7.3-4`, `4.8.0-1`.

The missing case of each is in the annex, Part A.

### Statements a wire witness cannot settle

From the designer's analysis; the evidence each class needs in addition.

| Class | Examples | Why a socket test is not enough | Further evidence |
| - | - | - | - |
| Atomicity across a crash | `3.1.2-5`, `3.3.1-5`, `4.1.0-1`, `4.3.3-6`, `4.4.0-1` | A harness `restart` is a clean stop and reopen, not a cut transaction | Killed campaigns (`tools/run_killed_campaign.sh`) judged by the oracle; the loop mutants |
| Order under a stalled commit, sharding or takeover | `4.6.0-2/4/5/6` | A socket cannot stall commit 1 while commit 2 finishes | The runtime barrier tests today; Lot 14's schedules and trace checks |
| Properties of every reachable state | `2.2.1-4` (no reuse of an in-flight identifier), `3.3.4-9` (Receive Maximum) | A finite scenario samples sequences | Kani (`proofs/credits/`), the TLA+ models (`models/pi-reuse`, `models/transport-credit`, `models/flow-pressure`) |
| Bounds the profile does not admit | `4.7.3-3` (65,535-byte names; the codec's topic limit is lower) | The broker refuses the input before the rule applies | Codec and topic boundary tests with unconstrained bounds |
| Exact deadlines | Keep Alive 1.5×, Message Expiry at the deadline | Wall-clock tests must bucket times | Core tests on logical time; Lot 14's simulated clock |

Such a row may still be `direct` for the part a witness settles; its note
names the evidence of the other part.

## Traps

- **A timeout is not an observation.** A read that times out never counts
  as the absence of a forbidden packet or as a clean close; use a handshake,
  a later positive marker or a durable-state fence.
- **MQTT 3.1.1 rows** cite MQTT 5.0 tests only where the deciding code is
  shared, and say so (register guide). Where the runtime has a 3.1.1
  branch of its own, the witness runs at level 4.
- **One build slot.** On the Pi, baseline and mutant builds run one at a
  time; the mutant loop is the long pole of every slice.
- **Deferred.** A shadow proxy that mirrors live Mosquitto traffic to
  mqttiumd was proposed; it waits until recorded transcripts replay
  reliably.
- A witness that finds a product defect makes the row `open`; the failing
  test is committed first, then the fix (`../../AGENTS.md`, "Evidence").

## Reception

- The four checks of `../../AGENTS.md`, and `cargo test -p mqttiumd
  --features test-hooks --locked` for runtime witnesses.
- `python3 mqttiumd/conformance/check.py --check` from the repository
  root, and the checker and runner selftests.
- For each certified row: the receipt of its baseline pass and of its
  mutant's failure at the named assertion, on the revision proposed.
- The report gives the counts before and after by grade and version, the
  rows still partial with their missing case, the defects found, and the
  measured cost of the mutation runs.
