# Missions of the first wave

Lot L0 is the base. The first wave runs five lots in parallel from it: L1,
L2, L3, L5 and L6. Lot L4 integrates L1, L2 and L3 afterwards; L7, L8 and
L9 follow (DEM-024). Each lot has its own mission file here.

A mission states what a lot delivers and how it is received. It does not
replace the specification: `../spec/README.md` and the decision records
come first, and `../reception/open-conditions.md` lists what each lot must
close.

## Base

| | |
| - | - |
| Base branch | `main` |
| Integrated revision | `874f298b4de7c3a13006cb1ff767dfb09e4031ac`, the merge of PR yoch/mqttium#647 (lot L0, with the amended record 0009) |
| Contract digest | `sha256:7a869371e38d0bd344e49bf8928905ef0d59cebe932f7df3ce0cb2530bfb47cb`, as `validate` prints it on that revision |
| Contract digest on the integration branch | `sha256:880b0f581567526780da13b4ea66b29e43d32bb781fbeb64c300f4644e8f8c67` for typed read/control failure evidence, bounded result contexts and durable_reads_complete (record 0021, proposed). Previously: `sha256:d2f238ea6214fec13ad9fcf6c324c609eadd408be695bc15101822167a0cfe0b` for the transaction-point catalogue and assertion (record 0020, proposed); `sha256:5ab94255d91bfce1d53d18279399c9b8dc055a6e017bfa334941593808cf51a5` since the catalogue has the assertion `broker_killed_for_real` (record 0019; 15 November 2026); `sha256:d75c7e15…0b0c` with the record `BrokerKilled` and the member that says where the broker ran, before the assertion. Before it: `sha256:99640db7…36f7` since record 0009 states the replacement of a box at once (finding R2 of the second audit; the register carries the digest of the record). Before it: `sha256:bc6ed7fd…d15e` since a scenario may state a permanent delay (record 0018). Before it: `sha256:4396ee07…c67a`, the digest the second audit examined, since the run manifest may tie its binary to the source it was rebuilt from (`artifact.built_from`, record 0017; `sha256:ca2384c6…fd35` before the description of the member was completed). Before it in the second wave: `sha256:213dbae9…e1ae` when the assertions separated order from cause, a parent of a record of the bench ordering, and never causing, in the product; `sha256:7ded2dfb…11a7` with the record `StepBlocked`, the assertion `scenario_reaches_its_end`, the outcome `Violation` and the refusal of a fence fault that names an unselected command; `sha256:671b03c3…f85a` when the description of `refusal_carries_the_reason_of_its_rejection` said what it compares; `sha256:4b216f22…6e08` when the manifest gained the optional identities of the oracle and of the generators; `sha256:54975bb0…e652` with the corrections of findings K1 and F5 and the scenario P1-02b (records of the hand-over of a result and of the opening of an epoch, the assertions `one_grant_per_opened_epoch` and `terminal_knowledge_never_regresses`, the step `LeaveBarrier`). It was `sha256:5fe5d83f…cca2` at the end of the first wave. The digest above is the one every lot started from |

Every lot starts from the integrated revision. The commit that records it
here differs from it by this file only, and changes no contract. Every lot
names the revision it started from, and the contract digest it was
verified against, in its report.

## Before the wave starts

1. Lot L0 is received and merged into `main`. Done.
2. Decision record 0009 (creation authority for owners and effect boxes)
   is accepted. Done, with amendments.
3. The integrated revision and the contract digest are recorded above.
   Done.

## Organisation

One session and one branch per lot, and an integrator. The integrator
writes no lot: it merges contract changes one at a time, keeps the shared
files, reviews the code of each lot and receives it on the revision
actually proposed.

Each session starts with the interface the others wait for, then the
implementations continue in parallel:

| Lot | First deliverable | Coordination |
| - | - | - |
| L1 | Creation and retirement by `OwnerAuthority` and their tests; its constructor after the permit of L2 is merged | With L2 on the opening and the hand-over; with L6 on credits |
| L2 | The contract of opening an epoch: durable states and results | With L1 for the authority; with L3 before the snapshots are fixed |
| L3 | The store snapshot and trace formats, the steps of P1-02b, the first registry rules L1 needs | Gives the formats to L2 and the rules to L1; the oracle stays independent |
| L5 | The extension of the TLC runner, then M1a and its configurations | Needs no Rust implementation to advance |
| L6 | The preflight, the credits types and the real `release_if_current` with its tests | Gives the interface to L1 early, then continues the proof |

Small contract changes are merged one at a time. The lots they affect
then take the new base and run again the checks it touches. The core and
the store do not wait for the proofs to end; their interfaces must not
drift apart meanwhile.

## Second wave: the audit of the first wave and lot L4

The audit of the first wave (head `0daf0eb`) found seven defects that
the tests of the lots did not show. Each is corrected by the lot that
owns the file, test first, while lot L4 builds the runner. The findings
and their reception criteria are in
[open-conditions](../reception/open-conditions.md), section "Audit of the
first wave". The priority of the wave is a first S0 campaign really
executed by the runner of lot L4, then a first slice of the SQLite store
(lot L7).

| Session | Work |
| - | - |
| L1, core | F3, progress of resolutions; F4, one owner per box; what the composition of L4 needs from the core |
| L2, store | F1, receipts of a release; F6, result budget; both as contract tests of `DurableStore` |
| L3, oracle | F2, integrity of snapshots; K1, provenance of a result; F5, one causal order |
| L4, runner | [L4](L4-bench-runner.md): the runner, the scenarios, the collection, the campaign directories |
| Integrator | Interfaces between the four, shared files, reception of each change and of the final revision |

The rules of the first wave hold: one owner per shared file, a contract
change as a short chain with the digest before and after, merged one at
a time, taken by the others through the integration branch.

## Tools

`tools/install-tools.sh` installs the proof, model and fuzzing tools at
pinned versions: Kani and Verus for L6, the TLC jar for L5, cargo-fuzz for
L8, cargo-deny. A session that starts a lot runs it for the tools it needs
and names the versions in its report. Changing a pinned version changes the
evidence the tool produces and goes through the integration owner. The
presence check accepts a tool only when the command that `PATH` selects
succeeds and prints exactly the pinned version line;
`tools/test-install-tools.sh` holds the cases, and the workflow runs it.
No tool needed a change of network settings.

## Lots and what each owns

One lot per branch and per session. A lot changes only the paths it owns.

| Lot | Owns | Mission |
| - | - | - |
| L1 Inbound core | `crates/mqttiumd-core/` except `src/credits.rs`; in `crates/mqttiumd-contract/src/`: `effects.rs`, `step.rs`, `ids.rs`, `capacity.rs`, `packet.rs` | [L1](L1-inbound-core.md) |
| L2 Deterministic store | `crates/mqttiumd-lab/src/store/`, `crates/mqttiumd-lab/tests/store_*.rs`; in `crates/mqttiumd-contract/src/`: `command.rs`, `outcome.rs`, `opening.rs` | [L2](L2-deterministic-store.md) |
| L3 Oracle, traces, registry | `contracts/`, `tests/oracle/`, `tests/scenarios/`, `tests/fixtures/`, `tools/build_corpus.py`, `tools/check_schemas.py`; the validation code of `crates/mqttiumd-lab/src/` (`semantic.rs`, `schemas.rs`, `strict.rs`, `workspace.rs`, `diagnostic.rs`); in `crates/mqttiumd-lab/tests/`: `contracts.rs`, `qualifying.rs`, `requirements.rs`, `support/`, and new files named `oracle_*.rs`, `trace_*.rs`, `scenario_*.rs`, `registry_*.rs` | [L3](L3-oracle-traces-registry.md) |
| L4 Bench runner (second wave) | `crates/mqttiumd-lab/src/bench/`, the `run` command of `crates/mqttiumd-lab/src/main.rs`, `crates/mqttiumd-lab/tests/bench_*.rs`, `tests/scenarios/p1/P1-02b.json` (the vocabulary stays with L3) | [L4](L4-bench-runner.md) |
| L5 Model M1 | `models/`, the model step of the workflow | [L5](L5-model-m1.md) |
| L6 Pilot proof | `crates/mqttiumd-core/src/credits.rs`, `proofs/` | [L6](L6-pilot-proof.md) |
| L7 SQLite store (second wave) | `crates/mqttiumd-store-api/`, `crates/mqttiumd-store-sqlite/`, `tools/measure_writer.*` and its reports under `docs/reports/` | [L7](L7-sqlite-store.md); next increment: [a kill inside a transaction](L7-kill-inside-a-transaction.md) |

Shared by all, changed only through the integration owner:
`Cargo.toml`, `Cargo.lock`, `.github/workflows/mqttiumd.yml`, `AGENTS.md`,
`tools/install-tools.sh`,
`docs/decisions/`, `docs/reception/open-conditions.md`, `docs/missions/`,
`crates/mqttiumd-lab/tests/boundary.rs`,
`crates/mqttiumd-lab/tests/review_l0.rs`. In
`crates/mqttiumd-lab/src/lib.rs` and `crates/mqttiumd-core/src/lib.rs` a
lot adds the line that declares its own module and nothing else. The
remaining files of the bench (`main.rs`, `manifest.rs`, `files.rs`) wait
for lot L4.

## Interfaces between lots

| Between | Interface | Rule |
| - | - | - |
| L1 and L6 | `release_if_current` and its types, in `credits.rs` | L6 delivers the function and its unit tests first; L1 calls it and writes no second variant (DEM-024) |
| L1 and L2 | `Command`, `Recipe`, `StoreReply`, `Input`, `Effect`, `EffectSink` | Neither changes them alone; a change is a contract change |
| L1 and L2 | Opening an epoch and issuing the creation authority (record 0009) | L2 owns the contract of the opening, L1 the authority; the hand-over between them is written by both and changed by neither alone |
| L1 and L3 | The transition registry | L3 writes the rules, L1 implements them. A disagreement becomes a decision with a counterexample, never a quiet edit on either side (DEM-025) |
| L2 and L3 | Store snapshots, trace records, injection points | L3 owns the formats; L2 produces them and asks for what it needs |
| L5 and L1, L3 | Model actions against registry rules and scenario steps | L5 drafts the correspondence table; it is completed with L4 |

## Contract changes

A contract change is a change to a public type of `mqttiumd-contract`, a
public interface of `crates/mqttiumd-core/src/credits.rs`, a schema, a
catalogue, the registry, the scenario or trace format, an injection point,
or a list of `tests/boundary.rs`.

1. The lot that needs it asks the owner of the file. The owner makes the
   change apart from the rest of its lot: a short chain of commits whose
   parent is the head of the integration branch, and which holds nothing
   else (see "How a change travels").
2. The change carries a decision record when it decides something, the
   updated examples, and the rebuilt derived files
   (`python tools/build_corpus.py`).
3. Its description gives the contract digest before and after, and names
   the lots it affects.
4. The integration owner reviews the chain and merges contract changes
   one at a time into the integration branch. The other lots then take
   the new base.
5. Two lots never change the same contract file independently.

### How a change travels

A session pushes to the branch of its lot and to no other. The
integration branch is `claude/optimistic-feynman-fqh947`; it starts from
`main` and holds, in order, the contract changes that were reviewed.

1. The lot commits the change on top of the head of the integration
   branch (`git fetch origin claude/optimistic-feynman-fqh947`), not on
   top of its own lot work. Before a lot has pushed anything else, these
   are simply the first commits of its branch.
2. It makes the chain reachable from its own branch, by a merge when lot
   work already exists, pushes, and sends the integration owner the
   identifier of the last commit of the chain.
3. The integration owner reviews that commit. A finding is fixed by new
   commits on top of the chain, test first; nothing is rewritten.
4. The integration owner merges the reviewed commit into the integration
   branch and reads the checks on the result. The identifiers are kept,
   so a lot that merges the integration branch later meets its own
   commits again.
5. The other lots merge the integration branch when they need the change.
   The owner of the repository merges the integration branch into `main`.

A lot may keep pushing its own work at any time. What it builds on a
change that is not reviewed yet may have to follow a correction.

Contract changes already known:

| Change | Needed by | Made by |
| - | - | - |
| Contract of opening an epoch: durable states, results, and the permit that hands the authority over (record 0009) | L1, L4, L7 | L2, first, with L1 |
| Creation authority, built by consuming that permit; private `Outbox` constructor (record 0009) | L1, L2, L4, L7 | L1, after the change of L2 |
| A refusal of `reserve` that says a table is definitively exhausted | L1 | L1 |
| Credits types for `release_if_current` | L1, L6 | L6, first |
| Routes and capacities among the recovered facts | L1, L2 | L1, with L2 |
| Scenario steps of P1-02b: fire a deadline, release a held command, deliver a held result | L2, L4 | L3 |
| Trace records and the assertion for the provenance of broker inputs (record 0003) | L2, L4 | L3 |
| Store snapshot format | L2, L4 | L3, with L2 |
| Registry rules: the 39 uncovered cells, and the rules of record 0001 | L1 | L3 |
| Attribute and macro lists of the boundary, if a proof tool needs one | L6 | Integration owner, by decision |
| `--models-dir` option of the client's TLC runner (a change to the client's tools, travelling the same way) | L5 | L5, first |

## Independence

- The oracle role (L3) does not read `crates/mqttiumd-core/`. Its
  expectations come from the specification and from observations.
- The core role (L1) does not edit `contracts/` or `tests/oracle/`.
- The bench does not lower an assertion to make a run pass.
- A lot's report is a guide for review. The code, the outputs and the
  traces are the evidence.

## Reception

Each mission lists its criteria. For every lot:

- the four checks of `AGENTS.md` pass on the proposed revision, with the
  derived-file check and the second schema reader when contracts changed;
- the report gives the revision, the contract digest, the commands run and
  their results, what was not run, and the limits that remain;
- a defect is fixed test first: the discriminating test is committed while
  it fails;
- each control mutation is seen to fail its test, then reverted; a
  surviving mutation is reported and closed with a test;
- the open conditions the lot closes are removed from
  `../reception/open-conditions.md` in the same change;
- the integrator reviews the code of the proposed revision. A finding is a
  defect like any other: it is reproduced by a test that fails, then
  fixed, and the lot is received on the revision that holds the fix.

A lot is received on the revision actually proposed. If the content changes
afterwards, the evidence it touches is run again.

## After the validation of lot 10

- [Lot 11, optimisation](L11-optimisation.md) is the hand-over from the
  validation of lot 10 (reports 0043 to 0049).
- [Lot 11 hand-off & Lot 12 start (Herdr team)](L12-herdr-handoff.md) is the
  hand-over after Lot 11 (`perf/lot11-production-grade-and-cpu`, report
  [`0050`](../reports/0050-lot11-production-grade-and-cpu.md)) for the
  three-agent Herdr workflow (Architect, Implementation, Reviewer).

## After Lot 12: lots 13 to 18

The order below was drafted on 29 November 2026 from the positions of the
designer and the reviewer, who agreed that conformance comes first, that
deterministic schedules and trace checks against the TLA+ models come
before standalone Loom work, and that listeners, authentication, ACL,
limits and reload form one policy plane rather than five changes. The
owner has not accepted it yet.

The rule set for the CPU work on the same day: it stops when the distributed build (with
profile-guided optimisation) spends at most 1.5 times Mosquitto's CPU per
delivery on x86-64 at matched throughput, with a p99 latency guard, or
earlier if two structural experiments in a row each save less than 5 %;
the CPU gates stay on afterwards. If that build misses 1.5 times, the next
experiment is a single-owner and a threaded epoll loop on the same binary;
no lot is planned for io_uring unless a profile shows system calls
dominating.

| Lot | Subject | Mission |
| - | - | - |
| 13 | Conformance evidence: certify register rows with witnesses that a statement-scoped mutant fails | [L13](L13-conformance-evidence.md), annex [L13-annex-regrade](L13-annex-regrade.md); report [0052](../reports/0052-lot13-conformance-evidence.md) |
| 14 | Concurrency guarantees of the modes shipped (K = 0 and K >= 1): shutdown outcomes, schedules, trace checks, targeted Loom | [L14](L14-concurrency-guarantees.md) |
| 15 | One policy plane: listeners, authentication, ACL, limits and a fenced reload | [L15](L15-policy-plane.md) |
| 16 | Will parity: QoS 0 and 2, Will properties, delayed publication with its cancellation | No mission document yet |
| 17 | MQTT 5.0 routing parity: shared subscriptions, subscription identifiers, topic aliases | No mission document yet |
| 18 | WebSocket listeners, `$SYS` topics, migration from Mosquitto | No mission document yet |

The three missions were challenged by an independent reviewer on
29 November 2026 and none is started. Each names the decision records it
needs; they are the owner's to accept.

## Sequencing revised on 29 November 2026

After an external review of report
[0051](../reports/0051-lot12-cpu-below-saturation.md) and of the plan
above, the owner and the coordinator (under the owner's delegation) revised
the sequencing. The decisions themselves are in report 0051, section 11.
The missions' content is otherwise unchanged.

**First items of the next lot**, decided by the coordinator after an
independent review:

1. *Duplicate PUBLISH acknowledgement order (record 0050).* The answer of a
   duplicate PUBLISH received while the first reception of that identifier
   is unanswered keeps the first reception's place; today it takes the
   copy's (`[8, 7]` for 7, 8, then 7 again). A defect, fixed test first in
   the core: the Lot 12 witness `845fc3b7` is inverted. Record 0050 needs
   a clarifying amendment, which the owner accepts.
2. *Keyed footer of `.mlog` v2 (record 0068).* A random 128-bit per-file
   key in the header and a keyed MAC (tag of at least 96 bits) over the
   frame offset and length in place of `footer_crc`; the header verified
   before recovery may truncate; version 2 kept. Needs a revision of
   record 0068's text (the owner's) and the implementation; the MAC
   primitive must respect the store crate's dependency rules.

**Lot 13** is not run as one block. Slices 1 and 2 first: prove the gate,
and fix the wrong packet-budget citations. Slices 3 to 5 run in the
background or in waves alongside Lot 15. To evaluate in slice 1
(candidate only): mutants selectable at run time inside one test-only
build instead of one build per mutant, to remove the compile-time cost
that drives the 31–55 day estimate. The rule that a mutant must fail on
the exact assertion is unchanged.

**Lot 14.** Slices 1 and 2 now: the shard shutdown deadline (partly done
by the Lot 12 audit fix of B11) and the indeterminate SQLite opens. Slices
3 to 6 wait until the I/O ownership question and the status of the sharded
mode are settled.

**Lot 15.** The first delivery refuses a reload that would revoke an
in-flight obligation or an armed Will (R1-B and R3-B, no contract change).
The retained-message author key (R2-A, the check of the publisher's write
right) goes into schema 16 from the start, to avoid a second schema break.
A configurable Receive Maximum (slice 15.4) is a candidate to pull
forward: fixed at 8, it bounds one QoS 1 publisher to 8 / round-trip time
on a real network (400 messages/s at 20 ms), which no loopback benchmark
shows; the open issue on representative-network validation (issue 679)
covers the measurement.

**Gates on these lots.** Whether the sharded mode (`--delivery-shards K`,
record 0066) leaves "experimental" is still open; L14 and L15 size their
barrier matrices and models on K = 2, so this decision gates L14 slice 3
and L15 slice 15.0. The reactor's I/O ownership is decided in principle
(two static modes, no adaptive hand-off); the default number of I/O
threads is still open, and so is what the I/O threads are for (decoding
and encoding run on the coordinator today; report 0051, section 11).

**Measurement.** The bare-metal x86 campaign, the primary target that Lot
12 did not measure, includes durable shapes (`.mlog`, SQLite, group
commit) as well as the volatile mode.

**Open item, no lot assigned: a schema migration path.** L15 introduces
schema 16 while no migration from earlier schemas exists: a store of
another version is refused at open.

**Lots 16 to 18.** Their order (Will parity, MQTT 5.0 routing parity,
WebSocket, `$SYS` and migration) is to be re-examined by the owner after
Lot 15; WebSocket listeners are a candidate to move earlier, for adoption.

**The stop rule above** is restated as two profiles (report 0051, section
11): an efficiency profile (single-owner mode, at most 1.5x Mosquitto's CPU
per delivery at a matched rate below saturation, with a p99 guard) and a
peak-throughput profile (threaded mode, sustained peak).

## Lot 15 as run, 5 to 7 December 2026

Lot 15 was run with a different subject from mission L15, which is not
started: an idle broker without a periodic pass, CPU work on the
per-message path, a batched re-certification of the conformance register,
and an end-of-lot verification with a comparison against the lot's base.
Report [0053](../reports/0053-lot15-idle-broker-and-end-of-lot-verification.md).
The capacity line and the log checkpoint rotation it started are
left to the next lot (report 0053, section 6).

## Lot 16 as run, 8 to 19 December 2026

Lot 16 was run with a different subject from row 16 of the table above
(Will parity): hardening of what ends a connection, the broker at its
production limits, the capacity line and the log checkpoint rotation left
by Lot 15, the selection of lifecycle operations, the single-owner serving
mode as the default for a plain TCP listener, the deadlines charged to a
peer when the broker reads late, and a measurement instrument for changes
of one or two per cent.
Report [0054](../reports/0054-lot16-hardening-and-end-of-lot-verification.md).
What it leaves open is in report 0054, section 8.

## Lot 17

Mission [L17](L17-usable.md): an ordinary `mosquitto.conf` starts
unmodified and Mosquitto's own clients work against it. Records 0079 to
0084 are reserved for it; the mission says which slice holds which.
