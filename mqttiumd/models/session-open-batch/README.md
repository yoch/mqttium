# Concurrent distinct-client session opening batch

`MSessionOpenBatch` models bounded concurrent `SessionLifecycle` `Open` flights
for distinct clients committed together via `Writer::apply_group` (reserve R4 of
`docs/missions/L11-optimisation.md`, amending `LIFECYCLE_IN_FLIGHT = 1` of
ADR 0048).

Lot 14, slice 2, separated the store's durable decision from what the owner
knows. Each flight carries its receipt (`durable`: none, committed, refused,
fenced) apart from its stage. Under `Faults`, a group commit can be durable
while every answer is lost or unknown (a logged commit whose call fails,
record 0045: `PendingOrUnknown` for every member), and a group can roll
back. A flight whose answer did not come times out and is resolved by the
store: from its receipt when one exists, otherwise by a fence that makes it
certainly refused. Before Lot 14, `ResolveIndeterminate` always refused;
that is now the mutant `ResolveRefuses`, and guessing the other way is
`ResolveCommits`: both admit a wrong outcome.

Lot 14, slice 5, let a group's answers be lost one by one: under `Faults`,
any subset of the members is answered (`CommitGroup(batch, answered)`),
as replay R1 loses the answer of one open of a group of two; all or none
is a special case, and every configuration keeps its outcome. The actions
are written as parameterised operators (`SubmitBatchOpenOf(c)`,
`CommitGroup`, `TimeoutAndResolveOf(f)`, `ResolveIndeterminateOf(f)`,
`ApplyResultOf(f)`) whose existential closures are the actions of `Next`,
so that the trace check below can take the step a record names.

## Questions

- Does concurrent opening ever exceed `Capacity` or cause an unexpected
  `SessionCapacityExceeded` refusal inside a batch? (`CapacityRespected`,
  `NoUnexpectedBatchRefusal`)
- Can two flights for the same `client_id` ever overlap?
  (`AtMostOneFlightPerClient`)
- Can an exclusive lifecycle transition (`Close`, `Detach`, `Expire`, takeover,
  or destructive `CleanStart`) ever overlap another flight?
  (`NoExclusiveOverlap`. The rule of the design that this model describes: the
  broker has no exclusive transition any more, `../lifecycle-batch/`.)
- Once all flights settle, does the owner's session set always equal the store's?
  (`OwnerStoreConsistentWhenIdle`)
- Are multiple distinct opens actually committed together in one `apply_group`?
  (`NeverBatched` violated in `reach-batch`)
- Does what the owner knows of a flight ever contradict the store's decision,
  when answers are lost and a flight is resolved after its deadline?
  (`KnowledgeMatchesDecision`)
- Is the mixed at-capacity group committed while every answer is lost in the
  model, and is a rolled-back member resolved? (`NeverMixedBatchUnanswered`
  violated in `reach-mixed-unanswered`, `NeverRollbackResolved` violated in
  `reach-rollback-resolved`)

## Configurations

| Configuration | Mutation | Expected |
| - | - | - |
| `safety` | `none`, `Faults`, 3 clients, capacity 2, max 2 concurrent | all safety invariants hold |
| `reach-batch` | `none` | `NeverBatched` violated (batch >= 2 reachable) |
| `reach-mixed-capacity` | `none` | `NeverMixedCapacityBatch` violated (at-capacity refusal + detached resume in one batch reachable) |
| `reach-mixed-unanswered` | `none`, `Faults` | `NeverMixedBatchUnanswered` violated (that group durable, every answer lost) |
| `reach-rollback-resolved` | `none`, `Faults` | `NeverRollbackResolved` violated (a rolled-back member fenced and refused) |
| `mut-same-client` | `AllowSameClient` | `AtMostOneFlightPerClient` violated |
| `mut-no-capacity` | `NoCapacityGuard` | `NoUnexpectedBatchRefusal` violated |
| `mut-exclusive-overlap` | `AllowExclusiveOverlap` | `NoExclusiveOverlap` violated |
| `mut-resolve-refuses` | `ResolveRefuses`, `Faults` (the model before Lot 14) | `KnowledgeMatchesDecision` violated |
| `mut-resolve-commits` | `ResolveCommits`, `Faults` | `KnowledgeMatchesDecision` violated |

Without `Faults` every answer arrives, as before Lot 14; the configurations
of that time keep it.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/session-open-batch
python -B models/test_check_trace.py           # the trace checker's selftests
python -B models/check_trace.py --record       # record R1's traces again and judge them
```

## Trace check

Lot 14, slice 5 (ADR 0072 §4), the second family of `models/check_trace.py`
after `shard-stop`, with the same mechanism: records emitted under the
test-only feature `model-trace` (`src/model_trace.rs`), one thread, the
recorded order followed, two TLC runs (legality without coverage, then
coverage) on the trace specification `trace/MSessionOpenBatchTrace.tla`,
five verdicts.

**What it establishes, and only that.** The recorded run of replay R1
(`runtime_tests/replay/r1.rs`, K = 0 on SQLite: two fresh opens committed
in one writer group, the answer of A's lost, A resolved from its receipt)
and the recorded run of its refused control (A withheld from the group,
never executed, fenced and refused), each in the order its steps were
recorded, are executions of MSessionOpenBatch that consume every record,
match every observation listed below, keep the model's safety invariants
(`KnowledgeMatchesDecision` among them) and end settled in the observed
state (no flight; the owner's and the store's sessions as read), and each
witnesses its mandatory actions. R1 under the runtime mutant that applies
an undecided answer as a refusal (`UNDECIDED_LIFECYCLE_AS_REFUSED`) is
refused by the model itself, with coverage disabled: the owner applies a
refusal of an open whose durable receipt, read from the store, is a
commit. Nothing is established about another schedule, run or branch.

`--record` runs `r1_records_a_trace_of_the_session_open_batch_family`,
`r1_records_the_trace_of_the_refused_control` and
`r1_records_the_trace_of_an_undecided_open_taken_as_refused`, requires each
fixture, by its file name, to be of its family and run (replay, fault,
planted defect) and to get its verdict (`accepted`, `accepted`,
`model-refused`), and the traces identical to the kept `trace/*.ndjson`.

**Scope and initial state.** Two clients (`r1-a`, `r1-b`), the product's
capacity (`Capacities::sessions`, 4096 by default) and the owner's
`MAX_CONCURRENT_SESSION_OPENS` (32), SQLite, from the replay's
`trace-begin` (the coordinator listening, the store fresh: `Init`) to its
`trace-settled` (no open left undecided, read before the stop). TLC runs
with `Faults = TRUE` and no mutation. The header names the run (`replay`,
`fault`: `lose-answer` or `withhold`, `planted`: `none` or
`undecided-as-refused`) and must be one of the three kept runs; it also
names the submitting clients in order (`clients`), the owner of their
operations (`owner`, 0) and the client whose answer the fault loses or
withholds (`fault_client`, `r1-a`).

**Identities.** An operation is recorded as
`<incarnation>:<owner>:<epoch>:<sequence>`, the store's random incarnation
numbered in order of appearance on the recording thread; a client by its
client id; a session by its id. Each number must be a canonical decimal
integer of at most 64 bits (no sign, no leading zero), so that one
identity has one spelling. Before anything is numbered, every operation
must be of the store's incarnation and last opened epoch, which `Settled`
records (read from the store), and of the scope's owner (0, the
coordinator), and every client one of the scope's: anything else is
refused before TLC. The checker then numbers clients in the scope's
order, operations and sessions in order of first appearance; a
submission takes `next_op`, and every other record is matched to the
flight of its operation's number: an operation never submitted matches
no flight.

**Records and their linearisation points.**

| Record | Actor | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `SubmitOpen` | coordinator | `Sink::submit_lifecycle`, the Persist of a session open taken by the control lane | `SubmitBatchOpenOf(c)`; only a fresh batch-safe open (a resume or an exclusive open is refused, not accepted) | operation, client, `creates` (the recipe names no expected session), `member` (the coordinator's session cache), `sessions` (its size), `capacity`, `close_followup` (no Will, expiry on disconnect) |
| `GroupTaken` | writer | the writer's turn, the lifecycle commands it took from the coordinator's lane for one store call, before a test fault takes one out (and `control_response` for an open served alone) | a stutter: every member submitted, in submission order; the group's members are then each committed in its `GroupCommit` or withheld from it | the members in lane order |
| `GroupCommit` | writer | `commit_pass` once the store answered the group (and `control_response` for an open served alone) | `CommitGroup(batch, answered)` of exactly the flights named; which were answered is chosen by TLC and decided by the owner's later records | the members in lane order (required in submission order), each member's durable receipt read from the store after the commit (`DurableStore::established`), the store's sessions (`snapshot`), each as its client, session id and opening operation, which must be the member the group committed for that client |
| `Withheld` | writer | `lifecycle_answered` (the test fault `withhold`) | a stutter: the flight undecided and unanswered; only an open of the group the writer took last, once | operation, its receipt read from the store (none) |
| `Answer` | writer | the writer's turn, where the owner's lane accepted an answer of a lifecycle command, on its first try or a later one after a full lane | a stutter. An operation's first answer, once, in the order the writer took the operations: unknown only for the fault's client and then unanswered in the model, known equal to the owner's knowledge in the model. Otherwise the answer of a resolution served | operation and reply of the response the lane took (a lost answer reads unknown) |
| `OwnerResult` | coordinator | `Runtime::drain_inputs`, the owner's step of a store result of an open it holds, applied | a known reply: `ApplyResultOf(f)`, the reply equal to the owner's knowledge in the model; unknown: a stutter, the flight unanswered | operation, the reply the owner stepped (after the runtime received it), whether the operation is still in flight, the owner's session count (`session_status`) |
| `ResolveAsk` | coordinator | `Sink::submit_lifecycle`, a `ResolveAndFence` taken by the control lane | `TimeoutAndResolveOf(f)`, only after that operation's answer was read unknown | operation |
| `Resolve` | writer | `control_response`, a lifecycle `ResolveAndFence` answered | `ResolveIndeterminateOf(f)` | operation, its receipt before and after (read from the store), the outcome replied, the store's sessions |
| `Settled` | coordinator | the replay's `trace-settled`, the last record | a stutter: no flight left | the owner's sessions (the coordinator's cache) and count, whether an open is pending, the store's sessions and incarnation read from its file on a read-only connection (`SqliteStore::inspect`); each session as its client, session id and opening operation. The owner's bindings must equal the store's, each opened by the operation whose commit the owner applied; a client keeps the session id it was first seen with. It is the only record of its label |

The durable receipt and the delivered reply are read apart, from the
store and where the owner steps it, and compared with the model
separately: the receipt with the flight's `durable`, the reply with the
owner's `stage`. Causes: the writer takes submitted opens for one store
call (`GroupTaken`); each is then decided in that group's commit or
withheld from it, once; its first answer is taken by the owner's lane
once, in the order the writer took the opens (`Answer`), and each
resolution served gives one more; the owner steps a result only when an
answer of that operation is pending, and every answer is stepped by the
end. The stutters named in the table are the only ones. `SubmitOther`
(another lifecycle command), `GroupTakenOther` (a group of another
command) and `GroupCommitOther` (a commit of another command, or of opens
not in one transaction) are emitted but refused as unsupported.

**Mandatory actions.** R1: `SubmitBatchOpen`, `GroupCommitBatch`, a group
of two (`BatchOfTwo`), a committed member whose answer did not come
(`CommitUnanswered`), `TimeoutAndResolve`, a resolution from a receipt
(`ResolveFromReceipt`), `ApplyCommitted`. The control: `SubmitBatchOpen`,
`GroupCommitBatch`, `TimeoutAndResolve`, a resolution by a fence
(`ResolveFence`), `ApplyCommitted`, `ApplyRefused`.

`models/test_check_trace.py` (class `SessionOpenBatch`) shows, on R1 and
on the control, every observation of every record deleted (refused before
TLC) and corrupted to another value of its type (refused by the model),
every record dropped (refused by the model, the last as truncated), an
answer stepped before the writer gave it, a resolution before it was
asked, a reply applied before the commit, two records exchanged in the
emission order only, truncated traces, operations never submitted or of
another incarnation, a third client, every value of the header's scope
changed or of another JSON type, two runs mixed, a resume, unsupported
labels, the planted run refused by the model without coverage, R1 with
A's answer delivered and R1 named as the control refused for coverage
only, and a timed-out TLC inconclusive. Class `ThirdAudit` refuses the
traces an audit found accepted: B's answer lost instead of A's, a
withheld open answered twice, a copy of R1 installed as the control,
crossed session bindings, an operation of a foreign incarnation, and a
second `Settled`; class `FourthAudit` refuses A withheld before B was
submitted, the writer's answers out of the order it took the opens, an
operation of another owner, non-canonical operation and session ids, and
another second client.

**Not covered.** Exclusive opens, resumes, takeovers, closes, detaches
and expiries; `GroupRollback` (no replay); a resolution asked at a
deadline (R1b) and the log store's mixed group (`log_group.rs`); the
CONNACK sent to the client (the replay asserts it, the trace does not);
real-thread runs.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `SubmitBatchOpen` | `Owner::plan_session_open` (batchable fresh/non-destructive open) | `concurrent_distinct_opens_pipeline_and_serialize_conflicts` |
| `SubmitExclusiveOpen` | `Owner::plan_session_open` (exclusive takeover / destructive clean-start / at-capacity open) | `concurrent_distinct_opens_pipeline_and_serialize_conflicts` |
| `SubmitExclusiveClose` | `Owner::plan_session_end`, `Owner::plan_session_detach`, `Owner::plan_session_expire` | `concurrent_distinct_opens_pipeline_and_serialize_conflicts` |
| `GroupCommitBatch` | `writer.rs` batching consecutive `ControlRequest::Lifecycle(Persist)` via `StoreBackend::apply_group`; unanswered: `SqliteStore::apply_group` answering `PendingOrUnknown` for a durable commit, or one member's answer lost (replay R1) | `burst_of_distinct_session_opens_batches_into_fewer_log_commits`, `a_fresh_open_at_capacity_and_a_detached_resume_are_one_log_group_of_two_records` (mixed at-capacity group, a replay), `at_capacity_fresh_open_and_detached_resume_share_one_log_group` (its wire answers and reopen), `a_mixed_open_group_whose_durable_commit_returns_an_error_is_resolved_from_its_receipts` (unanswered), `r1_a_lost_open_answer_of_a_group_is_resolved_from_its_own_receipt` (one answer lost, a replay) |
| `GroupRollback` | `SqliteStore::apply_group` whose transaction rolls back, every member answered `PendingOrUnknown` | none deterministic (sidecar, `not_replayed`) |
| `CommitExclusive` | `writer.rs` `control_response` single exclusive lifecycle commit | `concurrent_distinct_opens_pipeline_and_serialize_conflicts` |
| `TimeoutAndResolve` | `Owner::plan_session_deadline` emitting `ResolveAndFence` | `concurrent_distinct_opens_pipeline_and_serialize_conflicts`, `a_mixed_batch_answered_unknown_is_resolved_from_each_receipt` |
| `ResolveIndeterminate` | store `resolve_and_fence` answering from the receipt, or fencing; `Owner::plan_session_result` applying it | `a_mixed_open_group_whose_durable_commit_returns_an_error_is_resolved_from_its_receipts` (store), `a_mixed_batch_answered_unknown_is_resolved_from_each_receipt` (owner) |
| `ApplyResult` | `Owner::plan_session_result`, `Owner::apply_session` | `concurrent_distinct_opens_pipeline_and_serialize_conflicts` |
| `Done` | quiescent state (`flights = {}`) | `burst_of_distinct_session_opens_batches_into_fewer_log_commits` |
