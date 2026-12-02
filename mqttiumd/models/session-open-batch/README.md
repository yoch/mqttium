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

## Questions

- Does concurrent opening ever exceed `Capacity` or cause an unexpected
  `SessionCapacityExceeded` refusal inside a batch? (`CapacityRespected`,
  `NoUnexpectedBatchRefusal`)
- Can two flights for the same `client_id` ever overlap?
  (`AtMostOneFlightPerClient`)
- Can an exclusive lifecycle transition (`Close`, `Detach`, `Expire`, takeover,
  or destructive `CleanStart`) ever overlap another flight?
  (`NoExclusiveOverlap`)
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
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `SubmitBatchOpen` | `Owner::plan_session_open` (batchable fresh/non-destructive open) | `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives` |
| `SubmitExclusiveOpen` | `Owner::plan_session_open` (exclusive takeover / destructive clean-start / at-capacity open) | `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives` |
| `SubmitExclusiveClose` | `Owner::plan_session_end`, `Owner::plan_session_detach`, `Owner::plan_session_expire` | `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives` |
| `GroupCommitBatch` | `writer.rs` batching consecutive `ControlRequest::Lifecycle(Persist)` via `StoreBackend::apply_group`; unanswered: `SqliteStore::apply_group` answering `PendingOrUnknown` for a durable commit | `burst_of_distinct_session_opens_batches_into_fewer_log_commits`, `a_fresh_open_at_capacity_and_a_detached_resume_are_one_log_group_of_two_records` (mixed at-capacity group, a replay), `at_capacity_fresh_open_and_detached_resume_share_one_log_group` (its wire answers and reopen), `a_mixed_open_group_whose_durable_commit_returns_an_error_is_resolved_from_its_receipts` (unanswered) |
| `GroupRollback` | `SqliteStore::apply_group` whose transaction rolls back, every member answered `PendingOrUnknown` | none deterministic (sidecar, `not_replayed`) |
| `CommitExclusive` | `writer.rs` `control_response` single exclusive lifecycle commit | `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives` |
| `TimeoutAndResolve` | `Owner::plan_session_deadline` emitting `ResolveAndFence` | `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives`, `a_mixed_batch_answered_unknown_is_resolved_from_each_receipt` |
| `ResolveIndeterminate` | store `resolve_and_fence` answering from the receipt, or fencing; `Owner::plan_session_result` applying it | `a_mixed_open_group_whose_durable_commit_returns_an_error_is_resolved_from_its_receipts` (store), `a_mixed_batch_answered_unknown_is_resolved_from_each_receipt` (owner) |
| `ApplyResult` | `Owner::plan_session_result`, `Owner::apply_session` | `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives` |
| `Done` | quiescent state (`flights = {}`) | `burst_of_distinct_session_opens_batches_into_fewer_log_commits` |
