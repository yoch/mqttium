# Group commit in the log store

MGroupCommit follows one ordered call of `LogStore::apply_group` in
`crates/mqttiumd-store-volatile/src/log.rs` and the writer releasing its answers.
The unit of atomicity is a frame. A call split by `LogStore::apply_in_two`
can leave the first frame alone. Both halves return before the writer releases
any answers. A retained replay dependency, conflicting identities or the
encoded byte limit can force a split. Purge fencing can require single calls.

## Scope

Two or three positions in the standalone checks, five in R3. Split is zero
for a single group or the last position of the first part. The split check
uses two singletons with distinct or repeated identities. Recursion, the choice of cut, buffer limits, volatile
mode, lane selection and frame encoding are outside this model.
An operation repeats the identical command. Settled receipts start applied.
The plan abstracts stable command inputs and guard outcomes. A conflict is
refused if operation one has already applied, so reversing the order changes
the outcome. A refusal writes its receipt. No room represents an undecided member discovered during application.
The preflight shortcut is represented by settled operations. Other causes of
a read-only answer and changes in available capacity are outside scope.
The model assumes these predicates replay deterministically, including the
store's recorded replay choices. It does not derive them from MQTT rows.

At sync the model computes the recoverable state from the frame, independently
of the live member loop. This is a projection, not another write.
On a kill the loop's partial results disappear. A complete uncertain tail
may survive or disappear. A failed cut is superseded by the next append.
The model checks one kill and a reconciliation per unanswered position.
A retry or fence is a separate successful store call. The model does not
inject a second kill into that call. [Log boundary](../log-boundary/README.md)
checks file names, cuts, seals, checkpoint installation and repeated restarts,
treating each frame as one operation. Here the question is what its members do.

## Correspondence

Paths under `crates/mqttiumd-store-volatile/tests/engine/` unless specified.
The writer tests are in `crates/mqttiumd/tests/writer_group_kill.rs`.

| Model action | Store or writer step | Replay |
| --- | --- | --- |
| `WorkerStep`, `Begin`, `Encode` | Enter apply_group and filter with command_needs_no_write on the incoming state | group.rs, `an_operation_presented_twice_in_one_group_is_decided_once` |
| `WriteFrame`, `SyncFrame` | flush_prepared_frame writes and syncs before the first live decision | kills.rs, `a_killed_process_leaves_all_of_a_command_or_nothing` |
| `SyncFails`, `CutFrame` | rollback_wal_to and the failing-medium probe | faults.rs, `messages_are_decided_once`, `openings_are_decided_once` |
| `Member` | apply or apply_ruled in order, compared with replay_frame_body | group.rs, `a_refused_member_is_recorded_and_its_neighbours_still_apply`, `claims_finishes_and_subscription_changes_see_the_earlier_members` |
| `Decide` | Cut a no-write frame, continue a split or return all results | group.rs, `a_member_without_a_receipt_slot_is_unknown_inside_a_group_too` covers an undecided member. The split kill is model only. |
| `Release`, `Finish` | Writer publishes in lane order after the call | writer, `a_worker_killed_after_one_answer_of_its_group_left_every_member` |
| `Crash` | Reopen the surviving frame prefix | writer, `a_worker_killed_before_any_answer_of_its_group_left_every_member` and kills.rs |
| `Resolve`, `Represent` | resolve_and_fence or resubmit by identity | group.rs, `a_group_on_a_failing_medium_leaves_nothing_and_says_nothing_certain`, `a_committed_group_whose_answers_were_lost_is_found_again_by_identity` |

## Checks

GroupAtomic compares replay with the ordered fold of surviving positions
before reconciliation. ReplayAgrees compares live answers and completed
state to replay. AckAfterCommit checks published decisions. FailureUnknown
keeps failed writes uncertain. ReconciledFromDisk and NoSecondEffect check
the caller's later knowledge and count fresh applications. RefusalIsolated
checks the refused operation's own receipt. Weak fairness of the worker
gives EveryMemberAnswered unless killed. There is no fairness of storage.

| Planted change | First distinguishing sequence | Expected violation |
| --- | --- | --- |
| Early | Release a positive answer at append | AckAfterCommit |
| Prefix | Keep a whole uncertain frame but replay only its first member | GroupAtomic |
| Reverse | Apply the first open then a conflicting open, replay backwards | ReplayAgrees |
| SkipRefusal | Report a rejection without recording it in memory | RefusalIsolated |
| Certain | Assert rejection after a failed sync | FailureUnknown |
| Forget | Recover a frame after an unsuccessful cut and apply its operation again | NoSecondEffect |

Reach configurations require a mixed result, recognition within the frame,
an entirely settled call, a no-write cut, a failed write, a kill between
releases, a recovered uncertain commit recognised on retry or resolution,
a fence after failure and a kill between split parts.

## Trace check

The kept R3 records use the historical storage label `sqlite` and group bound 64. They expose the
call boundary, not the internal mechanism. StoreCall opens the only window
for hidden steps. The coverage run requires encoding, append, sync, acceptance,
recognition, refusal and completion inside it. StoreReturned checks every
answer, write bit and receipt. Release and Received follow the owner lane.
Reopened checks decisions and the sessions opened by each operation.
The ordinary trace must be accepted and r3-answer-before-commit must fail
even without mandatory coverage. The hidden sync is a legal explanation
of the observations, not evidence of a particular system call.
