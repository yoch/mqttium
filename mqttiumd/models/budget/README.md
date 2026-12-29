# Stored-message budget and read-only limit-change opening

`MStoredBudget` is a finite specification model for records 0032, 0034, 0037, 0048, 0055, and 0075. It models the content-inclusive stored-message budget (`payload + topic + properties + overhead`) and `max_stored_messages` reference limit with two shares: ordinary messages compare against `7/8`, arming a Will compares against `1/8` and against the whole, and the message a fired Will becomes compares against the whole only. Because a fired Will takes the place its armed Will already held, a client cut by the network whose `CONNECT` waits for its pending Will (record 0037) always comes back and drains its queue even when the store is full of bytes or references, the whole is never passed across repeated cuts and returns, and an opening under the same limits accepts every store a run can make. It also models the universal capacity rule, read-only `fit_check`, and crash-safe append-only log opening with half-done `.mlog.next` rotation, valid trailing unreceipted frames, SQLite WAL checkpointing before sidecar removal, and `R_lim = R2 + 1`.

```bash
# Repository root, with the pinned tools:
python tools/formal/run_tlc.py --models-dir mqttiumd/models/budget --list
python tools/formal/run_tlc.py --models-dir mqttiumd/models/budget
cd mqttiumd
python models/check_models.py
```

## Expected outcomes

| Configuration | Expected result |
| - | - |
| `repaired-budget-ops` | Exact telescoping identity (`BudgetExact`), sub-caps (`SubCapsHold`), whole-budget bound (`SumWithinBudget`), same-limits opening acceptance (`SameLimitsOpenAccepts`), Will arming and firing, smaller retained replacement, and reference finishes pass. |
| `repaired-will-bytes` | Queue fills `7/8` of `stored_budget`; across repeated cuts and returns with the record 0037 `CONNECT` wait, the whole is never passed (`SumWithinBudget`), every store opens under the same limits (`SameLimitsOpenAccepts`), and the cut client always comes back and drains (`ClientDrains`). |
| `repaired-will-refs` | Same cut-and-return proof when the client's queue fills `7/8` of `max_stored_messages` references instead of bytes (`SumWithinBudget`, `SameLimitsOpenAccepts`, `ClientDrains`). |
| `repaired-open-raise` | Half-done `.mlog.next` rotation with accepted and capacity-refused commands survives crashes at every opening step and opens under raised limits or changed `(M, E)`. |
| `repaired-open-noreceipt` | Valid trailing unreceipted frame at `R2 = C` stays rejected across crashes at every opening step when limits are raised because `R_lim = R2 + 1`. |
| `repaired-open-lower` | Lowered explicit limits refuse without changing disk content (`RefusedOpenWritesNothing`), and a subsequent valid open succeeds. The same limits with raised `(M, E)` refuse nothing (`SameSizeOpens`): the store opens above its budget and drains downward (`CalculatedDrainsDown`). |
| `repaired-open-calculated` | Lowered calculated budget opens without refusal, preserves every acknowledged message, and drains strictly downward (`CalculatedDrainsDown`). |
| `repaired-open-sqlite-wal` | Crashed SQLite database with uncheckpointed `-wal` opened in log mode under a limit change checkpoints `-wal` before sidecar removal, preserving every acknowledged message across crashes. |
| `repaired-replays` | Two sessions with up to two replays each, in pages of one or two topics, and other clients that fill the store: the counters are those of the tables, cursors included (`BudgetExact`), only the first replay of a session has a cursor (`OneCursorEach`), and each session passes the limits by one copy and one cursor at most (`OneCopyAndOneCursorAbove`). |
| `repaired-replays-expiry` | The same with one session, whose copies may expire: they count until the sweep has removed them. |
| `reach-two-sessions-above` | Two sessions pass the limits at the same time, each by the longest copy and the longest cursor: the bound is reached. |
| `reach-cut-full-bytes` | Reaches a cut client whose Will fired above `7/8` bytes, reconnected past the record 0037 wait, and drained its queue (`NoCutFullBytesWitness`). |
| `reach-cut-full-refs` | Reaches a cut client whose Will fired above `7/8` references, reconnected past the record 0037 wait, and drained its queue (`NoCutFullRefsWitness`). |
| `mut-fire-against-messages-share` | Comparing a fired Will against the `7/8` messages share deadlocks a cut client waiting on its pending Will under record 0037, violating `ClientDrains`. |
| `mut-arm-not-against-whole` | Skipping the whole-budget check when arming a Will allows repeated cuts and returns to exceed `stored_budget`, violating `SumWithinBudget`. |
| `mut-opening-against-messages-share` | Checking opening against the `7/8` messages share refuses a valid store left above `7/8` by fired Wills under the same limits, violating `SameLimitsOpenAccepts`. |
| `mut-replay-under-new-limits` | Replaying `.mlog` under raised limits instead of `meta` limits violates `NoRefusedAccepted`. |
| `mut-rotation-after-image` | Finishing `.mlog.next` rotation after writing the new limit image violates `NeverCorrupt` on crash. |
| `mut-rlim-equals-r2` | Stamping the limit-change image at `R_lim = R2` instead of `R2 + 1` violates `NoRefusedAccepted` when a crash precedes fresh `.mlog` creation. |
| `mut-refused-open-writes` | Modifying disk content before `fit_check` refuses violates `RefusedOpenWritesNothing`. |
| `mut-compares-what-counts-more` | Comparing the budgets under the same size because `(M, E)` changed refuses a store that nobody gave less to, violating `SameSizeOpens`. |
| `mut-skip-wal-checkpoint` | Skipping the SQLite WAL checkpoint before sidecar removal violates `AckedSurvivesCrash`. |
| `mut-last-page-keeps-the-cursor`, `mut-unsubscribe-keeps-the-cursor`, `mut-subscribe-keeps-the-cursor`, `mut-session-end-keeps-the-cursor` | The replay ends, by its last page, by an UNSUBSCRIBE, by a new SUBSCRIBE of its filter or with its session, and the text of its cursor is not given back: `BudgetExact` violated. |
| `mut-page-keeps-the-old-cursor` | A page charges the text of its new cursor and does not give back the old one: `BudgetExact` violated. |
| `mut-page-of-any-replay` | The store serves a page of a replay that is not the first of its session, which then has two cursors: `OneCopyAndOneCursorAbove` violated. |
| `mut-page-skips-expired-copies` | Above the limits the store takes a page of one copy though the session has one that has expired and is not removed yet: it passes them by two copies, `OneCopyAndOneCursorAbove` violated. |
| `mut-compares-what-is-not-raised` | The store compares the totals with the limits for an operation that raises neither, such as the claim of a copy: above the limits no copy can leave, though only what leaves brings the store down: `EveryCopyCanLeave` violated. |

### The cursor of a replay

A replay of retained messages keeps the topic that its last page stopped at. The
length of that text counts in `used_publication_bytes`, with the topics of the
stored messages, and `BudgetExact` is the check that an opening makes: it counts
the cursors of the tables too.

A full store takes a page of one copy above its limits if the session has no copy
left at all, or the replay would never go on. So each session with a replay, or
with the last copy of one, can pass the limits by one copy and one cursor: twice
the longest topic, and one reference. The store serves only the first replay of a
session, the one of the lowest cut-off, which keeps it to one cursor.

A copy that has expired takes its place until it is removed, by the next sweep at
the latest, so it stops the page as well as one that is still to be sent. If it
did not, a slow client whose messages expire would take one more copy above the
limits for each of them (`mut-page-skips-expired-copies`).

A store above its limits comes down as its copies leave, so nothing that raises
no total may be refused there: a claim, its receipt or a finish
(`mut-compares-what-is-not-raised`).

Tests of the paged replay, which every store passes, replay the counterexamples:
`the_place_of_a_replay_is_counted` the four ends of a replay and the page that
keeps the old cursor, `a_page_is_for_the_first_replay_of_its_session` the page of
another replay, and `a_full_store_serves_one_message_at_a_time` the page beside a
copy that has expired, and a QoS 0 copy that leaves above the limits. Copies at
QoS 1 are claimed and finished on a store that others fill in the histories of
`a_store_replays_as_the_reference_does`, where every replay must end.

The model does not have the payloads of the retained messages, which their copies
share, nor an opening of a store with replays. It has no copy of an unknown age
either: the times of the messages are to hold across a restart, so that there are
none.

## Correspondence

The sidecar stays `specification`: the tests it names play the mutations, and no
trace of the code is checked against it.

Each guard names the tests that replay it (`replayed_by`). For five of the eight of the shares and of the opening, those tests were seen failing with the mutation made in the code. Three were not tried yet: `rotation-after-image`, `refused-open-writes` and `skip-wal-checkpoint`. `compares-what-counts-more` is the rule that the code had before its tests. A test named below without a file is in `tests/conformance.rs` of `mqttiumd-store-sqlite` and, for those of the log, in `tests/log_conformance.rs` or `tests/log_faults.rs` of `mqttiumd-store-volatile`; `a_will_keeps_its_place_when_it_becomes_a_message` is a unit test of `mqttiumd-store-api`, and those on the wire are in `mqttiumd/tests/limits_wire.rs`.

| Model action | Implementation predicate | Replay |
| - | - | - |
| `AdmitCmd1` | Ordinary live QoS 1 admission charges payload, topic, properties, overhead, and reference against the `7/8` messages share and logs a frame. | `the_account_is_the_sum_of_the_messages`: random histories against an account counted from scratch |
| `AttemptRefusedCmd2` | Over-limit admission is refused under active `meta` limits and logged (receipted or valid trailing unreceipted frame). | `a_refused_message_stays_refused_in_the_next_run` (with its receipt), `a_frame_that_left_nothing_is_not_replayed_under_other_limits` (without) |
| `CheckpointClean` | Clean checkpoint image stamped with active limits and fresh empty `.mlog` at current revision. | `a_frame_that_left_nothing_is_not_replayed_under_other_limits` |
| `AdmitRetainedV1` | Retained admission charges the `7/8` messages share, retained sub-cap, and `7/8` references. | `the_account_is_the_sum_of_the_messages` |
| `EmergencyReplayOverBudget` | Single-copy emergency replay page shares retained payload, charges `E + H` and +1 reference on a full store. | `a_full_store_serves_one_message_at_a_time` |
| `ReplaceRetainedSmaller` | Retained replacement credits old retained reference first (preserving payload while replay holds a ref) before charging the new value. | `the_account_is_the_sum_of_the_messages`; over a limit, `a_store_over_a_limit_only_goes_down` (memory), `a_log_over_a_limit_only_goes_down` (log) |
| `ArmWill` | Arming a Will charges `topic + payload + M` (a store adds the ClientID and the user the Will keeps) and 1 Will count against the `1/8` Wills share and against the whole budget and reference limit. | `a_will_keeps_its_place_when_it_becomes_a_message`, `wills_never_pass_a_limit`, `the_client_of_a_will_and_of_a_retained_message_counts` |
| `FireWill` | Firing an armed Will moves its charge from Wills to messages, compared against the whole budget and whole reference limit only. | `a_will_keeps_its_place_when_it_becomes_a_message`, `wills_never_pass_a_limit` |
| `FinishOneRef` | Finishing a delivery credits `E` (or `L + M` on last ref) and exact publication header bytes `H`. | `the_account_is_the_sum_of_the_messages`; above the budget, `a_log_that_counted_less_opens_under_the_same_limit` |
| `AdmitClientQueueMsg` | Ordinary queued message admission charges the `7/8` messages share (bytes and references) and refuses growth past `7/8`. | `a_full_store_takes_the_client_that_empties_it`, by bytes and by references |
| `CutClient` | Network disconnect transitions a connected client's armed Will to pending publication. | `a_full_store_takes_the_client_that_empties_it`; on the wire, `a_cut_client_empties_the_durable_store_it_fills` |
| `FireClientWill` | Pending Will publishes into messages, compared against the whole budget and whole reference limit only so it succeeds when messages fill `7/8`. | `a_full_store_takes_the_client_that_empties_it`; on the wire, `a_cut_client_empties_the_durable_store_it_fills` |
| `ReconnectClientWithWill` | Returning client waits until its pending Will has published (record 0037), then opens and arms a new Will against `1/8` and the whole. | `a_full_store_takes_the_client_that_empties_it`; the wait itself on the wire, `a_cut_client_empties_the_durable_store_it_fills` |
| `ReconnectClientNoWill` | Returning client waits until its pending Will has published (record 0037), then opens without a Will when the `1/8` share is occupied by unreceived fired Wills. | `wills_never_pass_a_limit`, by bytes and by references; on the wire `references_at_their_limit`, with the messages at seven eighths and room left in the last eighth |
| `DrainClientQueue` | Connected client acknowledges and drains its queued messages. | `a_full_store_takes_the_client_that_empties_it`; on the wire, `a_cut_client_empties_the_durable_store_it_fills` |
| `FinishFiredWill` | Subscriber acknowledges and finishes a fired Will delivery. | on the wire, `references_at_their_limit` |
| `ReopenSameLimits` | Store reopening under the same limits checks messages and Wills together against the whole budget and whole reference limit. | `wills_never_pass_a_limit`, by bytes and by references |
| `OthersFill` | The messages of other clients take all that the limits leave. | `a_full_store_serves_one_message_at_a_time` |
| `OthersLeave` | They are finished. | `a_full_store_serves_one_message_at_a_time` |
| `StartReplay` | A SUBSCRIBE starts the replay of a filter, or starts it again behind the others: the cursor it had is given back. | `the_place_of_a_replay_is_counted` |
| `RemoveReplay` | An UNSUBSCRIBE ends the replay of its filter and gives its cursor back. | `the_place_of_a_replay_is_counted` |
| `ServeReplayPage` | The store serves a page of the first replay of a session: it charges the copies and the text of the new cursor, and gives back the old one; the last page leaves none. Above the limits only for a page of one copy to a session with none left at all. | `a_full_store_serves_one_message_at_a_time`, `the_place_of_a_replay_is_counted`, `a_page_is_for_the_first_replay_of_its_session` |
| `FinishReplayCopy` | A copy is sent and finished: its reference and its text are given back. | `a_full_store_serves_one_message_at_a_time` |
| `ExpireReplayCopy` | A copy expires: it is not to be sent any more, and still counts. | `a_full_store_serves_one_message_at_a_time` |
| `SweepReplayCopy` | The expiry sweep removes it. | `a_full_store_serves_one_message_at_a_time` |
| `EndReplaySession` | A session ends with its copies, its replays and its cursor. | `the_place_of_a_replay_is_counted`, `the_end_of_a_session_ends_its_replays` |
| `StartRotation` | Log rotation seals `.mlog` and creates unsealed `.mlog.next` at `R1` before image rewrite. | `a_rotation_left_half_done_is_completed_before_a_change_of_limits` |
| `AdmitPostRotCmd5` | Post-rotation admission appends to `.mlog.next` and acknowledges to the client. | `a_rotation_left_half_done_is_completed_before_a_change_of_limits` |
| `PersistStateForOpen` | Clean snapshot persistence of current state before reopening under changed limits or constants. | `a_log_over_a_limit_is_refused_by_its_name`, `a_log_over_a_calculated_budget_opens`; changed `(M, E)`, `a_log_whose_budget_was_counted_otherwise_opens_when_it_fits` |
| `Crash` | Process loss discards volatile state at any point in live operation or the opening commit pass. | an error injected at each step of the opening, one after the other: the tests of `log_faults.rs` named in this table. No process is killed between two steps |
| `OpenReadOnlyPass` | Read-only pass reads image, replays logs under `meta` limits and constants, and runs `fit_check` without changing store content. | `a_log_over_a_limit_is_refused_by_its_name`, `a_change_of_limits_stopped_at_any_step_replays_the_same_answers`, changed `(M, E)` included; `a_log_whose_budget_was_counted_otherwise_opens_when_it_fits`; the same size, `a_log_that_counted_less_opens_under_the_same_limit` |
| `RetryAfterRefusal` | Following a refused opening, retrying with fitting limits succeeds against the unchanged store. | `a_log_over_a_limit_is_refused_by_its_name` |
| `Step2_0_WalCheckpoint` | Commit pass checkpoints any SQLite `-wal` into the checkpoint file before sidecar removal. | `a_killed_file_opened_as_a_log_keeps_its_last_commits` |
| `Step2a_WriteImgR1` | Completes old rotation by writing `state_at_R1` under old limits when `C == R0` before renaming `.mlog.next`. | `a_rotation_left_half_done_is_completed_before_a_change_of_limits` |
| `Step2a_RenameNext` | Renames `.mlog.next` over `.mlog` before any limit-change checkpoint. | `a_rotation_left_half_done_is_completed_before_a_change_of_limits` |
| `Step2b_CleanLog` | Completes unrotated log housekeeping or creates a fresh empty `.mlog` at `C` when limits are unchanged. | `a_change_of_limits_stopped_at_any_step_replays_the_same_answers` |
| `Step2c_RemoveSidecars` | Removes SQLite sidecars before renaming the new limit-change image. | `a_killed_file_opened_as_a_log_keeps_its_last_commits` |
| `Step2c_WriteImgRlim` | Stamps new limit-change image at `R_lim = R2 + 1` so prior frames under old limits can never replay under new limits. | `a_change_of_limits_stopped_at_any_step_replays_the_same_answers`, `a_frame_that_left_nothing_is_not_replayed_under_other_limits` |
| `Step2d_FreshMlog` | Writes fresh empty `.mlog` at `base_revision = R_lim`. | `a_change_of_limits_stopped_at_any_step_replays_the_same_answers` |
| `Step2e_OpenEpoch` | Installs new limits and constants in memory and opens the new epoch. | `wills_never_pass_a_limit`, `a_log_over_a_calculated_budget_opens`; the constants, `a_log_whose_budget_was_counted_otherwise_opens_when_it_fits` |
| `Idle` | Terminal idle step once modeled obligations complete. | none: a step of the model alone |
