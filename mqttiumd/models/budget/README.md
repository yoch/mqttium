# Stored-message budget and read-only limit-change opening

`MStoredBudget` is a finite specification model for records 0032, 0034, 0037, 0048, 0055, and 0075. It models the content-inclusive stored-message budget (`payload + topic + properties + overhead`) and `max_stored_messages` reference limit with two shares: ordinary messages compare against `7/8`, arming a Will compares against `1/8` and against the whole, and the message a fired Will becomes compares against the whole only. Because a fired Will takes the place its armed Will already held, a client cut by the network whose `CONNECT` waits for its pending Will (record 0037) always comes back and drains its queue even when the store is full of bytes or references, the whole is never passed across repeated cuts and returns, and an opening under the same limits accepts every store a run can make. It also models the universal capacity rule, read-only `fit_check`, and crash-safe append-only log opening with half-done `.mlog.next` rotation, valid trailing unreceipted frames, SQLite WAL checkpointing before sidecar removal, and `R_lim = R2 + 1`.

```bash
# Repository root, with the pinned tools:
python tools/formal/run_tlc.py --models-dir mqttiumd/models/budget --list
python tools/formal/run_tlc.py --models-dir mqttiumd/models/budget
cd mqttiumd
MQTTIUM_MODELS_ALLOW_PENDING=1 python models/check_models.py
```

## Expected outcomes

| Configuration | Expected result |
| - | - |
| `repaired-budget-ops` | Exact telescoping identity (`BudgetExact`), sub-caps (`SubCapsHold`), whole-budget bound (`SumWithinBudget`), same-limits opening acceptance (`SameLimitsOpenAccepts`), Will arming and firing, smaller retained replacement, and reference finishes pass. |
| `repaired-will-bytes` | Queue fills `7/8` of `stored_budget`; across repeated cuts and returns with the record 0037 `CONNECT` wait, the whole is never passed (`SumWithinBudget`), every store opens under the same limits (`SameLimitsOpenAccepts`), and the cut client always comes back and drains (`ClientDrains`). |
| `repaired-will-refs` | Same cut-and-return proof when the client's queue fills `7/8` of `max_stored_messages` references instead of bytes (`SumWithinBudget`, `SameLimitsOpenAccepts`, `ClientDrains`). |
| `repaired-open-raise` | Half-done `.mlog.next` rotation with accepted and capacity-refused commands survives crashes at every opening step and opens under raised limits or changed `(M, E)`. |
| `repaired-open-noreceipt` | Valid trailing unreceipted frame at `R2 = C` stays rejected across crashes at every opening step when limits are raised because `R_lim = R2 + 1`. |
| `repaired-open-lower` | Lowered explicit limits, changed `(M, E)` budget checks, and secured client-owner checks refuse without changing disk content (`RefusedOpenWritesNothing`), and a subsequent valid open succeeds. |
| `repaired-open-calculated` | Lowered calculated budget opens without refusal, preserves every acknowledged message, and drains strictly downward (`CalculatedDrainsDown`). |
| `repaired-open-sqlite-wal` | Crashed SQLite database with uncheckpointed `-wal` opened in log mode under a limit change checkpoints `-wal` before sidecar removal, preserving every acknowledged message across crashes. |
| `repaired-replays` | Two sessions with up to two replays each, in pages of one or two topics, copies that may expire, and other clients that fill the store: the counters are those of the tables, cursors included (`BudgetExact`), only the first replay of a session has a cursor (`OneCursorEach`), and each session passes the limits by one copy and one cursor at most (`OneCopyAndOneCursorAbove`). |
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
| `mut-skip-wal-checkpoint` | Skipping the SQLite WAL checkpoint before sidecar removal violates `AckedSurvivesCrash`. |
| `mut-last-page-keeps-the-cursor`, `mut-unsubscribe-keeps-the-cursor`, `mut-subscribe-keeps-the-cursor`, `mut-session-end-keeps-the-cursor` | The replay ends, by its last page, by an UNSUBSCRIBE, by a new SUBSCRIBE of its filter or with its session, and the text of its cursor is not given back: `BudgetExact` violated. |
| `mut-page-keeps-the-old-cursor` | A page charges the text of its new cursor and does not give back the old one: `BudgetExact` violated. |
| `mut-page-of-any-replay` | The store serves a page of a replay that is not the first of its session, which then has two cursors: `OneCopyAndOneCursorAbove` violated. |
| `mut-page-skips-expired-copies` | Above the limits the store takes a page of one copy though the session has one that has expired and is not removed yet: it passes them by two copies, `OneCopyAndOneCursorAbove` violated. |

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

Tests of the paged replay, which every store passes, replay the counterexamples:
`the_place_of_a_replay_is_counted` the four ends of a replay and the page that
keeps the old cursor, `a_page_is_for_the_first_replay_of_its_session` the page of
another replay, and `a_full_store_serves_one_message_at_a_time` the page beside a
copy that has expired.

The model does not have the payloads of the retained messages, which their copies
share, nor an opening of a store with replays. It has no copy of an unknown age
either: the times of the messages are to hold across a restart, so that there are
none.

## Correspondence

The sidecar stays `specification` and `tests: []` pending implementation.

| Model action | Implementation predicate | Replay |
| - | - | - |
| `AdmitCmd1` | Ordinary live QoS 1 admission charges payload, topic, properties, overhead, and reference against the `7/8` messages share and logs a frame. | to be written with the stored budget |
| `AttemptRefusedCmd2` | Over-limit admission is refused under active `meta` limits and logged (receipted or valid trailing unreceipted frame). | to be written with the stored budget |
| `CheckpointClean` | Clean checkpoint image stamped with active limits and fresh empty `.mlog` at current revision. | to be written with the stored budget |
| `AdmitRetainedV1` | Retained admission charges the `7/8` messages share, retained sub-cap, and `7/8` references. | to be written with the stored budget |
| `EmergencyReplayOverBudget` | Single-copy emergency replay page shares retained payload, charges `E + H` and +1 reference on a full store. | to be written with the stored budget |
| `ReplaceRetainedSmaller` | Retained replacement credits old retained reference first (preserving payload while replay holds a ref) before charging the new value. | to be written with the stored budget |
| `ArmWill` | Arming a Will charges `topic + payload + M` and 1 Will count against the `1/8` Wills share and against the whole budget and reference limit. | to be written with the stored budget |
| `FireWill` | Firing an armed Will moves its charge from Wills to messages, compared against the whole budget and whole reference limit only. | to be written with the stored budget |
| `FinishOneRef` | Finishing a delivery credits `E` (or `L + M` on last ref) and exact publication header bytes `H`. | to be written with the stored budget |
| `AdmitClientQueueMsg` | Ordinary queued message admission charges the `7/8` messages share (bytes and references) and refuses growth past `7/8`. | to be written with the stored budget |
| `CutClient` | Network disconnect transitions a connected client's armed Will to pending publication. | to be written with the stored budget |
| `FireClientWill` | Pending Will publishes into messages, compared against the whole budget and whole reference limit only so it succeeds when messages fill `7/8`. | to be written with the stored budget |
| `ReconnectClientWithWill` | Returning client waits until its pending Will has published (record 0037), then opens and arms a new Will against `1/8` and the whole. | to be written with the stored budget |
| `ReconnectClientNoWill` | Returning client waits until its pending Will has published (record 0037), then opens without a Will when the `1/8` share is occupied by unreceived fired Wills. | to be written with the stored budget |
| `DrainClientQueue` | Connected client acknowledges and drains its queued messages. | to be written with the stored budget |
| `FinishFiredWill` | Subscriber acknowledges and finishes a fired Will delivery. | to be written with the stored budget |
| `ReopenSameLimits` | Store reopening under the same limits checks messages and Wills together against the whole budget and whole reference limit. | to be written with the stored budget |
| `OthersFill` | The messages of other clients take all that the limits leave. | `a_full_store_serves_one_message_at_a_time`, with the paged replay |
| `OthersLeave` | They are finished. | `a_full_store_serves_one_message_at_a_time`, with the paged replay |
| `StartReplay` | A SUBSCRIBE starts the replay of a filter, or starts it again behind the others: the cursor it had is given back. | `the_place_of_a_replay_is_counted`, with the paged replay |
| `RemoveReplay` | An UNSUBSCRIBE ends the replay of its filter and gives its cursor back. | `the_place_of_a_replay_is_counted`, with the paged replay |
| `ServeReplayPage` | The store serves a page of the first replay of a session: it charges the copies and the text of the new cursor, and gives back the old one; the last page leaves none. Above the limits only for a page of one copy to a session with none left at all. | `a_full_store_serves_one_message_at_a_time`, `the_place_of_a_replay_is_counted`, `a_page_is_for_the_first_replay_of_its_session`, with the paged replay |
| `FinishReplayCopy` | A copy is sent and finished: its reference and its text are given back. | `a_full_store_serves_one_message_at_a_time`, with the paged replay |
| `ExpireReplayCopy` | A copy expires: it is not to be sent any more, and still counts. | `a_full_store_serves_one_message_at_a_time`, with the paged replay |
| `SweepReplayCopy` | The expiry sweep removes it. | `a_full_store_serves_one_message_at_a_time`, with the paged replay |
| `EndReplaySession` | A session ends with its copies, its replays and its cursor. | `the_place_of_a_replay_is_counted`, `the_end_of_a_session_ends_its_replays`, with the paged replay |
| `StartRotation` | Log rotation seals `.mlog` and creates unsealed `.mlog.next` at `R1` before image rewrite. | to be written with the stored budget |
| `AdmitPostRotCmd5` | Post-rotation admission appends to `.mlog.next` and acknowledges to the client. | to be written with the stored budget |
| `PersistStateForOpen` | Clean snapshot persistence of current state before reopening under changed limits or constants. | to be written with the stored budget |
| `Crash` | Process loss discards volatile state at any point in live operation or the opening commit pass. | to be written with the stored budget |
| `OpenReadOnlyPass` | Read-only pass reads image, replays logs under `meta` limits and constants, and runs `fit_check` without changing store content. | to be written with the stored budget |
| `RetryAfterRefusal` | Following a refused opening, retrying with fitting limits succeeds against the unchanged store. | to be written with the stored budget |
| `Step2_0_WalCheckpoint` | Commit pass checkpoints any SQLite `-wal` into the checkpoint file before sidecar removal. | to be written with the stored budget |
| `Step2a_WriteImgR1` | Completes old rotation by writing `state_at_R1` under old limits when `C == R0` before renaming `.mlog.next`. | to be written with the stored budget |
| `Step2a_RenameNext` | Renames `.mlog.next` over `.mlog` before any limit-change checkpoint. | to be written with the stored budget |
| `Step2b_CleanLog` | Completes unrotated log housekeeping or creates a fresh empty `.mlog` at `C` when limits are unchanged. | to be written with the stored budget |
| `Step2c_RemoveSidecars` | Removes SQLite sidecars before renaming the new limit-change image. | to be written with the stored budget |
| `Step2c_WriteImgRlim` | Stamps new limit-change image at `R_lim = R2 + 1` so prior frames under old limits can never replay under new limits. | to be written with the stored budget |
| `Step2d_FreshMlog` | Writes fresh empty `.mlog` at `base_revision = R_lim`. | to be written with the stored budget |
| `Step2e_OpenEpoch` | Installs new limits and constants in memory and opens the new epoch. | to be written with the stored budget |
| `Idle` | Terminal idle step once modeled obligations complete. | to be written with the stored budget |
