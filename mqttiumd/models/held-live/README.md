# Retained rows consumed while live copies wait (`held_live`)

For an in-memory (`!session_present && expiry == OnDisconnect`) session,
live QoS 1/2 deliveries write no store rows and go straight to the
connection's window, while `SUBSCRIBE` retained replays still write
temporary rows in `obligations`, a `ReplayPage` at a time, and drain them through `ConsumeDelivery` into the connection.

`MHeldLive` specifies the `held_live` merge rule that orders those two
sources without a global drain barrier and without deadlocking global
`MemoryRoom`. The code is in `owner/lines.rs`, where `held_live` is
`MemoryLine::held`, `live_mark` is `copies` and `passed_rev` is `read`. Only
tests turn it on (`Owner::set_memory_lines`).

## One revision space

In `CommitFacts::SubscriptionsChanged`, `route_revision` is the store's
route-change counter (incremented only on route changes), while `order_rev` on
obligation rows, the `cutoff` of a replay, and the `frontier` and
`read_rev` fields of `WorkPage` are all in the store's commit revision space
(incremented on every store commit, including `RETAIN=1` publishes). Comparing
`route_revision` against `order_rev` breaks order immediately
(`mut-uses-route-rev`). So `replay_order` gives the commit revision of a
`SUBSCRIBE` that opened a replay. The model also lets it make its copies in its
own commit, which the broker no longer does.

## The rule

1. **One revision space (store commit revision).** Whenever a `SUBSCRIBE` of
   the session commits with inline rows (`replayed > 0 || replayed_qos0 > 0`)
   or opens a `replay_stream` (`cutoff_rev.is_some()`), raise
   `live_mark := max(live_mark, sub_commit_rev)`. Ignoring `replayed_qos0`
   lets a later live QoS 1 message overtake a QoS 0 retained row
   (`mut-ignores-qos0-replay`).
2. **Stamp live copies once.** Every live QoS 1/2 copy routed to the session
   is stamped with `live_mark` and charges `MemoryRoom` once at admission.
3. **Monotone `passed_rev` from contiguous `WorkPage` scans.** For each
   non-discarded contiguous `WorkPage(items, has_more, read_rev, frontier)`:
   - `limit_rev = min(read_rev, frontier - 1)` when `frontier` is present,
     else `read_rev` (`mut-ignores-frontier`);
   - when `!has_more`, `passed_rev := max(passed_rev, limit_rev)` — never
     `live_mark` (`mut-stale-scan-passes-live-mark`);
   - when `has_more`, `passed_rev := max(passed_rev, min(last.order_rev - 1, limit_rev))` —
     never `last.order_rev`, because more rows may share that `order_rev`
     (`mut-partial-page-passes-same-rev`).
4. **Watermark flush ceiling.** Define
   `ceiling = min(passed_rev, min_in_mem_order_rev - 1)` (or `passed_rev`
   when `in_mem` is empty). Live copies at the front of `held_live` with
   `stamp <= ceiling` flush FIFO into the in-memory delivery line. Holding
   until all stored work finishes fails across overlapping `SUBSCRIBE`s with
   a `RETAIN=1` at QoS 0 between them (`mut-bare-hold-without-watermark`).
5. **Flush before consuming the next row.** Before submitting
   `ConsumeDelivery` for the earliest in-memory row `r`, flush every
   `held_live` entry with `stamp <= ceiling` (`stamp < r.order_rev`) first
   (`mut-consume-passes-ready-held`). The owner consumes several rows without
   waiting for each answer, so it stops before the first row that comes after
   the front of `held_live` (`Consumes::last`).
6. **Retained consumption never waits on `MemoryRoom`.** `ConsumeDelivery`
   checks connection line openness and never gates on global `MemoryRoom`;
   otherwise held live copies that fill `MemoryRoom` deadlock retained
   consumption (`mut-consume-waits-for-room`).
7. **Expired or purged rows release the hold.** When `ConsumeDelivery`
   receives `RejectedCertain(PreconditionFailed)` because the row vanished,
   remove the row from `in_mem` and re-evaluate the flush ceiling
   (`mut-expired-row-keeps-hold`).

## Correspondence

`MHeldLive`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `SubmitSubscribe`, `CommitSubscribe` | `CommitFacts::SubscriptionsChanged` with an `OpenedReplays` raises `live_mark` (`Lines::holds`), and a scan from the start is asked for (`Owner::read_from_the_start`). | `qos0_retained_replay_raises_live_mark_for_following_qos1_live_copies` |
| `AdmitLive` | A live QoS 1/2 publish (`RETAIN=0`, or `RETAIN=1` after its store commit) charges `MemoryRoom` once, and enters the delivery line or waits in `held_live` with `live_mark` (`Lines::gives`). | `live_copy_is_stamped_with_store_commit_revision_not_route_revision` |
| `AdmitRetainQos0` | A `RETAIN=1` QoS 0 publish commits to the store (advancing the store commit revision and overwriting the topic's retained entry at QoS 0, without bumping `route_revision` or taking `MemoryRoom`). | `overlapping_subscribes_with_qos0_retain_between_them_keep_order` |
| `ServeReplayPage` | The store serves `Recipe::ReplayPage` for the oldest `replay_stream` (`entry.stored_rev <= cutoff_rev`), inserting rows at `order_rev = cutoff_rev` and ending the stream when exhausted. | `held_live_waits_behind_open_replay_stream_frontier_and_flushes_earlier_rev` |
| `BeginScan`, `BeginStaleScan`, `EndScan` | The owner asks for a `WorkPage`, maybe before a `SUBSCRIBE` commits, and advances `passed_rev` from it (`Owner::copies_read`). | `work_page_started_before_subscribe_cannot_release_held_live`, `partial_work_page_does_not_flush_live_before_second_row_at_same_order_rev` |
| `StartConsume`, `FinishConsume` | The owner consumes the earliest row if the line is open (`Lines::consumes`, `Owner::plan_work`), and gives the copy to the line (`Owner::plan_leave_copy`) or forgets the row on `PreconditionFailed`. | `ready_held_live_copies_flush_before_consuming_later_subscribe_row`, `retained_consume_proceeds_when_held_live_fills_memory_room` |
| `FlushHeld` | The front of `held_live` with `stamp <= ceiling` goes to the delivery line (`Owner::held_goes`, `Owner::plan_held`). | the same |
| `WriteMemLine` | The connection writes from the delivery line and releases the `MemoryRoom` unit of live copies. | the same |
| `ExpireRow` | A stored retained row expires or is purged before `ConsumeDelivery` commits. | `expired_retained_row_precondition_failed_releases_held_live` |
| `Done` | None: every event, stream, scan, row, and held copy has finished. | none |

## Replays

Each planted defect has one deterministic Rust test in
`mqttiumd/crates/mqttiumd-core/src/owner/tests/retained_order/held_live.rs`:

| Guard config | Property violated | Rust test |
| --- | --- | --- |
| `MHeldLive-mut-bare-hold-without-watermark.cfg` | `MergeOrder`, `RetainedValuesMonotonic` | `overlapping_subscribes_with_qos0_retain_between_them_keep_order` |
| `MHeldLive-mut-uses-route-rev.cfg` | `MergeOrder` | `live_copy_is_stamped_with_store_commit_revision_not_route_revision` |
| `MHeldLive-mut-ignores-qos0-replay.cfg` | `MergeOrder` | `qos0_retained_replay_raises_live_mark_for_following_qos1_live_copies` |
| `MHeldLive-mut-consume-passes-ready-held.cfg` | `MergeOrder`, `RetainedValuesMonotonic` | `ready_held_live_copies_flush_before_consuming_later_subscribe_row` |
| `MHeldLive-mut-consume-waits-for-room.cfg` | `EverythingDrains` | `retained_consume_proceeds_when_held_live_fills_memory_room` |
| `MHeldLive-mut-ignores-frontier.cfg` | `PassedExact` | `held_live_waits_behind_open_replay_stream_frontier_and_flushes_earlier_rev` |
| `MHeldLive-mut-partial-page-passes-same-rev.cfg` | `PassedExact` | `partial_work_page_does_not_flush_live_before_second_row_at_same_order_rev` |
| `MHeldLive-mut-stale-scan-passes-live-mark.cfg` | `PassedExact` | `work_page_started_before_subscribe_cannot_release_held_live` |
| `MHeldLive-mut-expired-row-keeps-hold.cfg` | `EverythingDrains` | `expired_retained_row_precondition_failed_releases_held_live` |

## Model-checking results (TLC)

| `repaired-` | Scenario | `RoomLimit` | `AllowExpiry` | Distinct states | Time |
| --- | --- | --: | --- | --: | --: |
| `overlapping-retain0` | `OverlappingWithRetain0` | 2 | no | 898 | 7.5 s |
| `overlapping-retain0-tight-room` | `OverlappingWithRetain0` | 1 | no | 588 | 4.8 s |
| `overlapping-stream` | `OverlappingWithStream` | 2 | no | 1,702 | 6.3 s |
| `two-rows-at-one-rev` | `TwoRowsAtOneRev` | 2 | no | 90 | 2.8 s |
| `overlapping-qos1-wire` | `OverlappingBothQos1Retain` | 2 | no | 787 | 6.5 s |
| `expiry` | `ExpiryWhileHeld` | 2 | yes | 1,630 | 8.5 s |

All 9 guard mutants violate their aimed invariant (`MergeOrder` or
`PassedExact`) or liveness property (`EverythingDrains`), and all 5 reach
witnesses fire (20 of 20 configurations pass `run_tlc.py` in 78 s total).

## What the model leaves out

Multiple topics beyond two rows at the same `order_rev`, `UNSUBSCRIBE`
cancelling an open stream, connection disconnect mid-replay (session ends
immediately for `OnDisconnect`), QoS 2 PUBREC/PUBREL/PUBCOMP (covered by
`proofs/window`), and multi-client `MemoryRoom` fairness (covered by
`MMemoryRoom`).
