# The inline-claim lease of a sharded session

`MInlineLease` models one subscriber session with `--delivery-shards K >= 1`
(record 0066): the coordinator, which admits publications and may carry an
inline claim for the subscriber in the admission, and the delivery shard
that owns the session, which delivers. The two share an
`InlineClaimLease`; the coordinator reserves packet identifiers from it,
the shard publishes it again once it has read the session's work.

It is runtime-tier evidence: a TLA+ model of the message protocol between
two threads, with configurations for the behaviour of `9dfd568`, the
behaviour after report 0045 (`1ccddfb`), the repair of report 0046 and
mutants of that repair. It is not a proof of the Rust code and replaces
none of its tests.

## Questions

- Can two deliveries the shard holds for the session share a packet
  identifier? (`UniqueIds`)
- Does the subscriber receive the publications of one publisher in the
  order of their admission? (`InOrder`)
- Is anything sent twice on one connection? (`NoDuplicate`)
- When nothing more happens, has every committed publication been
  delivered, and may the coordinator claim inline again?
  (`TerminalDelivered`, `TerminalEligible`)

Every behaviour of the model is finite and ends in a state where no action
but `Done` is enabled (`Terminal`); deadlock checking is on, so no other
state is one where nothing can happen. The last two invariants are
therefore what the liveness properties would say under weak fairness of
every action, checked without fairness.

## The protocol

The coordinator admits publications `1..N` in order (`Admit`). When the
lease allows it (`InlineClaimLease::try_reserve`: the shard has
acknowledged the last dirty mark, the lease is eligible, there is room and
a free identifier) and no stored publication to the session is pending,
the admission carries an inline claim with a reserved identifier;
otherwise the publication is stored and the lease is marked dirty
(`InlineClaimOracle::mark_ineligible`), which records a barrier and sends
nothing.

The store applies admissions in order (`StoreApply`); its answer may be
unknown. The coordinator steps the answers in order (`Reply`) and learns
an unknown outcome later from a resolution (`Resolve`,
`Effect::ResolveAndFence`), which names no target. A committed inline
claim is sent as `CoordToShard::InlineCommitted`; a rejected one gives its
identifier back (`InlineClaimOracle::rollback`). A stored target is
notified (`ShardPool::notify_dirty`): the dirty mark is sent when no inline
claim of the session is pending, and kept as a barrier otherwise, sent by
`ShardPool::flush_dirty_barrier_if_pending` once none is.

A subscription replay commits a row of the session by a command of its own,
at any time, and the session is notified once the SUBACK is queued
(`ReplayCommit`). It is row 0, before every publication, and is not a
publication of the publisher: `InOrder` does not cover it.

The shard reads the coordinator's lane in order (`Recv`), applies the
committed inline claims it received (`ApplyInline`,
`Owner::step_shard_inline_committed`: a delivery it holds is left as it
is, any other is inserted), reads the session's committed rows when a
dirty message asked for it (`Scan`: a stored row is claimed with an
identifier beside those it holds, `Deliveries::free_packet_id`; a row the
coordinator claimed is taken with its identifier), sends its oldest unsent
delivery (`Emit`), finishes a delivery the subscriber acknowledged and
gives its identifier back to a published lease (`Ack`,
`InlineClaimLease::release_pi`), and publishes the lease once its reads
are done (`TryPublish`, `DeliveryShardWorker::try_publish_lease`,
`InlineClaimLease::publish_eligible`).

## Behaviours

| Flag | Code |
| - | - |
| `ForeignIds` | Report 0045: a claim of the shard avoids the identifiers the lease holds at the last dirty message. |
| `PublishWaits` | Report 0045: the shard does not publish the lease while a committed inline claim of the session waits to be applied. |
| `HoldBehind` | A committed inline claim is not sent while an inline admission of the session has an unknown outcome. The held claims are sent in the order of their admission once no outcome of the session is unknown, before any barrier. |
| `ScanGate` | The shard does not read the session while a dirty message with sequence 0 (claims pending) is its last, nor while a committed inline claim of the session waits to be applied. |
| `NotifyAfterStep` | A stored target is notified after the coordinator has stepped the commit, on the answer of the store and on a resolution alike, instead of when the answer arrives. |

`9dfd568` has no flag; `1ccddfb` has `ForeignIds` and `PublishWaits`.
The repair adds `HoldBehind`, `ScanGate` and `NotifyAfterStep`; with the
gate `ForeignIds` is not needed (`safety`), and does no harm
(`safety-with-foreign-ids`). The code keeps `PublishWaits`: it costs one
look at the waiting claims, and a deterministic test plays the state it
guards, which the gate makes unreachable.

### The sends of a coordinator step

`ReplayCommit`, `Reply` and `Resolve` apply the coordinator's operations
in the order of the code and leave the messages they decide in `outbox`;
`CoordSend` sends them one per step, in order, as `ShardPool::send_to`
does, and no other step of the coordinator happens before the last is
sent. A shard may therefore receive the first message of a step before
the coordinator sent the next one. This refines the earlier model, where
the step appended them to `chan` at once: a step of the shard reads only
the head of `chan`, so it commutes with an append behind it, and every
configuration below keeps its outcome (re-checked when the split was made).

## Configurations

| Configuration | Behaviour | Expected |
| - | - | - |
| `safety` | the repair, N = 2, unknown answers, a replay | every invariant holds (234,595 states) |
| `safety-with-foreign-ids` | the repair and `ForeignIds` | every invariant holds |
| `safety-three` | the repair, N = 3, answers known, no replay | every invariant holds (75,604 states) |
| `released-ids` | `9dfd568` | `UniqueIds` violated: the replay is claimed with the identifier of a pending inline claim (suspect S1) |
| `part2-order` | `1ccddfb` | `InOrder` violated: the second publication's claim commits while the first has an unknown outcome, and is sent first (suspect B1) |
| `part2-duplicate` | `1ccddfb` | `NoDuplicate` violated: a read made while the first claim's outcome is unknown takes its committed row; the subscriber acknowledges it; at the resolution the claim arrives and is inserted again |
| `part2-eligible` | `1ccddfb` | `TerminalEligible` violated: the step of a stored publication's commit marks the lease dirty after the notification was sent, and nothing sends that mark |
| `part2-delivered` | `1ccddfb` | `TerminalDelivered` violated: a stored publication whose answer was unknown is committed by a resolution, which notifies nobody |
| `mut-no-hold` | the repair without `HoldBehind` | `InOrder` violated |
| `mut-no-gate-ids` | the repair without `ScanGate` | `UniqueIds` violated |
| `mut-no-gate-duplicate` | the repair without `ScanGate` | `NoDuplicate` violated |
| `mut-gate-ignores-waiting-claims` | the gate opens at the barrier even while committed claims wait to be applied | `NoDuplicate` violated |
| `mut-barrier-before-release` | the barrier is flushed before the held claims are sent | `NoDuplicate` violated |
| `mut-no-notify-eligible` | the repair without `NotifyAfterStep` | `TerminalEligible` violated |
| `mut-no-notify-delivered` | the repair without `NotifyAfterStep` | `TerminalDelivered` violated |

## Scope

- One session and one connection: the attach of the first generation is
  the initial message; detach, a second attach, retire and restart are
  outside the model. The gate covers a later `Attach` with sequence 0 in
  the code as it covers `NotifyDirty`; that is not checked here.
- A read of the store is one atomic step that loads every committed row
  the shard does not hold and claims the stored ones. The pages, the
  cursors (`known_through`, `after`), the asynchronous claim commands and
  rows waiting for room are not modelled; nor is Receive Maximum: the
  shard sends whenever it holds an unsent row.
- The coordinator steps the answers of the store in their order. In the
  runtime an answer the core cannot apply for want of capacity keeps its
  place at the head of its lane (`Runtime::requeue_needing_capacity`), so
  no later answer is stepped first; replayed by
  `a_result_refused_for_an_effect_slot_is_not_overtaken_by_a_later_one`
  (audit B1).
- The lease's atomics are modelled as one step each, and so are the
  coordinator's step and what the runtime does after it.
- QoS 2, message expiry, QoS 0 and identifiers above the lease's bitmap
  are outside the model.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/inline-lease
```

## Correspondence

Each counterexample of `1ccddfb` has a test that fails there, against a
sharded runtime (`runtime_tests/sharded_lease.rs`), with the
`hold-admission-result` hook for the unknown answer; the fence of the
shard is also played by hand on a shard worker
(`delivery_shard/fence_tests.rs`). The repair is
`Owner::names_stored_targets_at_commit` with the notification after the
step in `Runtime::drain_inputs`, `Owner::delegated_inline_unknown` with
`ShardPool::send_inline_committed` and `ShardPool::release_held_claims`,
and `Owner::shard_fence_scans` with
`DeliveryShardWorker::fence_after_message`.

| Model action | Code | Replay |
| - | - | - |
| `Admit` | `Owner::plan_admission`, delegated branch; `InlineClaimLease::try_reserve`; `InlineClaimOracle::mark_ineligible`; `Owner::apply_change` | `a_lease_is_eligible_again_after_a_publication_admitted_without_claim` |
| `StoreApply` | the store worker, `writer.rs`; the `hold-admission-result` hook gives an unknown answer | `an_inline_claim_does_not_overtake_one_whose_outcome_is_unknown` |
| `ReplayCommit` | the subscription's commit and its deferred notification, `Runtime::writer_results` | `a_shard_claim_takes_no_identifier_the_coordinator_reserved` sends its dirty message by hand |
| `Reply` | `Runtime::writer_results`, `Owner::apply_draft`, the shard calls after the step in `Runtime::drain_inputs` | `a_lease_is_eligible_again_after_a_publication_admitted_without_claim` |
| `Resolve` | `Effect::ResolveAndFence`, `Owner::apply_draft` | `a_stored_publication_committed_by_a_resolution_is_delivered` |
| `CoordSend` | `ShardPool::send_to`, each message a `ReplayCommit`, `Reply` or `Resolve` step decided (`attach_session`, `notify_dirty`, `flush_dirty_barrier_if_pending`, `send_inline_committed`, `release_held_claims`), in order; the coordinator takes no other step before the last is sent | Every test above that sends to a shard |
| `Recv` | `DeliveryShardWorker::drain_coord_messages`, `DeliveryShardWorker::fence_after_message` | `a_shard_claim_takes_no_identifier_the_coordinator_reserved` |
| `ApplyInline` | `DeliveryShardWorker::drain_waiting`, `Owner::step_shard_inline_committed` | `a_session_is_read_only_after_the_claims_that_came_before_its_barrier` |
| `Scan` | `Owner::plan_work`, `Deliveries::free_packet_id` | `a_read_of_the_store_does_not_deliver_a_claim_the_coordinator_still_owes` |
| `Emit` | `Owner::plan_delivery_emit` on the shard | `an_inline_claim_does_not_overtake_one_whose_outcome_is_unknown` |
| `Ack` | the shard's finish of a delivery, `InlineClaimLease::release_pi` | `a_read_of_the_store_does_not_deliver_a_claim_the_coordinator_still_owes` |
| `TryPublish` | `DeliveryShardWorker::try_publish_lease`, `InlineClaimLease::publish_eligible` | `a_published_lease_keeps_the_identifier_of_a_waiting_committed_claim` |
| `Done` | none: the run is over | none |
| `Subscribe` | A SUBSCRIBE commits: it opens a replay stream, or commits its copies itself if its session has no stream open; the room goes to the shard for a replay that starts, if the coordinator has it; `CoordToShard::Qos0Hold` leaves in the same step, and `CoordToShard::NotifyDirty` follows the SUBACK (`MReplayRoom`). | `live_qos0_waits_for_the_copies` |
| `AskPage` | The coordinator holds the room, waits for no removal, and asks the store for one page: a full one, or of one copy as many times after a refusal as a full page holds copies (`MReplayRoom`). | `a_full_store_refuses_few_pages` |
| `TakePlace` | Others hold the last place that a page takes on the coordinator: the business receipts of its window (`Resource::ReceiptSlots`) (`MReplayRoom`). | `a_page_waits_for_a_receipt` |
| `ReleasePlace` | A confirmed collection returns receipts (`Owner::apply_receipts`): the sessions with a page to ask are planned again, as a Will that waits is today (`MReplayRoom`). | `a_page_waits_for_a_receipt` |
| `StorePage` | The store serves the page, refuses it when it is full, or finds the stream gone. It never refuses a page of one copy to a session that has no copy left, expired or not (`MReplayRoom`). | `a_full_store_serves_one_message_at_a_time` |
| `ApplyAnswer` | The coordinator learns the outcome: the room goes to the shard with the news if a replay is under way, and stays with the coordinator if not; it counts the copies still to ask for one by one, and waits for a removal after the refusal of a page of one copy; the last replay that ends closes the lane again (`Owner::hold_qos0`) (`MReplayRoom`). | `a_refused_page_is_asked_again_with_one_copy`, `a_late_page_leaves_the_replay_that_follows_it` |
| `Unsubscribe` | An UNSUBSCRIBE removes a stream in the store, before or after the page in flight (`MReplayRoom`). | `the_replays_follow_the_subscriptions`, `a_long_replay_that_is_ended_hides_no_message` |
| `LearnUnsubscribe` | The coordinator learns the commit of the UNSUBSCRIBE (`MReplayRoom`). | `the_end_of_a_stream_reads_from_the_start` |
| `Notify` | The news leave with `ShardPool::notify_dirty` once no SUBACK is waited for: a page was served or refused, or the replay is over and the shard has to read that from the store (`MReplayRoom`). | `a_live_message_does_not_pass_the_retained_one_of_a_waiting_suback` |
| `ReceiveRoom` | The coordinator receives the notice of the shard, `ShardToCoord::ReplayRoom` (`MReplayRoom`). | `a_page_waits_for_the_room_of_the_shard` |
| `Remove` | The sweep of the expired messages or a purge removes a copy never claimed: `CoordToShard::MessagesExpired` names it without the cause (`MReplayRoom`). | `a_shard_gives_the_room_however_the_last_copy_leaves`, `a_page_waits_until_an_expired_copy_is_removed` |
| `LearnRemoval` | The coordinator applies its own `Input::MessagesExpired`, in no order with the answers to its pages: the removal ends the wait, and the page in flight notes it (`MReplayRoom`). | `a_page_waits_until_an_expired_copy_is_removed` |
| `Cut` | The connection ends (`CoordToShard::Detach`); the shard keeps the hold of the lane. The news that waited for its SUBACK wait for the next attachment (`MReplayRoom`). | `a_long_replay_goes_on_with_the_next_connection` |
| `Restart` | The process ends; the streams and the copies are recovered, and close the lane; nothing else is (`MReplayRoom`). | `a_long_replay_goes_on_after_a_restart`, `a_recovery_brings_the_replays_back` |
| `Attach` | `CoordToShard::Attach` carries the news not told yet. It opens once the shard has let the old connection go, which a flag says, not the lane of the notices (`MReplayRoom`). | `a_recovered_replay_waits_for_its_shard`, `a_long_replay_goes_on_with_the_next_connection` |
| `BeginScan` | The core of the shard reads the store (`Owner::plan_work`), which returns its frontier with the rows (`MReplayRoom`). | `the_end_of_a_stream_reads_from_the_start` |
| `EndScan` | The last page of the scan is applied (`Connections::complete_page`) (`MReplayRoom`). | `the_end_of_a_stream_reads_from_the_start` |
| `SendCopy` | The shard claims a copy and sends it; the store refuses the claim of a copy it has removed (`MReplayRoom`). | `a_shard_gives_the_room_however_the_last_copy_leaves`, `a_long_replay_comes_whole_before_the_live_messages` |
| `Acknowledge` | The subscriber acknowledges a copy (`MReplayRoom`). | `a_shard_gives_the_room_when_few_copies_are_left` |
| `Expire` | The shard finds that a copy has expired, by its clock or because the store refuses the claim: it lets it go, and the store has it until the sweep (`MReplayRoom`). | `a_page_waits_until_an_expired_copy_is_removed` |
| `Turn` | A work turn of the session (`Owner::plan_work`): the lane opens, a parked live QoS 0 message leaves, the room goes back to the coordinator (`MReplayRoom`). | `a_shard_gives_the_room_when_few_copies_are_left`; `live_qos0_waits_for_the_copies` |
| `StoreApplyPub` | Store writer applies the next queued live publication in FIFO lane order (`MShardReplayHold`). | `an_inline_claim_does_not_overtake_one_whose_outcome_is_unknown`, `a_stored_publication_committed_by_a_resolution_is_delivered` |
| `SubscribeCommit` | Store commits a SUBSCRIBE on the ordinary lane, with the copies of its retained values or with a replay stream (`MShardReplayHold`). | `a_live_message_does_not_pass_the_retained_one_of_a_waiting_suback`, `a_long_replay_comes_whole_before_the_live_messages` |
| `ReplayCommit` | Store commits the replay page of the active stream; the coordinator asks for it once it knows the commit of the SUBSCRIBE, whether the SUBACK is queued or not (`MShardReplayHold`). | `a_long_replay_comes_whole_before_the_live_messages` |
| `AdmitQos0` | The coordinator forwards a live QoS 0 message on the ordered lane of the shard (`MReplayRoom`). | `a_long_replay_comes_whole_before_the_live_messages`, `live_qos0_waits_for_the_copies` |
| `ReplyPub` | Coordinator steps the answer to a live publication (`MShardReplayHold`). | `no_claim_behind_a_stored_publication` |
| `ResolvePub` | Coordinator resolves an unknown live publication from its receipt (`MShardReplayHold`). | `no_delegated_claim_after_an_unknown_one` |
| `CoordApplySub` | Coordinator learns the commit of the SUBSCRIBE: in that step it takes the lease back (`InlineClaimOracle::mark_ineligible`) (`MShardReplayHold`). | `a_live_message_does_not_pass_the_retained_one_of_a_waiting_suback` |
| `QueueSuback` | The SUBACK finds a place in the output of the connection, and only then the notification that waited for it leaves (`Runtime::pending_suback_notify`, `ShardPool::notify_dirty`) (`MShardReplayHold`). | `a_live_message_does_not_pass_the_retained_one_of_a_waiting_suback` |
| `CoordApplyReplay` | Coordinator learns that the last page is committed, and tells the shard to read, now or with the SUBACK (`MShardReplayHold`). | `no_claim_before_the_last_copy_is_sent` |
| `FlushBarrier` | A barrier with no claim pending leaves at any refusal by the store (`ShardPool::flush_dirty_barrier_if_pending`): the shard may be told to read before the SUBACK (`MShardReplayHold`). | `a_lease_is_eligible_again_after_a_publication_admitted_without_claim` |
| `BeginRead` | The core of the shard plans the read of a work page (`Owner::plan_work`) (`MShardReplayHold`). | `a_page_under_a_frontier_moves_no_cursor` |
| `StoreRead` | Store executes `read_work`, computing the frontier of the active stream in the same read (`MShardReplayHold`). | `a_page_under_a_frontier_moves_no_cursor` |
| `ReceivePage` | The worker receives the page and moves its scan counter (`DeliveryShardWorker::drain_store_replies`); the core has not seen it (`MShardReplayHold`). | `pages_set_aside_keep_their_read_credit` |
| `ApplyPage` | The core applies the page, or sets it aside (`Connections::complete_page`) (`MShardReplayHold`). | `a_page_under_a_frontier_moves_no_cursor`, `the_end_of_a_stream_reads_from_the_start` |
| `TurnOfKeptPlace` | `DeliveryShardWorker::offer_first_reader`, then `Owner::plan_work` (`MLeaseOwnRead`) | `a_turn_reads_no_session_whose_lease_is_published` |
| `OwnPage` | the page of a read that no message asked for, `Connections::complete_page` (`MLeaseOwnRead`) | `a_read_under_a_lease_only_gives_contents_back`, `a_read_asked_for_under_a_lease_stays_one_when_the_lease_ends` |
| `ClaimWithoutRoom` | `Owner::step_shard_inline_committed`, without room for the content (`MLeaseOwnRead`) | `a_read_under_a_lease_only_gives_contents_back` |
| `GiveUp` | `Owner::evict_unsendable_payloads`, for a session that is connected (`MLeaseOwnRead`) | `a_read_under_a_lease_only_gives_contents_back` |
| `AskOwnRead` | `Owner::plan_work`, after `Connections::read_again` (`MLeaseOwnRead`) | `a_read_under_a_lease_only_gives_contents_back` |

## MShardReplayHold: one order beside a replay

The same two threads, once every delivery is ordered by `(order_rev,
publication)` and a SUBSCRIBE may replay its retained values in pages, behind
the answer. It is a specification model. The messages published at QoS 0 are the
subject of `MQos0Hold` and `MShardQos0Hold`, in `qos0-hold`.

At the commit of the SUBSCRIBE the coordinator takes the lease back, in the same
step: until the SUBACK is queued the shard may not know of the copies, and a
claim made meanwhile would pass them (`mut-mark-behind-suback`). Once the SUBACK
is in the output of the connection, `NotifyDirty` makes the shard read, and so
it does when the last page is served.

The counter of the worker (`scanned`) is moved when a page is received; a
delivery that the page shows may still finish before the core applies it, and is
left out (`reach-page-leaves-out`). The counter serves the lease only.

The notification waits for the SUBACK, but the copies do not: a barrier, or the
notification of another publication, can make the shard read and send a copy
first (`reach-copy-before-suback`). MQTT permits a PUBLISH before the SUBACK,
and the order of the deliveries holds.

The code does less than the model lets it: while a SUBSCRIBE is open every
publication waits (`Owner::routes_at_rest`), where the model stores one without
a claim.

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-paged-replay` | One publication, claimed or stored, around a SUBSCRIBE and its replay page, a window of one | every invariant and no deadlock |
| `repaired-with-subscribe` | The same, the copy committed with the SUBSCRIBE | the same |
| `repaired-unknown` | Two publications whose answers may be lost, a window of one | the same |
| `repaired-paged-finish` | Three publications admitted in a row, work pages of one row, deliveries that finish during a read, each work page answered as it is asked and applied as it is received | the same |
| `mut-read-ignores-store-frontier` | The read takes the frontier the shard knew instead of the store's | `InOrder` violated |
| `mut-publish-under-frontier` | The shard gives the lease back after a read under a frontier | `InOrder` violated |
| `mut-claims-while-subscribe-open` | A claim is made between the SUBSCRIBE and the answer of its commit | `InOrder` violated |
| `mut-mark-behind-suback` | The lease is taken back with the notification, behind the SUBACK | `InOrder` violated |
| `mut-the-page-leaves-nothing-out` | A page brings back a delivery that finished during its read | `NoDuplicate` violated |
| `reach-page-leaves-out` | The worker has counted the last page, and the core will leave a delivery of it out | reached |
| `reach-replay-over-before-suback`, `reach-copy-before-suback` | The last page is served, or its copy sent, before the SUBACK is queued | reached |

One session and one connection, one SUBSCRIBE, one copy, one page of the
replay.

The repaired configurations are cut to run in minutes, and leave out:

- two publications around a SUBSCRIBE, one claimed before it and one after:
  the repaired rules, and the mutants of the order, are run with one. Only
  `reach-copy-before-suback` has two;
- publications admitted between the deliveries of others: those of
  `repaired-paged-finish` are admitted in a row, whenever that is.

## MReplayRoom: who asks for the next page

The coordinator owns the replay streams and asks the store for their pages; the
shard owns the rows, and alone knows how many copies wait. One permission to
ask, the room, passes between the two threads. It is always in one place and in
one only (`OneRoom`), so no page is asked twice for it and none is forgotten.

- **A page is answered.** If a replay is under way the news go to the shard with
  `NotifyDirty`, behind the SUBACK. The shard reads, and sends one `ReplayRoom`
  when the scan has ended and fewer sendable copies than the limit are in its
  memory. After the last page of the last replay the coordinator keeps the room.
- **A replay starts**, by a SUBSCRIBE or a recovery. Copies of the replays before
  may be left, whose pages have all been answered, also from before a restart
  (`reach-start-beside-recovered-copies`). So the coordinator gives the room to
  the shard, as after a page (`mut-start-lends-nothing`). It has nothing to give
  if the room is with the shard or on its way (`mut-start-lends-a-room-away`),
  nor if a page is without an answer (`mut-start-lends-beside-a-page`): that
  answer gives it (`reach-start-beside-a-page`). So every page is asked with fewer
  copies of the pages before left than the limit (`PageAskedWithRoom`), and makes
  them at most `Low - 1 + PageMax`: 31 and 64, 95 copies.
- **A page is refused**, the store being full. Its answer gives the room to the
  shard too, or the replay would wait for ever (`mut-refused-asks-nobody`). To
  ask again at once is no better: the store accepts a page over its limit only
  for one copy, and only when the session has none left
  (`mut-refused-asks-at-once`). So the shard gives this room back at no copy.
  The store must then accept the one copy whoever fills it, at the price of one
  reference over its limit for each session: refused again, the session would
  have nothing left whose end makes room, and would wait for a removal that is
  not to come (`mut-full-refuses-one-copy`).
- **A copy expires.** The shard lets it go at once, but the store has it until its
  sweep removes it, and refuses the page of one copy as long. The shard cannot
  tell: it gives the room back for a session that has no copy left to send. So
  after the refusal of a page of one copy the coordinator waits until it learns
  that a copy was removed (`reach-page-waits-for-the-sweep`); if not, its pages
  would be refused one after the other (`mut-refused-copy-asks-at-once`), at the
  cost of a commit each. The removal ends the wait though no owner knows the copy
  any more (`mut-removal-ends-no-wait`). It may be learned before the refusal
  that it makes out of date (`reach-removal-before-the-refusal`): the page in
  flight notes it, or the wait would have no end (`mut-removal-in-flight-is-lost`).
- **The store stays full.** After a refusal the coordinator asks for as many
  copies as a full page holds, one by one, each at no copy left
  (`mut-one-by-one-asks-low`), and then for a full page again. So the store has
  taken a full page of copies between two refusals (`FewRefusals`): a replay
  meets one for each full page of its copies, and one for those that are left.
  A full page tried after each copy would have one request out of two refused
  (`mut-whole-page-after-one-copy`). A page that stores no copy does not count,
  and the count goes with the last replay of the session: the next one starts
  with a full page, and may meet a refusal of its own.
- **A page finds no place on the coordinator.** It takes a receipt of the class
  of publications and subscriptions (`ReceiptClass::Business`), and others may
  hold them all. It is not asked, so nothing is refused and the room stays
  with the coordinator, but no event of this session will come: the release of
  a receipt must make the coordinator plan the page again
  (`mut-released-plans-nothing`). Every event that lets it ask for a page does
  (`NoPageForgotten`, `mut-*-plans-nothing`).
- **A page finds its stream gone.** Its room is not lost
  (`mut-fenced-loses-the-room`), and if no stream is left the shard must still
  be asked for one more read: it learns from the store that the replay is over
  (`mut-removed-asks-no-read`).
- **A SUBSCRIBE matches few retained messages.** It may commit their copies
  itself, but only if its session has no stream open; else it opens one, however
  few they are. The store answers no read beyond the frontier, so copies
  committed beyond it wait for the end of the stream, and the stream waits for
  them (`NothingBeyondTheFrontier`): a full store refuses even the page of one
  copy, with nothing to come that ends it (`mut-inline-under-a-stream`), and an
  owner whose count moves at each commit never asks for the next page
  (`mut-inline-under-a-stream-counted`). An owner that counts its memory does
  not see them, and meets only the first. Copies committed inline before a
  stream opens are sent first and do no harm. They are beside the bound: such a
  SUBSCRIBE waits for no room, and the shard may have the room since before it,
  for a replay removed since (`reach-page-beside-inline-copies`).
- **Live messages at QoS 0** wait by the rule of
  [`../qos0-hold`](../qos0-hold/README.md), where `MShardQos0Hold` has the other
  ways to close and to open the lane. The coordinator tells the shard to close it
  when a replay starts, and again when the last one is over; the shard opens it
  once a read begun after that has ended, with no stream open, and no copy is
  left to send (`HoldCoversTheCopies`).
- **The two waits meet.** A live message waits in the lane for the end of a
  replay whose next page waits itself, for the copies before it
  (`reach-live-behind-a-page-that-waits`) or, after a refusal, for the last of
  them (`reach-live-behind-a-refused-page`). The message is not one of these
  copies: if the shard counted it as one it would keep the room, and the page and
  the message would wait for each other (`mut-parked-keeps-the-room`).
- **A copy of the model** stands for one that is to be sent at QoS 0, whatever
  the QoS it was published at. The code looks at those alone before it opens the
  lane (`Owner::qos0_hold_ends`): a copy to be sent at QoS 1 or 2 does not keep
  it closed, for the order is by topic and QoS.
- **The connection ends.** The shard keeps the rows, the hold of the lane and the
  room it owes. A notice may be on its way when the next connection opens, so
  `Attach` asks for no other (`mut-attach-asks-again`). It says what waited for
  the SUBACK of the connection that ended, which will never be queued
  (`mut-news-wait-for-a-dead-suback`).
- **The process ends.** Nothing is known to the shard. A replay recovered is one
  that starts: `Attach` asks for the room. Without one the coordinator has the
  room.

The news of a page are one message in the model and two in the code, one behind
the other in the same lane: `CoordToShard::NotifyDirty`, then
`CoordToShard::ReplayRoom`.

The shard decides in a work turn of the session. Every event that can change a
decision asks for one (`NothingStranded`), and each has its mutant
(`mut-*-asks-no-turn`), in which the replay or the live QoS 0 message waits for
an event of another kind, which may never come.

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-removals` | Up to three copies, a store that may refuse, copies that expire and are removed at any time, one live QoS 0 message | every invariant and no deadlock |
| `repaired-full-store` | Up to seven copies in full pages of three, a store that stays full, no place for a page during a time | the same |
| `repaired-two-streams` | Two SUBSCRIBEs of up to two copies, each in a stream or, with none open, inline, a store that may refuse, one UNSUBSCRIBE, one live QoS 0 message | the same |
| `repaired-cut` | Up to three copies, a store that may refuse, no place for a page during a time, one connection lost at any time, one live QoS 0 message | the same |
| `repaired-cut-two-streams` | The same two SUBSCRIBEs, one UNSUBSCRIBE, one connection lost | the same |
| `repaired-restart` | Up to three copies, a store that may refuse, copies that expire and are removed, one restart at any time | the same |
| `repaired-restart-and-subscribe` | Two SUBSCRIBEs of up to two copies, inline or not, a store that may refuse, one restart at any time | the same |
| `mut-refused-asks-nobody` | A refused page tells the shard nothing | deadlock |
| `mut-refused-asks-at-once` | A refused page is asked again at once, for one copy | `NoPageInVain` violated |
| `mut-whole-page-after-one-copy` | A store that stays full: a full page is tried again after one copy | `FewRefusals` violated |
| `mut-one-by-one-asks-low` | The same store: the next single copy is asked at fewer copies than the limit, not at none | `NoPageInVain` violated |
| `mut-full-refuses-one-copy` | A store filled by others refuses the page of one copy too | `WaitHasAnEnd` violated |
| `mut-inline-under-a-stream` | A SUBSCRIBE commits its copies itself while a stream is open, the store being full | `NoPageInVain` violated |
| `mut-inline-under-a-stream-counted` | The same, and the count of the copies that wait moves at each commit | deadlock |
| `mut-released-plans-nothing` | The release of a place wakes nobody | deadlock |
| `mut-room-plans-nothing`, `mut-attach-plans-nothing` | Another event that lets the coordinator ask for a page does not make it plan | `NoPageForgotten` violated |
| `mut-room-before-the-scan` | The shard gives the room back before the copies of the page are in memory | `PageAskedWithRoom` violated |
| `mut-refused-copy-asks-at-once` | After the refusal of a page of one copy the next one is asked without waiting for a removal | `NoPageForNothing` violated |
| `mut-removal-ends-no-wait` | The removal of a copy that the shard has let go wakes nobody | `WaitHasAnEnd` violated |
| `mut-removal-in-flight-is-lost` | The page in flight does not note a removal | `WaitHasAnEnd` violated |
| `mut-fenced-loses-the-room` | The room is not given back by a page that found its stream gone | deadlock |
| `mut-start-lends-nothing` | The coordinator keeps the room when a replay starts | `PageAskedWithRoom` violated |
| `mut-start-lends-beside-a-page` | The start of a replay gives a room while a page is without an answer | `OneRoom` violated |
| `mut-start-lends-a-room-away` | The start of a replay gives a room while the shard has it, or it is on its way | `OneRoom` violated |
| `mut-removed-asks-no-read` | The end of a replay by an UNSUBSCRIBE asks for no read | deadlock |
| `mut-news-wait-for-a-dead-suback` | The news still wait for the SUBACK of the connection that ended | deadlock |
| `mut-attach-asks-again` | Every attachment asks for the room while a stream is open | `PageAskedWithRoom` violated |
| `mut-parked-keeps-the-room` | The live message that waits in the lane counts among the copies that are left to send | deadlock |
| `mut-sent-asks-no-turn`, `mut-acknowledged-asks-no-turn`, `mut-expired-asks-no-turn`, `mut-clock-asks-no-turn`, `mut-refused-claim-asks-no-turn`, `mut-scan-asks-no-turn` | One event asks for no work turn: a copy sent, acknowledged, removed while it was to be sent, found expired, or whose claim is refused, and the end of a scan | `NothingStranded` violated |
| `reach-page-waits-for-the-sweep`, `reach-removal-before-the-refusal`, `reach-refused-page-waits`, `reach-fenced-page` | The next page waits for the sweep, and for nothing else; a removal is learned before the refusal; a refused page waits for the last copy; a page finds its stream gone | reached |
| `reach-refused-again` | In a store that stays full, a full page is refused for the third time, twice a full page of copies being taken one by one | reached |
| `reach-one-copy`, `reach-page-waits-for-others` | A page of one copy is asked at no copy; a page waits for a place while nothing of its session is left to end | reached |
| `reach-start-beside-recovered-copies`, `reach-start-beside-a-page` | After a restart the first page of a replay waits for the copies recovered; a replay starts while the page of another, removed since, is without an answer | reached |
| `reach-page-beside-inline-copies` | A page is asked while copies committed inline before its stream wait, the shard having had the room for a replay removed since | reached |
| `reach-subscribe-under-a-stream` | A SUBSCRIBE of one copy opens a stream while the first one is being replayed | reached |
| `reach-notice-across-attach`, `reach-news-in-attach` | A notice on its way when the next connection opens; the attachment tells of a page | reached |
| `reach-live-behind-a-page-that-waits`, `reach-live-behind-a-refused-page` | A live message waits in the lane behind a page that waits for the copies before it; behind a page of one copy that waits for the last of them | reached |

Tests of the paged replay replay these counterexamples in the core, with one
owner for both roles or with each of the two owners alone. Those that need the
messages between the two threads are replayed in the runtime, with one shard or
two.

| Counterexample | Replayed by |
| - | - |
| `mut-whole-page-after-one-copy` | `a_full_store_refuses_few_pages` |
| `mut-refused-asks-nobody`, `mut-refused-asks-at-once`, `mut-one-by-one-asks-low` | `a_page_waits_for_the_room_of_the_shard`, `a_refused_page_is_asked_again_with_one_copy` |
| `mut-start-lends-nothing`, `mut-start-lends-beside-a-page` | `a_new_replay_waits_for_the_room_of_the_last_one` |
| `mut-released-plans-nothing` | `a_page_waits_for_a_receipt` |
| `mut-attach-asks-again` | `a_page_waits_for_the_room_of_the_shard`: the room is asked for once |
| `mut-room-before-the-scan`, `mut-acknowledged-asks-no-turn` | `a_shard_gives_the_room_when_few_copies_are_left` |
| `mut-fenced-loses-the-room` | `a_late_page_leaves_the_replay_that_follows_it`, `a_page_waits_for_the_room_of_the_shard` |
| `mut-removed-asks-no-read` | `the_replays_follow_the_subscriptions`, `an_unsubscribe_that_ends_a_replay_names_the_session` |
| `mut-full-refuses-one-copy` | `a_full_store_serves_one_message_at_a_time`, of the stores |
| `mut-refused-copy-asks-at-once`, `mut-removal-ends-no-wait`, `mut-removal-in-flight-is-lost` | `a_page_waits_until_an_expired_copy_is_removed`, with the removal after the refusal and before it |
| `mut-inline-under-a-stream`, `mut-inline-under-a-stream-counted` | `a_small_subscription_during_a_replay_comes_after_it`, of the stores |
| `mut-parked-keeps-the-room` | `live_qos0_waits_for_the_copies`: the next page is asked while the lane is full |
| `mut-start-lends-a-room-away` | `a_replay_that_starts_asks_for_no_second_room` |
| `mut-sent-asks-no-turn`, `mut-expired-asks-no-turn`, `mut-clock-asks-no-turn`, `mut-refused-claim-asks-no-turn` | `a_shard_gives_the_room_however_the_last_copy_leaves` |
| `mut-room-plans-nothing`, `mut-scan-asks-no-turn` | `a_long_replay_comes_whole_before_the_live_messages`, of the runtime |
| `mut-attach-plans-nothing` | `a_page_due_while_the_client_is_away_is_asked_when_it_returns`, of the runtime |
| `mut-news-wait-for-a-dead-suback` | `a_long_replay_begins_without_the_suback_of_a_lost_connection`, of the runtime |

`a_long_replay_goes_on_after_a_restart`, of the runtime, catches a wider defect
than the last one: every new connection loses the news.

Two answers of the store are not here: a page of one copy refused for want of a
receipt in the store, and a page that stores no copy without ending its stream.
Nor is a copy of an unknown age, which no sweep would remove: the times of the
messages are to hold across a restart, so that there are none.

The scan is one read: its pages, the claims and the order of the deliveries are
those of `MShardReplayHold`. The memory of the shard has room for every row: what
a read does without it is not here. A copy finishes in the store and in the shard's
memory in one step.

A client has one change of its subscriptions with the store at a time
(`Changes::of`), and the wait for a removal relies on it. Were a SUBSCRIBE applied
before the answer to an earlier UNSUBSCRIBE of the same client, the count of the
replay that this one ended would pass to the next: a page of one copy would be
asked, and refused, beside copies that have not expired, and the coordinator would
wait for a removal that is not to come.

## MLeaseOwnRead: a read the shard decides by itself

A session that finds all the reads of its shard in use takes a place in a
line. If a message of the coordinator has it read before its turn comes,
the place stays, and gave it one more read later. By then its lease may be
published, and nothing tells the coordinator, which goes on reserving
identifiers on it. The read then finds a row whose committed claim is on
its way to the shard: the subscriber acknowledges the delivery, the claim
comes, and the row is inserted and sent again.

A row that is not sent yet may also be without its content: its claim
found no room for it, or the row gave it up to a read that needed the
memory. The session is then read again, and nothing tells the coordinator
either.

`MLeaseOwnRead` takes the steps of `MInlineLease` and adds these reads.
`Ways` says which of them a run has. `OwnRead` says what such a read brings
while the lease is published:

- `every-row`: what the store holds, as before the repair;
- `rows-held`, the rule: the contents of the rows the shard holds, and no
  other row. None starts if no row lacks its content, so a kept place reads
  nothing (`Owner::shard_lease_published`). The shard misses no row: it is
  caught up when it publishes the lease, and a stored row comes with a
  message, which withdraws it;
- `judged-at-its-page`: the same, decided when the page comes instead of
  when the read is asked for. A message may withdraw the lease in between,
  and the page then brings every row that the store held.

| Configuration | Behaviour | Expected |
| - | - | - |
| `repaired-unknown` | the repair, unknown answers | every invariant holds |
| `repaired-replay` | the repair, a replay, N = 1 | every invariant holds |
| `released-duplicate` | before the repair | `NoDuplicate` violated |
| `released-ids` | before the repair | `UniqueIds` violated: the claim found by the read is acknowledged, its identifier goes to the next claim, and the first claim comes |
| `mut-claim-reads-every-row` | a claim without room has every row read | `NoDuplicate` violated |
| `mut-given-up-reads-every-row` | a content given up has every row read | `NoDuplicate` violated |
| `mut-judged-at-its-page` | the read is judged by the lease when its page comes, N = 3 | `NoDuplicate` violated |

N = 2 elsewhere. The page judged when it comes needs three messages: one
whose claim finds no room, one whose claim is on its way, and one that
withdraws the lease. One place is kept in a run, and a row is without its
content once. Under the repair the model lets the place wait until the lease
is withdrawn, where the code drops it: the model has more behaviours than the
code. The cursors of the reads are outside the model: that a read of the
contents moves none of them is for the tests to show.

## Trace check

Lot 14, slice 5 (ADR 0072 §4). A run on real threads is recorded under the
test-only feature `model-trace` and judged against MInlineLease (the
repair: `HoldBehind`, `ScanGate`, `NotifyAfterStep`, `PublishWaits`;
Mutation `none`) by `models/check_trace.py` (the family's code is
`models/trace_inline_lease.py`) and `trace/MInlineLeaseTrace.tla`.

**What it establishes, and only that.** The recorded run of
`runtime::tests::sharded_lease::lease_trace::lease_records_a_trace_of_the_inline_lease_family`
has an interleaving of its two threads, within their orders and edges, that
is an execution of MInlineLease with N 2, Ids 1..4, Cap 2, no unknown
answer and no replay, from the state after Attach, Recv, Scan and
TryPublish with no row, that consumes every record, matches every
observation below and keeps the model's six invariants; its `End` is
taken only in `Terminal`, with the lease eligible, no identifier in its
bitmap, `in_flight` 0 and the subscriber's reads 1, 2 in that order. It
witnesses both inline admissions, each with the identifier the lease gave,
the room it read and the admission operation submitted with its claim and
delivery; the outcome the store holds for that operation, read by
operation before its reply is handed to the owner; the reply, batch, claim
and applied row bound to that operation and delivery; each claim's send
and receipt on the lane, both ends observing the same message; the row
inserted; each PUBLISH the shard sent, read by the subscriber, its PUBACK
sent by the subscriber and received by the shard, which sends no PUBLISH
while one is outstanding (Receive Maximum 1); and the finish that clears
the bit its `fetch_and` returned set and decrements `in_flight`. The run
withholds the first PUBACK until the shard holds both claims, so the
shard's window is exercised: the second claim is applied while the first
is outstanding, and sent only after its PUBACK.

The run whose reservation skips the room check (`SKIP_CAP_CHECK`,
`cfg(test)`, Loom's `SkipInFlightCapCheck`), N 3, is refused by the model
without coverage, at its third `Admit`, which read `in_flight` 2 with cap 2.
It is credited only so (`Fixture.credit`): that admission read the room
full, and the same run without that decision (its third publication and
everything it caused removed, `trace_inline_lease.repaired`) is accepted.
Nothing is established about stored admissions, dirty messages and
barriers, reads of the store, held claims, unknown answers and
resolutions, rollbacks, the subscription replay, more than one session,
publisher or shard, or any other schedule.

**The run.** Two delivery shards, durable SQLite. The subscriber connects
with Receive Maximum 1 (a lease room of 2) and subscribes at QoS 1; the
test serves the runtime, without sleeping, until the shard publishes its
lease, then drains the shard's lane with a `ShardTest::PendingInline`
round trip, so that both sides of the lane count from its first message
of the run. It names the run, the session, the shard expected to hold it
(`ShardPool::shard_index`) and the store's file in the pool's
`LeaseTrace`, records `Start`, hands N QoS 1 PUBLISH packets of the
publisher to the coordinator and admits them in one `drain_inputs` pass.
It serves the runtime and polls the subscriber's socket, without
sleeping: it reads the first PUBLISH and withholds its PUBACK until the
coordinator has sent every claim and a `PendingInline` round trip finds
none waiting on the shard, checks that no second PUBLISH arrived, then
acknowledges each PUBLISH it reads, until it read N and the lease's
`in_flight` reads 0; it records `End` and clears the run.

**Collection.** The test thread is the coordinator and the subscriber and
installs its recorder (`model_trace::begin_thread`, component `lease`).
The pool owns the run's `LeaseTrace` (the run id, the traced session, its
shard's owner, the store's file) and hands it to each of its shard
threads; only the expected shard records, installing a recorder for
itself on its first record of the run (`model_trace::emit_product`) and
handing its buffer over at its exit, when the runtime is shut down. Its
sends are filtered by the same owner. No global names the run. Plain
`model_trace::emit` records nothing on a real-thread recorder. Edges: the
lane, `lane<owner>:<n>` (the coordinator's n-th send to the expected
shard, the shard's n-th receipt, which must observe the same message,
other sessions' included); the subscriber's PUBACK, `puback<id>`, sent
where it is written and received where the shard decodes it; and an
`Admit` that read an acknowledged sequence other than the start's follows
the one `Publish` of that sequence (none in the kept runs). No order
between the threads is read from anything else. The store's application
of an admission (`StoreApply`) is not recorded: it is a hidden step, of
a submitted admission only, that must precede the `Durable` read of its
operation, which must see it committed.

**Records.** Operations are `<incarnation>:<owner>:<epoch>:<sequence>`
and deliveries `<publication>/<index>`, checked canonical and of one store
incarnation and epoch. Publications are numbered by the order of their
submitted admissions; every reply, batch, claim, lane message and applied
row names the submitted operation, identifier and delivery of its
publication, each submitted once; lease sequences are renumbered from the
start's (`d - start + 1`), which keeps their order. Submit, Durable, Read,
Puback and PubackRecv are stutters of MInlineLease checked against its
state and the trace's own state of the wire (the PUBLISH packets sent and
not read, those read and not acknowledged, those whose PUBACK the shard
has not received, which `RM` bounds).

| Record | Thread | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `Start` | coord | the test, once the lane is drained | the initial state | the session, its expected shard, the lease's `dirty_seq`, `acked_dirty_seq`, eligibility, `in_flight` and bitmap |
| `Admit` | coord | `ShardPool::try_reserve` (`InlineClaimOracle`), after `InlineClaimLease::try_reserve` granted | `Admit`, inline branch | the identifier claimed; `dirty_seq`, `acked_dirty_seq`, the cap and `in_flight` as the reservation read them |
| `Submit` | coord | `Sink::offer`, a `Persist` of an admission naming the session, once the writer took it | stutter: the publication admitted inline with that identifier | the operation, its claim of the session with identifier and delivery |
| `Durable` | coord | `Runtime::writer_results`, the reply of a submitted operation, before it is queued for the owner: `SqliteStore::inspect` of the store's file | stutter: the store applied it | whether the store holds it committed (`PublicationAdmitted`) |
| `Reply` | coord | `Runtime::shard_post_step`, the reply captured in `drain_inputs` before the step that applied it | `Reply` | the operation, the outcome, the batch's operation, the session's claims |
| `Send` | coord | `ShardPool::send_to` to the expected shard, once sent | `CoordSend`; a message for no traced session is a stutter | the kind, the sessions it concerns, the session's claims |
| `Recv` | dshard | `DeliveryShardWorker::handle_coord_message`, on entry | `Recv`; as `Send` | as `Send` |
| `Apply` | dshard | `drain_waiting`: before the first thing the step emits, or after the step applied | `ApplyInline` | the claim, identifier and delivery; whether the row was inserted (the step emitted, or the session's rows in the core, `Owner::shard_inline_eligibility`, grew by it) |
| `Emit` | dshard | `ShardSink::offer`, a PUBLISH the connection took | `Emit`, within the window | the identifier |
| `Read` | coord | the test, a PUBLISH read from the subscriber's socket | stutter: the next PUBLISH on the wire | the identifier, the payload |
| `Puback` | coord | the test, the PUBACK written | stutter | the identifier |
| `PubackRecv` | dshard | the shard's `drain_io_events`, a PUBACK decoded | stutter: the window frees it | the identifier |
| `Ack` | dshard | the shard's `drain_inputs`, after the step that finished a delivery and its `release_pi` | `Ack`, of a delivery whose PUBACK was received | the identifier, whether the lease was published, the identifier `release_pi` cleared, the bit `fetch_and` returned, whether `in_flight` was decremented |
| `Publish` | dshard | `try_publish_lease`, after `publish_eligible` | `TryPublish` | the acknowledged sequence, `in_flight`, the identifiers |
| `End` | coord | the test, after the subscriber read and acknowledged every publication and `in_flight` reads 0 | terminal: `Terminal`, the state, the wire empty | the lease's atomics |

`Unreserved`, `MarkIneligible`, `Rollback` and `Hold` (the coordinator's
stored admission, its mark, a claim given back, a committed claim of the
session held back), `Scan` (the shard's read of the session's work,
`ShardSink::offer` of `LoadWork`) and `ApplyUndone` (a claim's step that
emitted and was not applied, which no model step does) are recorded and
refused as outside the scope; so are a reply that is not an admission's
commit with one inline claim, a durable read that does not find it
committed, an `Apply` whose row was not inserted or is not known to be, and
a message other than `InlineCommitted` that concerns the session.

**Not covered.** The order between an `Ack`'s `fetch_and` and an
`Admit`'s `fetch_or` on one word of the bitmap, which only that word's
modification order fixes: it is left to TLC's search. From a published
lease nothing in the scope invalidates it, so no `Publish` occurs within
a run: a publication of the acknowledged sequence with a bitmap missing a
live identifier, followed by a second reservation of it, would be refused
only by TLC's search, and the kept runs give no evidence about
republishing a bitmap under contention. Adjacent steps of one thread that
are independent commute (`COMMUTING` in the selftests: another
publication's step, or a message for no session); the checks accept both
orders of each, and the selftests assert it. The scan, dirty messages and
barriers, held claims, unknown answers, the replay and more than one
session are outside the scope.

**Fixtures.** `trace/lease.ndjson` (accepted) and
`trace/lease-skip-cap-check.ndjson` (refused by the model without
coverage, credited as above), recorded by
`python -B models/check_trace.py --record` (tests `lease_records_*`). A
run on real threads is not the same text each time (the store's
incarnation is random): a fresh recording is judged by its verdict.
Selftests: `models/test_trace_inline_lease.py`; those named
`test_audit_*` replay wrong runs an audit found accepted.
