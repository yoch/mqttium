# MReservedAnswers

The places of one connection's output queue reserved for the answers of
the packets the coordinator took (product guide, "Bounds and transport").

## Mechanism

- `Runtime::answer_held` takes a packet answered with a frame only with a
  place reserved by `Connection::reserve_answers`, once a visit for as
  many packets as the visit may take; `Runtime::end_answer_visit` gives
  back what the visit did not use.
- `ConnCore::try_send` queues an answer (`Producer::CoordinatorAnswer`,
  `Producer::CoordinatorSuback`) in any free place and pays one
  reservation; every other frame is refused while the queue and the
  reservations fill it.
- `Runtime::reconcile_answers`, after each dispatch, lowers each listed
  connection's reservations to the answers it is still owed
  (`Runtime::held_answers`: `Owner::owed_answers`, a waiting publication,
  a request of several filters; `Runtime::count_queued_answers`: the
  lanes and the effect box), never raises them, and wakes a producer that
  waits for a freed place (`ConnCore::lower_reserved_answers`).
- With `Deliveries`, a delivery of the coordinator (`Effect::EmitPublish`)
  leaves the effect box in the order of its connection's two classes
  (`Outbox::dispatch`, `Effect::blocks_wire_of`, `ReplaySink`): refused
  for want of room, it holds the deliveries drafted behind it and no
  answer, and the connection's input is not read meanwhile
  (`blocked_output`). `Blocks` is that predicate; `delivery_blocks_answer`
  restores the released rule, under which every later frame waited behind
  it and a delivery drafted ahead of answers still owed in the store
  pinned them for a client that does not read: the comparison
  configuration keeps that counterexample.
- With `MaxUnres`, a frame that answers no packet of its connection (a
  PUBREL resent after a reconnection, `Effect::EmitFrame` with `answer`
  false) is of the delivery class: it takes a place beside the
  reservations and pays none (`Producer::Coordinator`). The
  `unreserved_answer_pays` mutation queues it as an answer. The answers
  drafted before it leave first, in their order (`unresAhead`, the reverse
  edge of `Blocks`); the `unreserved_passes_answer` mutation lets it leave
  before them.
- `bypassed` records an answer queued while a refused delivery waits
  ahead of it, and the `reach-answer-passes-delivery` configuration
  requires that it happens; `passed` records a frame of the delivery class
  that left before an answer drafted ahead of it.
- After a reconciliation every answer owed holds its reservation
  (`OwedHaveReservations`), which finds a reservation lost to another
  frame even while free places let `AnswersHavePlaces` hold.
- Not modelled: a retained replay refused for want of room, which leaves
  the connection's input read, and the PUBREL a delivery shard drafts for
  a routed PUBREC, for which no place is reserved. Every refused delivery
  here stops the taking of packets (`TakeAnswer`).

## Configurations

| Configuration | Kind | Expected | Replayed by |
| --- | --- | --- | --- |
| `repaired-unread` | repaired | pass | |
| `repaired-reading` | repaired | pass | |
| `repaired-unread-deliveries` | repaired | pass | `answer_after_a_delivery_claim_keeps_its_place`, `a_pubrel_resent_after_a_reconnection_uses_no_reserved_place` |
| `repaired-reading-deliveries` | repaired | pass | |
| `guard-no-reconcile` | guard | `ReservedWithinOwed` violated | `reserved_answers_never_leak_on_error_or_close` |
| `guard-shard-ignores-reservation` | guard | `QueueAndReservedFit` violated | `answers_taken_with_room_another_frame_then_takes_pin_the_box`, `shard_writes_cannot_steal_reserved_answer_slots` |
| `guard-drop-store-pending-owed` | guard | `AnswersHavePlaces` violated | `persisted_qos1_publish_keeps_reservation_across_dispatches`, `multi_unit_subscribe_reserves_one_slot_until_suback`, `held_answer_keeps_reservation_until_released`, `pubrel_awaiting_termination_keeps_reservation` |
| `guard-lost-wake-on-lower` | guard | `NoStrandedWaiter` violated | `a_lowered_reservation_wakes_the_shard_it_refused` |
| `guard-unreserved-answer-pays` | guard | `AnswersHavePlaces` violated | `a_pubrel_resent_after_a_reconnection_uses_no_reserved_place` |
| `guard-unreserved-passes-answer` | guard | `NoFramePassesAnAnswer` violated | `a_waiting_answer_holds_every_later_frame_of_its_connection` |
| `reach-contended-answer` | reach | `NoContendedAnswerWitness` violated | |
| `reach-answer-passes-delivery` | reach | `NoBypassWitness` violated | |
| `comparison-answer-behind-refused-delivery` | comparison | `ReservedAnswerCanSend` violated (released rule, `delivery_blocks_answer`) | `answer_after_a_delivery_claim_keeps_its_place` |

The configurations other than the two `-deliveries` ones, the comparison
and `reach-answer-passes-delivery` set `Deliveries = FALSE`; `MaxUnres` is
1 in the two `-deliveries` ones and the two `unreserved` guards, 0
elsewhere.

Every step is atomic: it runs under the `outgoing` lock, or, on a
connection without a delivery shard, on the coordinator's thread, the
only one that reads or writes the reservations then. Outside the lock,
that thread reads two flags the I/O thread writes under it
(`outgoing_pending`, `coordinator_waiter`): the I/O thread only clears
them, and a stale value set takes the locked path, so a stale read can
neither grant a place the queue holds nor lose a wake. No Loom harness
covers these two reads.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `TakeAnswer` | `Runtime::answer_held` with a place from `Connection::reserve_answers` (`ConnCore::reserve_answers`), the packet given to the core by `Runtime::packet_at` | `answers_taken_with_room_another_frame_then_takes_pin_the_box` |
| `EntersStore` | the owner applies the packet and its answer waits for the store or its turn (`Owner::owed_answers`) | `persisted_qos1_publish_keeps_reservation_across_dispatches` |
| `AnswerPlanned` | the owner plans the answer at once (`Effect::EmitFrame` in the effect box) | `answers_taken_with_room_another_frame_then_takes_pin_the_box` |
| `StoreAnswers` | the store's answer applied: the PUBACK or SUBACK is planned | `persisted_qos1_publish_keeps_reservation_across_dispatches` |
| `InputDrops` | a packet that ends owing nothing: a refusing PUBREC, a close that purges the lanes | `reserved_answers_never_leak_on_error_or_close` |
| `StoreDrops` | an exchange that ends owing nothing in the owner: the end or takeover of its session | `reserved_answers_never_leak_on_error_or_close` |
| `SendAnswer` | `Connection::try_send_answer`, `ConnCore::try_send` with `Producer::CoordinatorAnswer`: any free place, one reservation paid; not held by a refused delivery (`Effect::blocks_wire_of`), in the order of the answers | `multi_unit_subscribe_reserves_one_slot_until_suback`, `answer_after_a_delivery_claim_keeps_its_place` |
| `OtherWrite` | `ConnCore::try_send` for `Producer::Shard` and the coordinator's other frames: a place beside the reservations, else `outgoing_waiter` | `a_lowered_reservation_wakes_the_shard_it_refused` |
| `ClientReads` | `ConnCore::pop_outgoing_batch` and its wakes | `healthy_qos2_256_pubrecs_unthrottled` |
| `Reconcile` | `Runtime::reconcile_answers` after `Runtime::dispatch_effects`, `ConnCore::lower_reserved_answers` | `reserved_answers_never_leak_on_error_or_close` |
| `CoordDelivery` | `Effect::EmitPublish` through `Outbox::dispatch` and `Producer::Coordinator`, a delivery whose claim commits before the answer it is ahead of | `answer_after_a_delivery_claim_keeps_its_place` |
| `RetryDelivery` | the refused delivery dispatched again once its output has room | `a_refused_delivery_reserves_nothing_behind_it` |
| `UnreservedEnters` | `Owner::plan_delivery_emit` drafts a PUBREL whose PUBREC was observed on another generation (`Delivery::pubrec_on`): `Effect::EmitFrame` with `answer` false | `a_pubrel_resent_after_a_reconnection_uses_no_reserved_place` |
| `SendUnreserved` | the sink queues it with `Connection::try_send_outgoing` (`Producer::Coordinator`), behind a refused delivery and the answers drafted before it (`Effect::blocks_wire_of`); `Runtime::count_queued_answers` does not count it | `a_pubrel_resent_after_a_reconnection_uses_no_reserved_place`, `a_waiting_answer_holds_every_later_frame_of_its_connection` |
