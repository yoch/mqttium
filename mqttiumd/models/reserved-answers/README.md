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
  leaves the effect box in its connection's order (`Outbox::dispatch`):
  refused for want of room, it holds every answer drafted behind it, and
  the connection's input is not read meanwhile (`blocked_output`). A
  delivery drafted ahead of answers still owed in the store pins them for
  a client that does not read: the comparison configuration keeps that
  counterexample, the known limit of the product guide, until the rule of
  the box's order is decided; no repaired configuration covers it yet.

## Configurations

| Configuration | Kind | Expected | Replayed by |
| --- | --- | --- | --- |
| `repaired-unread` | repaired | pass | |
| `repaired-reading` | repaired | pass | |
| `repaired-reading-deliveries` | repaired | pass (the reservations' invariants with coordinator deliveries; not `AnswerNotBehindRefusedDelivery`) | |
| `guard-no-reconcile` | guard | `ReservedWithinOwed` violated | `reserved_answers_never_leak_on_error_or_close` |
| `guard-shard-ignores-reservation` | guard | `QueueAndReservedFit` violated | `answers_taken_with_room_another_frame_then_takes_pin_the_box`, `shard_writes_cannot_steal_reserved_answer_slots` |
| `guard-drop-store-pending-owed` | guard | `AnswersHavePlaces` violated | `persisted_qos1_publish_keeps_reservation_across_dispatches`, `multi_unit_subscribe_reserves_one_slot_until_suback`, `held_answer_keeps_reservation_until_released`, `pubrel_awaiting_termination_keeps_reservation` |
| `guard-lost-wake-on-lower` | guard | `NoStrandedWaiter` violated | `a_lowered_reservation_wakes_the_shard_it_refused` |
| `reach-contended-answer` | reach | `NoContendedAnswerWitness` violated | |
| `comparison-answer-behind-refused-delivery` | comparison | `AnswerNotBehindRefusedDelivery` violated (released behaviour) | `answer_after_a_delivery_claim_keeps_its_place` (ignored: known failure) |

The configurations other than `repaired-reading-deliveries` and the
comparison set `Deliveries = FALSE`.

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
| `SendAnswer` | `Connection::try_send_answer`, `ConnCore::try_send` with `Producer::CoordinatorAnswer`: any free place, one reservation paid | `multi_unit_subscribe_reserves_one_slot_until_suback` |
| `OtherWrite` | `ConnCore::try_send` for `Producer::Shard` and the coordinator's other frames: a place beside the reservations, else `outgoing_waiter` | `a_lowered_reservation_wakes_the_shard_it_refused` |
| `ClientReads` | `ConnCore::pop_outgoing_batch` and its wakes | `healthy_qos2_256_pubrecs_unthrottled` |
| `Reconcile` | `Runtime::reconcile_answers` after `Runtime::dispatch_effects`, `ConnCore::lower_reserved_answers` | `reserved_answers_never_leak_on_error_or_close` |
| `CoordDelivery` | `Effect::EmitPublish` through `Outbox::dispatch` and `Producer::Coordinator`, a delivery whose claim commits before the answer it is ahead of | `answer_after_a_delivery_claim_keeps_its_place` |
| `RetryDelivery` | the refused delivery dispatched again once its output has room | `a_refused_delivery_reserves_nothing_behind_it` |
