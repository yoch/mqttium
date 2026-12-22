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
| `ApplyInline` | `DeliveryShardWorker::drain_pending_inline`, `Owner::step_shard_inline_committed` | `a_session_is_read_only_after_the_claims_that_came_before_its_barrier` |
| `Scan` | `Owner::plan_work`, `Deliveries::free_packet_id` | `a_read_of_the_store_does_not_deliver_a_claim_the_coordinator_still_owes` |
| `Emit` | `Owner::plan_delivery_emit` on the shard | `an_inline_claim_does_not_overtake_one_whose_outcome_is_unknown` |
| `Ack` | the shard's finish of a delivery, `InlineClaimLease::release_pi` | `a_read_of_the_store_does_not_deliver_a_claim_the_coordinator_still_owes` |
| `TryPublish` | `DeliveryShardWorker::try_publish_lease`, `InlineClaimLease::publish_eligible` | `a_published_lease_keeps_the_identifier_of_a_waiting_committed_claim` |
| `Done` | none: the run is over | none |
| `StoreApplyPub` | Store writer applies the next queued live publication in FIFO lane order (`MShardReplayHold`). | to be written with sharded replay hold |
| `SubscribeCommit` | Store commits a paged SUBSCRIBE on the route lane (`MShardReplayHold`). | to be written with sharded replay hold |
| `ReplayCommit` | Store commits a bounded replay page for an active stream (`MShardReplayHold`). | to be written with sharded replay hold |
| `AdmitQos0` | Coordinator forwards a post-subscribe live QoS 0 message on the shard's ordered channel (`MShardReplayHold`). | to be written with sharded replay hold |
| `ReplyPub` | Coordinator steps a live publication reply (`MShardReplayHold`). | to be written with sharded replay hold |
| `ResolvePub` | Coordinator resolves an unknown live publication from its receipt (`MShardReplayHold`). | to be written with sharded replay hold |
| `CoordApplySub` | Coordinator commits paged SUBSCRIBE, marks lease dirty, and queues replay hold ahead of subsequent live QoS 0 (`MShardReplayHold`). | to be written with sharded replay hold |
| `CoordApplyReplay` | Coordinator applies replay page exhaustion, marking dirty and pairing hold release with the scan sequence (`MShardReplayHold`). | to be written with sharded replay hold |
| `BeginRead` | Delivery shard starts an asynchronous work-page read (`MShardReplayHold`). | to be written with sharded replay hold |
| `StoreRead` | Store executes `read_work` computing active replay frontier inside the same read (`MShardReplayHold`). | to be written with sharded replay hold |
| `CompleteRead` | Delivery shard applies `WorkPage` with exact `order_rev` and store-computed frontier (`MShardReplayHold`). | to be written with sharded replay hold |
| `DrainQos0` | Delivery shard wakes and drains parked live QoS 0 once stream hold, post-clear scan, and unsent replay copies clear (`MShardReplayHold`). | to be written with sharded replay hold |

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
| `Apply` | dshard | `drain_pending_inline`: before the first thing the step emits, or after the step applied | `ApplyInline` | the claim, identifier and delivery; whether the row was inserted (the step emitted, or the session's rows in the core, `Owner::shard_inline_eligibility`, grew by it) |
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
