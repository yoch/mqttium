# 0069 — Concurrent distinct-client session open batching

Status: **Accepted** (8 December 2026, by the repository owner; proposed on 27 November 2026, amended on acceptance by section 3, lifecycle operations of disjoint entities; amended on 13 December 2026, by the project owner, by the guarantees for opens set aside in section 3). Amends [decision 0048](0048-runtime-limits.md) (`LIFECYCLE_IN_FLIGHT`, `CONTROL_QUEUE`) and [decision 0030](0030-finite-session-expiry.md) (the singleton owner flight).

## Context

Under [ADR 0048](0048-runtime-limits.md), session lifecycle operations ran one
at a time: the core owner held `Option<Flight>` and the runtime enforced
`LIFECYCLE_IN_FLIGHT = 1` over a four-slot `CONTROL_QUEUE`. Every incoming
`CONNECT` therefore incurred a full serial durable commit (`fsync` in `log`
and `durable` storage modes) before the next distinct client could even enter
the store. Under connection storms (hundreds of distinct clients connecting
simultaneously, reserve R4 in
[`../missions/L11-optimisation.md`](../missions/L11-optimisation.md)), session
opening throughput was capped at one client per `fsync` round-trip.

## Decision

1. **Bounded concurrent distinct-client opens in the core owner**:
   `Owner::lifecycle` holds up to `MAX_CONCURRENT_SESSION_OPENS = 16`
   simultaneous flights instead of `Option<Flight>`.
   - A `SessionAction::Open*` flight is marked `batch_safe` only when it cannot
     retire another session, cannot take over an active connection, and cannot
     trigger an inline close follow-up:
     - `will.is_some() || expiry != SessionExpiry::OnDisconnect`, and
     - either `known.is_none()` (brand-new `client_id`) or a non-destructive
       resume of a detached, non-expired, non-`OnDisconnect` session with
       `clean_start == false`.
   - When `lifecycle` is non-empty, a new open may join the batch only if:
     - the new open and every currently in-flight lifecycle entry are
       `batch_safe`,
     - `lifecycle.len() < MAX_CONCURRENT_SESSION_OPENS`,
     - neither `client_id` nor `connection` collides with any in-flight
       lifecycle entry, and
     - for fresh creations (`known.is_none()`),
       `sessions.len() + pending_fresh < sessions.capacity()` so the batch
       cannot overcommit session capacity.
   - Superseded by section 3 for every operation but live takeovers,
     destructive clean starts and expired replacements: all exclusive
     transitions (`Close`, `Detach`, `Expire`, `EndWill`, live
     connection takeovers, destructive `clean_start`, expired replacements,
     and non-Will `OnDisconnect` opens) wait until `lifecycle.is_empty()` and
     block any concurrent open until they finish.
   - `Change::Submit`, `Change::TransportClosed`, `Change::Await`,
     `Change::Applied`, and `Change::Refused` address their exact
     `OperationId`, so batch replies may complete in any order and each flight
     retains its own resolution deadline and idempotent `ResolveAndFence` path.
2. **Runtime and store-writer batching (amending ADR 0048)**:
   - `LIFECYCLE_IN_FLIGHT` is raised from `1` to `16`.
   - `CONTROL_QUEUE` is raised from `4` to `32` so all 16 concurrent lifecycle
     commands plus reserved receipt collection and message-expiry controls fit
     without stalling the control lane.
   - In `writer.rs`, consecutive `ControlRequest::Lifecycle(Effect::Persist)`
     items on the coordinator lane (when `group > 1`, i.e. outside single-step
     test-hook mode) coalesce into one atomic `store.apply_group(&commands)`
     transaction, preserving per-command `record_applied`, `record_result`, and
     FIFO `ControlResponse::Lifecycle` ordering.
   - `Runtime` tracks out-of-order completions within an active batch in a
     bounded `batch_session_changes` vector alongside `last_session_change`,
     preserving stale-replay fencing across epochs and past batches without
     unbounded memory growth.

3. **Lifecycle operations of disjoint entities (amendment of 8 December
   2026)**. Section 1's exclusion of every operation other than a batch-safe
   open is replaced. Expiries, detachments, closes, Will ends and session
   opens were applied one at a time for the whole broker, so a CONNECT
   starved behind a mass expiry or a burst of disconnections while the
   store already grouped any lifecycle commands (`SqliteStore::apply_group`,
   a savepoint per member).
   - **Admission** (`Owner::lifecycle_admits`). Any operation joins an idle
     lifecycle. Otherwise an operation joins the live flights when: neither
     it nor a live flight is exclusive (a live takeover, a destructive clean
     start, an expired replacement); fewer than
     `MAX_CONCURRENT_SESSION_OPENS` flights are live; no live flight shares
     its client identifier, its session or its connection (an expiry has
     no connection: its placeholder generation is never compared); no
     fenced end of its session waits; a fresh open fits the sessions held
     plus the fresh opens in flight, an uncommitted expiry or close freeing
     nothing (alone, a fresh open at capacity is still admitted and the
     store refuses it with 0x97); an operation that may leave a fenced end
     (an end, an open with expiry on disconnect without a Will, an
     exclusive open, whose close follow-ups take their place without a new
     admission) is admitted only while the fenced ends plus the live ones
     that may leave one stay below the bound of the fenced ends
     (`MAX_CONCURRENT_SESSION_OPENS`). The transport-closed and
     fenced-end reissue planners admit as the others do.
   - **Route revision**. The owner merges the route revision of an applied
     answer by its maximum, and checks the revision an answer carries
     against the revision it held when the operation was submitted
     (`Flight::submitted_revision`): one open beside one close in a group
     is enough for the open's answer, carrying the revision before the
     close, to be applied after the close's. Between two answers of one
     group the owner may hold a revision equal to the store's while it
     still holds a session whose close the store committed and whose answer
     it has not applied (an answer lost and awaiting its resolution): it
     only ever holds extra sessions, never misses one. A page of the Will
     inventory read then carries that revision, which the store accepts; a
     stale target is refused by the store's check of each target session
     (`PreconditionFailed`, the Will retried at its deadline), no longer by
     the revision. Any future reader of the route table during a live
     lifecycle must likewise check each target; PUBLISH and SUBSCRIBE
     admissions need an empty lifecycle, when every answer is applied.
   - **Progress** (the rule chosen from the model). The drain barrier
     (`Owner::set_lifecycle_barrier`, set by the runtime before each
     lifecycle step): nothing joins a live lifecycle while a PUBLISH,
     SUBSCRIBE or UNSUBSCRIBE deferred by the adapter may wait for it to
     empty (`Runtime::route_admission_deferred`, a count of the deferred
     route packets kept where they are deferred and taken back), or while a
     CONNECT waits for its own pending Will (`Runtime::will_connect_waits`:
     its Will check answered that the Will is still stored, and the store
     refuses its open until the Will is published). While such a CONNECT
     waits, the read of the Will inventory, which needs an empty lifecycle,
     goes first once an answer empties it: no operation joins the idle
     lifecycle while that read could start (`Owner::set_will_read_first`),
     and the runtime asks for it at once
     (`Runtime::ask_will_read_for_connect`). Without both, a client reconnecting while its Will is pending
     waited for the whole expiry wave and could be closed by its CONNECT
     deadline (3 s); with them it waits for one drain of at most 16 live
     operations, the read and the Will's publication. The cost: while it
     waits, an unrelated open waits for that drain too (the model's
     `progress-batched-rule-will-connect`, 2 group commits instead of 1).
     An owed read of the Will inventory that no CONNECT waits for does not
     raise the barrier: one is owed from start-up until the first read, and
     raised for it the barrier held every open alone from the start-up read
     on and reordered the deterministic replays. Such a read can still be
     delayed to the end of an expiry wave (about two seconds for 4 095
     sessions on the reference disk), which delays the Will's publication,
     not a client: a regression knowingly taken. The places kept for opens:
     detachments, closes, Will ends and expiries take at most
     `MAX_CONCURRENT_SESSION_OPENS - LIFECYCLE_OPEN_RESERVE` = 12 of the 16
     places. The runtime queues and takes 16 due expiries per pass
     (`SESSION_EXPIRY_PER_TURN`).
   - **Baseline**. With one operation at a time a held PUBLISH waits for at
     most the operation in flight: every store answer makes the runtime
     retry its deferred packets first, with the lifecycle empty. This was
     read from the code (`owner.rs`, the PUBLISH admission;
     `runtime.rs`, the retry after a store result) and reproduced by the
     model; it was not measured. The barrier's floor is that behaviour:
     while a packet waits, the lifecycle forms groups of one operation.
   - **Cost**. At most 12 expiries per group commit: 4 095 simultaneous
     expiries take 342 group commits (256 at 16, 4 095 one at a time).
     These figures assume no route admission during the wave: every PUBLISH
     that meets a live lifecycle is deferred and raises the barrier, so
     with steady publishers the barrier is up for most of the wave, which
     then takes about one group commit per expiry, as before section 3,
     never worse.
   - **Where the code differed from the design note** (the code decided):
     (a) the plain overwrite of the route revision could not regress
     silently: the answer's check against the owner's current revision made
     an earlier revision applied after a later one a fatal
     `ContradictoryOutcome`; both the merge and the check changed. (b) No
     separate bound of the fenced ends existed: their bound is
     `MAX_CONCURRENT_SESSION_OPENS` (`fenced_ends_full`), kept. (c) The
     runtime's record of completions within a batch
     (`batch_session_changes`) already covers every live lifecycle
     operation, not opens only: unchanged. (d) An expiry carries the
     placeholder connection 0: a comparison of connections would have made
     every two expiries collide. (e) The transport-closed and fenced-end
     reissue planners were also globally exclusive. (f) The close follow-up
     of an open whose transport closed joins without admission: the open
     counts as an operation that may leave a fenced end from its admission.

   - **Opens set aside, and the ends: what is guaranteed (amendment of
     13 December 2026, signed by the project owner).** An open the broker
     cannot admit at once because session operations already under way
     leave it no room (a Clean Start, a resumption, a new session) is set
     aside. While the store answers, no subscription change is under way,
     the client's own session has no Will awaiting publication, and the
     capacity it needs is available:
     1. An open set aside is admitted once the group of session operations
        under way when it was set aside has completed, and at most one
        further group owed to ends of sessions that were already waiting.
        (Tests `an_exclusive_open_waits_parked_for_one_drain_during_an_expiry_wave`,
        `a_resume_waits_parked_a_bounded_time_while_publications_are_deferred`,
        `a_resume_waits_parked_a_bounded_time_while_a_will_is_pending`,
        `a_parked_resume_goes_ahead_of_the_opens_that_arrived_after_it`,
        `a_resume_behind_a_never_to_never_detachment_parks_for_one_group`,
        in `mqttiumd/src/runtime_tests/parked_open_fairness.rs`; model
        configurations `rule-exclusive-behind-expiries`,
        `rule-resume-steady-publications`, `rule-resume-pending-will`,
        `rule-resume-arrivals`, `rule-two-waiters-older`,
        `rule-two-waiters-younger`.)
     2. Opens set aside are admitted in the order their CONNECTs arrived,
        and a later CONNECT with the same Client Identifier never starts
        before an earlier one. (Lane test
        `parked_opens_go_back_to_the_front_in_the_order_of_their_connects`;
        test `a_younger_connect_of_the_same_client_waits_behind_a_parked_open`.)
     3. If the client's connection closes while its open is set aside,
        that open is dropped at once and holds back no other client.
        (Test `a_parked_open_leaves_at_once_when_its_connection_closes`;
        lane tests `a_closed_connections_open_is_forgotten_at_once`,
        `a_stale_or_pushed_front_input_hides_no_released_open`.)
     4. A disconnection's end or a Will's end queued during a wave of
        session expiries waits behind at most one expiry, not behind the
        wave. (Test `a_close_queued_after_an_expiry_wave_does_not_wait_for_the_wave`.)
     5. Expiries are never held back without end: not by a stream of
        disconnections (test
        `an_older_expiry_is_not_overtaken_by_a_stream_of_younger_closes`),
        not by a stream of opens set aside (tests
        `expiries_are_served_while_exclusive_opens_keep_arriving`,
        `the_ends_turn_survives_the_last_parked_open`,
        `an_owed_ends_turn_gives_the_ends_a_full_cohort`; model
        configurations `rule-liveness`, and `mut-liveness-no-ends-turn`
        without the rule), and they are taken in the order they fell due
        (test `refused_ends_keep_their_arrival_order`).
     6. Not promised: no number of groups and no time is guaranteed while
        the store does not answer or answers with failures, while what an
        open waits for (its own session's previous operation, room for a
        new session) is unavailable, while a subscription change is under
        way, or while the client's own session has a Will awaiting
        publication.

   - **Opens set aside: how it is done** (not part of the signed text).
     - *Where the waits occur.* A successor of its own session's finite
       detachment or end is held before the core (`Runtime::takeover_blocked_by`,
       its Will check not sent) until that operation is in the lifecycle
       order, and is never stepped before it. An open refused for capacity
       waits among the parked opens of the ordinary lane, never as a
       pending CONNECT.
     - *The queue.* A refused open parks by the number of its CONNECT (its
       session request, the earliest of its Client Identifier). After each
       lifecycle answer, in the same drain, the parked opens whose release
       came and that are eligible (no live flight or fenced end of their
       client or session, no close or detachment of their session queued)
       go to the front of the ordinary inputs, oldest first; an ineligible
       one stays parked and holds no place. A closed connection's parked
       or released open leaves the lane at once.
     - *Priority.* After the lifecycle answers, the deferred route retries
       and a Will read asked for a waiting CONNECT, the oldest released
       open is offered before closes, expiries and fresh opens, unless it
       needs an empty lifecycle (an exclusive open, or a fresh one at
       session capacity) while the lifecycle is live, or an ends turn is
       owed.
     - *The drain and the hold.* While the oldest eligible parked or
       released open needs an empty lifecycle and no ends turn is owed,
       nothing joins a live lifecycle (`Owner::set_parked_barrier`); while
       one is owed, no open joins it (`Owner::set_opens_held`), so that
       the places kept for opens are not used past that waiter. Both are
       set again at each change of what they depend on (a park, a release,
       a close, a queued close, a lifecycle step or answer, a lifecycle
       deadline, a retired session, a blocked open taken back, the end of
       a pass); in test builds an oracle recomputes them after every step.
       The walk stops at the first eligible open: the sessions with a
       queued end are counted, so that no walk of the closing lane is
       needed.
     - *The ends turn.* A parked open admitted while an end waits owes the
       ends the next cohort; the turn is kept until ends have been admitted
       in a pass under it, the cohort up to the places the lifecycle gives
       them, and is owed again if a parked open is admitted after them
       while ends still wait; it lapses as soon as no end waits. An end is
       an expiry, or a close, Will end or detachment of a session; a
       transport's close with no store operation is none. An end whose
       session has a live flight counts as waiting, which keeps a turn
       owed for at most one group. The size of the owed cohort (up to 12,
       or 1 under a drain barrier) is that of the places, not counted
       apart.
     - *Closes and expiries.* While both wait, the two lanes are offered
       alternately, one bit choosing which goes first; each keeps its
       order of arrival, an end refused in a pass keeping its place for the
       next pass. A queued close or detachment that a waiting CONNECT
       depends on borrows that CONNECT's number among the closes, moved
       once ahead of the closes stamped after it; the number goes with the
       CONNECT.
     - *Deferred route admissions.* A PUBLISH, SUBSCRIBE or UNSUBSCRIBE
       deferred by a live lifecycle is retried when the lifecycle can be
       empty, not after every lifecycle answer: the answers, then the
       release and the deferred retries.

## Verification

- Formal model: [`../../models/session-open-batch/MSessionOpenBatch.tla`](../../models/session-open-batch/MSessionOpenBatch.tla)
  proves `CapacityRespected`, `AtMostOneFlightPerClient`,
  `NoExclusiveOverlap`, `OwnerStoreConsistentWhenIdle`, and
  `NoUnexpectedBatchRefusal`, witnesses multi-open group commits
  (`NeverBatched`), and rejects three targeted mutants removing each guard.
- Formal model of section 3: [`../../models/lifecycle-batch/MLifecycleBatch.tla`](../../models/lifecycle-batch/MLifecycleBatch.tla):
  the released exclusion and the batched design keep every safety
  invariant; each safeguard removed (entity disjointness, the capacity
  count, the maximum merge, the check against the submitted revision, the
  bound of the fenced ends) gives a counterexample replayed by a test of
  `mqttiumd-core/src/owner/sessions/lifecycle_batch.rs`; a waiting open, a
  held PUBLISH and a CONNECT waiting for its pending Will are served within
  their bounds under the progress rule, and each part of the rule removed
  starves one; the model's README maps each rule constant to the code that
  implements it. Runtime replay of the Will case:
  `a_reconnect_waiting_for_its_will_during_a_mass_expiry_is_answered_before_the_wave_ends`
  in `mqttiumd/src/runtime_tests/lifecycle_batch.rs`.
- Formal model of the opens set aside: [`../../models/lifecycle-batch/MParkedOpen.tla`](../../models/lifecycle-batch/MParkedOpen.tla)
  (status specification): the rounds before the guarantees as
  counterexamples, the guarantees bounded and live; the model's README
  maps each configuration to the text. Runtime tests in
  `mqttiumd/src/runtime_tests/parked_open_fairness.rs` and
  `mqttiumd/src/runtime/lane.rs`.
- Deterministic core replay test:
  `concurrent_distinct_opens_pipeline_and_serialize_conflicts_and_exclusives`
  in `mqttiumd-core/src/owner/sessions.rs`.
- Runtime log-mode batching test:
  `burst_of_distinct_session_opens_batches_into_fewer_log_commits` in
  `mqttiumd/src/runtime_tests.rs`.

## Consequences

- Distinct-client connection bursts coalesce up to 16 opens per durable store
  group commit (`apply_group`), turning serial per-client `fsync` stalls into
  batched commits.
- Section 3: a mass expiry or a burst of disconnections is committed in
  groups of up to 12 ends beside up to 16 opens, instead of one operation
  per commit; a PUBLISH, a subscription change or a CONNECT waiting for its
  own pending Will drains it first.
- Before section 3: takeovers, clean starts, closures, detachments, expiries, Will handling,
  per-client ordering, and route-mutation serialization (`lifecycle_mutates_routes`
  remains `false` for non-destructive batch-safe opens and `true` for exclusive
  transitions) preserve their exact prior semantics.
- Existing single-step test hooks (`hooks.directory.is_some()`) continue to set
  `group = 1` and observe individual lifecycle barriers unchanged.
