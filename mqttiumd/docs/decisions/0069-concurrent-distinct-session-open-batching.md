# 0069 — Concurrent distinct-client session open batching

Status: **Accepted** (8 December 2026, by the repository owner; proposed on 27 November 2026, amended on acceptance by section 3, lifecycle operations of disjoint entities; section 3 amended 19 December 2026, by the project owner: the choice of the lifecycle operations to admit, what is guaranteed and how it is done; section 3 amended 21 December 2026, by the project owner: three precisions of how it is done, and the delay of an owed Will read, which has no bound while lifecycle operations overlap; amended 26 December 2026, by the project owner: the read of the Wills waits for no empty lifecycle, which ends that delay, publications change no bound of what is guaranteed, an operation that finds none of the receipts it may take does not hold those of the other kind, and a message at QoS 0 without RETAIN waits for no lifecycle operation; amended 26 December 2026, by the project owner: section 4, only the commands that change the routes exclude messages and subscription changes, no command is exclusive any more, and thirty-two places instead of sixteen). Amends [decision 0048](0048-runtime-limits.md) (`LIFECYCLE_IN_FLIGHT`, `CONTROL_QUEUE`) and [decision 0030](0030-finite-session-expiry.md) (the singleton owner flight).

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
   `Owner::lifecycle` holds up to `MAX_CONCURRENT_SESSION_OPENS`
   simultaneous flights instead of `Option<Flight>`: 32 since section 4, 16
   before.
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
   - Superseded by sections 3 and 4 for every operation: all exclusive
     transitions (`Close`, `Detach`, `Expire`, `EndWill`, live
     connection takeovers, destructive `clean_start`, expired replacements,
     and non-Will `OnDisconnect` opens) wait until `lifecycle.is_empty()` and
     block any concurrent open until they finish.
   - `Change::Submit`, `Change::TransportClosed`, `Change::Await`,
     `Change::Applied`, and `Change::Refused` address their exact
     `OperationId`, so batch replies may complete in any order and each flight
     retains its own resolution deadline and idempotent `ResolveAndFence` path.
2. **Runtime and store-writer batching (amending ADR 0048)**:
   - `LIFECYCLE_IN_FLIGHT` is raised from `1` to `32` (16 before section 4).
   - `CONTROL_QUEUE` is raised from `4` to `64`, twice that, so all concurrent
     lifecycle commands plus reserved receipt collection and message-expiry
     controls fit without stalling the control lane.
   - In `writer.rs`, consecutive `ControlRequest::Lifecycle(Effect::Persist)`
     items on the coordinator lane (when `group > 1`, i.e. outside single-step
     test-hook mode) coalesce into one atomic `store.apply_group(&commands)`
     transaction, preserving per-command `record_applied`, `record_result`,
     and FIFO `ControlResponse::Lifecycle` ordering. A question whether a
     client still has a Will (`ControlRequest::WillBarrier`) between them does
     not end the group: it is answered after its commit. Since section 4 the
     ordinary commands that wait go in the same transaction.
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
     lifecycle. Otherwise an operation joins the live flights when: fewer than
     `MAX_CONCURRENT_SESSION_OPENS` flights are live; no live flight shares
     its client identifier, its session or its connection (an expiry has
     no connection: its placeholder generation is never compared); no
     fenced end of its session waits; a fresh open fits the sessions held
     plus the fresh opens in flight, an uncommitted expiry or close freeing
     nothing (alone, a fresh open at capacity is still admitted and the
     store refuses it with 0x97); an operation that may leave a fenced end
     (an end, an open with expiry on disconnect without a Will, an
     open that replaces a session, whose close follow-ups take their place
     without a new admission) is admitted only while the fenced ends plus the live ones
     that may leave one stay below the bound of the fenced ends
     (`MAX_CONCURRENT_SESSION_OPENS`). The transport-closed and
     fenced-end reissue planners admit as the others do. Section 4 says what
     an operation that changes the routes waits for besides.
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
     lifecycle must likewise check each target. PUBLISH and SUBSCRIBE
     admissions need that no operation that changes the routes is live. The
     answer of an operation that erased no subscription moves no revision:
     the one it carries may be that of a subscription change whose answer
     the owner has not had yet. A PUBLISH at QoS 0 without RETAIN has no
     admission: no command of the store carries it, and it waits for no
     lifecycle operation.
   - **Progress** (the rule chosen from the model). The drain barrier
     (`Owner::set_lifecycle_barrier`, set by the runtime before each
     lifecycle step): no operation that changes the routes joins one that is
     live while a PUBLISH, SUBSCRIBE or UNSUBSCRIBE deferred by the adapter, or
     the page of a Will, may wait for it (`Runtime::route_admission_deferred`, a count
     of the deferred route packets kept where they are deferred and taken
     back). The read of the Will inventory needs no empty lifecycle. It
     stands in the line of the packets that found no place, behind one
     subscription change at most, since a long line of them takes many
     commits, and goes past a packet that waits for an exchange of its client.
     The lifecycle operations that may go are handed over before the read is
     asked for: the page that it brings would hold those that change the
     routes, each time. A Will that is due therefore goes while the opens and
     the ends of other clients overlap
     (`an_owed_will_goes_while_unrelated_opens_overlap`), and a CONNECT that
     waits for its Will needs no rule of its own here. The runtime queues at most
     32 due expiries per pass (`SESSION_EXPIRY_PER_TURN`); queued expiries
     are admitted by the lifecycle choice, from the background class of the
     one lifecycle queue, not by a budget of their own.
   - **Subscription changes and Wills beside them.** The subscription
     changes of several sessions go to the store together (record 0025), 64
     at most. Such a group closes as soon as something that is ready to go
     waits for its end, a PUBLISH, a page of Wills or a lifecycle
     operation that changes the routes: no change joins it until its last
     one is answered, so nothing waits without end. The first change of the
     next group gives way once to one group of the lifecycle operations of
     that kind that wait. The Wills
     that are due are read by pages (record 0034). A page waits for five
     groups of changes at most, and for seven groups at most with those of
     the operations that change the routes, however many wait: each is one
     commit, or two if other commands stand between its changes; a change
     waits for one page, and for one more for each change that was before
     it; a PUBLISH to 1,024 receivers or fewer waits for one page at most
     (record 0051 has the others).

   - **What is guaranteed.** Lifecycle operations are the session opens (each
     CONNECT), the closes, Will ends and detachments of a connection's
     session, and the expiries of detached sessions whose interval passed.
     They wait for a place among the live lifecycle operations: at most 32,
     at most 24 of them other than opens. Interactive operations are those
     somebody waits for (opens, closes, Will ends, detachments); background
     operations are the due expiries. A group is the set of operations
     admitted together onto an empty lifecycle, with any admitted beside
     them before it is empty again.

     Under normal service (the store answers, no subscription change
     pending for an operation that changes the routes, room for the answers, a receipt free for the operation, no earlier
     operation of the same session waiting, no unsettled close of its
     generation or session ahead of it,
     no fenced end), counted from the moment the operation is in the
     lifecycle queue (a CONNECT enters it once its Will check has answered
     and its predecessor's close intent is in the lifecycle order):

     1. An interactive operation does not wait behind the background: when
        it is the oldest eligible interactive operation and arrives while a
        background group is live, no further expiry is admitted until it
        is: it waits for the rest of that group (at most 24 expiries,
        already admitted) and goes in the next group.
     2. The oldest eligible interactive operation, arriving while
        interactive operations are live and expiries wait, is admitted
        after at most that interactive group and one background group (at
        most 24 expiries admitted after it, two groups).
     3. An expiry does not wait behind a stream of interactive operations:
        when it is the oldest eligible expiry and arrives while an
        interactive group is live, no further interactive operation is
        admitted until it is; it goes in the next group.
     4. The oldest eligible expiry, falling due while expiries are live and
        interactive operations wait, is admitted after at most that
        background group and one interactive group (at most 32 interactive
        operations admitted after it, two groups).
     5. Publications change none of these bounds. However many messages
        clients send, and with no place left in the store for another, a
        lifecycle operation is admitted within the groups that 1 to 4
        count: two at most for the oldest. Before a group is committed the
        store finishes at most the messages it held when the group was
        admitted, and none that came later. The bounds are the same while
        a SUBSCRIBE, an UNSUBSCRIBE or a Will waits. In return, a message
        the store has a place for waits for one group at most, and only if
        that group changes the routes (section 4).
        The two groups are those of the oldest. An operation with others
        ahead of it waits for theirs too, at most 32 in a group: of
        10 000 clients that connect at once, the last waits for more than
        300 groups, and a CONNECT that waits longer than the connect
        timeout is refused.
     6. Within a class, the older goes first: among interactive operations,
        the older CONNECT or intent (a close before the open of the CONNECT
        waiting for it); among expiries, the one due first. Three exceptions. At 24
        ends (32 less the 8 kept for opens) only eligible opens can join: a younger
        open then goes before an older close. An operation that finds none of the
        receipts it may take is passed over by a younger one of the other kind. And
        an operation goes past those that change the routes while these must wait
        (section 4).
     7. Within the bounds of its exhaustive exploration (3 places, 3
        clients, one or two waiters per class; with unsettled closes,
        parking, connections and a room of 0 to 3, 3 clients to depth 4 and
        2 to depth 5), no cycle of answers leaves an eligible operation of
        either class unadmitted; and when nothing can be admitted the broker
        waits for an answer instead of passing again.
     8. Every operation admitted passes the owner's admission rule (disjoint
        clients, sessions and connections, places, fenced ends, places kept
        for opens).

     What is not promised:

     - a bound for an operation whose own session has an earlier operation
       waiting, live or fenced: it waits for that operation first, and so
       does every younger operation of its client;
     - a bound under a failing store;
     - a bound in store commits beyond the groups: the writer may commit one
       group in several transactions;
     - a compatible CONNECT arriving after a background group is under way
       does not join it: it waits for the rest of that group.
   - **How it is done** (a description of the implementation, not a
     guarantee).
     - **One queue** (`runtime/lifecycle_queue/waiting.rs`, `LifecycleQueue`): opens
       by the number of their CONNECT; close, Will end and detach intents by their
       arrival, or by the number of an earlier CONNECT of their client still
       outstanding when the intent is queued; a close before an open of one number;
       intents whose generation's close condition does not hold wait unsettled (no
       candidates, but ahead of every younger operation sharing their client,
       session or connection) and are read again once after each step that may
       settle one (see the cost below); opens and
       expiries of a session whose close waits are parked out of the scanned
       containers and go back to their key when the last such close leaves; due
       expiries in the order they fell due. A transport's close that needs no store
       work (`Input::ConnectionClosed`) is no lifecycle operation: it stays in the
       closing lane, first in first out, under the closing bound shared with the
       queued intents. It may be applied before the lifecycle close of its
       generation (as it already could when that close was refused); the closing
       record retires at whichever of the two is applied last. Applied first, it
       admits no lifecycle operation: the owner plans a session end on a transport's
       close only for a session that does not manage its Will, and every session the
       runtime opens does (its CONNECTs open with their Will disposition); a test
       build fails on any step that raises the live lifecycle without being a
       planned member or a fenced end issued again.
     - **One decision** (`plan`, the pure function of `runtime/lifecycle_queue.rs`
       explored exhaustively, walked over the real containers by
       `LifecycleQueue::decide`): hold while there is no
       answer room, no receipt left for any lifecycle operation, no box room, no
       place left or the fenced ends are full, and while a deferred route packet or
       the page of a Will can be retried. An operation that finds none of the
       receipts it may take (record 0027) is passed over, and those behind it go on:
       the closes, Will ends, detachments and expiries past an open, the opens past
       one of these. An open also finds no receipt when those of the opens hold
       their bytes (record 0027): it waits for the next collection, and is not
       refused. On a live lifecycle, hold while the other class has an
       eligible operation (the group is closed); otherwise form the set at once: the
       leading class first (on an empty lifecycle, the background if it is owed the
       next group), at most the room left (never held for room: what fits goes). On
       an empty lifecycle the leading class leaves one place for ends to the other
       class, and takes it if the other does not. An operation that changes the
       routes is not eligible while a subscription change is pending, or beside
       another live one under the barrier: the choice goes past it, past 32 of them
       at most in each line. A member requiring an empty
       lifecycle starts a set or stops selection before itself. A barrier does not cut a set: it keeps the next
       operations that change the routes out of a live one.
     - **Two kept bits** (`Turn`): which class leads the live group, written when the
       live lifecycle goes from empty to one (the class of the planned member; for a
       fenced end issued again without a plan, the class that does not lead next),
       and whether the background leads the next group, written when it goes back to
       empty (it does when the interactive class led and expiries wait) and cleared
       whenever no expiry waits. A follow-up that replaces a flight in place writes
       nothing.
     - **Stepped whole, dispatched once.** The members of a set are stepped one after
       the other with nothing between them, then the box is handed to the writer
       once, at the set's end, also when its last member is disposed of before its
       step; every member takes a step of the drain's budget, which grows by the
       set's other members (see the bound of a drain). A member the
       owner refuses goes back to its key with those behind it, and no plan is made until an answer of the store, a receipt collection, a dispatch, returned
       reply or store room, or the departure of a connection.
     - **When a plan is made.** At each opportunity of a drain while operations wait,
       if anything the decision reads changed since the last decision that held: the
       external conditions (room, receipts, box, sessions free, barriers, the Will
       read), the live flights and fenced ends (a digest of their operations), the
       queue (a count of its changes) and the two bits form a signature; and what
       that decision read of the owner's view of each waiting operation it judged
       (opens, creates a session, may fence, changes the routes: a session bound,
       unbound, created or retired changes it) is read again and compared, bounded by what it
       inspected. A test build checks after every step outside the data plane that a
       hold not owed again is still a hold. With nothing waiting and no lifecycle
       flight live, a step costs one inline test: the queue's occupancy (its
       planned and stepped members included) is zero and the owner's live count,
       read once per step outside the data plane, is zero; a step that may admit a
       flight without a plan (a fenced end issued again at its deadline, a
       recovery) is still watched. The checks of the test builds run at every step.
     - **The bound of a drain.** Every member of a set takes a step of the drain's
       budget, which grows by the set's other members; a set started is finished: a
       drain takes at most its bound (`drain_steps`) plus 31 steps, and the inputs
       counted at its start keep their places in each round.
     - **Checked at every admission, in every test build.** Each decision is
       recomputed by the pure function from the real queue, the owner's live flights
       and fenced ends and the same conditions, and compared; the bits are recomputed
       from the transition of every step; at every drain's end the queue's indexes
       are checked and the decision recomputed must not admit anything unless a plan
       is owed.
     - **Cost.** A decision inspects each waiting operation at most once: beside
       live flights, the class that does not lead up to its first eligible one, then
       the leading class up to the set's last member or the one it holds on. With at
       most one waiting operation per session (a session's expiry leaves the queue
       with its timer, its opens are parked behind its close), the operations it
       skips are those sharing an identity with one of the at most 32 live flights or
       32 fenced ends, at most 64, and at most 32 held ones in each of its three
       lines, plus the members of the set and the one it stops on. Queueing, cancelling an expiry and parking cost a
       logarithm of the queue; the unsettled closes are walked (linearly) once after
       each step that may settle one (a store answer, a deadline, a lifecycle step,
       the last undisposed input of a sealed generation), not at every plan; dropping
       the open of a closed connection walks the parked operations.
   - **Baseline**. With one operation at a time a held PUBLISH waits for at
     most the operation in flight: every store answer makes the runtime
     retry its deferred packets first, with the lifecycle empty. This was
     read from the code (`owner.rs`, the PUBLISH admission;
     `runtime.rs`, the retry after a store result) and reproduced by the
     model; it was not measured. Under the barrier a held PUBLISH waits for
     at most the group in flight.
   - **Cost**. At most 24 expiries per group commit: 4 095 simultaneous
     expiries take 171 group commits (128 at 32, 4 095 one at a time).
     Publications do not change the number of groups: a PUBLISH that meets
     a live operation that changes the routes is deferred, raises the barrier,
     and goes before the next one. With groups of one operation under the barrier, the rule
     until the amendment of 26 December 2026, publishers that kept the
     store full left one operation to each turn, and CONNECTs that came
     faster were refused after their 3 s.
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

4. **Only what changes the routes excludes the others (amendment of DATE OF
   THE SIGNATURE)**. The routes are the subscriptions of all
   sessions, which the plan of a message names. Until this amendment every
   lifecycle operation excluded every message and every subscription change,
   although most sessions that connect, leave or expire change no route.
   - **The rule.** An operation changes the routes when it ends a session
     that has subscriptions: a close, an expiry, a revocation, or the CONNECT
     that replaces the session. The owner asks at each decision
     (`Owner::has_routes`): the session has a route, or a subscription change
     of its own has no last answer. Nothing is counted. Every other operation
     starts beside messages, subscription changes and Wills, and they start
     beside it.
   - **An operation that changes the routes** starts when no subscription
     change is with the store. While a PUBLISH, a SUBSCRIBE, an UNSUBSCRIBE or
     the page of a Will waits for those that are live, no other joins them.
     Without that, several go together. Its command leaves the owner once the
     store has said something of every message sent to it before; a deadline
     that passes is no answer.
   - **What an operation waits for in its own client:**

     | Operation | Its SUBSCRIBE or UNSUBSCRIBE | Its PUBREL | Its messages, retained ones too |
     |-|-|-|-|
     | The session ends: close, expiry, revocation, the CONNECT that replaces it | the last answer | the last answer | the store's first answer |
     | The session stays: detachment, a CONNECT that resumes it | nothing | the last answer | nothing |

     A detachment waits for no message, and yet its Will comes after them: the
     Will goes to the store behind the messages of its client, in their own
     lane, which keeps its order.

     A retained message at QoS 0 that the store fenced holds no end. It goes
     again once the end of its session is answered, and is lost with the
     session, as before.
   - **What waits goes first.** No lifecycle operation starts before the
     packets that wait were tried, whether the lifecycle is empty or not. A
     fenced end that goes again and finds a subscription change with the store
     goes first once that is answered. The class that leads leaves one place
     for ends to the other. The first prevents a wait without end for a
     message, the two others for the end of a session with subscriptions,
     beside clients that come and go, publish and subscribe without pause.
   - **Nothing is exclusive any more.** Clients that start anew, or whose
     session had expired, connect together.
   - **Thirty-two places instead of sixteen**, eight of them kept for opens
     instead of four. The fenced ends have the same bound, 32.
   - **One commit.** The session commands and the ordinary commands that wait
     go in one transaction, the session commands first. They take half of it
     at most (32 of 64), so messages always have a place. When the store
     cannot commit the whole, it is asked again at once for the session
     commands alone, then for the others: a message that a full disk refuses
     does not hold the end of a session, which gives room back. The `log`
     store may write a group in several parts, as before.
   - **What gets longer.** When up to 24 sessions with subscriptions end at
     once, the messages that arrive meanwhile wait for the one commit that
     ends them all, which takes longer than one of twelve; they wait for no
     more commits than before (two at most in the model). For a page of Wills,
     such a commit is one of the seven of section 3.
   - **What stays as it was.** An opening waits while expiries are live and
     the background leads, whatever they change (guarantees 1 and 2). And the
     places are shared: an operation that changes no route may wait for one.

## Verification

- Formal model: [`../../models/session-open-batch/MSessionOpenBatch.tla`](../../models/session-open-batch/MSessionOpenBatch.tla)
  proves, for the rules of section 1, `CapacityRespected`, `AtMostOneFlightPerClient`,
  `NoExclusiveOverlap`, `OwnerStoreConsistentWhenIdle`, and
  `NoUnexpectedBatchRefusal`, witnesses multi-open group commits
  (`NeverBatched`), and rejects three targeted mutants removing each guard.
- Formal model of section 3: [`../../models/lifecycle-batch/MLifecycleBatch.tla`](../../models/lifecycle-batch/MLifecycleBatch.tla):
  the released exclusion and the batched design keep every safety
  invariant; each safeguard removed (entity disjointness, the capacity
  count, the maximum merge, the check against the submitted revision, the
  bound of the fenced ends) gives a counterexample replayed by a test of
  `mqttiumd-core/src/owner/sessions/lifecycle_batch.rs`. The formal model of section 3
  (`models/lifecycle-batch`) checks the admission rule and the progress of a
  waiting open, a held PUBLISH and a CONNECT waiting for its pending Will
  under its own `Pass` action, which no longer describes the runtime's
  selection. The selection is verified by the exhaustive small-scope
  exploration of `runtime/lifecycle_queue/tests.rs` and
  `lifecycle_queue/detail.rs`, by the recomputation of every decision in
  every test build (`LifecycleQueue::check_decision`), and by the runtime
  tests `lifecycle_plan.rs`, `lifecycle_tables.rs` and
  `lifecycle_wiring.rs`. Runtime replay of the Will case:
  `a_reconnect_waiting_for_its_will_during_a_mass_expiry_is_answered_before_the_wave_ends`
  in `mqttiumd/src/runtime_tests/lifecycle_batch.rs`.
- Formal model of section 4: [`../../models/lifecycle-gate/MLifecycleGate.tla`](../../models/lifecycle-gate/MLifecycleGate.tla):
  while the same clients come again and again and a packet always waits, every
  command ends and the packets go on. Each rule taken away gives a
  counterexample, replayed by a test of the runtime or of the writer.
  [`../../models/lifecycle-batch/MLifecycleBatch.tla`](../../models/lifecycle-batch/MLifecycleBatch.tla)
  has the admission of section 4 too.
  [`../../models/who-waits/MWhoWaits.tla`](../../models/who-waits/MWhoWaits.tla)
  has what each command waits for: the store refuses nothing of a client that
  did nothing wrong, and no client connects before its Will is published.
- Deterministic core replay test:
  `concurrent_distinct_opens_pipeline_and_serialize_conflicts`
  in `mqttiumd-core/src/owner/sessions.rs`.
- Runtime log-mode batching test:
  `burst_of_distinct_session_opens_batches_into_fewer_log_commits` in
  `mqttiumd/src/runtime_tests.rs`.

## Consequences

- Distinct-client connection bursts coalesce up to 32 opens per durable store
  group commit (`apply_group`), turning serial per-client `fsync` stalls into
  batched commits.
- Section 3: a mass expiry or a burst of disconnections is committed in
  groups of up to 24 ends, 32 operations in all, instead of one operation
  per commit; a PUBLISH, a subscription change or a CONNECT waiting for its
  own pending Will goes before the next ones that change the routes.
- Before section 3: takeovers, clean starts, closures, detachments, expiries, Will handling,
  per-client ordering, and route-mutation serialization (`lifecycle_mutates_routes`
  remains `false` for non-destructive batch-safe opens and `true` for exclusive
  transitions) preserve their exact prior semantics.
- Existing single-step test hooks (`hooks.directory.is_some()`) continue to set
  `group = 1` and observe individual lifecycle barriers unchanged.
