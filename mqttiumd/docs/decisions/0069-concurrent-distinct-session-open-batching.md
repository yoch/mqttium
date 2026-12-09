# 0069 — Concurrent distinct-client session open batching

Status: **Accepted** (8 December 2026, by the repository owner; proposed on 27 November 2026, amended on acceptance by section 3, lifecycle operations of disjoint entities). Amends [decision 0048](0048-runtime-limits.md) (`LIFECYCLE_IN_FLIGHT`, `CONTROL_QUEUE`) and [decision 0030](0030-finite-session-expiry.md) (the singleton owner flight).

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
     close, to be applied after the close's.
   - **Progress** (the rule chosen from the model). The drain barrier: while
     a PUBLISH, SUBSCRIBE or UNSUBSCRIBE deferred by the adapter may wait for
     the lifecycle to empty (`Owner::set_lifecycle_barrier`, raised by the
     runtime for any such deferred packet), nothing joins a live lifecycle.
     An owed read of the Will inventory, which also needs an empty
     lifecycle, does not raise it: raised for it, it held every open alone
     from the start-up read on and its prompt request reordered the
     deterministic replays; its progress under a continuous lifecycle stays
     open (the model's `progress-batched-will-starved`). With one operation
     at a time the lifecycle emptied between two flights, so a Will read
     could start between two expiries; section 3 can delay it to the end of
     an expiry wave (about two seconds for 4 095 sessions on the reference
     disk), a regression knowingly taken. The narrower rule (the barrier
     raised for a Will read owed after the first read has run) belongs to
     the change of the runtime's input scheduling that follows. The places kept for opens:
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
     expiries take 342 group commits (256 at 16, 4 095 one at a time). A
     packet deferred for another reason than the lifecycle also raises the
     barrier.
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
  held PUBLISH and an owed Will read are served within their bounds under
  the progress rule, and each part of the rule removed starves one.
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
  per commit; a PUBLISH, a subscription change or a Will read waiting for
  the lifecycle drains it first.
- Before section 3: takeovers, clean starts, closures, detachments, expiries, Will handling,
  per-client ordering, and route-mutation serialization (`lifecycle_mutates_routes`
  remains `false` for non-destructive batch-safe opens and `true` for exclusive
  transitions) preserve their exact prior semantics.
- Existing single-step test hooks (`hooks.directory.is_some()`) continue to set
  `group = 1` and observe individual lifecycle barriers unchanged.
