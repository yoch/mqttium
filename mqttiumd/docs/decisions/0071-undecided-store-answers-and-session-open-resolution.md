# 0071 — Undecided store answers (`Applied`, `UnknownCause`) and session open resolution

Status: **Accepted** (2 December 2026). Amended 19 December 2026, by the project owner (when each clock of a session open starts, the distinct outcomes at the CONNECT budget, the CONNECT timeout as a settable default). Amended 21 December 2026, by the project owner (the outcomes at the CONNECT budget, by what the CONNECT reached). Amended 26 December 2026, by the project owner (a Will without a final answer, one that finds no receipt, and the code of a CONNECT refused for its Will; several retained QoS 0 mutations at once, in the order of each topic). Amended 26 December 2026, by the project owner (thirty-two parked session ends, and which command goes first when one goes again). Applies to `mqttiumd-store-api`, `mqttiumd-store-sqlite`, `mqttiumd-store-volatile`, `mqttiumd-lab`, `mqttiumd-core`, and `mqttiumd`.

## Context

When a durable store answers `StoreOutcome::PendingOrUnknown`, two distinct
operational and protocol problems surfaced during Lot 13 consolidation:

1. **Silent undecided store answers and loose `Applied` invariants**:
   - Before consolidation, `Applied` exposed public fields and relied on a
     debug assertion to pair `PendingOrUnknown` with a diagnostic reason; a
     release build or post-construction mutation could drop the cause.
   - The four store realizations (SQLite, Volatile, LogStore, and the lab
     model) disagreed on which `UnknownCause` won when multiple failure
     conditions coexisted (such as `RevisionExhausted` vs `FailingMedium`, or
     a no-write batch encountering a failing medium or failed WAL frame write).
2. **Session opens left undecided until the CONNECT deadline (3 s by
   default; settable from 1 to 60 s by `mqttiumd_connect_timeout`)**:
   - When a `SessionAction::Open*` receives `StoreOutcome::PendingOrUnknown`,
     `mqttiumd-core` records `CommandPhase::Indeterminate` and waits for the
     10 s `resolution_delay` timer armed at submission before emitting
     `Effect::ResolveAndFence`.
   - Meanwhile, the runtime closes any unconnected peer at the `connect_deadline`
     (3 s by default; settable from 1 to 60 s by `mqttiumd_connect_timeout`)
     (`crates/mqttiumd/src/runtime.rs`), so the client receives silent EOF the
     `resolution_delay` minus the CONNECT timeout (7 s by default) before
     `ResolveAndFence` ever runs.
   - Answering `CONNACK 0x88` (*Server unavailable*) speculatively while the
     open is still `Indeterminate` would contradict durable state on the wire
     if the open actually committed (for example, publishing a committed Will
     after telling the client the server was unavailable, or after a committed
     `Clean Start = 1` / takeover).

## Decision

### 1. `Applied`, `Settled`, and `UnknownCause` (`mqttiumd-store-api`)

- **Invariant by construction**: Every field of `Applied` is private and read
  through `const #[inline]` accessors (`reply()`, `committed_now()`, `wrote()`,
  `unknown_cause()`). Typed constructors — `committed`, `rejection_recorded`,
  `settled(Settled)`, `violation`, and `unknown(UnknownCause)` — guarantee in
  both debug and release builds that `PendingOrUnknown` always carries an
  `UnknownCause` and no other reply carries one. Derived `Eq` compares the
  cause as well. `Applied` remains `Copy` (measured size 96 bytes, not an ABI
  guarantee).
- **Meaning of `wrote()`**: `Applied::wrote()` reports whether **this call**
  confirmed a new durable write (effect or recorded rejection). It is `false`
  for repetitions, violations, and undecided answers — even when a commit
  actually reached durable storage before confirmation was lost.
- **Attempt-local diagnostics**: Every `UnknownCause` describes **this attempt
  only**. A no-write cause (such as `Read(_)` when reading a receipt on a
  replayed operation) says nothing about whether an earlier attempt committed.
- **Per-store precedence**: Where failure conditions coexist on a command or
  batch:
  - Settled replies never require a write.
  - Read errors and receipt-room exhaustion precede medium failures; SQLite
    begins a group transaction (`Begin`) before recognizing members inside that
    transaction and distinguishes a group abandoned before commit from a failed
    commit (`group.rs`: failed metadata staging rolls back and returns
    `Read(_)`; a declared failing medium returns `FailingMedium`; an actual
    `COMMIT` error returns `Commit`, and `TransactionLost` covers a group whose
    transaction state was lost).
  - `RevisionExhausted` precedes `FailingMedium`.
  - A batch or command that needs no write keeps its own answers on both a
    declared failing medium and an injected WAL frame write failure (never
    masked by `UnknownCause::Commit`).
  - When a batch genuinely requires a write and fails at commit, every member
    answers `Commit` (or `TransactionLost` if the SQLite transaction was lost).
- **Operator-only triage helper**:
  `UnknownCause` exposes
  `pub const fn attempt_may_have_committed(self) -> bool` returning `false` for
  `Begin`, `Read(_)`, `NoReceiptRoom`, `RevisionExhausted`, and `FailingMedium`,
  and `true` conservatively for `Commit` and `TransactionLost`. The bounded
  `Level::Ops` event `store_result_undecided` (keyed by finite typed command
  kind and cause) carries `attempt_may_have_committed` (conservatively `true`
  for `UndecidedCause::Withheld` and for `UndecidedCause::Unresolved` /
  `resolution_undecided`, since `Resolved` carries no store cause).
  `mqttiumd-core` does not inspect `UnknownCause` or this helper; wire
  decisions never depend on attempt-local diagnostics.

### 2. Undecided session opens (Option III with fallback I)

- **No speculative refusal while `Indeterminate`**: The broker never transmits
  `CONNACK 0x88` (MQTT 5.0) or `0x03` (MQTT 3.1.1) while a session open's
  durable outcome is unresolved. Both specifications allow silent close when
  acceptance is unresolved (MQTT 5.0 §3.1.4 / §3.2.2.2 / §4.13.2; MQTT 3.1.1
  §3.2.2.3).
- **One budgeted prompt `ResolveAndFence` probe inside the CONNECT deadline
  (3 s by default; settable from 1 to 60 s by `mqttiumd_connect_timeout`)**:
  Each open `OperationId` carries a four-state one-shot prompt resolution
  permission (`Never`, `Allowed`, `Probing(EffectId)`, `Spent`) in
  `mqttiumd-core`, shared by two triggers:
  1. an open-specific submission timer (`open_resolution_delay_for`: a third
     of the CONNECT timeout `mqttiumd_connect_timeout`, and never longer than
     the fixed 10 s `resolution_delay`; 1 s under the default 3 s), covering
     completely lost replies; and
  2. an immediate trigger when an explicit `StoreResult(PendingOrUnknown)`
     arrives for that open.
  - Whichever trigger fires first replaces the armed deadline and consumes the
    one-shot permission so a stale timer or late undecided reply cannot emit a
    second prompt probe.
  - Writer ordering is preserved by sending lifecycle `Persist` and
    `ResolveAndFence` through the same FIFO control lane.
  - Prompt probes are paced **in the core** to at most
    `PROMPT_OPEN_RESOLUTIONS = 4` concurrent `Prompt::Probing` flights (so an
    open finding all four places taken keeps its permission and retries at its
    next `open_resolution_delay` without head-of-line blocking the FIFO effect
    box), and **bounded at writer admission** (`LIFECYCLE_RESOLVE_IN_FLIGHT =
    PROMPT_OPEN_RESOLUTIONS = 4`) by a writer-side atomic pending counter
    separate from the 32 `LIFECYCLE_IN_FLIGHT` `Persist` slots. Reserving
    recovery capacity ensures 32 permanently lost `Persist` replies can never
    starve reconciliation; writer recovery credit releases as soon as the writer
    finishes executing each `ResolveAndFence` (independent of lossy outcome
    replies), so four permanently lost probe replies never pin recovery slots
    or stall unrelated outbox work, while four genuinely unfinished probes held
    at the writer cap admission across late `Persist` replies and 10 s retries.
    The runtime releases any outstanding Persist credit on its own reply or on
    a terminal reply for the same operation and forwards each well-formed
    lifecycle reply to the owner, which checks its effect identity, absorbs
    consistent repetitions and unretained answers, and faults on
    contradictions for retained effects. Under sustained writer pressure, or while the
    open waits for lifecycle room, the one-shot probe may still miss the
    CONNECT budget: that budget runs from the coordinator's take of the
    CONNECT (record 0022; it covers the password check, a hold for a policy
    reload and a takeover's flush), while `open_resolution_delay` runs from
    the writer's acceptance of the open's command. The outcomes are distinct: when no takeover has begun for it and nothing has
    reached the owner or store (password check queued, running, or verdict
    unapplied; policy-reload hold; Will lookup wait; or session open
    unplanned in the lifecycle queue), the CONNECT is withdrawn and answered
    Server busy (MQTT 5 0x89, MQTT 3.1.1 return code 3; closed `server_busy`
    without a packet if the refusal exceeds the client's packet limit or
    cannot be queued); any other (a takeover began, or an open planned, with
    the owner or writer, or whose committed or refused answer has not yet
    entered the connection's output) is closed silently (`connect_deadline`,
    unless a decoded packet of its prefix decides that close) while
    reconciliation completes in the background.
  - Any subsequent unresolved attempts retain the 10 s `resolution_delay`
    backoff, and undecided resolve answers are logged under the bounded
    `store_result_undecided` event with kind `resolve` and cause
    `resolution_undecided`.
- **Authoritative wire outcomes**:
  - `Committed(Opened)` on the still-live originating connection -> `CONNACK
    0x00` with the committed `Session Present` flag (never delivered to a
    replacement connection).
  - `RejectedCertain(Fenced)` proving this open cannot execute -> `CONNACK 0x88`
    (MQTT 5.0, admitted in `codec::session_refusal_for`) / `0x03` (MQTT 3.1.1,
    explicitly pinned in `codec::legacy_connack_refusal`), `Session Present = 0`,
    followed by connection close.
  - Other recorded rejections preserve their own reason (`0x97` / `0x03` for
    session capacity and for a Will without room, `0x89` / `0x03` for a
    missing receipt, `0x80` / `0x03` for the lifecycle rejections that have no
    reason of their own).
  - Still undecided, or the CONNECT budget expires on a serving turn before
    `CONNACK` (success or refusal) enters the connection's output ->
    **silent close** (fallback I) while the core finishes background
    reconciliation of any undecided or committed open.
- **Committed Will across abnormal pre-CONNACK close (both orderings)**:
  Consistent with [ADR 0059](0059-disconnect-durability-boundary.md) and
  `MQTT-3.1.2-8`, the commit is the durability boundary regardless of whether
  the queued open commits **before** or **after** its originating socket closes
  abnormally without receiving CONNACK. In both orderings, the core suppresses
  the late CONNACK and the runtime submits `EndSessionWill` guarded by
  `opened_by = changed_by`, publishing that attachment's Will once without
  affecting any replacement attachment.

### 3. Deferred candidate: non-executed outcome class (Option IV)

On a persistent storage outage where no receipt exists yet, writing a new fence
receipt in `ResolveAndFence` requires receipt capacity and a durable write
(`FailingMedium`, `NoReceiptRoom`, `RevisionExhausted`) and therefore remains
undecided, leaving clients with silent close at the CONNECT deadline (3 s by
default; settable from 1 to 60 s by `mqttiumd_connect_timeout`). (Note: `resolve_and_fence`
checks any existing receipt first — e.g. `mqttiumd-store-sqlite/src/lib.rs` —
so a previously committed open can still resolve from its receipt even when
receipt capacity is exhausted.)
Adding a third `StoreOutcome` class (*certainly not executed, not recorded*) to
return immediate `0x88` / `0x03` without a fence write is **deferred as a proof
candidate for Lot 14 Slice 2** (`MSessionOpenBatch`). It may be reopened only if
formal modeling proves soundness across lost first replies, delayed duplicate
writer dispatch, mixed-group results, and recovery (requiring permanent
retirement of the `OperationId` and proof that no queued/replayable copy exists
in the writer), and only if persistent outages demonstrate a material benefit
over Option III + I.

### 4. A fence ends the operation, not the intent (4 December 2026)

A resolution that answers `RejectedCertain(Fenced)` proves that the store
never executes that operation. It decides the operation, not what the
operation was for. The rule implemented since:

- **Broker-owned intents are kept and issued again.** A session end (`Close`,
  `Detach`, `Expire`, `EndWill`, and the close after a refused takeover), a
  delivery `Finish` and a PUBREL preparation (`PreparePubrel`), a retained
  QoS 0 mutation, and the durable release of an inbound QoS 2 exchange
  (`ReleaseInbound`, the broker's answer to a PUBREL; since 5 December
  2026) are parked when their operation is fenced, then issued again
  one `resolution_delay` later under a fresh `OperationId`. A late answer of
  the fenced operation is judged as finished. The parked sets are bounded:
  thirty-two session ends (a new lifecycle command waits while they are full; a
  reissue does not), one delivery command per delivery row, the retained QoS 0
  mutations in flight, as many as one commit takes (record 0032), one release
  per inbound exchange. A session end is
  reissued only against the session it was
  for: the session, its `opened_by`, and for `Expire` the exact detachment and
  due time; an open of the same client waits for the end, so the old Will
  disposition is ordered before its successor. The end of a session with
  subscriptions that goes again and finds a subscription change with the store
  waits before the packets that wait, and goes once that change is answered. A
  delivery command whose session ended meanwhile goes with its row.
- **Retained mutations keep their admission order on each topic.** Retained
  QoS 0 commands are submitted without waiting for each other, and the store
  executes them in the order of their submission. A retained QoS 1 or 2
  admission and a retained Will take their place in the same order. A
  command that is uncertain or fenced holds nobody back.

  A fenced one is issued again only while its value is still the newest:
  once every later command of its topic has its answer, the oldest first,
  and once no subscription change or session command is open. It is not
  issued again if a later value, clear or Will of its topic is committed, or
  if its source session is gone: the previous value then stays. Its reissue
  therefore never overwrites a newer retained value. A fenced clear still
  removes the old value ([MQTT-3.3.1-6]). A QoS 0 retained value without
  room leaves no previous one (record 0032).

  A retained Will reaches its receivers once it is stored, a retained QoS 0
  message at once. A retained QoS 0 message therefore waits behind the
  messages that record 0026 puts before it: those of its publisher on the
  topic, and the older retained ones of the topic at QoS 1 or 2, or of a
  Will, until their answer. A fenced one at QoS 0 holds nobody.

  A reissue chooses its receivers again: those that still exist, still
  subscribe to the topic and may read it. It also goes to a client whose
  SUBSCRIBE was stored after the first issue and asked for retained
  messages, since the store gave that client the value before: to as many of
  them as one admission serves, and the journal reports the loss for the
  others. A value goes with RETAIN 1. A clear answers no SUBSCRIBE, so it
  goes as to any established subscription: RETAIN 0, or 1 with Retain As
  Published. It does not go to a client if, since that SUBSCRIBE, a later
  message of the topic was for it: from the same publisher, or retained and
  still to be stored. A PUBLISH, a second issue and a Will count alike, and
  so does one that the client then lost at QoS 0.
- **Client-driven operations keep their refusal.** A fenced open answers
  `0x88` / `0x03` (section 2); a fenced SUBSCRIBE, UNSUBSCRIBE or PUBLISH
  admission is refused to its client, who may send it again.
- **A fenced delivery command closes no client.** The fence says nothing of
  what the client did: the delivery is not sent again meanwhile
  (MQTT-4.4.0-1), and a fenced claim or consumption is claimed again by a
  later work turn of its session.
- **A fenced `Detach` or `Expire` no longer stops the runtime**; it is
  issued again like the other ends.
- **The retry intent is volatile.** A parked intent lives in the owner only.
  A crash or an orderly stop before its reissue commits loses it, and
  recovery applies its own policy: an Armed Will becomes Pending on the next
  epoch and is published ([0034](0034-durable-will.md)), even where the lost
  intent was a normal DISCONNECT's cancellation, which recovery cannot
  reconstruct; a detached session keeps its durable deadline; a retained
  QoS 0 mutation not committed is lost, like any QoS 0 message. An orderly
  shutdown that ends with a session end still owed reports itself
  incomplete.
- **A Will publication is read again at a retry deadline.** A fenced
  `WillPublication`, like one the store refused for a decided reason, is
  read again from the Will inventory one `resolution_delay` later and
  admitted under a fresh `OperationId`; one deadline serves every deferred
  Will, the store publishes only a Pending Will and removes it in the same
  transaction, so the Will is published once, and the inventory is read
  only while a read is owed, not periodically.
  **Amended on 9 December 2026: a Will refused for a capacity is also read
  again as soon as the owner observes that capacity released; see the
  amendment below.**
  A retained Will takes its place on the topic when the store atomically
  admits its live deliveries, applies its retained value or clear, and
  consumes the Pending intent; a certainly refused attempt leaves the intent
  Pending and reserves no place on the topic. A retained value or clear that
  another client publishes between the refusal and the retry is therefore
  replaced by the Will when the retry commits (5 December 2026): the
  retained state follows the order of the messages delivered live, and MQTT
  gives a failed store attempt no place in the publication order. The same
  holds between two Wills of one topic, and for a Will whose answer was lost
  and that the store does not have: the next Wills do not wait for it. While
  its outcome is unknown a Will holds its own client, and the later messages
  at QoS 1 or 2 of the readers that its command had claimed it for.

The four-preparation bound of a fenced inbound release (record
[0013](0013-broker-behaviours-left-open.md), behaviour 4) is removed by that
record's amendment of 5 December 2026: a fenced release is issued again one
`resolution_delay` later, as often as it is fenced, and only its definitive
refusals still stop the owner.

The model `models/session-lifecycle` checks the session-end case: the owed end
survives every fence (`DebtRetained`) and, under fair scheduling and eventual
store progress, is eventually decided or superseded (`DebtDecided`); its
mutation `ForgetFencedEnd` is the released behaviour.

## Verification

- `Applied` / `Settled` / `UnknownCause` invariants, precedence, and triage:
  - Compile-fail doctests and API tests in `crates/mqttiumd-store-api/src/lib.rs`.
  - Cross-store differential precedence tests in
    `crates/mqttiumd-store-volatile/tests/undecided_precedence.rs` and
    injected WAL frame-failure test in
    `crates/mqttiumd-store-volatile/src/log.rs`.
  - Attempt-local diagnostic tests in
    `crates/mqttiumd-store-sqlite/tests/attempt_diagnostics.rs` (failed receipt
    read on a previously committed operation),
    `crates/mqttiumd-store-sqlite/src/commit_error_tests.rs` (durable commit
    returning an error), and `crates/mqttiumd/src/writer.rs` (`Withheld` and
    unresolved `ResolveAndFence` logging under kind `resolve`).
- Codec, core, and runtime open-resolution witnesses:
  - Codec unit tests in `crates/mqttiumd/src/codec.rs` admitting MQTT 5.0
    `0x88` and pinning MQTT 3.1.1 `0x03` for `Fenced`.
  - Core unit tests in `crates/mqttiumd-core/src/owner/sessions.rs` covering
    both triggers consuming the one-shot permission, `0x88` on `Fenced`,
    `PROMPT_OPEN_RESOLUTIONS = 4` bounding, and deferred retry of waiting opens
    across groups of 32.
  - Runtime tests in `crates/mqttiumd/src/runtime_tests/open_resolution.rs`
    covering lost-reply resolution to `CONNACK 0x00`, fenced refusal to `0x88`
    and `0x03`, persistent silent-close fallback and background reconciliation,
    failing-medium burst bounding, and **both Will orderings** (open committed
    before close and queued open committed after close) against a subscriber
    and a same-`ClientID` reconnect.
- Fenced intents (section 4):
  - Runtime tests in `crates/mqttiumd/src/runtime_tests/fenced_end.rs` (two
    fences in a row then a commit, before and after a reopen; a fenced
    `Detach`), `crates/mqttiumd/src/runtime_tests/fenced_retained.rs` (a
    fenced retained clear), `crates/mqttiumd/src/runtime_tests/fenced_will.rs`
    (a fenced Will publication), `crates/mqttiumd/src/runtime_tests/fenced_release.rs`
    (a release fenced five times, then committed), and the core tests of
    `crates/mqttiumd-core/src/owner/pubsub/tests.rs` and
    `crates/mqttiumd-core/src/owner/sessions.rs` and
    `crates/mqttiumd-core/src/owner/will.rs`.

## Consequences

- Operators gain bounded, typed, attempt-local visibility into every undecided
  store answer without weakening the core's store abstraction.
- When a transient open failure or lost reply resolves in time, the live peer
  receives an authoritative `0x00` or `0x88` / `0x03` inside the CONNECT
  window (`mqttiumd_connect_timeout`, 3 s by default) instead of waiting one
  `resolution_delay` (10 s) behind silent EOF (below a CONNECT timeout of
  10 s); when the deadline expires
  first or an outage persists, the peer closes silently while authoritative
  reconciliation continues in background (never emitting speculative refusals).

## Amendment (9 December 2026): a Will refused for a capacity is read again when it is released

The project owner revised the retry of a Will refused for a capacity:

> A Will refused for a capacity is read again at the retry deadline, or as
> soon as the owner observes a release of that capacity, whichever comes
> first. A fenced Will keeps the delay.

A reconnect of the Will's ClientID waits behind it (record
[0037](0037-retained-will.md)), and the CONNECT deadline (3 s by default;
settable from 1 to 60 s by `mqttiumd_connect_timeout`) is, at any value
below 10 s, shorter than one `resolution_delay` (10 s in production): read again only at its
deadline, the Will kept the reconnect waiting until it was closed, although
the capacity had come back at once.

| Cause of the refusal | Decided by | Release the owner observes |
| - | - | - |
| Destinations beyond one admission (`Fanout`) | the owner, on the page | a subscription change that removes or replaces a route, or a session that goes |
| The owner's receipt window full (`ReceiptCapacity`) | the owner, on the page | a collection of receipts confirmed: the Will is not put off, it stays the next one, and the reads go on from it |
| Receipt slots (`CapacityExceeded(ReceiptSlots)`) | the store | a collection of receipts confirmed |
| Message references or payload bytes (`CapacityExceeded(References)`, `CapacityExceeded(PayloadBytes)`), of the store's accounts or of its retained inventory (topics, bytes): the refusal does not say which | the store | a stored delivery that ends (finished, discarded or expired, also by the expiry sweep, or a stored QoS 0 delivery consumed); a retained value cleared or replaced, at QoS 0, 1 or 2 or by a retained Will; a session that goes; a Will cancelled by a DISCONNECT, or published to nobody; a replay of retained messages that ends; the PUBREL of a QoS 2 message, which gives back its topic and its properties |
| A topic or payload beyond the run's limits (`PayloadLimit`) | the owner, on the page | none: read again after a restart, unchanged |
| A fence (`Fenced`) | the store | none: the retry deadline, unchanged |
| `PreconditionFailed`, `EpochClosed` | the store | none (not a capacity): the retry deadline, unchanged |

- **One flag per cause.** It is set when a page defers a Will, or the store
  refuses its admission, for that cause, and cleared when a read of the
  inventory from its start begins. A release makes a read from the start
  owed only while the flag of its cause is set; the retry deadline stays
  armed. With no Will waiting for a capacity, its release reads nothing: a
  healthy delivery tests one flag.
- **To wait for a turn is no refusal.** A Will for more than 1,024
  receivers may have to wait for the turn of the Wills among the messages
  to as many (record 0051), and the journal says nothing of that wait. If
  the store refuses it at its turn, it waits for the deadline or the
  release as above, then goes behind the other Wills that wait for a turn.

- **An over-approximation, never a miss.** The owner does not know the size
  of a retained value it replaces: every committed retained mutation counts
  as a release of references and bytes, and a read it owes finds the Will
  refused again at worst, one row and one admission per release.
- **What keeps the deadline only.** A release the owner does not observe:
  a retained value the expiry sweep removes (the sweep hands the owner the
  deliveries it removed, not the retained values); and, with delivery
  shards (record [0066](0066-lot10-delivery-owners-sharding.md)), a
  delivery a shard finishes, which the coordinator owner, the owner of the
  Wills, does not see. Such a release reads the Will again at its retry
  deadline, or at the next release the owner observes.
- **Verification.** The core tests of
  `crates/mqttiumd-core/src/owner/will/capacity_wake.rs` (each cause, its
  release, a release of another cause, no Will waiting, a fenced Will) and
  `crates/mqttiumd-core/src/owner/will/route_wake.rs` (fan-out); the runtime
  tests of `crates/mqttiumd/src/runtime_tests/will_retained_reconnect.rs` (a
  reconnect behind a Will refused for the full retained inventory of the
  SQLite store is answered once a retained topic is cleared) and
  `crates/mqttiumd/src/runtime_tests/will_fanout_reconnect.rs`.
