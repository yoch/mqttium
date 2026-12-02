# 0071 — Undecided store answers (`Applied`, `UnknownCause`) and session open resolution

Status: **Accepted** (2 December 2026). Applies to `mqttiumd-store-api`, `mqttiumd-store-sqlite`, `mqttiumd-store-volatile`, `mqttiumd-lab`, `mqttiumd-core`, and `mqttiumd`.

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
2. **Session opens left undecided until the 3 s CONNECT deadline**:
   - When a `SessionAction::Open*` receives `StoreOutcome::PendingOrUnknown`,
     `mqttiumd-core` records `CommandPhase::Indeterminate` and waits for the
     10 s `resolution_delay` timer armed at submission before emitting
     `Effect::ResolveAndFence`.
   - Meanwhile, the runtime closes any unconnected peer at the 3 s
     `connect_deadline` (`crates/mqttiumd/src/runtime.rs`), so the client
     receives silent EOF 7 s before `ResolveAndFence` ever runs.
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
- **One budgeted prompt `ResolveAndFence` probe inside the 3 s CONNECT deadline**:
  Each open `OperationId` carries a four-state one-shot prompt resolution
  permission (`Never`, `Allowed`, `Probing(EffectId)`, `Spent`) in
  `mqttiumd-core`, shared by two triggers:
  1. an open-specific submission timer (`OPEN_RESOLUTION_DELAY =
     CONNECT_DEADLINE / 3`, i.e. 1 s inside the 3 s `connect_deadline`),
     covering completely lost replies; and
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
    separate from the 16 `LIFECYCLE_IN_FLIGHT` `Persist` slots. Reserving
    recovery capacity ensures 16 permanently lost `Persist` replies can never
    starve reconciliation; writer recovery credit releases as soon as the writer
    finishes executing each `ResolveAndFence` (independent of lossy outcome
    replies), so four permanently lost probe replies never pin recovery slots
    or stall unrelated outbox work, while four genuinely unfinished probes held
    at the writer cap admission across late `Persist` replies and 10 s retries.
    The runtime releases any outstanding Persist credit on its own reply or on
    a terminal reply for the same operation and forwards each well-formed
    lifecycle reply to the owner, which checks its effect identity, absorbs
    consistent repetitions and unretained answers, and faults on
    contradictions for retained effects. Under sustained writer pressure (or while waiting for
    lifecycle room, since `CONNECT_DEADLINE` runs from transport acceptance
    while `open_resolution_delay` runs from writer acceptance), the one-shot
    probe may still miss the 3 s `connect_deadline`, in which case the peer
    falls back cleanly to silent close while reconciliation completes in
    background.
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
    session capacity; `0x80` / `0x03` for other lifecycle rejections).
  - Still undecided, or `connect_deadline` expires first -> **silent close**
    (fallback I) while the core finishes background reconciliation of the
    original operation.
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
undecided, leaving clients with silent close at 3 s. (Note: `resolve_and_fence`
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
    across groups of 16.
  - Runtime tests in `crates/mqttiumd/src/runtime_tests/open_resolution.rs`
    covering lost-reply resolution to `CONNACK 0x00`, fenced refusal to `0x88`
    and `0x03`, persistent silent-close fallback and background reconciliation,
    failing-medium burst bounding, and **both Will orderings** (open committed
    before close and queued open committed after close) against a subscriber
    and a same-`ClientID` reconnect.

## Consequences

- Operators gain bounded, typed, attempt-local visibility into every undecided
  store answer without weakening the core's store abstraction.
- When a transient open failure or lost reply resolves in time, the live peer
  receives an authoritative `0x00` or `0x88` / `0x03` inside the 3 s CONNECT
  window instead of waiting 10 s behind silent EOF; when the deadline expires
  first or an outage persists, the peer closes silently while authoritative
  reconciliation continues in background (never emitting speculative refusals).
