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
- **Operator-only triage helper (pending implementation on `dev/lot14`)**:
  `UnknownCause` will expose
  `pub const fn attempt_may_have_committed(self) -> bool` returning `false` for
  `Begin`, `Read(_)`, `NoReceiptRoom`, `RevisionExhausted`, and `FailingMedium`,
  and `true` conservatively for `Commit` and `TransactionLost`. The bounded
  `Level::Ops` event `store_result_undecided` (keyed by finite typed command
  kind and cause) will carry `attempt_may_have_committed` (conservatively `true`
  when a test hook withholds an answer). `mqttiumd-core` does not inspect
  `UnknownCause` or this helper; wire decisions never depend on attempt-local
  diagnostics.

### 2. Undecided session opens (Option III with fallback I — pending implementation on `dev/lot14`)

- **No speculative refusal while `Indeterminate`**: The broker never transmits
  `CONNACK 0x88` (MQTT 5.0) or `0x03` (MQTT 3.1.1) while a session open's
  durable outcome is unresolved. Both specifications allow silent close when
  acceptance is unresolved (MQTT 5.0 §3.1.4 / §3.2.2.2 / §4.13.2; MQTT 3.1.1
  §3.2.2.3).
- **One budgeted prompt `ResolveAndFence` probe inside the 3 s CONNECT deadline**:
  Each open `OperationId` has a single one-shot prompt resolution permission
  shared by two triggers:
  1. an open-specific submission timer (targeting ~1 s while the peer's 3 s
     `connect_deadline` remains), covering completely lost replies; and
  2. an immediate trigger when an explicit `StoreResult(PendingOrUnknown)`
     arrives for that open.
  - Whichever trigger fires first consumes the one-shot permission so a stale
    timer or late undecided reply cannot emit a second prompt probe.
  - Writer ordering is preserved so the fence cannot overtake the original open.
  - Prompt probes are admitted under a shared bounded writer budget (accounting
    for SQLite `resolve_and_fence` opening `BEGIN IMMEDIATE` even on
    `FailingMedium`, where one failed batch of 16 opens can otherwise fan out
    to 16 individual transactions). Under sustained writer pressure, the
    one-shot probe may still miss the 3 s `connect_deadline`, in which case the
    peer falls back cleanly to silent close while reconciliation completes in
    background.
  - Any subsequent unresolved attempts retain the 10 s `resolution_delay`
    backoff, and undecided resolve answers are logged under the bounded
    `store_result_undecided` event with kind `resolve`.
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

- **Implemented and verified at `c09f12c6` (`Applied` / `Settled` / `UnknownCause`):**
  - Compile-fail doctests in `crates/mqttiumd-store-api/src/lib.rs`.
  - Cross-store differential precedence tests in
    `crates/mqttiumd-store-volatile/tests/undecided_precedence.rs` and
    injected WAL frame-failure test in
    `crates/mqttiumd-store-volatile/src/log.rs`.
- **Pending implementation and verification on `dev/lot14`:**
  - Per-store tests for `UnknownCause::attempt_may_have_committed` (pinning a
    failed receipt read on a previously committed operation, a durable commit
    whose call returned an error, and conservative `true` for withheld answers).
  - Codec tests admitting MQTT 5.0 `0x88` and pinning MQTT 3.1.1 `0x03` for
    `Fenced`.
  - Core and runtime tests for the one-shot prompt `ResolveAndFence` (both
    triggers, `0x00` on committed open, `0x88` / `0x03` on fenced open, silent
    close when still undecided or past 3 s under pressure, and shared writer
    budget under a storm).
  - Mixed-group race witnesses covering **both orderings** (open committed
    before close and queued open committed after close) against a subscriber
    and a same-`ClientID` reconnect, verifying one Will admission for the old
    attachment, its late CONNACK suppressed, and the replacement attachment and
    Will intact.

## Consequences

- Operators gain bounded, typed, attempt-local visibility into every undecided
  store answer without weakening the core's store abstraction.
- Transient open failures and lost replies resolve inside the 3 s CONNECT
  window with an authoritative `0x00` or `0x88` / `0x03` instead of waiting 10 s
  behind silent EOF, while persistent outages remain strictly honest (never
  emitting speculative refusals).
