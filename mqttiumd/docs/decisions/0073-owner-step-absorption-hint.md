# 0073 — `Owner::last_step_absorbed`, a hint about the last step only

Status: **Accepted** (3 December 2026, by the repository owner; proposed on 2 December 2026). Applies to `mqttiumd-core` (public accessor of `Owner`) and its caller in `mqttiumd` (`runtime.rs`, `drain_inputs`).

## Context

[ADR 0071](0071-undecided-store-answers-and-session-open-resolution.md)
makes the owner judge every lifecycle and Will answer: a stale, repeated or
no longer retained answer is absorbed. The runtime must then move no work on
such an answer: no credit progress for a capacity waiter, no retry of
deferred packets, no Will discovery and no wake of the sessions. Only the
owner knows whether a step absorbed its input, so `mqttiumd-core` exposes it
as a public accessor, `Owner::last_step_absorbed()`, beside the hints that
already describe the last step (`last_step_may_unblock_work`,
`last_inline_ready_target`, `last_inline_ready_extra`,
`last_observed_puback_ignored`).

These hints are sticky: they stay readable after the step that set them and
are replaced by the next step. Two defects followed from that:

1. The runtime read the hints after the dispatch that follows a step. That
   dispatch can close a connection whose write facts must be preserved, and
   the close drains the inputs again: nested steps replaced the hints, and a
   committed Will whose duplicate was absorbed in the nested drain woke no
   session. An idle subscriber never received the Will.
2. `step_shard_qos0` did not reset `last_step_absorbed`: after an absorbed
   input, the hint went on describing that input while the step enqueued a
   delivery and emitted `Continue`.

## Decision

1. **Scope.** `last_step_absorbed()` is `true` exactly when the last step of
   the owner was applied with `Change::Nothing`, emitted no effect and
   recorded nothing else in its draft: no close (a generation closed before
   it was bound is remembered, and refuses a later CONNACK), no release, no
   receipt issued or consumed, no inline or delegated claim outcome, no
   resolved non-inline admission and no drawn identity. Its input then
   changed nothing but the owner's revision, and nothing waits on it.
   `false` claims nothing: a step that was refused (`NeedCapacity`,
   `Exhausted`, `Fatal`, an empty in-place slot included), that changed
   state, that emitted an effect, that recorded any of the above, or that
   cannot prove it absorbed its input (a delegated claim for a session the
   shard does not hold, for one) reads `false`. A caller may therefore skip
   work on `true` only; `false` is always safe.
2. **Lifetime.** Every step entry of the owner resets the hint before it
   looks at its input: `step` and its variants (through `step_with_draft`,
   before the check of an empty in-place slot),
   `step_shard_inline_committed` and `step_shard_qos0`. The hint describes
   the most recent step and is valid only until the next one. A caller reads
   it immediately after the step, before anything that can step the same
   owner again — a dispatch, a close, a nested `drain_inputs`, another
   input — and keeps the value in a local of that step.
3. **Users.** The single-owner runtime loop (`Runtime::drain_inputs`) reads
   it, together with `last_step_may_unblock_work`, the inline-ready targets
   and the liveness of the lifecycle operation it applied, as soon as the
   step is applied and before its dispatch. Each wake decision (credit
   progress, deferred retries, Will discovery, the wake of the sessions on a
   committed Will) is local to the step that earned it; nothing about a step
   is stored on `Runtime`. Delivery shards may read it under the same rule.
   It is not part of a durable encoding or of the contract digest.
4. **Self-transitions are absorbed.** An undecided answer
   (`PendingOrUnknown`) for a Will or a session lifecycle operation already
   `Indeterminate` that changes no deadline, no resolution and no prompt is
   planned as `Change::Nothing`, so it reads as absorbed. An undecided answer
   of an open's prompt resolution still spends the prompt and is not
   absorbed.

### Core example

```rust
use mqttiumd_core::contract::effects::Input;
use mqttiumd_core::contract::step::{StepOutcome, TurnGrant};
use mqttiumd_core::owner::Owner;

/// Steps `input` and says whether the step absorbed it. The outcome
/// is handed back whole: on `NeedCapacity` or `Exhausted` it holds
/// the input, which the caller keeps to present again.
fn step_judged(owner: &mut Owner, input: Input, grant: TurnGrant) -> (StepOutcome, bool) {
    let outcome = owner.step(input, grant);
    // Read at once, before anything can step the owner again.
    let absorbed = owner.last_step_absorbed();
    (outcome, absorbed)
}

/// Only an applied step that was not absorbed may move work on.
fn moves_work(judged: &(StepOutcome, bool)) -> bool {
    matches!(judged, (StepOutcome::Applied { .. }, false))
}
```

The same example is the documentation test of the accessor
(`crates/mqttiumd-core/src/owner.rs`).

## Verification

- `owner::will::tests::a_repeated_undecided_will_answer_is_absorbed` and
  `owner::sessions::tests::prompt_resolution::a_repeated_undecided_open_answer_is_absorbed`:
  the self-transitions are absorbed and change no flight.
- `owner::shard::tests::a_shard_qos0_step_after_an_absorbed_input_is_not_absorbed`:
  the hint does not outlive the step that set it.
- `owner::tests::product_closed_generation_cannot_receive_a_late_creation_acknowledgement`:
  the first close of an unbound generation, which is remembered, is not
  absorbed; its duplicate is.
- `owner::shard::tests::an_empty_step_after_an_absorbed_input_is_not_absorbed`:
  an empty in-place step, refused as `Fatal`, reads `false`.
- `runtime::tests::open_resolution::a_will_wake_survives_a_nested_drain_that_absorbs_its_duplicate`:
  a nested drain absorbing the duplicate of a committed Will does not take
  its wake; the idle subscriber receives the Will with no further traffic.
- `runtime::tests::open_resolution::a_repeated_undecided_answer_of_a_will_is_no_credit_progress`:
  with a deferred publication waiting for credit, the repeated authentic
  undecided answer leaves the credit clock and the deferred lane unchanged.

## Consequences

- The runtime adds one bool read per applied step (`last_step_absorbed`);
  the other hints are read once, as before, only earlier. The core reads
  the hint once per applied step and checks the draft only on a step that
  applied `Change::Nothing`.
- A sticky hint remains easy to misread. Returning the fact in the step's
  outcome (`StepResult::Applied`) would bind it to the step by type; that is
  a change of the public step result and is left to a later record.

## Revisit if

Another per-step hint is added, or a step entry is added to `Owner`: both
must reset every hint first, and the reset is part of the test of that entry.
