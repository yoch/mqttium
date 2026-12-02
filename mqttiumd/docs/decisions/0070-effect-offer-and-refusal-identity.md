# 0070 — In-place `EffectOffer` and refusal identity check

Status: **Accepted** (2 December 2026). Applies to `mqttiumd-contract` and all `EffectSink` adapters (`mqttiumd`, `mqttiumd-lab`).

## Context

Previously, `EffectSink::try_submit` moved each `OwnedEffect` out of the core's
outbox by value on every dispatch, forcing adapters to hand the effect back on
refusal (`SubmitResult::NotSubmitted { effect, reason }`) and moving the full
effect twice on backpressure. Introducing in-place offering (`EffectSink::offer`
with `EffectOffer<'a>`) lets the adapter inspect the effect in its slot, accept
it in place (`accept` / `accept_mut`), or refuse without moving it (`refuse`).

Because three production sinks still rely on by-value lane admission or
forwarding (`runtime/sink.rs`, `delivery_shard.rs`, `retained_output.rs`),
`EffectOffer::submit_with` bridges an in-place offer to a by-value
`FnOnce(OwnedEffect) -> SubmitResult` closure. An audit found two contract holes
in the initial `EffectOffer` API:

1. An external caller could construct a forged `EffectOffer<'a>`,
   `OfferAccepted<'a>`, or `OfferRefused<'a>` (or coerce lifetimes) and return
   a decision unbound to the offered slot.
2. Through `EffectOffer::submit_with`, a buggy safe adapter could retain the
   offered `OwnedEffect` and return a different `OwnedEffect` on refusal,
   causing the outbox slot to hold an effect the owner never offered.

## Decision

1. **Lifetime-invariant offer and decision tokens with restricted construction**:
   - `EffectOffer<'a>`, `OfferAccepted<'a>`, and `OfferRefused<'a>` are public
     types that carry `PhantomData<fn(&'a ()) -> &'a ()>` (invariant in `'a`).
   - `EffectOffer::new` is `pub(crate)` in `mqttiumd-contract`; `OfferAccepted`
     and `OfferRefused` have private fields and can be built only by
     `EffectOffer`'s terminal methods (`accept`, `accept_mut`, `refuse`,
     `submit_with`).
   - Slot binding holds through three properties working together: private
     construction, at most one offer passed to each `EffectSink::offer` call,
     and lifetime invariance in `'a` — so external code cannot forge an offer
     or decision token or substitute a decision from another lifetime.
2. **Checked by-value bridge (`EffectOffer::submit_with`)**:
   - `submit_with` copies `offered = effect.id()` before invoking the adapter
     closure.
   - On `SubmitResult::NotSubmitted { effect, reason }`, `submit_with` asserts
     `effect.id() == offered` before restoring `effect` to the slot, panicking
     on mismatch (`"an adapter refused an offer with another effect"`).
   - This is explicitly documented as a **run-time identity check**, not a
     type-level proof: it catches a defective adapter handing back another
     queued effect, and stops the broker on that contract violation. It does
     not catch an adapter that reconstructs a different body under the same
     `EffectId` via `OwnedEffect::new`.
   - Cost: one `EffectId` copy before the call and one `EffectId` comparison on
     the refusal path only; the accepted path adds no branch.
3. **`OwnedEffect::new` remains `pub`**:
   - `mqttiumd-core` (`Draft::emit` in `crates/mqttiumd-core/src/owner.rs`) and
     `mqttiumd-lab` (`crates/mqttiumd-lab/src/store/adapter.rs`) construct
     `OwnedEffect` values across the crate boundary; narrowing `OwnedEffect::new`
     to `pub(crate)` is not possible without restructuring effect emission.

## Verification

- Compile-fail doctests in `crates/mqttiumd-contract/src/effects.rs` prove that
  external code cannot construct `EffectOffer`, `OfferAccepted`, or
  `OfferRefused` directly (`cargo test --doc -p mqttiumd-contract --locked`).
- Unit tests in `crates/mqttiumd-contract/src/effects.rs` prove that
  `submit_with` panics when an adapter refuses with an effect carrying another
  `EffectId`, and restores the slot when the offered effect is returned intact.

## Revisit if

If a later change (for example during Lot 14 lane refactoring) introduces
lock-scoped lane admission (`try_send_offer` taking `EffectOffer<'a>` under the
lane lock before moving the effect) and updates `RetainedOutput` to forward
`EffectOffer<'a>` directly, `EffectOffer::submit_with` may be removed so refusal
identity is enforced purely by the type system.

## Consequences

- Adapters implemented inside the workspace receive in-place dispatch without
  changing the bounded lane APIs of `runtime/sink.rs`, `delivery_shard.rs`, or
  `retained_output.rs`.
- A cross-effect swap in a refusal path fails loudly at the contract boundary
  instead of silently corrupting the core outbox.
