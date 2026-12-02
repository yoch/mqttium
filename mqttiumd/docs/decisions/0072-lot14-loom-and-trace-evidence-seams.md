# 0072 — Lot 14 Loom and trace-validation evidence seams

Status: **Proposed** (2 December 2026). Applies to `mqttiumd` (runtime tier of [ADR 0044](0044-reactor-runtime-and-evidence-tiers.md)); leaves all pure crates untouched.

## Context

[Lot 14 (`L14-concurrency-guarantees.md`)](../missions/L14-concurrency-guarantees.md)
ties the runtime's concurrent primitives and thread/queue protocols to bounded
exhaustive interleaving checks (Loom, Slice 3) and TLA+ trace validation
(Slices 4–5). Both mechanisms introduce build-time instrumentation in the
runtime crate (`crates/mqttiumd`) and a test dependency (`loom`) in the
workspace `Cargo.lock`.

The Lot 14 mission requires a decision record before either seam lands, stating:

1. what the distributed executable (`--profile dist`) may contain;
2. how pure crates remain isolated (Rule 1 of `mqttiumd/AGENTS.md`);
3. how the trace format is versioned and validated fail-closed; and
4. how Loom harnesses and trace checks enter the two-tier evidence regime of
   [ADR 0044](0044-reactor-runtime-and-evidence-tiers.md).

## Decision

### 1. Zero instrumentation in `dist`, `release`, and default builds

- **Distributed binary (`--profile dist`) contains neither Loom nor trace
  emission**:
  - `loom` is declared exclusively under
    `[target.'cfg(loom)'.dev-dependencies]` in `crates/mqttiumd/Cargo.toml`
    with an explicit pinned version (starting at `=0.7.3`) and
    `check-cfg = ['cfg(loom)']` lint configuration.
  - A crate-level guard in `crates/mqttiumd/src/sync.rs` refuses any non-test
    compilation under `cfg(loom)`:
    `#[cfg(all(loom, not(test)))] compile_error!(...)`.
  - Default builds (`cargo build`, `cargo build --release`, `cargo build
    --profile dist`) and ordinary `cargo test --workspace` compile standard
    `std::sync` primitives directly with zero runtime overhead and zero
    dependency on `loom`.
  - When Slice 5 adds the trace emitter, it is gated behind an opt-in
    test-only Cargo feature `model-trace` (absent from `default`) guarded by
    `#[cfg(not(debug_assertions))] compile_error!(...)` (the same guard used by
    `mutants` in `crates/mqttiumd/src/mutant.rs`), preventing any `release` or
    `dist` executable from carrying trace hooks.

### 2. Pure crates remain untouched

- `mqttiumd-contract`, `mqttiumd-core`, `mqttiumd-store-api`,
  `mqttiumd-store-sqlite`, `mqttiumd-store-volatile`, and `mqttiumd-lab` carry
  neither `cfg(loom)` nor `model-trace` and take no dependency on `loom`.
- Inside `crates/mqttiumd`, a minimal internal module (`src/sync.rs`) re-exports
  the exact atomic/synchronization primitives (`Arc`, `AtomicBool`, `AtomicU32`,
  `AtomicU64`, `Ordering`, and where needed `Mutex`/`Condvar`) from
  `loom::sync` under `#[cfg(all(loom, test))]` and from `std::sync` otherwise.
- Loom harnesses compile and exercise the **same production operations** (never
  a hand-maintained copy of the algorithm), within explicitly stated bounds
  (threads, capacities, iterations).

### 3. Loom harness acceptance and limits

- Every Loom harness must pair:
  1. a passing check of the production primitive within stated bounds; and
  2. a demonstrated **missing-recheck or lost-publication mutant** (selected
     only under `#[cfg(all(loom, test))]`) that Loom reliably fails with a
     counterexample.
- In accordance with Loom's documented memory-model limitations, an
  ordering-only weakening (such as `SeqCst` -> `Acquire`/`Release`) does not
  count as harness validation; each harness explicitly records its bounds and
  does not claim full-broker race freedom or kernel wake-up guarantees.
- First harnesses (Slice 3):
  1. `InlineClaimLease` (`crates/mqttiumd/src/delivery_shard.rs`): concurrent
     coordinator (`try_reserve`, `release_pi`, `mark_dirty`) and delivery shard
     (`publish_eligible`, `release_pi`) operations.
  2. Shard stop/receive re-check decision (`drain_coord_messages` in
     `crates/mqttiumd/src/delivery_shard.rs`): concurrent message enqueue +
     `stop.store(true, Release)` vs `Empty` -> `stop.load(Acquire)` -> re-drain.

### 4. Trace format versioning (Slice 5)

- Trace streams emitted under `--features model-trace` use newline-delimited
  JSON (`NDJSON`) beginning with a mandatory header record carrying:
  - `"schema": "mqttiumd-trace/v1"` (incompatible changes bump the major
    suffix `v2`, etc.);
  - `"family"`: the model family name (e.g. `shard-stop`, `inline-lease`,
    `session-open-batch`);
  - `"scope"`: explicit parameter bounds matching the TLA+ configuration.
- Records preserve per-actor local sequence numbers and explicit send/receive
  causality identifiers rather than relying on a single global mutex that
  distorts scheduling.
- Every trace checker must enforce fail-closed validation:
  - reject unknown or mismatched `schema` / `family`;
  - require a nonempty projection onto the model, witnesses of mandatory
    actions, full trace consumption, and an independently observed terminal
    state; and
  - carry selftests proving that dropped, reordered, truncated, and corrupted
    observations are rejected, alongside a mutated-trace selftest per family.

### 5. Placement in the ADR 0044 evidence regime

- Both Loom harnesses and trace checks belong strictly to the **Runtime**
  evidence tier of [ADR 0044](0044-reactor-runtime-and-evidence-tiers.md),
  alongside TLA+ models (`mqttiumd/models/`) and runtime socket/thread tests.
- They do not replace real Linux TCP/TLS, `mio::Poll`, or real-thread tests,
  nor do they alter the Core tier (`contracts/`, `tests/oracle/`, Kani proofs).
- Execution commands:
  - Loom harnesses: `RUSTFLAGS="--cfg loom" cargo test -p mqttiumd --lib --locked -- loom_`
    (run sequentially under the single build slot on constrained hosts).
  - Trace checks (Slice 5): run against `--features model-trace` traces and
    validated via TLC alongside `models/check_models.py`.

## Consequences

- `mqttiumd/Cargo.lock` gains `loom` (and its transitive dependencies) strictly
  for `cfg(loom)` test builds; `dist` and `release` artifacts remain bit-for-bit
  unaffected.
- `unsafe_code = "forbid"` remains enforced across the entire workspace
  (`loom` is an external test-only crate).
- Slice 3 (`InlineClaimLease` and shard stop/receive Loom harnesses) can land
  immediately without reopening `Cargo.lock` policy or pure-crate boundaries.
