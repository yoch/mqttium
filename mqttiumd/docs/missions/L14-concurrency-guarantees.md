# Lot 14: concurrency guarantees of the shipped modes — start here

Sequencing revised on 29 November 2026: see
[the missions index](README.md#sequencing-revised-on-29-november-2026).

Status: design, challenged by an independent reviewer on 29 November 2026;
not started.

Mission for the lot that ties the runtime's thread and queue protocols, as
they run, to the TLA+ models that describe them. It adds no runtime mode.
It says what is in scope, the first slice the reviewer asked for, how
simulated schedules, trace checks and Loom are to be built with the
reviewer's objections folded in, the slices, and what the owner may and
may not claim at the end. Read this file, then [`../../AGENTS.md`](../../AGENTS.md)
(evidence tiers), [`../../models/`](../../models/) (each model's README has
its correspondence table) and the ADR 0044 runtime regime in
[`../decisions/0044-reactor-runtime-and-evidence-tiers.md`](../decisions/0044-reactor-runtime-and-evidence-tiers.md).

Code references were checked at `49d056c8` (`perf/lot12-cpu-profile`).

## Open question

The I/O ownership model of the runtime, I/O threads handing packets to the
coordinator or the coordinator owning the sockets itself, is under
measurement in Lot 12. If it changes, so does the set of cross-thread
protocols (the wake, credit and ACK-routing models exist because of the
hand-offs), and possibly which mode is proved first. Confirm the outcome of
Lot 12 before slice 3. Slices 1 and 2 do not depend on it.

## Scope

The two modes the product ships:

| Mode | Option | Threads that share state |
| - | - | - |
| Threaded, K = 0 | default | I/O reactor threads, coordinator, writer |
| Sharded, K ≥ 1 | `--delivery-shards K` (experimental, owner decision open) | The above and K delivery shard threads |

The runtime models under [`../../models/`](../../models/), grouped in the
seven families the work is organised by:

| Family | Models | Known gap (reviewer's audit of `939fd66a`, rechecked at `49d056c8`) |
| - | - | - |
| Wake | `reactor-wake/` `MWake`, `MReactorWake`, `MLaneOwed` | Predicates match; lost-wake interleavings and weak memory have no deterministic replay. The register, re-check and notify protocol of `ShardAckBudget` is not modelled (`models/reactor-wake/README.md`) |
| Session open | `session-open-batch/` `MSessionOpenBatch` | `ResolveIndeterminate` resolves an indeterminate flight only to `Refused`: a group-committed open whose reply was lost is outside the model |
| Detach and stop | `shard-detach/` `MShardDetach`, `shard-stop/` `MShardStop` | `MShardStop` has one shard, and `CoordStopWriter` requires it to have exited; the runtime stops the writer after a shard missed its deadline (below) |
| Group commit | `group-commit/` `MGroupCommit` | Lane fairness, an early-answer mutant replay, live-client recovery through a group failure |
| Takeover | `takeover/` `MTakeoverInFlight`, `MDisconnectQueue` | Chosen cancel/write schedules; racing shard and coordinator producers |
| Credit | `transport-credit/` `MTransportCredit`, `flow-pressure/` `MReadBehind`, `shard-ack-route/` `MShardAckRoute` | ACK routing replays one fixed TCP/TLS prefix; arbitrary prefixes, an unsealable TLS frame, close with a pending QoS 1 |
| Inline lease | `inline-lease/` `MInlineLease` | Single-session scope; the barrier-before-release mutation needs a forced schedule |

Out of scope: a new single-owner mode. A mode of its own would earn a
guarantee for itself only; the threaded and sharded modes still owe
theirs.

## Slice 1: the shard shutdown deadline (reviewer's estimate 3–4 days)

The reviewer found, at `6bafd53a`, that a shard that misses its shutdown
deadline loses its join handle, after which the coordinator could queue the
writer's Stop and journal `stopped` on writer success while returning a
shard error.

**Already done in Lot 12** (audit B11, commits `db3408b6`, `e28990c3`,
`186515b8`, `bd1db4d1`): `ShardPool::shutdown_reporting`
([`delivery_shard.rs`](../../crates/mqttiumd/src/delivery_shard.rs)) makes a
shard left running the outcome and keeps a joined shard's fault; the
caller in [`runtime/start.rs`](../../crates/mqttiumd/src/runtime/start.rs)
journals `shutdown_incomplete` with `accepted_outcome: "unknown"`, and
`finish_threaded` journals no `stopped` when a shard was left. The tests
`a_shard_past_its_shutdown_deadline_leaves_no_clean_stopped` and
`a_failed_shard_does_not_mask_one_left_past_its_shutdown_deadline`
(`runtime_tests.rs`, helper `two_shard_stop`, two real shards, one held
across the deadline) cover the status.

**What remains of the reviewer's slice:**

1. Distinguish, in the code and in the journal, stop requested, stop
   accepted by the writer, stop consumed, writer joined, and every shard
   joined. Exempting an aborted run from `WriterStopsAfterShard` would
   leave the ambiguity in place; the designer's proposal to do so is not
   adopted.
2. Once the writer accepts Stop, no further shard submission is possible,
   during an abort as well. Test it with the held shard of
   `two_shard_stop`.
3. Release the held shard and verify recovery: reopen on the same database
   and show that every accepted operation is resolved from the store.
4. Extend `MShardStop` with a second shard, or a set of outstanding joins,
   so that the deadline path is in the model; the model's outcome for a
   shard left running is "incomplete", never "clean".
5. A mutant that reports a clean stop on writer success must fail the test
   and the model. The fail-first commits of B11 show the test half; the
   model half is new.

## Slice 2: committed but unanswered session opens

Trace a real SQLite mixed open group (a fresh open refused at capacity and
a detached resume committed in the same group) through a logged-commit
error and a reopen. Existing witnesses:
`a_group_whose_durable_commit_returns_an_error_is_reconciled_without_a_second_effect`
([`commit_error_tests.rs`](../../crates/mqttiumd-store-sqlite/src/commit_error_tests.rs)),
`at_capacity_fresh_open_and_detached_resume_share_one_log_group`
(`runtime_tests.rs`) and
`mixed_capacity_batch_refuses_fresh_open_and_commits_detached_resume`
(`mqttiumd-core/src/owner/sessions.rs`).

- Separate in the model the durable decision from what the owner knows.
- Resolve each operation from its receipt. Today `ResolveIndeterminate`
  (`models/session-open-batch/MSessionOpenBatch.tla`) always refuses; the
  designer proposed letting it resolve to either outcome, and the reviewer
  rejected that: guessing either result admits a wrong outcome.
- Add a rollback control and a mutant that applies the wrong outcome; the
  mutant must fail.

## Slice 3 onward: Loom, shared steps, replays, traces, campaigns

In this order (reviewer's): bounded Loom harnesses, one at a time; then
resumable production steps shared by the product and the simulation;
deterministic K = 0 and K = 2 replays; each model's scope extended before
sharded traces are projected onto it; seeded campaigns last. Not sized: the
designer's total of 12.5 agent-days preceded the challenge and is not a
plan. Size each item after slice 2, from the cost of slice 2.

### Loom: where it really applies

The designer proposed six harnesses (`wake.rs`, the reactor's `Link` and
`Shared`, `ConnCore` outgoing state, `ShardAckBudget`, `InlineClaimLease`,
the shard stop). The reviewer: none of the six is checkable as written.

- Start with the atomics of `InlineClaimLease`
  ([`delivery_shard.rs`](../../crates/mqttiumd/src/delivery_shard.rs)) or the
  shard's stop/receive decision. Compile the same operations against Loom's
  atomics, threads and locks, not a copy of them. Bound retries and waits.
- ACK parking (`ShardAckBudget`, [`net.rs`](../../crates/mqttiumd/src/net.rs))
  needs a notifier seam around its `Weak<Link>` readers. The reactor and
  the outgoing checks need their shared state extracted behind a poll and
  waker boundary. Legal in-flight writes must stay legal.
- Loom treats `SeqCst` accesses as weaker than they are and misses some
  load-buffering executions ([Loom, unsupported features](https://github.com/tokio-rs/loom#unsupported-features)).
  A harness is shown to work by a demonstrated missing-recheck mutant. An
  ordering-only mutant (for example `SeqCst` weakened to `Acquire`/`Release`)
  need not fail, so it proves nothing about the harness.

### Simulation of the real runtime: what cannot run unmodified

The designer proposed six virtualisation seams (sockets and the reactor,
clocks, the writer thread, the store, the shard threads, the wake lanes)
under a seeded scheduler. The reviewer's objections are requirements:

| Seam | Objection | Requirement |
| - | - | - |
| Sockets, reactor | `Driven` ([`net/reactor.rs`](../../crates/mqttiumd/src/net/reactor.rs)) exposes a raw descriptor. Calling `turn` on a readable byte pipe skips registration, stale tokens, edge coalescing and the queue re-check before `Poll::poll` (`Shared::sleep`). Scheduling readable sockets automatically repairs a lost edge | Do not replace the reactor by "turn whatever is readable". Keep real Linux TCP/TLS, `poll` and thread tests beside any simulation |
| Wake lanes | A simulated wake bit erases `eventfd` coalescing and the mutex/condvar check-to-park race. Pending bytes may legitimately wait for credit | Define progress by enabled work and its wake source, not by "something is pending" |
| Clocks | `SessionClock::read` ([`session_time.rs`](../../crates/mqttiumd/src/session_time.rs)) supplies session readings only; the runtime reads `Instant::now` directly in `runtime.rs`, `net.rs`, `writer.rs` and `delivery_shard.rs` | Inject monotonic deadlines and timed waits separately from session time |
| Writer | `StoreBackend` is a private enum ([`writer.rs`](../../crates/mqttiumd/src/writer.rs)); the writer is a closure spawned on its thread; with directory hooks a group has size one | Extract a resumable step that keeps lane selection and group eligibility as the product does them |
| Shards | `DeliveryShardWorker::run_loop` runs its phases in a fixed order | Extract resumable steps that keep the phase order; schedule arrivals and pauses inside phases. Choosing lanes or phases arbitrarily invents executions the product cannot have |
| One scheduling thread | Hides lock contention, OS fairness and preemption between `Empty` and the stop load | Keep the real-thread tests for those; the simulation does not replace them |

`Runtime::turn` already exists and is the entry point for the coordinator.

A failing seed is persisted with its actual choices, fault sites and
scheduler version, and each campaign records which transitions each seed
reached. A priority-based scheduler (PCT) gives a detection bound only with
defined actors, step bounds and priority-change opportunities; no
probability is claimed without them.

### Trace validation: what a check must not accept vacuously

The designer proposed emitting the runtime's actions as ordered records at
the points each model's correspondence table names, and checking a run
with TLC as a linear trace against the model. The reviewer requires, per
family: its scope, initial state, the linearisation point of each action,
the stuttering allowed, and post-state observations independent of the
action label. In addition:

- Keep each actor's local sequence and the send/receive causality between
  actors. A global logger lock changes the schedules it records.
- Require a nonempty projection onto the model, a witness of each
  mandatory action, consumption of the whole trace and a checked terminal
  state. A stuttering prefix can satisfy safety indefinitely, and reaching
  the final index only shows that some matching path exists when hidden
  state is unconstrained.
- Dropped, reordered and corrupted observations must be rejected: each is
  a selftest of the checker.

The mapping needed per model, beyond the action names (reviewer):

| Family | Minimum additional observations |
| - | - |
| Wake | Per-link queue, held debt, pending flag, producer and waiter program counters, both send attempts and the poll re-check |
| Session open | Per-operation owner and store membership, create or resume, capacity, and the durable receipt independent of the delivered reply. The A8 mixed-batch witness exists (`at_capacity_fresh_open_and_detached_resume_share_one_log_group`) |
| Detach and stop | Generation, lane receive, terminal debts, in-flight count, the `Empty` observation, the stop load, the re-drain, the timeout and the actual joins. The A4 test separates `Empty` from stop (`a_shard_drains_a_message_enqueued_between_empty_and_stop`, `runtime_tests/sharded_faults.rs`) |
| Group commit | Ordered members and owners, duplicate operation identifiers, savepoint rollback, durable receipts, released replies, and effects after reopen |
| Takeover | Binding generation, accepting or sealed queue, popped batch, partial wire progress and the terminal report. Closing can precede completion of an earlier write |
| Credit | Stream cursor, unpaid ACK, reader registration and re-check, inbox ownership, per-frame started and terminal slots and their returns |
| Inline lease | Dirty and acknowledged sequences, held barriers, store and replay rows, packet identifier ownership and ordered emissions |

A trace check shows that the recorded runs refine the model; it says
nothing of a branch no run took. Each family therefore keeps its mutant
configurations and gains a mutated-trace selftest.

## Slices

| Slice | Content | Acceptance | Size |
| - | - | - | - |
| 1 | Shard shutdown deadline: the remaining five items above | Held-shard test with the five states journalled; no submission after Stop; recovery after release; `MShardStop` with two shards or outstanding joins, its mutant configuration for "clean on writer success" failing | 3–4 days (reviewer), less what Lot 12 did |
| 2 | Committed-but-unanswered opens | SQLite mixed-group trace through a logged-commit error and reopen; `MSessionOpenBatch` resolving from receipts; wrong-outcome mutant fails | Not sized |
| 3 | Loom, one harness at a time, starting with `InlineClaimLease` or the stop/receive decision | Each harness has a missing-recheck mutant that Loom reports | Not sized |
| 4 | Resumable production steps (writer, shard phases, coordinator turn), deterministic K = 0 and K = 2 replays | The product calls the same steps; existing runtime tests unchanged and green | Not sized |
| 5 | Trace emitter and per-family trace checks, models extended before sharded projection | The checks of the section above, with mutated-trace selftests | Not sized |
| 6 | Seeded campaigns | Persisted choices and fault sites, transitions reached per seed | Not sized |

The trace emitter and the Loom seam add a feature or `cfg` to the runtime
crate and a dependency to the shared `Cargo.lock`. **This needs a decision
record** that states what the distributed binary may contain (neither, in
`dist`), how the trace format is versioned, and how a trace check enters
the runtime evidence regime of ADR 0044. The pure crates are untouched
(`../../AGENTS.md`, rule 1).

## What this lot will and will not let the owner claim

Taken from the reviewer's challenge.

It will establish:

- **Named shutdown outcomes**: a run ends clean, or incomplete with the
  outcome of accepted work stated as unknown, never clean while a shard
  is left running.
- **Observed trace correspondence**: the recorded runs of the exercised
  scenarios refine the corresponding models, under the checks above.
- **Bounded primitive properties**: Loom's exhaustive result within the
  bounds of each harness (threads, capacities, items), with the limits of
  Loom's memory model stated.

It will not establish, and no report of the lot may say otherwise:

- race freedom of the whole broker;
- delivery of wake-ups by the kernel;
- freedom from starvation;
- durability across a power loss;
- a probability of detecting a bug in production schedules.

Also outside: `unsafe` code in dependencies and the compiler; tail latency
under real scheduling; a lock-free path added later without its own
harness.

## Traps

- **The test of a gap is committed first, failing**, then the fix
  (`../../AGENTS.md`, "Evidence"). A model change that makes a
  counterexample disappear without a replay test is not a fix.
- **One build slot, one TLC run.** On the Pi, never run two builds, test
  suites or TLC runs at once. TLC runs as
  `python3 tools/formal/run_tlc.py --models-dir mqttiumd/models/<dir>`
  from the repository root.
- **K ≥ 1 is experimental** pending the owner's decision on the sharded
  mode (`../reception/open-conditions.md`, "The sharded mode is
  experimental"). Proving it does not promote it.
- `a_shard_that_panics_is_reported_to_the_coordinator` failed once and was
  never reproduced (open-conditions). A seed that reproduces it is worth
  more than any new harness.

## Reception

- The four checks of `../../AGENTS.md`, `cargo test -p mqttiumd --features
  test-hooks --locked`, and every changed model through `run_tlc.py` with
  its mutant configurations reporting the expected outcome
  (`models/check_models.py`).
- For each slice, the failing commit of its test before its fix.
- For the campaigns (Slice 6): the seeds run per family, K and fault
  setting, the transitions each campaign reached and how many seeds
  reached each (those no seed reached named), each failing seed's kept
  schedule with its faults and scheduler version, and the planted defect
  each oracle catches with the seed that catches it (ADR 0072 §7).
- The report states, per family, the observations the trace check reads,
  the selftests it refuses, and the bounds of each Loom harness, and
  repeats the list of what is not established.
