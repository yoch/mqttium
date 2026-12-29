# 0072 — Lot 14 Loom and trace-validation evidence seams

Status: **Accepted** (5 December 2026; proposed 2 December 2026). Applies to `mqttiumd` (runtime tier of [ADR 0044](0044-reactor-runtime-and-evidence-tiers.md)); leaves all pure crates untouched.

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
  - An **unconditionally compiled** runtime module (`crates/mqttiumd/src/sync.rs`,
    declared unconditionally in `lib.rs` and linked by the binary crate) carries
    the guard `#[cfg(all(loom, not(test)))] compile_error!(...)`, refusing any
    non-test compilation under `cfg(loom)`.
  - Default builds (`cargo build`, `cargo build --release`, `cargo build
    --profile dist`) and ordinary `cargo test --workspace` compile standard
    `std::sync` primitives directly with zero runtime overhead and no `loom`
    linkage.
  - The trace emitter (Slice 5, `crates/mqttiumd/src/model_trace.rs`) is
    gated behind an opt-in test-only Cargo feature `model-trace` (absent from
    `default`) guarded by `#[cfg(not(debug_assertions))] compile_error!(...)`
    as a secondary check, **and** excluded unconditionally in distribution
    build recipes (`--profile dist` is built with default features only,
    verifying the exact build configuration / feature flags of the
    distributed artifact so overriding `debug_assertions` in `dist` can never
    admit `model-trace` or `mutants`). Without the feature, `emit` is an
    `#[inline(always)]` no-op that never calls the closure building the
    record, and the emitter's own state (its `drain_lane_pass` callback, its
    recorder) is compiled only with the feature: the `.text` section of the
    `dist` executable is byte-identical with and without the emission sites.
    The recorder keeps one buffer per thread. Deterministic replays
    (`test-hooks`) share one recorder thread. Real-thread fixtures install
    per-thread recorders.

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

- Every named production Loom harness must:
  1. execute explicitly via `--exact` **and** have its execution receipt checked
     for exact `1 passed; 0 failed; 0 ignored` (because `cargo test --exact`
     still exits 0 on a misspelled name with `0 passed`) alongside a manifest
     check against `--list`; and
  2. include its own demonstrated **missing-recheck mutant** (selected only
     under `#[cfg(all(loom, test))]`, verified as `- should panic ... ok`) that
     reliably violates the invariant under Loom (per
     `L14-concurrency-guarantees.md` Slice 3).
- In accordance with Loom's documented memory-model limitations, an
  ordering-only weakening (such as `SeqCst` -> `Acquire`/`Release`) does not
  count as harness validation; each harness explicitly records its bounds and
  does not claim full-broker race freedom or kernel wake-up guarantees.
- First harnesses (Slice 3, in
  `crates/mqttiumd/src/delivery_shard/loom_tests.rs`):
  1. `InlineClaimLease` stale publish vs newer dirty sequence
     (`loom_inline_lease_stale_publish_rejected`, paired with missing
     `acked_dirty_seq == dirty` recheck mutant
     `loom_inline_lease_missing_recheck_mutant_fails`): two actors
     (coordinator and shard), two dirty sequences, `preclaim_cap = 1`, delayed
     `publish_eligible` for the older sequence racing `mark_dirty()`.
  2. `InlineClaimLease` concurrent `release_pi` and identifier reuse
     (`loom_inline_lease_concurrent_release_and_reuse`, paired with missing
     `in_flight >= cap` check mutant
     `loom_inline_lease_release_reuse_cap_mutant_fails`): two actors, checked
     for `preclaim_cap = 1` and `preclaim_cap = 2` with `PI 1` initially live,
     verifying mutual exclusion, bitmap ownership, and exact `in_flight` count.
  3. Shard stop/receive re-check decision
     (`loom_shard_stop_receive_drains_across_empty_and_budget`, paired with
     missing-recheck `EmptyBeforeStop` mutant
     `loom_shard_stop_missing_redrain_mutant_fails`): exercises the shared
     production `drain_lane_pass` called by
     `DeliveryShardWorker::drain_coord_messages` and the `has_items` fast path
     at `crates/mqttiumd/src/wake.rs` across a capacity-1 lane (enqueue between
     first `Empty` and `stop.store(true, Release)`) and a capacity-2 lane with
     `budget = 1` across multiple passes.
- Waits with no time bound (Lot 15, in `crates/mqttiumd/src/wake.rs`,
  `wake::loom_tests`; `Wake` takes its primitives from `crate::sync` too).
  Loom's condvar wait never times out, so a lost signal is a Loom deadlock.
  Each harness runs through the same `model` helper:
  4. A consumer's unbounded `Wake::wait_for(None)` against one publication
     on a `signalled` lane (`loom_indefinite_wait_sees_a_publication`,
     paired with MWake's CheckOutsideLock mutant
     `loom_indefinite_wait_check_outside_lock_mutant_fails`).
  5. Space returned on a full reply lane (`bounded_with_space`): the
     refused writer waits on its requests `Wake` with no bound and the
     owner's receive signals it (`loom_reply_space_wakes_the_refused_writer`,
     paired with the late-registration mutant
     `loom_reply_space_late_registration_mutant_fails`: the refused send owes
     the space in a second lock section without looking at the lane again).
  6. The same on a full request lane (`signalled_with_space`), the owner
     waiting and the writer's drain signalling it
     (`loom_request_space_wakes_the_refused_owner`, paired with
     `loom_request_space_late_registration_mutant_fails`).
  A deadlock's panic unwinds through the blocked thread's lock guard and
  aborts the process, which `should_panic` cannot observe: each of these
  three mutant witnesses runs its scenario in a child process of the test
  binary, requires it to end on Loom's deadlock report, then panics with
  `lost signal`. Bounds: two threads, lanes of one place, two values.

### 4. Trace format versioning and model mapping (Slice 5)

- Trace streams emitted under `--features model-trace` use newline-delimited
  JSON (`NDJSON`) beginning with a mandatory header record carrying:
  - `"schema": "mqttiumd-trace/v1"` (incompatible changes bump the major
    suffix `v2`, etc.);
  - `"family"`: the model family name (e.g. `shard-stop`, `inline-lease`,
    `session-open-batch`);
  - `"scope"`: explicit parameter bounds matching the TLA+ configuration.
- Per-family trace specifications must define (per
  `L14-concurrency-guarantees.md`):
  - scope and **initial state**;
  - the **linearisation point** of each action;
  - **permitted stuttering**; and
  - **independently observed post-states** (so mandatory action labels and a
    matching terminal state cannot conceal a wrong intermediate transition).
- Records preserve per-actor local sequence numbers and explicit send/receive
  causality identifiers rather than relying on a single global mutex that
  distorts scheduling. Each record also carries its emission ordinal on its
  thread (`ord`), kept per thread without a lock. Deterministic replays
  share one recorder thread, where `ord` is the order the steps took, and
  the check follows that order. Real-thread fixtures install per-thread
  recorders: such a run records one buffer per thread, handed over at the
  end of the thread's work; its header's `order` says so, each record
  names its thread and the lock sections it ran in, and the order between
  threads is only the one its synchronisation edges give (a cause sent and
  received, a lock's section and the next), which the checker requires
  acyclic. TLC searches the permitted interleavings for a matching
  execution.
- The families are checked by one checker, `models/check_trace.py`, each
  with its trace specification under `models/<family>/trace/` and its
  design in the README of its model ("Trace check": scope, linearisation
  points, stutters, observations). The first is `shard-stop`
  (`models/shard-stop/trace/MShardStopTrace.tla`); its traces are recorded
  from replay R2. What TLC establishes for it is one claim:
  R2's recorded clean stop, in its recorded order, is an execution of
  MShardStop consistent with every recorded observation the check compares
  (all but the shards' cancel flag, recorded as a diagnostic: the model has
  no cancellation), the safety
  invariants and the observed terminal state (both shards joined, the
  writer joined, `stopped` written, the outcome clean), witnessing every
  mandatory action; and R2 under the planted missing re-drain, and R2
  whose `stopped` record fails to be written, are not executions of the
  model. The second is `session-open-batch`
  (`models/session-open-batch/trace/MSessionOpenBatchTrace.tla`); its
  traces are recorded from replay R1 and its refused control. What TLC
  establishes for it: R1's run (an open of a group of two whose answer,
  the one of the client the run's fault names, is lost, resolved from its
  durable receipt) and the control's (A and B taken by the writer in one
  group, A withheld from it, fenced and refused, B committed), each in its
  recorded order, are executions of MSessionOpenBatch consistent with every
  recorded observation the check compares (the durable receipt read from
  the store apart from the reply the owner stepped), the safety invariants
  and the observed settled state, witnessing their mandatory actions; and
  R1 under the runtime that applies an undecided answer as a refusal is
  not an execution of the model. To follow R1, the model was extended:
  under `Faults`, any subset of a group's answers may be lost, not only
  all or none. Another is `group-commit`
  (`models/group-commit/trace/MGroupCommitTrace.tla`, its code in
  `models/trace_group_commit.py`); its traces are recorded from replay R3's
  stepped writer with two shard lanes. What TLC establishes for it: one
  group of five members of three owners (a repeated operation recognised,
  a refused open rolled back to its savepoint) is, in its recorded order,
  an execution of MGroupCommit whose answers, receipts, releases, owners'
  receptions and store read back after the writer is gone match the model,
  the store's steps inside `apply_group` taken by TLC only between the
  writer's call and its return; and the same run under the writer mutant
  that answers before the store call is not an execution of the model. To
  follow R3, `Release` orders the answers of each owner only (`Owner`).
  Nothing about another schedule, run or branch.
- `reactor-wake` (`models/reactor-wake/trace/MWakeTrace.tla`) is recorded
  on real threads (`wake::tests::trace`): two producers and a consumer of
  one `Wake` and its lane. What TLC establishes for it: the recorded run
  has an interleaving, within its threads' orders and edges, that is an
  execution of MWake consistent with every recorded observation, the
  safety invariants and the observed final lane and signal, witnessing a
  coalesced signal and a notification of the blocked consumer; and the
  run whose consumer tests the signal outside the lock (the model's
  CheckOutsideLock) is not an execution of the model. Its fixtures are not
  the same text each time: a fresh recording is judged by its verdict.
- `disconnect-queue`
  (`models/takeover/trace/MDisconnectQueueTrace.tla`, its code in
  `models/trace_disconnect_queue.py`), recorded from fixture Q1 in
  `net.rs`: a connection's output held while the shard's handle and the
  coordinator submit, then written by the real socket task, whose steps
  TLC takes hidden, only after the hold is lifted, and checks against the
  write reports and the packets the client reads. What TLC establishes:
  Q1 is an execution of MDisconnectQueue with the DISCONNECT sealing
  admission and last on the wire, and Q1 under a test mutant that leaves
  admission open is not. Nothing about another schedule, run or branch.
- `transport-credit` (`models/transport-credit/trace/MTransportCreditTrace.tla`)
  is recorded on real threads (`net::tests::credit_trace`): the test
  thread as the core and the connection's task on its reactor thread,
  which installs a recorder of its own for each recorded run and hands it
  over at that run's `retire`. What TLC establishes for it: the recorded
  partial write ended by its budget has an interleaving that is an
  execution of MTransportCredit, extended for the whole frames
  `Task::finish` retires Complete, under every recorded observation, the
  frames retired being those the bytes the peer read cover whole; and the
  run whose `retire` sets `finished` before the facts is not an execution
  of the model.
- `inline-lease` (`models/inline-lease/trace/MInlineLeaseTrace.tla`, its
  code in `models/trace_inline_lease.py`) is recorded on real threads
  (`runtime::tests::sharded_lease::lease_trace`): the test thread as the
  coordinator and the subscriber's delivery shard on its own thread,
  which records for the run its pool names and hands its buffer over at
  its exit; the store's application of an admission is a hidden step,
  bounded by the admission's submission and by the outcome read from the
  store by operation before its reply reaches the owner. What TLC
  establishes for it: two publications admitted with inline claims, from
  a published lease with no row to their acknowledgements, have an
  interleaving that is an execution of MInlineLease under every recorded
  observation, with the subscriber's PUBACKs and the shard's Receive
  Maximum window checked by the trace specification; and the run whose
  reservation skips the room check is not an execution of the model, and
  is credited only because that reservation read the room full and the
  run without it is accepted. Nothing about stored admissions, dirty
  messages, reads of the store, held claims or unknown answers.
- `shard-detach` (`models/shard-detach/trace/MShardDetachTrace.tla`, its
  code in `models/trace_shard_detach.py`) is recorded on real threads
  (`runtime::tests::sharded_detach`): the test thread as the coordinator,
  the subscriber's task on its reactor thread and the delivery shard on
  its own, each product thread installing its own recorder. What TLC
  establishes for it: the recorded detach of a generation whose PUBACK the
  held shard had not stepped has an interleaving that is an execution of
  MShardDetach, extended (`Unpublished`) for the task's publication of the
  ACK and the write report before it ends, and for the coordinator's
  removal of the old peer once the detach is complete, under every
  recorded observation: the task's `finished` loaded before the detach is
  enqueued, the delivery's durable row read from the store at the detach,
  and the ACK published before the task pushes the DISCONNECT, the
  checker requiring the push, the coordinator's take and its closing store
  in that order. Completion is sampled after peer removal. The planted
  early-removal fixture is refused when that sample is false. The runs
  whose shard reads a finish in flight as settled, or whose coordinator
  enqueues the detach before the task finished, are not executions of the
  model.
- `takeover` (`models/takeover/trace/MTakeoverInFlightTrace.tla`, its code
  in `models/trace_takeover.py`) is recorded on real threads
  (`runtime::tests::takeover_trace`): the test thread as the single
  owner's core and each connection's task on its reactor thread. What TLC
  establishes for it: an MQTT 3.1.1 takeover whose old and new connections
  each have their frames queued and held, closed by the core and failed by
  their tasks, and one whose old task has written a frame before the
  takeover cancels it, each have an interleaving that is an execution of
  MTakeoverInFlight under every recorded observation, the binding read
  after each step of the owner, each protected step in its lock's
  section, and the close bound to the core's load of the task's
  `finished`; and the run whose `ConnCore::stop` records the reason before
  the shutdown is not an execution of the model. The fixture observes
  bytes of the second PUBLISH by socket peek. TLC matches cancellation
  after that frame's write check. The trace distinguishes takeover from
  other close causes: the checker requires each fixture's expected close
  reason (`session_taken_over` for the old connection, `client_disconnect`
  for the new) and checks which caller first installed a terminal record;
  the winning terminal code is not read under the lock. The checker
  requires each take of receipts by the core to be the complete batch
  available in the locked lane, and validates its applications in FIFO
  order through its first failure. The steps of the certified `start_takeover` and
  `finish_close` are recorded in their callees.
- For each named fixture, acceptance establishes that at least one model
  execution matches its recorded observations and synchronization edges,
  with guarantees confined to the operations, schedules and transport
  modes those observations cover.
- Every trace checker must enforce fail-closed validation:
  - reject unknown or mismatched `schema` / `family`;
  - require a nonempty projection onto the model, witnesses of mandatory
    actions, full trace consumption, and the independently observed post-states
    and terminal state; and
  - carry selftests proving that dropped, reordered, truncated, and corrupted
    observations are rejected, alongside a mutated-trace selftest per family.

### 5. Placement in the ADR 0044 evidence regime

- Both Loom harnesses and trace checks belong strictly to the **Runtime**
  evidence tier of [ADR 0044](0044-reactor-runtime-and-evidence-tiers.md),
  alongside TLA+ models (`mqttiumd/models/`) and runtime socket/thread tests.
- They do not replace real Linux TCP/TLS, `mio::Poll`, or real-thread tests,
  nor do they alter the Core tier (`contracts/`, `tests/oracle/`, Kani proofs).
- Execution commands (invoking named harnesses explicitly and verifying each
  execution receipt reports `1 passed; 0 failed; 0 ignored`, never relying on a
  bare exit code or wildcard filter that can pass with zero tests):
  - Loom suite and non-test guard:
    `python3 mqttiumd/tools/run_loom.py` (which verifies the non-test
    `cfg(loom)` `compile_error!` guard, matches `--list` against the manifest
    of all twelve harnesses, and runs each with
    `RUSTFLAGS="--cfg loom" cargo test -p mqttiumd --lib --locked -- --exact <harness_test_name>`,
    requiring exact `1 passed; 0 failed; 0 ignored` and `- should panic ... ok`
    on the six mutant witnesses; run sequentially under the single build slot
    on constrained hosts).
  - Exploration overrides cannot shorten the search. Loom 0.7.3's
    `loom::model` takes its bounds from the environment: `LOOM_MAX_PERMUTATIONS`,
    `LOOM_MAX_DURATION` and `LOOM_MAX_PREEMPTIONS` cut it short,
    `LOOM_CHECKPOINT_FILE` resumes it, `LOOM_CHECKPOINT_INTERVAL` paces those
    checks and the checkpoint, and `LOOM_MAX_BRANCHES` sizes each execution.
    No harness calls `loom::model`: each runs through one helper in
    `delivery_shard/loom_tests.rs` (`model`, which `wake::loom_tests` uses too) that builds a `loom::model::Builder` and sets
    every one of these fields in code (no permutation, duration or preemption
    bound, no checkpoint file, Loom's own default of 1 000 branches, past which
    an execution panics rather than being skipped), whatever the environment of
    the test process holds and however it got there (an included Cargo
    configuration, a target runner, a wrapper). A value that does not parse
    still makes `Builder::new` panic, which fails the harness: each mutant
    witness expects its own panic message. The diagnostic variables `LOOM_LOG`
    and `LOOM_LOCATION` do not change what is explored and are left alone.
  - As a first line of defence, the runner also refuses to start, naming each
    one, when such a variable is set in its own environment, even empty, or in
    the top-level `[env]` table of a Cargo configuration file it finds. That
    check is not the guarantee: it cannot see an included configuration or a
    variable a runner sets later; the harnesses' explicit bounds are.
  - Trace checks (Slice 5): run against `--features model-trace` traces and
    validated via TLC alongside `models/check_models.py`:
    `python -B models/check_trace.py --record` records R2 and R1 again,
    requires each fixture, by its file name, to be of its family and run
    (replay, fault, planted defect) and to get its verdict (R2 `accepted`,
    its planted missing re-drain and its failed `stopped` record
    `model-refused`; R1 and its
    refused control `accepted`, R1 under the runtime that applies an
    undecided answer as a refusal `model-refused`) and the traces identical
    to the kept ones, and rewrites them under `--update` only once every
    verdict holds; `python -B models/test_check_trace.py` is the
    checker's selftests. The verdicts are distinct: `malformed` (refused
    before TLC), `model-refused` (no execution in the recorded order, or a
    safety invariant violated, TLC run without coverage), `coverage-refused`
    (an execution that misses a mandatory action), `accepted` (both TLC runs
    report exactly `TraceNotAccepted` violated), and `inconclusive` (no
    Java, a time-out, a TLC process that did not exit by itself, an exit
    status that does not match its report, or output without TLC's final
    account), which never satisfies an expected verdict.

### 6. Deterministic replays (Slice 4)

- **Scope.** A replay runs the threaded runtime's three actors on one test
  thread in the order of an explicit schedule: the coordinator's served pass
  (`turn_at` then `after_pass`, with its accepts; its counters are left
  out), `WriterLoop::turn`, and each delivery shard's
  `SteppedShard::register` until ready, then `pass`. These are the steps the
  product's threads run. K = 0 and K = 2 are covered, on SQLite and on the
  log store. The replays live in `crates/mqttiumd/src/runtime_tests/replay/`
  under `cfg(all(test, not(loom)))`; their points and mutants are
  `cfg(test)` thread-locals with no code in `dist`.
- **Start-up, as stepped.** The replay builds its runtime with the product's
  `runtime_on_boot` (each recovered session's revision and each detached
  session's expiry timer included) and calls the product's start-up
  functions where the product's thread would block: each recovery page asked
  and applied by `Recovery::apply` (its bound and its epoch check), then
  `Recovery::finish`; the collection of closed receipts when the boot asks
  for it (`closed_collection_reply`, asked again after a 2 ms pause when
  undecided; no scenario yet has a boot that asks for it); the
  coordinator's own receipt registration
  (`Input::MaintainReceipts`, then `registration_pass` until the owner's
  collection is ready, with a 1 ms pause between passes); the shards'
  readiness, taken in shard order, each until its own deadline; then
  `announce_clocks`. Every start-up deadline is read on the virtual clock.
  Only then does the run listen: before, a client cannot connect; after, a
  connection waits in the listener's backlog until the acceptor, a step of
  its own, publishes it, at most four transports the coordinator has not
  taken. Not stepped: the binding of the listener and the journal's
  `sqlite_configuration`, `ready` and `will_capabilities` records.
- **Shutdown, the suffix covered.** `stop-run` covers the shard and writer
  suffix of the product's stop: the cancel flag, `shutdown_reporting` (which
  reads the stepped actors' recorded exits), the flush of the tallies, the
  run's outcome by the product's `run_outcome` (a failure the coordinator
  recorded comes first), and `finish_threaded`. Not stepped:
  `Runtime::shutdown_sessions` and the join of the transports, which precede
  that suffix in `run_inner`; the replay closes every connection without
  them and takes their results as clean. R2's claims are on that suffix
  only.
- **What stays real.** The store (SQLite or the log store) and its group
  commits, the lanes and their `Wake`s (pending bits and their
  consumption), the reactor threads, the client TCP sockets and the journal.
  An actor is stepped only when it is enabled (ready, its real wake pending,
  its time-out reached, its pause over, a lane it blocks on holding an
  item, losing its sender or reaching its deadline, or, the coordinator
  waiting for the writer's answer at start-up, the first of its 10 ms
  polls after the cancel flag was set).
- **Steps and the transports.** A step runs no transport: while an actor
  steps, the runs of the replay's transports are deferred (`StepGate`,
  `cfg(test)` in the reactor; a reactor that comes to run a gated task
  keeps it for the gate) and asked again once the step is over. Without
  it, a run the step caused (a close, a frame queued) raced the rest of
  the step, which then read its publication (a task finished, a write
  receipt, an acknowledgement routed to a shard) or not by real timing:
  the coordinator's `finish_close` sent a shard its detach in the same
  pass or in a later one, and the shard was enabled by signal at another
  step. A run in progress when a step starts is not stopped; a schedule
  steps an actor once the transports rest. Every set of an actor's `Wake`
  is recorded under `cfg(test)` with its calling site and thread, and
  printed where two runs of one seed part.
- **What a transport expectation observes.** A schedule waits for a named
  transport fact by a bounded passive observation (it takes nothing, wakes
  nobody, runs no step and moves no time) and never for the transport in
  general. `expect incoming <client> <kind>` reads the packets the
  transport queued for the coordinator, without taking them, and requires
  one of that packet type; `expect written <client> connack|<bytes>` reads
  the write receipts queued and requires the receipt of a completed write of
  that size (a started, unstarted or failed write does not count). Both also
  require the connection marked ready and, the coordinator waiting, its wake
  signalled. A transport that ended its publications (a closed connection,
  which marks its lanes pending) fails them at once. `expect connack` and
  `expect closed` are client reads: they take bytes from the client's socket,
  which can return TCP receive credit to the broker's side and change what
  the transport may write next.
- **Time.** The monotonic reads of the three actors go through `mono::now()`,
  `Instant::now()` inlined in the product and a virtual instant of the test
  thread under `cfg(test)`, frozen before the actors are built and moved only
  by the schedule. Every deadline the coordinator arms (`ArmDeadline`) and
  tests, its closing and submission stamps, and every start-up deadline the
  replay steps are on that one clock: R1b with three seconds of real time
  between the freezing of the clock and a client's open executes to the same
  text, the deadlines armed included.
  Real: the transport's reception stamps (`net`, `Connection::last_heard`),
  the waits of the product's own threads, the stop budgets of
  `shutdown_reporting` and `finish_threaded` (set to the replay's patience,
  so that a slow commit does not reach them), `shutdown_sessions`, the barrier loop of
  a `test-hooks` hooks directory, and the bounded passive observations of
  the replay itself.
- **Format.** `mqttiumd-replay/v1`: a header line (`scenario=`, `k=`,
  `store=sqlite|log`), then one action per line, with `#` comments. A failing
  replay prints the schedule as executed, each line with its outcome after
  `#`; that text is itself a schedule and is kept as a test. Slice 6 adds
  `seed=` and `scheduler=` to the header (§7).
- **Tier.** Runtime-tier evidence (ADR 0044): a replay shows that the product
  steps, in one chosen order, produce the asserted outcome, and that a named
  mutant does not. It replaces no real-thread test and no Loom harness.
- **Exclusions.** No claim on Keep Alive (clients ask for none; reception
  times are real), on OS scheduling and fairness, lock contention or
  preemption between two operations of one step, on a transport's run
  interleaved inside one step (the gate defers it), on the check-to-park race
  of `Wake::wait`, or on the delivery of wake-ups by the kernel; none on the
  graceful end of sessions or the join of transports at a stop, nor on the
  listener's binding and the readiness records; none on the single-owner
  loop (`--io-threads 0`) or the direct writer.

### 7. Seeded campaigns (Slice 6)

- **What a campaign is.** A generator (`runtime_tests/replay/campaign.rs`)
  writes a `mqttiumd-replay/v1` schedule line by line from a `u64` seed and
  a workload family (`pubsub`, `opens`, `takeover`, `will`, `ordered`,
  `qos2`, `offline`; K = 0 or 2,
  faults on or off) and the replay engine of §6 executes each line as it
  is written (`World::feed`). Its header adds `seed=` and
  `scheduler=<name>/<version>` to §6's fields; the version names the
  generator and its choice rules, and changes whenever either changes.
  The executed text is an ordinary schedule: kept as a constant, it
  replays through the engine with the campaign's client actions and no
  generator. A seed run twice gives the same text byte for byte, and a
  kept text replays to itself (both are tested).
- **Choices.** At each point the generator draws uniformly among the
  enabled candidates: each actor §6 enables, the acceptor, each client
  action whose precondition holds, and, with faults, a planted fault (a
  lost or withheld open answer, a store result refused once for
  capacity, a panic queued for a shard, a hold of a connection's input or
  output and its later release, a time advance to the next waited instant
  or to the coordinator's first armed deadline). Without faults, time
  moves only when nothing else is enabled, to the next instant time alone
  changes. No line runs an actor §6 does not enable.
- **Transport facts.** Each client packet is followed by the named fact it
  causes (`expect queued`: the packet queued for the coordinator, or an
  acknowledgement routed to its shard; `expect ended` after a client's
  close), each actor step by `settle`. `settle` is a passive bounded wait
  until every transport rests: no run of its task asked for, queued or
  in progress, its last run idle, no frame queued unless a test holds it.
  It asks nothing of a reactor, so a frame queued with no run asked for
  fails it rather than being written. A finished task rests once its
  reactor has also signalled the core after it (`finished` alone is set
  before that signal). The stop path closes every connection and waits
  so for each before it steps an actor. The candidates enabled at a
  choice are thus a function of the schedule: a seed run twice under
  machine load gives the same text, tested for every family, K = 0 and 2,
  faults on and off (`s6-uniform/6`; of 700 runs of `s6-uniform/5`, three
  K = 2 takeover runs differ, and no seed a test keeps). A late fact is a schedule state of
  its own: a held input keeps a client's packet in the kernel (its named
  fact is awaited at the release), a held output keeps frames in the
  queue, and the seed chooses when each is released.
- **Oracles**, checked after every run on the wire log the client actions
  record, the journal and the store read after the stop: Session Present
  and refusals against the client ids' history and the store; every QoS 1
  publication acknowledged to its publisher, and every Will of a lost
  connection, read by each subscription that held when it was sent or
  stored for its session (at least once; a second read of one is DUP);
  no publication read without a subscription, never published, or the
  Will of a client whose DISCONNECT the broker took; the store's sessions
  and subscriptions; quiescence at the end of the drain (no inbound
  exchange, lifecycle command, routed acknowledgement or inline claim of a
  connected session left); a named shutdown, clean when nothing was
  planted to fail and `delivery_shard_panicked` when a shard was made to
  panic; no panic of the test thread. Then a second generated run reopens
  the store: each persistent session gets Session Present and what the
  store kept for it. Each oracle is shown to bite on a planted defect,
  kept as a test with the seed that catches it.
- **Coverage.** A campaign records, per seed, which of a fixed list of
  transitions it reached and prints a table; a transition no seed
  reached is printed as never reached. That list is the coverage claim.
- **What is not claimed.** No probability of detecting a defect: the
  scheduler is uniform, with no priority-change points and no step bound
  beyond the run's budget of lines. Everything §6 excludes stays excluded;
  the reactor's own interleaving with the stepped actors is explored only
  at the points a hold or a release puts it.
- **A failing seed** writes its executed schedules, its faults and the
  scheduler's version to `MQTTIUMD_CAMPAIGN_DIR` (default: the test's
  temporary directory).

## Consequences

- `mqttiumd/Cargo.lock` gains `loom` (and its transitive dependencies) strictly
  for `cfg(loom)` test builds; `loom` and `model-trace` are never linked into
  default, `release`, or `dist` binaries.
- Because `conformance/run.py` binds every conformance execution receipt to
  both `mqttiumd/crates` and `mqttiumd/Cargo.lock`, the resolved `Cargo.lock`
  must be committed before `--locked` verification and conformance receipts
  regenerated against that revision.
- `unsafe_code = "forbid"` remains enforced across the entire workspace
  (`loom` is an external test-only crate). Amended 29 December 2026, by the
  project owner: `mqttiumd-checksum` alone denies `unsafe` in place of
  forbidding it, and allows it on one line, the call of the processor's
  instruction for CRC-32C. The line comes after the processor answered that it
  has the instruction, which is all that the call asks; the function takes and
  gives values and a slice, and no pointer.
- Slice 3 (`InlineClaimLease` and shard stop/receive Loom harnesses) can land
  immediately without reopening `Cargo.lock` policy or pure-crate boundaries.
