# Readiness and deadline-bounded waits

Two models of what must replace the periodic wake-ups of the broker (the
coordinator's and the shards' 20 ms `IDLE_TICK`): while every wait is capped
by a tick, a missing wake costs at most a tick; once the cap goes, it strands
work. They are runtime-tier evidence: TLA+ models with mutant
configurations, not proofs of the Rust code and not a replacement for its
tests.

| Module | Status | Question |
| - | - | - |
| `MReadyWork` | refinement | Does a connected session whose queued row can leave always have a work turn of its own, and does the adapter never sleep over one? |
| `MDeadlineWait` | specification | Does a thread that sleeps "until an event or until D" always have D at most the earliest owed due time, and never sleep over work it could do now? |

`MScanFrontier` (`../scan-frontier`) owns the discovery of rows not loaded
yet; `MWake`, `MReactorWake` and `MLaneOwed` (`../reactor-wake`) own the
mutex and condition-variable mechanics of a signal. Both are taken as given
here: a producer publishes then signals, the swap of `pending` notifies on
its clear-to-set edge only, and the wait re-checks `pending` under its lock.

## MReadyWork

The coordinator's adapter of the owner, `--delivery-shards 0`, with no
periodic scan. Owner state per session: its Queued rows and its window (rows
holding a slot, at most `Window`, the Receive Maximum). `Sendable(s)` is
computed from those two numbers only, never from the adapter's bits; it is
`Owner::ready_work_generation` with every other gate open (no recovery, no
read held, no QoS 0 hold, no claimed row behind an earlier unsent one, which
is `Owner::has_earlier_unsent`: rows are not told apart here).

After every step the adapter rearms the sessions the step named
(`Runtime::rearm_ready_work`): a flagged session (`queued_work_sessions`) is
left alone, one with nothing sendable too; with room in the ordinary lane
the flag is set and a turn pushed in front (`Runtime::queue_work_front`);
without room the session is parked once in `pending_work`, and
`Runtime::drain_pending_work` gives it a turn when room returns, without
asking again whether it is ready. Room counts the turns in the lane and the
PUBACKs not stepped yet (`Runtime::ordinary_room` counts `ack_inputs` as
reservations). `Runtime::pop_ordinary_input` clears the flag of the turn it
pops. A step that changed nothing (`Owner::last_step_may_unblock_work`
false) rearms nothing; in the model such a step finds nothing sendable, so
its rearm is empty too.

Invariants:

- `NoStrandedWork`, the statement the tick removal needs: no state where a session has
  a sendable row, the adapter sleeps, and the session has neither a turn
  nor a wake pending.
- `TurnForReadyWork`, stronger, at every state: a session with a sendable
  row has a turn of its own, in the lane or in `pending_work`. A generic
  wake bit does not count: it would not say which session to serve. It
  reads the queues, not the flag. `Runtime::stranded_work` and
  `DeliveryShardWorker::stranded_work` accept the flag alone as a turn, so
  they cannot see `mut-keep-flag-after-pop`: the flag stays set with no
  turn behind it. A checker that is to replace the tick should read the
  turn itself.
- `NoSleepOverWork`: asleep, the adapter has no turn, no parked session and
  no input published and not taken.

`EveryRowSent`: every row published for a session is eventually sent, under
weak fairness of the adapter (a thread with a step takes it) and of the
PUBACK of a row in flight, for each session. Nothing is assumed of new rows,
evictions, other clients or other timers. With `Room = 1`, one returned slot
serves two sessions made ready by one eviction.

| Configuration | Constants | Expected |
| - | - | - |
| `safety` | 2 sessions, Window 1, 2 rows each, 1 eviction, Room 1 | `TypeOK`, `NoStrandedWork`, `TurnForReadyWork`, `NoSleepOverWork` hold |
| `safety-window2` | Window 2, 3 rows each | the same hold |
| `liveness` | as `safety`, `FairSpec` | `EveryRowSent` holds |
| `reach-shared-slot` | as `safety` | both sessions sendable, one turn in the lane, the other parked: reached |
| `reach-signal-while-preparing` | as `safety` | a signal raised after the decision to wait, found by the re-check: reached |
| `mut-no-report-on-release` | the eviction names no session | `NoStrandedWork` violated; `EveryRowSent` violated |
| `mut-first-target-only` | the eviction names only its first session | `NoStrandedWork` violated; `EveryRowSent` violated |
| `mut-keep-flag-after-pop` | the pop leaves the once-only flag set | `NoStrandedWork` violated; `EveryRowSent` violated |
| `mut-no-recheck` | the wait blocks without re-checking `pending` | `NoSleepOverWork` violated; `EveryRowSent` violated |

The once-only push of `Owner::push_ready_target_once` (a session named once
per step) is the fold of `RearmAll` over the names; naming a session twice
would rearm a flagged session, which is a no-op, so the model has no mutant
for it.

## MDeadlineWait

The coordinator's served loop (`runtime/start.rs`): a pass
(`Runtime::turn_at`), the decision after it (`Runtime::pass_runnable`,
`Runtime::end_pass`), and `Wake::wait_until` until a signal or until the
absolute time D (`Runtime::wait_bound`). Time is a clock `0..MaxTime`. D
must cover every owed instant, which the model takes from the code's own
sources, each with its own facts:

- Core timers (`Runtime::timers`). The owner arms a deadline or moves it
  earlier, and the token is in the map at once (`runtime/sink.rs`); a
  cancelled deadline leaves its token, which fires and is ignored.
  `Runtime::due_deadlines_at` scans every due token and queues each while
  the lane has room for a deadline input (`Budget`, for
  `DEADLINE_INPUTS`), in any order: the model fires any subset of the right
  size (every subset, every tie order), and a token left for want of room
  stays at its past instant.
- Connection deadlines (`PeerDeadlines`). The obligation (`due`) and the
  heap entry (`timers`) are separate facts: activity slides the deadline
  later and leaves the entry earlier (`PeerSlideLater`). A pass pops every
  entry at or before its clock, with no budget
  (`PeerDeadlines::take_due`), and revalidates it: dropped when no longer
  owed, pushed back at the deadline when that is later, else fired. The
  visit judges a fired one: it completes it, or defers it to read what the
  peer sent (`Peer::read_grace`), re-armed `DeferStep` later, at most
  `MaxDefers` times in a run (`../read-deferral` models that deferral).
- Scalar instants, each owed on its own, named as the wait's source
  registry names them: `PolicyReload` (`Runtime::reload_due`, a page the
  store deferred, sent again through the writer's lane; refused by a full
  lane, it has no instant and waits for a slot, `page_blocked`) and
  `QueueDropped` (`QueueDroppedJournal::due`, a dropped-copies record due
  at the end of its interval).

Work is inputs published by another thread then signalled; a pass takes
them and serves them while the lane has a slot. The lane has `LaneCap`
counted slots: other senders take them (`Fill`), the pass's own sends and
the reload's page take them, and its reader frees one at a time
(`Release`), which signals the coordinator (`signalled_with_space`, the
coordinator registered as a space waiter). One freed slot facing two
refused inputs serves one; the other is refused again and needs a second
release and a second wake (`reach-second-refusal`).

The decision (`repaired`, the code's): run again while something is
runnable (an input not taken, or a refused input or page with a slot
free); otherwise wait with D the earliest of every source, with no cap.
The decision before `Runtime::after_pass` (`current`: wait after a pass
without progress or settled, D capped by the tick when `Ticked`) and a
remote obligation protocol (another thread publishes an obligation, then
signals: `RemoteArm`) are kept only as design comparisons; the product has
neither, and every product configuration sets `Remotes = {}`.

Invariants: `DeadlineBound`: asleep, D is at most every owed instant
(obligations and scalars), computed from the obligations, never from the
timers. `NoSleepOverRunnable`: asleep with work it could do now, D is
already reached. `NoSpinAfterPass`, the dual: asleep, D is later than the
pass, unless D is the token of a core deadline that very pass left for
want of room (named per token, never an exemption of the whole pass).
`EveryDeferredStrictlyLater`, per obligation and unconditional: a deferred
obligation still owed is judged again strictly later than the pass that
deferred it. `Progress`: every owed obligation fires or is cancelled (the
owner's cancellation, which no fairness forces), every owed scalar is
acted on, and every input is served, under weak fairness of the thread,
of time, of the timer of the wait and of the lane's release; nothing is
assumed of new obligations, new inputs or other senders.

The repaired state is split by axis, so that each configuration stays
small: the lane with both scalars; the deadline sources (a core timer, a
connection deadline with a deferral, the dropped-copies scalar, no
input); two core timers due at one pass with room for one; two connection
deadlines deferred by one pass. Each action of `Next` is quantified over its own set
(`CoreTimers`, `Peers`, `Scalars`, `Remotes`), so an action over a set a
configuration leaves empty is absent from it; the actions a configuration
switches off otherwise are named, with where they are checked, in its
`disabled_actions`. The remote actions exist only in the comparisons.

| Configuration | Kind | Constants | Expected |
| - | - | - | - |
| `repaired-safety-lane` | repaired | both scalars, the reload's through the lane; LaneCap 1, 2 inputs, 1 fill | `TypeOK`, `DeadlineBound`, `NoSleepOverRunnable`, `NoSpinAfterPass`, `EveryDeferredStrictlyLater` hold |
| `repaired-safety-deadlines` | repaired | core timer {1}, connection deadline {2}, one deferral, `QueueDropped`, no input | the same hold |
| `repaired-safety-two-timers` | repaired | core timers {1, 3}, room for one deadline input | the same hold |
| `repaired-safety-two-peers` | repaired | connection deadlines {2, 4}, two deferrals | the same hold |
| `repaired-liveness-lane` | repaired | as `repaired-safety-lane`, `FairSpec` | `Progress` holds |
| `repaired-liveness-deadlines` | repaired | as `repaired-safety-deadlines`, `FairSpec` | `Progress` holds |
| `reach-indefinite-idle` | reach | lane | asleep with no deadline: reached |
| `reach-blocked-sleep` | reach | lane | asleep with inputs refused, no slot: reached |
| `reach-second-refusal` | reach | lane | two inputs refused; one release serves one, the other refused again, asleep: reached |
| `reach-scalar-blocked` | reach | lane | the reload's page refused by the full lane, asleep: reached |
| `reach-work-owed`, `reach-reload-owed`, `reach-dropped-owed` | reach | lane | the antecedents of `Progress`: reached |
| `reach-live-core`, `reach-live-peer` | reach | deadlines | the antecedents of `Progress`: reached |
| `reach-revalidated` | reach | deadlines | a slid connection deadline popped and pushed back, asleep until it: reached |
| `reach-room-leftover` | reach | two timers | asleep with D the past token left for want of room: reached |
| `reach-two-deferred` | reach | two peers | two connection deadlines deferred by one pass: reached |
| `mut-omit-reload-retry` | guard | lane; D leaves `PolicyReload` out | `DeadlineBound` violated |
| `mut-omit-dropped-summary` | guard | lane; D leaves `QueueDropped` out | `DeadlineBound` violated |
| `mut-no-release-signal` | guard | lane; the release does not signal | `NoSleepOverRunnable` violated |
| `mut-no-release-signal-liveness` | guard | the same, `FairSpec` | `Progress` violated |
| `mut-defer-in-past` | released | deadlines; a deferred deadline keeps its past instant (before `126c45b12`) | `NoSpinAfterPass` violated |
| `mut-defer-in-past-recheck` | released | the same | `EveryDeferredStrictlyLater` violated |
| `mut-earlier-no-wake` (+ `-liveness`) | comparison | remote {2}: published without a signal | `DeadlineBound` violated; `Progress` violated |
| `mut-flag-no-notify` (+ `-liveness`) | comparison | remote {2}: the flag set, no notify | `DeadlineBound` violated; `Progress` violated |
| `reach-earlier-while-asleep` | comparison | remote {2} | a remote obligation earlier than D woke the sleeper: reached |
| `current-infinite-cap` (+ `-liveness`, MaxTime 2) | comparison | `current`, no tick | `NoSleepOverRunnable` violated; `Progress` violated |
| `current-ticked-liveness` | comparison | `current`, tick of 1 | `Progress` holds: the tick hides the missing wake |
| `current-deadlines` | comparison | `current`, no tick, no input | `TypeOK`, `DeadlineBound`, `NoSleepOverRunnable` hold |

The counterexamples, as TLC reports them (breadth first, one worker):

- `mut-omit-reload-retry` (5 states): `ScalarArm(PolicyReload, 1)` at
  clock 0; `Pass`: nothing due; `Decide`: D from the other sources, none
  (no deadline); `Block`: asleep with no deadline while the reload's page
  is owed at 1. `mut-omit-dropped-summary` is the same trace with
  `QueueDropped`.
- `mut-no-release-signal` (8 states): `ScalarArm(PolicyReload, 1)`;
  `Tick`; `Fill` takes the lane's slot; `Pass`: the page is due and
  refused (blocked, no instant); `Decide`: nothing runnable, D none;
  `Release` frees the slot and signals nobody; `Block`: asleep with the
  page sendable.
- `mut-defer-in-past` (5 states): `PeerArm(2, 0)`; `Pass`: the deadline
  fires and the visit defers it, its entry left at 0; `Decide`: D = 0;
  `Block`: asleep until the pass's own instant: the thread spins.
  `mut-defer-in-past-recheck` is violated at the `Pass` itself (3 states).
- `reach-second-refusal` (11 states): two inputs; `Fill` takes the slot;
  `Pass`: both inputs refused; `Decide`; `Release` signals; `Block`
  consumes the signal; `Pass`: one input served, the other refused again;
  `Decide`; `Block`: asleep, owed a second release and a second wake.

A scalar is armed strictly later than the clock, as in the code
(`retry_at` is the clock plus `PAGE_RETRY`; a dropped-copies count is due
at the end of its interval). Armed at the clock itself, on the clock
stopped at `MaxTime`, a reload page re-armed without end takes every
freed slot before the input: a cycle the code cannot make, which
`repaired-liveness-lane` reported until the arm was made strict.

Constants against production: `Budget = 1` is the room for deadline
inputs a pass can meet (`DEADLINE_INPUTS` is 4, less the deadline inputs
already queued); `LaneCap = 1` is a lane with one free slot, the boundary
where one release faces two refused inputs; `MaxTime = 3` and
`DeferStep = 1` are logical instants, not milliseconds (the grid tolerance
of connection deadlines is `../read-deferral`'s). With `Ticked` the cap is
clamped at `MaxTime`, where time stops: a model artefact, so that a tick
is still taken at the end of the clock.

## Replays

`MReadyWork.json` names the tests that replay a counterexample today and the
ones that do not exist yet; in short:

- `mut-no-report-on-release`: at the owner,
  `message_expiry_of_a_claimed_copy_reports_its_session_ready_for_the_next_row`,
  `message_expiry_refusal_of_an_expired_claim_reports_its_session_ready` and
  `message_clock_eviction_reports_its_session_ready_for_the_next_row`
  (`crates/mqttiumd-core/src/owner/pubsub/tests.rs`); end to end,
  `an_expired_claim_frees_the_window_for_the_next_loaded_row`
  (`runtime_tests/expiry_wake.rs`), which checks `Runtime::stranded_work`
  after every turn.
- `mut-first-target-only`: `expired_claims_of_two_sessions_free_both_windows`
  runs the property with two sessions; it does not force one step to free
  both windows.
- `mut-no-recheck`: `a_signal_raised_before_the_wait_is_consumed_without_waiting`
  (`wake.rs`), at the Wake.

Owed by the implementation stream (no test exists): `mut-keep-flag-after-pop`
with a checker that reads the turn, not the flag; `reach-shared-slot` (one
step makes two sessions ready with one slot of ordinary room; one returned
slot serves both); the shard adapter (`DeliveryShardWorker::queue_reported_ready`,
`DeliveryShardWorker::queue_work_front`, no `pending_work`) at K=2.

`MDeadlineWait.json` names, per configuration, the tests that replay it
(`replayed_by`), the Loom tests that verify it (`verified_by`), or why it
has none:

- `mut-defer-in-past` and `mut-defer-in-past-recheck` (released, fixed by
  `126c45b12`): `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate`
  and `a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate`
  (`runtime_tests/read_deferral_wait.rs`) bound the passes a deferred
  deadline causes.
- `mut-no-release-signal` (and its liveness): end to end,
  `the_writer_reading_its_channel_releases_a_full_channel`
  (`runtime_tests/external_release.rs`): without the 20 ms tick, a request
  lane of one place, two publications, the first request taken and
  withheld until the second is submitted, both acknowledgements required:
  one release facing two refused inputs. The release's signal itself is
  verified by `loom_request_space_wakes_the_refused_owner` (`wake.rs`).
- `mut-omit-reload-retry` and `mut-omit-dropped-summary`: the registry of
  the wait's deadline sources plants each omission
  (`runtime_tests/wait_bound_registry.rs`):
  `a_deferred_reload_page_left_out_of_the_wait_is_caught`,
  `a_dropped_copies_record_left_out_of_the_wait_is_caught`, and for every
  source `every_deadline_source_left_out_of_the_wait_is_caught`.
- The comparisons have no replay: the product has neither the remote
  obligation protocol nor the decision before `Runtime::after_pass`.

What the model does not prove, and which test must carry it: the branches
of `Runtime::pass_runnable` (`ScanLeft`, `Progress`, `Untried`, none) are
folded into one predicate, `Runnable` (an input not taken, or a refused
input or page with a slot free): the scan left over, the expiry scans and
the refusal bookkeeping of the lanes (`Runtime::untried_inputs`) are not
modelled. The single-owner loop's step end (`owner_step_end` in
`runtime/start.rs`: `Again`, `Wait`, `Deferred`, `Leftover`, the
`OWNER_STEPS` budget) is not modelled at all. Both are single-threaded
branch logic for deterministic runtime tests, owed.

## Left out

Packet parsing, QoS phases beyond one slot per row, store reads and the
discovery of unloaded rows, connection close and replacement (a turn for a
generation that ended, the CONNACK turn), the K>0 dirty messages between the
coordinator and the shards, the reactors' and the writer's own waits, the
mutex mechanics of `Wake`, real time units and clock domains (BOOTTIME
across suspend). In `MDeadlineWait`: a core deadline moved later (a new
token beside the stale one), a connection deadline armed again after its
visit, the scalars other than the two above (each is a separate source of
the same shape), and an instant that only postpones another (the deferred
clock checkpoint: left out of the bound, it would end a wait early, not
late). The spin a core token without room can cause is modelled: the token
stays at its past instant, so D is already reached (`reach-room-leftover`),
and `NoSpinAfterPass` accepts exactly that token.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/ready-deadline
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `ArriveRow` (MReadyWork) | the writer publishes a store answer or a page, then signals (`Signalled::try_send`, `Wake::wake`) | none: owed |
| `ArriveAck` (MReadyWork) | a reactor publishes a PUBACK into `ack_inputs`, then signals | `an_expired_claim_frees_the_window_for_the_next_loaded_row` |
| `ArriveSweep` (MReadyWork) | the message clock or an expiry answer becomes due (`Runtime::turn_from`, `Input::MessagesExpired`) | `an_expired_claim_frees_the_window_for_the_next_loaded_row` |
| `StepRow` (MReadyWork) | a committed publication or a page applied, its target named (`Owner::push_inline_ready_target`), then `Runtime::rearm_ready_work` | none: owed |
| `StepAck` (MReadyWork) | `Input::ObservedPuback` applied; the input names its session (`ready_work`), then `Runtime::rearm_ready_work` | `an_expired_claim_frees_the_window_for_the_next_loaded_row` |
| `StepSweep` (MReadyWork) | `Change::MessageClock` eviction, an expiry or a refused claim: each freed session named by `Owner::push_ready_target_once` (`Owner::last_inline_ready_target`, `Owner::last_inline_ready_extra`), then rearmed | `message_expiry_of_a_claimed_copy_reports_its_session_ready_for_the_next_row`, `message_clock_eviction_reports_its_session_ready_for_the_next_row`, `expired_claims_of_two_sessions_free_both_windows` |
| `StepWork` (MReadyWork) | `Runtime::pop_ordinary_input` clears the flag; `Input::WorkAvailable` planned; `Runtime::rearm_ready_work` | `message_expiry_refusal_of_an_expired_claim_reports_its_session_ready` |
| `DrainParked` (MReadyWork) | `Runtime::drain_pending_work` | none: owed |
| `PrepareWait` (MReadyWork) | `Runtime::after_pass` with `Runtime::settled` | `a_peer_cut_short_by_the_lane_budget_is_served_before_a_wait` (model MWake) |
| `Block` (both) | `Wake::wait_until`: `pending.swap(false)` under the lock, else block | `a_signal_raised_before_the_wait_is_consumed_without_waiting` |
| `Quiescent` (both) | quiescent state: nothing owed | none |
| `Tick` (MDeadlineWait) | time | none |
| `Fire` (MDeadlineWait) | `Wake::wait_until` at D, the time left read when it blocks | none: owed |
| `TimerArm` (MDeadlineWait) | an accepted `Effect::ArmDeadline` into `Runtime::timers` (`runtime/sink.rs`), or one that moves it earlier | none: owed |
| `TimerCancel` (MDeadlineWait) | the owner no longer owes the deadline; its token stays and is ignored when it fires | none: owed |
| `PeerArm` (MDeadlineWait) | a connection deadline armed when its check first holds (`PeerDeadlines::arm`, `PeerDeadlines::push`) | none: owed |
| `PeerSlideLater` (MDeadlineWait) | a packet heard or a credit returned moves the deadline later; the heap entry stays | `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate` (a deferral read later) |
| `PeerCancel` (MDeadlineWait) | the connection no longer owes the kind; the entry is dropped when popped (`PeerDeadlines::take_due`) | none: owed |
| `ScalarArm` (MDeadlineWait) | `Runtime::reconcile_page_done` sets the reload's `retry_at` (`Runtime::reload_due`); `Runtime::write_queue_dropped` sets `QueueDroppedJournal::due` | `a_deferred_reload_page_left_out_of_the_wait_is_caught`, `a_dropped_copies_record_left_out_of_the_wait_is_caught` (an omission) |
| `RemoteArm` (MDeadlineWait) | not in the product: another thread publishes an obligation (or an earlier one), then `Wake::wake` | none: no implementation |
| `RemoteCancel` (MDeadlineWait) | not in the product | none: no implementation |
| `ArriveWork` (MDeadlineWait) | a producer publishes an input, then signals | none: owed |
| `Fill` (MDeadlineWait) | another sender takes a slot of a lane the coordinator `try_send`s to (the writer's request lane) | `the_writer_reading_its_channel_releases_a_full_channel` |
| `Release` (MDeadlineWait) | the writer frees one slot (`LaneReceiver::try_recv`) and signals the coordinator registered for space | `the_writer_reading_its_channel_releases_a_full_channel`; `loom_request_space_wakes_the_refused_owner` |
| `Pass` (MDeadlineWait) | `Runtime::turn_at`: `Runtime::reload_progress` sends a due page while the lane has room (`Runtime::reload_send_page`); `PeerDeadlines::take_due` pops and revalidates every due entry, the visit judges or defers it (`Peer::read_grace`); `Runtime::due_deadlines_at` queues due tokens while there is room; `Runtime::journal_queue_dropped`; inputs served | `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate`, `a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate` (the deferral) |
| `Decide` (MDeadlineWait) | `Runtime::pass_runnable` folded into `Runnable`, then `Runtime::end_pass` with D from `Runtime::wait_bound` (repaired); the decision before `Runtime::after_pass` (current, comparison) | `the_writer_reading_its_channel_releases_a_full_channel` (a wait with a refused input) |
