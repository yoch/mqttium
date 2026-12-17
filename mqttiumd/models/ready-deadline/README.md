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
(`Runtime::turn_at`), the decision after it (`Runtime::after_pass`,
`Runtime::settled`, `Runtime::idle_until`), and `Wake::wait_until` until a
signal or until the absolute time D. Obligations have due times on a clock
`0..MaxTime`. Local ones are armed, moved earlier or cancelled by the
thread's own steps: an accepted `ArmDeadline` effect puts the token in
`Runtime::timers` at once (`runtime/sink.rs`), and a cancelled one leaves
its token, which fires and is ignored, as today. Remote ones are published
by another thread, which then signals; the next pass takes them into the
timers. The expected minimum `EarliestDue` is computed from the obligations,
never from the timers.

Work is inputs published by another thread then signalled; a pass takes
them and serves them while a resource is free (a slot of a lane another
thread drains). Without the slot they stay as residue. Today the release of
lane space signals only a blocked sender (`LaneReceiver::try_recv` notifies
`not_full` when a sender waits in `send`; the coordinator uses `try_send`),
so the coordinator is not told.

Decision after a pass:

- `current`, as `Runtime::after_pass` is today: wait if the pass made no
  progress or if it is settled; D = min(timers), capped at the pass's clock
  plus `TickLen` when `Ticked`.
- `repaired`: run again while work is runnable (an input not taken, or
  residue whose resource is free); otherwise wait with D = min(timers) and
  no cap, the release of the resource signalling the Wake.

The repaired configuration assumes two product changes: (1)
`Runtime::after_pass` waits after a pass without progress only when what
the pass left is either nothing or blocked on a resource whose release
signals the coordinator's `Wake` (a pass that is not settled and has a
runnable remainder runs again); (2) every such resource has that release
signal: the coordinator registers as a space waiter on a lane it `try_send`s
to, and the releasing thread signals after it frees the slot. It also
assumes (3) that an obligation another thread creates or moves earlier is
published before its signal; the coordinator has no such remote obligation
yet (a first dirty tally, a writer's earlier message expiry are candidates).

Invariants: `DeadlineBound`: asleep, D is at most the earliest live due time;
an obligation created or moved earlier while the thread sleeps either woke
it or is not earlier than D. `NoSleepOverRunnable`: asleep with work it
could do now, D is already reached. `Progress`: every live obligation fires
or is cancelled, and every input is served, under weak fairness of the
thread, of time, of the timer of the wait, and of one release of a full
resource. Nothing is assumed of new obligations, new inputs or other
traffic.

A pass may also defer a local obligation it finds due instead of
completing it, as `Peer::read_grace` defers a deadline charged to the peer
while the peer may have been heard (`../read-deferral` models that
deferral itself): the obligation stays live and is judged again
`DeferStep` later, at most `MaxDefers` times in a run. `DeadlineBound` and
`NoSleepOverRunnable` guard against sleeping too long; their dual,
`NoSpinAfterPass`, against not sleeping at all: after a pass that fired
every due token (`overBudget` false), the thread sleeps until a time later
than the pass. A deferral that leaves its obligation at or before the pass
passes both of the first two and spins at zero time, which is what the
product did before `126c45b12`.

`mut-source-missing` asks the other question of the bound: an obligation
owed but missing from D (the instants of one class of obligations left out
of the wait, as the dropped-copies journal was left out of the scalar
oracle and the policy reload's retry out of the census of wait sources).

| Configuration | Constants | Expected |
| - | - | - |
| `repaired-safety` | local {1}, remote {2}, MaxTime 3, Budget 1, 2 inputs, 1 fill, one deferral of step 1 | `TypeOK`, `DeadlineBound`, `NoSleepOverRunnable`, `NoSpinAfterPass` hold |
| `repaired-safety-two-locals` | locals {1, 3}: two due tokens, a pass fires one; 1 input, no fill, one deferral | the same hold |
| `repaired-liveness` | 1 input, `FairSpec` | `Progress` holds |
| `repaired-liveness-deferral` | no input, no fill, one deferral, `FairSpec` | `Progress` holds: a deferred obligation still completes |
| `current-infinite-cap` | `current`, no tick | `NoSleepOverRunnable` violated: a pass without progress leaves an input behind a full lane and the thread sleeps; the release signals nobody |
| `current-infinite-cap-liveness` | the same, `FairSpec` | `Progress` violated |
| `current-ticked-liveness` | `current`, tick of 1 | `Progress` holds: the tick hides the missing wake |
| `current-deadlines` | `current`, no tick, no input | `TypeOK`, `DeadlineBound`, `NoSleepOverRunnable` hold: the timers alone are slept on correctly today |
| `reach-earlier-while-asleep` | `repaired` | a remote obligation earlier than D woke the sleeper: reached |
| `reach-indefinite-idle` | `repaired` | the thread sleeps with no deadline at all: reached |
| `reach-blocked-sleep` | `repaired` | the thread sleeps with inputs behind a full resource: reached |
| `mut-earlier-no-wake` | a remote obligation published without a signal | `DeadlineBound` violated; `Progress` violated |
| `mut-flag-no-notify` | the signal sets `pending` and does not notify a sleeper | `DeadlineBound` violated; `Progress` violated |
| `mut-defer-in-past` | as `repaired-safety`; a deferred obligation keeps its past instant | `NoSpinAfterPass` violated |
| `mut-source-missing` | as `repaired-safety`, no deferral; D leaves the remote obligations out | `DeadlineBound` violated |

The configurations without a deferral set `MaxDefers = 0`: their verdicts
are those they had before the deferral was added.

`mut-defer-in-past`, the trace TLC reports (5 states): `LocalArm(1, 0)` at
clock 0; `Pass`: the token is due and the pass defers it, leaving it at 0;
`Decide`: nothing runnable, D = 0; `Block`: asleep with D = 0, the pass's
clock, `overBudget` false. The wait ends at once, the next pass finds the
same obligation, and the thread spins at zero time.

`mut-source-missing` (8 states): `RemoteArm(2, 1)` and its signal; a pass
takes the token into the timers; `Decide` computes D from the local timers
only (none: D is "no deadline"); `Block` consumes the signal; a second pass
and decision; `Block`: asleep with no deadline while obligation 2 is due
at 1.

With `Ticked` the cap is clamped at `MaxTime`, where time stops: a model
artefact, so that a tick is still taken at the end of the clock.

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
`DeliveryShardWorker::queue_work_front`, no `pending_work`) at K=2. For
`MDeadlineWait` nothing is replayed: `current-infinite-cap` needs a runtime
test with the idle cap removed, a pass that finds the writer's request lane
full, the lane drained by one slot with every other producer silent, and
progress required; `mut-earlier-no-wake` and `mut-flag-no-notify` need the
remote obligation protocol, which does not exist yet.

`mut-defer-in-past` is replayed at the runtime by
`a_deferred_keep_alive_is_judged_again_at_a_bounded_rate` and
`a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate`
(`runtime_tests/read_deferral_wait.rs`), which bound the passes a deferred
deadline causes. `mut-source-missing` is replayed, for the sources the
oracles know, by the planted omissions of `runtime_tests/scalar_oracle.rs`
(`the_oracle_catches_each_defect_of_receipt_maintenance` and the tests
after it) and `runtime_tests/wait_bound_oracle.rs`; no test plants the
omission of the dropped-copies journal or of the policy reload's retry:
owed.

## Left out

Packet parsing, QoS phases beyond one slot per row, store reads and the
discovery of unloaded rows, connection close and replacement (a turn for a
generation that ended, the CONNACK turn), the K>0 dirty messages between the
coordinator and the shards, the reactors' and the writer's own waits, the
mutex mechanics of `Wake`, real time units and clock domains (BOOTTIME
across suspend), the spin a due token without room in `due_deadlines_at`
can cause (it stays in the timers, so D is already reached: no stranding,
but no wait either).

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
| `LocalArm` (MDeadlineWait) | an accepted `Effect::ArmDeadline` into `Runtime::timers` (`runtime/sink.rs`) | none: owed |
| `LocalCancel` (MDeadlineWait) | the owner no longer owes the deadline; its token stays and is ignored when it fires | none: owed |
| `RemoteArm` (MDeadlineWait) | not in the product yet: another thread publishes an obligation (or an earlier one), then `Wake::wake` | none: no implementation |
| `RemoteCancel` (MDeadlineWait) | not in the product yet | none: no implementation |
| `ArriveWork` (MDeadlineWait) | a producer publishes an input, then signals | none: owed |
| `Fill` (MDeadlineWait) | another sender takes the last slot of a lane the coordinator `try_send`s to (the writer's request lane) | none: owed |
| `Release` (MDeadlineWait) | the writer drains a slot (`LaneReceiver::try_recv`): `not_full` only for blocked senders today | none: owed |
| `Pass` (MDeadlineWait) | `Runtime::turn_at`: `Runtime::due_deadlines_at` fires due tokens, inputs taken and served; a deadline deferred by `Peer::read_grace` | `a_deferred_keep_alive_is_judged_again_at_a_bounded_rate` (the deferral only) |
| `Decide` (MDeadlineWait) | `Runtime::after_pass`, `Runtime::settled`, `Runtime::idle_until` (current); the repaired decision; D from `Runtime::wait_bound` | `a_message_expiry_page_left_eligible_is_started_before_a_wait` (the forced continuation only); `the_oracle_catches_each_defect_of_receipt_maintenance` (a source missing) |
