# Wake-up protocols of the reactor runtime

Four models of the places where one thread of the runtime of ADR 0044
gets another to run without a timer. They are runtime-tier evidence: TLA+
models of the thread and queue protocol with mutant configurations. Each
encodes the order of the atomic steps of the Rust code it names. None is a
proof of that code, and none replaces its tests.

| Module | Code | Question |
| - | - | - |
| `MWake` | `crates/mqttiumd/src/wake.rs` (`Wake`, `Signalled`), the main loop of `runtime.rs`, the worker loop of `writer.rs` | Can a value published towards a waiting thread stay unseen until the timeout of `Wake::wait`? |
| `MWakeHold` | `Loop::run_ready` and `retire` in `crates/mqttiumd/src/net/reactor.rs`; `ConnCore::mark_active`, `ConnCore::buffer_core_wake`, `hold_core_wakes`, `flush_core_wakes`, `ReadyQueue::push_batch` in `net.rs`; `Runtime::connections_at` | Can an id or a wake a reactor thread holds during its pass stay unseen by the coordinator once the reactor sleeps or retires a task? |
| `MReactorWake` | `crates/mqttiumd/src/net/reactor.rs` (`Link::notify`, `Shared::send`, `Shared::kick`, `Shared::release`, `Shared::sleep`, `Reactors::hold`, `run`), `ConnCore::try_send_outgoing` in `net.rs` | Can a frame the core published stay in its lane until readiness, a tick or the timeout of the poll, once the core's hold is released? |
| `MLaneOwed` | `ConnCore::push_incoming_batch`, `ConnCore::flush_held_incoming`, `ConnCore::flush_reports`, `IncomingBatch::finish` in `net.rs`; `Link::owe`, `Link::consumed`; record 0046 | Is a value a full lane refused published, and by what? Does input pressure ever end a task? |

## Scope

The four models describe the default runtime, `--delivery-shards 0`: one
core thread, which alone publishes frames, notifies links, holds the
wake-ups and takes what the transport tasks publish; the reactor threads;
and the store worker where the storage mode has one.

With `--delivery-shards K >= 1` (record 0066) more threads take part, and
the models were not extended to them:

- `MWake`: each shard worker waits on a `Wake` of its own
  (`DeliveryShardWorker::run_loop`, the `wake` of its `ShardStoreHandle`).
  It is one waiter per signal, its loop waits only after a pass without
  progress, and the producers that were read publish before they signal
  (`ShardInbox::push_batch`, the `Signalled` lane of the Coordinator, the
  reply lanes of the store worker). That was read in the code, not
  searched exhaustively; no test replays it.
- `MReactorWake`: the shard workers send to the reactors and hold as well,
  and release their hold before they wait. At `9dfd568` a shard kept it
  through its wait; the section "A hold kept through a wait" below says
  what that broke and how it is checked now. Up to 5d0f89ab a shard's hold
  deferred the sends of the coordinator as well; the section "A signal
  deferred by another thread's hold" says what that broke once the poll
  had no timeout.
- `MLaneOwed`: the acknowledgements of a subscriber (PUBACK, PUBREC,
  PUBCOMP) and the write receipts of frames a shard emitted do not take
  the lanes of the model. They go to the `ShardInbox` of the shard, under
  a budget (`ShardAckBudget::reserve`) whose return notifies the task
  (`ShardAckBudget::release`). Without credit a read turn reads one
  packet: one that needs no credit goes on, an acknowledgement waits in
  the task until credit returns, and nothing behind it is read meanwhile
  (`ConnCore::plan_read`, report 0046). That register, re-check and
  notify protocol is not modelled.

Every model takes a producer's publication and the flag it then reads or
sets (a `Wake`'s `pending`, a link's `dirty`) as sequentially consistent,
which no TLA+ step can question: the Loom suites of `src/wake.rs` and of
the reactor's link (`src/net/reactor.rs`) carry that assumption, with a
signal or a run already pending and two producers, for every kind of
publication the broker makes before it signals.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/reactor-wake --list
python ../tools/formal/run_tlc.py --models-dir models/reactor-wake
```

76 configurations; the largest explores 2,280,716 states
(`safety-two-values` of MWakeHold, about four minutes); the others at
most 520,225 (`safety` and `dirty-owner-hold-kept-liveness` of
MReactorWake). The two liveness configurations of MWakeHold that pass
take six to eight minutes each.

## MWake

A producer publishes its value, then calls `Wake::wake`:
`pending.swap(true)`, and only when the flag was clear, lock,
`notify_one`, unlock. The consumer makes passes and enters `Wake::wait`
after a pass without progress, or after a productive pass that is
settled (`Runtime::after_pass`); `wait` locks, consumes `pending` with
`swap(false)` under the lock, and otherwise blocks in the condition
variable, which releases the lock in the same step.

Modelled: any number of producers, a bounded lane, the lock as a variable,
the three producer steps and the consumer loop. A pass is one step that
takes at most `PassBudget` of what is published, or finds nothing.

### The settled wait

Since 4abea1ef a productive pass of the core thread may wait without a
confirming pass. The model states the rule: a pass that took values goes
to `wait` at once only if it left none of what it read (`ConsumerPass`,
guard `LaneLen > taken`); otherwise it makes another pass. What it left
is the residue: its signal was consumed by the wait before the pass, and
no producer announces it again. A value published after the pass read
the lane is not residue: its producer swaps `pending` after publishing,
so the next check under the lock finds it, whatever the pass decided.

The model's one lane stands for every source of the core. The rule holds
of the code only if the runtime counts as residue everything a pass can
leave that no producer announces. That is an assumption of the model,
checked by reading and by the tests below, not by TLC. The list, in
`Runtime::settled` and `Runtime::after_pass`:

- the core's input queues, deferred inputs and retries, queued work, the
  outbox and the retained output;
- answers the direct store left in its local queues (the threaded writer
  and delivery shards keep the confirming pass);
- peers left with queued input or pending work (`pending_peers`), pending
  will connects, the stale-frame sweep;
- an expiry scan that can go on at once: a message-expiry page that left
  a cursor or must be asked again (`message_scan_left`), a session-expiry
  scan stopped at its budget (`session_scan_left`); these two are checked
  after an idle pass too;
- a request accepted by the direct store counts as progress, so the pass
  that sent it is productive and its answer is seen as residue.

Wall-clock work that has no producer (connection deadlines, the 100 ms
scans, receipt maintenance, counters) is bounded by the timeout of the
wait, as after an idle pass; core deadlines bound it exactly.

The mutant `WaitUnsettled` drops the guard: a pass whose budget left a
value goes to wait, its producer has already signalled, and the value
waits for the timeout (`NoLostWakeup`, `EveryValueConsumed`).
`reach-settled-wait` shows a productive pass that waits without a
confirming pass, `reach-residue-pass` one that left values no producer
will announce and passes again. The counterexample is replayed
deterministically in `crates/mqttiumd/src/runtime_tests/settled_wait.rs`:
with `pending_peers` dropped from `Runtime::settled`,
`a_peer_cut_short_by_the_lane_budget_is_served_before_a_wait` fails; with
`message_scan_left` dropped from `Runtime::after_pass`,
`a_message_expiry_page_left_eligible_is_started_before_a_wait` fails.

Abstracted away: the timeout of `wait` is absent, so a value that would
need it is a violation here. Spurious returns of the condition variable
and lock poisoning are absent. The core's many sources are one lane.
There is one waiter per signal, as in the runtime, where the core alone
waits on `runtime.wake` and the store worker alone on `requests`;
`notify_one` and the single `pending` flag do not serve two. The short
timer of the store worker for a reply lane its owner has not drained
(`stalled`) is not a wake-up path and is not modelled.

| Property | Meaning |
| - | - |
| `NoLostWakeup` | A consumer blocked in the condition variable with a value published has a notification on its way. |
| `NoSleepOnSignal` | A blocked consumer never sits on a `pending` it did not consume. |
| `EveryValueConsumed` | Under weak fairness of the consumer and of the steps that finish a signal, every published value is consumed. |

| Mutant | Change | Counterexample |
| - | - | - |
| `mut-wake-before-publish` | The producer signals, then publishes. | The consumer is woken, makes a pass that finds nothing and waits again; the value arrives with no signal left. |
| `mut-check-outside-lock` | `wait` tests `pending` before it takes the lock and does not look again. | The producer sets `pending` and notifies between the test and the wait; nobody is waiting yet. |
| `mut-clear-after-pass` | The consumer clears `pending` after its pass (`Wake::take`) instead of inside `wait`. | A value published after the pass looked at its source has its signal erased before the wait. |
| `mut-wait-unsettled` | A productive pass waits although its budget left values. | Two values are published, their one signal is consumed, a pass takes one and waits; the other has no signal left. |

Each mutant has a safety configuration (`NoLostWakeup`) and a liveness
configuration (`EveryValueConsumed`). Five `reach-` configurations
show that the passing ones are not vacuous: a signal raised during a pass
is found by the check under the lock, a producer notifies a blocked
consumer, a producer finds `pending` set and skips the lock, a productive
pass waits without a confirming pass, and a pass that left values passes
again. The passing and `reach-` configurations take one value per pass
(`PassBudget = 1`), the earlier mutants the whole lane.

## MWakeHold

MWake has one publication step followed by its signal. Since 679afd6d a
reactor thread may hold both during a pass of `Loop::run_ready` that runs
several tasks: `ConnCore::mark_active` swaps `activity`, and under
`HOLDING_CORE_WAKES` (`ConnCore::buffer_core_wake`) keeps the id of a peer
it found inactive, and the coordinator's `Wake`, in the thread-local
`CORE_WAKES`, instead of `ReadyQueue::push` and `Wake::wake`.
`flush_core_wakes` pushes every held id into its queue
(`ReadyQueue::push_batch`, under the queue's lock), then gives each
deduplicated wake. `MWakeHold` is a module of its own rather than an
extension of MWake: the new state (per-reactor holds, per-peer activity
and lanes, the visible queue) would enter all sixteen configurations of
MWake and the trace specification that refines it (`trace/MWakeTrace.tla`).

Modelled: reactor threads with their peers; per peer the values that
arrive on its socket, the end of its stream, the facts its task published
into its lanes, the facts the coordinator took, `activity`, and
`finished`; per reactor the held ids, the held wake, the hold flag, the
tasks of the pass and its steps; the coordinator's queue as the set of
ids visible in it; the coordinator's pass (drain the queue, take the
activity of each listed peer, drain the lanes of an active one) and its
`Wake::wait`. The steps of a flush are separate: the id push
(`FlushIds`), the swap of `pending` (`FlushSwap`), the notification
(`FlushNotify`). A pass enters the hold at the first task that may hold
with another task behind it, and flushes:

- before a task that may not hold (`Unholding`: TLS, a custom clock);
- before the second turn of a held task that did not settle on its first;
- before a task that ended is retired; `retire` then publishes the
  terminal fact unheld (`finish`: lane, `mark_active`, wake) and stores
  `finished` only after;
- at the end of the pass (the drop of `CoreWakeHold`), which precedes
  the reactor's sleep in `Loop::wait_with`.

The `Wake` is the one MWake checks; here its lock is folded into the
check of the waiter and into the notification, which are each one step.
Its timeout is absent: a fact that would need it is a violation here.

Abstracted away, and not covered: the panic unwind of a turn (a turn's
panic is caught and ends the task, which takes the retirement path, but
the drop of the guard during an unwind outside `catch_unwind` is not
modelled); the yield of a pass on `BURST_TIME` or `TURNS`, and the
yield of the pass budget; the lazy entry into the hold beyond its rule
(the due queue and `has_runnable`); `Stop` and `Fail`, which retire every
task; several coordinator `ReadyQueue`s or `Wake`s (the flush keeps
several, `extra_ready`); `mark_activity` and the `has_pending` half of
`Connection::take_activity`; the deadline visits of the coordinator. A
turn reads one value. The flush before a second turn happens in the
model only when the task has more to read; the code flushes whenever the
first turn did not settle, which is more often. The steps from the
reactor's wait or the end of a pass to the first turn of the next task
touch only the reactor's own state and are one step with that turn
(`ReactorPick`).

Bounds. A peer is a pair (reactor, place): two reactors with two places
each. A place in `ClosingLocals` receives no value and its stream may
end, so its one fact is the terminal one of its retirement; the other
places receive up to `MaxPublish` values and never end. With an end
allowed on every place and values on the same peer, the state space
passed several million states without finishing, which is why the
retirement has places of its own. The safety and reachability
configurations use symmetry (`PeerSymmetry` when every place is alike,
`ReactorSymmetry` otherwise) and, except `reach-drain-between-flushes`,
a view without the two observation variables (`NoObsView`); the
liveness configurations use neither.

| Property | Meaning |
| - | - |
| `NoSleepOrRetireWithDebt` | A reactor thread neither blocks in its poll nor stores `finished` while it holds an id or a wake. |
| `NoWakeAheadOfIds` | While a reactor holds an id, the wake that announces it is still owed: no wake is given ahead of the id it announces. |
| `NoStrandedFact` | A fact published and not consumed has its id visible, held, listed by the coordinator, or its peer under visit or under `mark_active`. |
| `NoLostWakeup` | A coordinator blocked in the condition variable with an id visible or held has a wake on its way: one owed by a reactor that is not asleep, a swap that will notify, or a notification. |
| `NoSleepOnSignal` | A blocked coordinator never sits on a `pending` it did not consume. |
| `EveryFactConsumed` | Under weak fairness of each reactor thread and of the coordinator, and none of the sockets, every published fact is consumed. |

| Mutant | Change | Counterexample |
| - | - | - |
| `mut-wake-before-id-flush` | `flush_core_wakes` gives the wakes, then pushes the ids. | A reactor holds the ids of two tasks; at the end of the pass its flush swaps `pending` and notifies; the coordinator is woken, finds its queue empty and blocks while the two ids are still held and no wake is owed for them: their push, which follows, has no wake. |
| `mut-sleep-unflushed` | The end of the pass drops the hold without flushing. | A reactor ends a pass that held an id and a wake, and blocks in its poll with both; no arrival comes, and the coordinator never learns of the fact. |

Each mutant has a safety configuration, of `NoWakeAheadOfIds` and of
`NoLostWakeup` for the first, of `NoSleepOrRetireWithDebt` for the
second, and a liveness configuration (`EveryFactConsumed`).

The `reach-` configurations show that the passing ones are not vacuous:
`reach-drain-between-flushes` is the run with two reactors in which the
coordinator drains the ids of the first flush and blocks again before the
second reactor pushes its own held ids, whose wake must end that wait;
`reach-coalesced-flush` a flush that pushes two ids held in one pass;
`reach-unholding-flush` the flush before a task that may not hold;
`reach-second-turn-flush` the flush before a second turn;
`reach-retire-flush` the flush before a retirement.

All configurations have two reactors with two places each. Distinct
states and TLC time, one worker, on the development machine while other
work ran:

| Configuration | `MaxPublish`, `ClosingLocals`, `UnholdingLocals` | Outcome | Distinct states | Time |
| - | - | - | - | - |
| `safety` | 1, none, none | passes | 46,528 | 9 s |
| `safety-retire` | 1, `l1`, none | passes | 103,789 | 15 s |
| `safety-unholding` | 1, none, `l2` | passes | 99,804 | 12 s |
| `safety-two-values` | 2, `l1`, none | passes | 2,280,716 | 4 min 10 s |
| `liveness` | 1, none, none | passes | 197,061 | 3 min 58 s |
| `liveness-retire` | 1, `l1`, none | passes | 289,470 | 7 min 50 s |
| `mut-wake-before-id-flush` | 1, none, none | `NoWakeAheadOfIds` violated | | 4 s |
| `mut-wake-before-id-flush-lost` | 1, none, none | `NoLostWakeup` violated | | 3 s |
| `mut-wake-before-id-flush-liveness` | 1, none, none | `EveryFactConsumed` violated | | 2 min 9 s |
| `mut-sleep-unflushed` | 1, none, none | `NoSleepOrRetireWithDebt` violated | | 3 s |
| `mut-sleep-unflushed-liveness` | 1, none, none | `EveryFactConsumed` violated | | 1 min 5 s |
| `reach-drain-between-flushes` | 1, none, none | witness reached | | 6 s |
| `reach-coalesced-flush`, `reach-second-turn-flush` (`MaxPublish` 2), `reach-unholding-flush` (`l2`), `reach-retire-flush` (`l1`) | | witness reached | | 2 to 3 s each |

Replays. `mut-sleep-unflushed` is replayed by
`core_wake_flushes_before_wait_with_enters_unbounded_sleep` (`net.rs`): two
tasks publish in one pass and rest, and the test asserts, with the
reactor blocked, that both ids are in the queue and the wake is pending;
`core_wake_end_of_pass_coalesces_two_connections_into_one_wake` would wait
for the end-of-pass wake in vain; test builds also assert
`!has_held_core_wakes()` in `Loop::wait_with`. The other flush sites have
their witnesses, each failing when that flush is removed: the retirement,
`core_wake_mid_pass_retire_and_panic_flush_before_finish_completes`; a
task that may not hold, `core_wake_flushes_before_slow_turn_runs`,
`custom_clock_plain_task_does_not_deadlock_waiting_for_held_wake` and
`core_wake_flushes_before_tls_handshake_turn_runs` (`net/tls.rs`); the
second turn, `interrupted_plain_reads_yield_across_turns_and_flush_core_wake`;
and, outside the model, the burst yield
(`core_wake_burst_time_yield_flushes_while_tasks_stay_ready`,
`threaded_settled_batch_yields_at_burst_time_for_due_timer_and_core_wake`),
the unwind (`core_wake_panic_unwind_flushes_and_clears_hold`), `Stop` and
`Fail` (`core_wake_reactor_stop_and_fail_never_strand_wakes`), and the rest
a test observes (`core_wake_test_visible_rest_follows_batch_flush`).
`mut-wake-before-id-flush` has no deterministic replay: every witness
looks at the queue and the wake after the flush has ended, and
`core_wake_burst_time_yield_flushes_while_tasks_stay_ready`, which drains
the queue as soon as its wait returns, would see the reversed order only
if the coordinator thread ran between the wake and the push.

## MReactorWake

`ConnCore::try_send_outgoing` publishes a frame, then `Link::notify`
reads `dirty`. A link not marked is marked with a compare-and-swap that
writes who asks the run: `ASKED` for a thread that holds nothing, or the
mark of the thread (`thread_mark`) when it holds the pool. On success, or
when the mark it finds is neither `ASKED` nor its own, it calls
`Link::ask_run`: `Shared::send` pushes `Message::Run`, records a debt with
`owing.store(true)`, and calls `kick` unless the sending thread itself
holds the pool (the thread-local `HOLDING`). `Shared::kick` takes the debt
with `owing.swap(false)` and, if it took one, wakes the mio waker when
`sleeping` reads set. `Reactors::hold` marks the pool in `HOLDING` for its
thread; the drop of its guard restores the outer hold and calls
`Shared::release`, which kicks. `Runtime::turn` and
`DeliveryShardWorker::pass` hold for the length of one pass, so each
reactor thread is woken once per pass for that thread's sends. The reactor
takes its queue (`Shared::take`), clears `dirty` for each `Run` before it
queues the task, runs the tasks, and in `Shared::sleep` sets `sleeping`,
looks at its queue again, polls with a zero timeout if a message is
there, and otherwise with no timeout when no task holds a deadline
(since fecd9445), and clears `sleeping`.

Two constants select the predicates. `HoldScope = "thread"` is the hold
above; `"global"` is the released one, one `held` flag per reactor thread
set by every hold, cleared by every release and read by every send.
`DirtyScope = "owner"` is the mark above; `"flag"` is the released
boolean, which any mark satisfies. The released behaviour, up to 5d0f89ab,
is `global` with `flag`; `thread` with `flag` is the state between the two
fixes (806cb1aa); the current code is `thread` with `owner`. Every
configuration names both.

Modelled: several links on one reactor thread, several producers of which
some hold, every producer step from the publication to the wake, the hold
and its release, the seven reactor steps, the waker as one bit a poll
consumes. The load of `dirty` and its compare-and-swap are two steps: a
notification decides on a marked value it read even if the reactor clears
it before the decision.

Abstracted away: socket readiness, the tick of a waiting task and the
timeout of the poll are absent, so a frame that would need one of them is
a violation here; since fecd9445 the code has no such timeout either when
no task holds a deadline. `FairSpec` releases every hold, which is what
`Runtime::turn` and `DeliveryShardWorker::pass` do; `FairSpecHoldKept`
lets a holder keep its hold for ever, as a pass held up inside its hold
does (a test's `ShardTest::Hold`). One reactor thread stands for the pool:
`hold` and its release go over each thread in turn with the same two
steps. A turn of a task is one step that takes every frame of its lane.
`Register` and `Stop`, the fairness bound `TURNS`, panics, a reactor
thread that left its loop (`dead`, `Shared::abandon`), nested holds and
several pools are absent.

| Property | Meaning |
| - | - |
| `RunOnce`, `RunsBounded`, `DirtyHasRun` | A marked link has a `Run` on its way. With the boolean mark it has exactly one and the queue is bounded by the number of links (`RunOnce`); with the owner's mark a notification that finds another producer's held mark asks one of its own, and the runs on their way are bounded by the frames published (`RunsBounded`). |
| `NoStrandedFrame` | A frame in a lane has a `Run` queued or taken, its task in `ready`, or a producer still notifying. |
| `DebtHasPayer` | A recorded debt has someone who will pay it: a producer between its record and its look at the hold, a kick that has not taken the debt yet, or a live hold. |
| `NoLostWake` | A reactor blocked in its poll with a message in its queue has a wake on its way: a kick that took the debt, a producer that has not settled its debt, or a debt with a payer. |
| `EveryFrameTaken` | Under weak fairness of the reactor, of the steps that finish a notification and of the release of a hold, every published frame is taken. |
| `NonHolderFrameTaken` | Under `FairSpecHoldKept`, with no release assumed: every frame published by a producer outside `Holders`, which notifies with no hold of its own, is taken. |

| Mutant | Change | Counterexample |
| - | - | - |
| `mut-check-before-push` | The producer reads `sleeping` before it pushes its message. | It reads clear; the reactor sets `sleeping`, finds its queue empty and blocks; the message is pushed with no wake. |
| `mut-poll-without-recheck` | The reactor polls right after it set `sleeping`. | A producer pushed and read `sleeping` clear just before; nothing ends the poll. |
| `mut-clear-dirty-after-run` | `dirty` is cleared after the tasks ran. | A frame published after its task took its turn finds the link still marked and sends nothing; the mark is then erased. |
| `mut-debt-read-before-release` (released `global` hold) | The release kicks, then clears `held`. | The kick finds no debt; a second producer pushes, records its debt and reads `held` still set; the hold is then cleared and nobody pays. |
| `mut-hold-read-before-debt` (released `global` hold) | `send` reads `held` before it records the debt. | It reads the hold set; the holder releases and its kick finds no debt; the debt is recorded after, with no hold left to pay it. |

Each mutant has a safety and a liveness configuration. The two debt
mutants are mutants of the released `global` hold and are checked with
it: they lose a message only when a second thread sends while another
holds. With the per-thread hold, a send reads only its own thread's hold
and the release is a later step of that same thread, so the order of the
debt and the hold within `send` and within the release no longer decides
anything; `safety` and `safety-two-holders` check the current order.
`safety-released` checks the released `global`/`flag` protocol against
the same invariants, which it satisfies.

The `reach-` configurations show a wake of a blocked reactor, the re-check
of the queue saving a message whose producer read `sleeping` clear, a
coalesced notification, a second `Run` sent while the tasks run, a
message queued under a hold whose wake-up is given at the release, and
(`reach-foreign-mark`) a producer that holds nothing finding the mark
another producer set under its hold and pushing a `Run` of its own.

### A signal deferred by another thread's hold

No invariant names this defect: `DebtHasPayer` and `NoLostWake` count a
live hold as a payer whoever holds, and say nothing of how long it lives.
It is a liveness defect once the poll has no timeout and a holder can be
held up inside its hold. `NonHolderFrameTaken` states the rule: a signal
published by a thread that holds nothing is served without any release.

| Configuration | Constants | Outcome | Counterexample or meaning |
| - | - | - | - |
| `released-hold-kept-liveness` | `global`, `flag` | violated | Producer 1 takes its hold and keeps it. Producer 2 publishes, marks the link, pushes its `Run`, records its debt and reads `held` set: it leaves the wake-up to a release that never comes, and the reactor stays blocked. |
| `global-hold-kept-liveness` | `global`, `owner` | violated | The global flag alone, with the current mark: the same counterexample, producer 2's compare-and-swap writes `ASKED` and its send still reads `held` set. |
| `thread-hold-kept-liveness` | `thread`, `owner` | passes | The same shape with the current predicates: producer 2 holds nothing and kicks after its push. |
| `dirty-flag-hold-kept-liveness` | `thread`, `flag` | violated | Producer 1, under its kept hold, publishes, marks the link and pushes a `Run` whose wake-up its hold defers. Producer 2 publishes, finds the link marked and sends nothing: its frame waits for producer 1's release. |
| `dirty-owner-hold-kept-liveness` | `thread`, `owner` | passes | Two frames per producer: producer 2 finds producer 1's mark, not `ASKED` nor its own, and asks a run of its own, which it wakes. |

The replays on real threads keep a hold on one thread while another
notifies: `a_hold_of_another_thread_does_not_defer_a_signal` fails on
5d0f89ab (the `global` flag) and
`a_run_asked_under_another_threads_hold_does_not_absorb_a_signal` fails
on 806cb1aa (the boolean `dirty`), both in `net/reactor.rs`. In the
runtime, `a_puback_routed_before_a_disconnect_survives_a_later_failed_publish`
(`runtime_tests/sharded_faults.rs`) failed alone on every run from
fecd9445 to 5d0f89ab: a delivery shard held up by `ShardTest::Hold`
inside its pass kept the coordinator's PUBACK to another client unsent
until that client's Keep Alive closed it.

### A hold kept through a wait

At `9dfd568` the assumption "a hold lasts one pass of its producer" was
false of one caller. `DeliveryShardWorker::run_loop`, which runs only with
`--delivery-shards K >= 1`, took `hold_wakes` of `net.rs` at the top of each
iteration and waited at the bottom of the same iteration, when the pass
made no progress, with the guard still alive: `Wake::wait` for at most
`IDLE_TICK` (20 ms), or `BACKPRESSURE_TICK` (1 ms) while it had work it
could not place. The hold ended when that wait returned.

What this broke, in the terms of the model:

- **No invariant.** `DebtHasPayer` and `NoLostWake` count a live hold as
  a payer and say nothing of how long it lives. In the code of that time
  `Shared::release` cleared the hold before it read the debt, whoever set
  the hold, and every release kicked: no wake-up was lost.
- **The premise of `EveryFrameTaken`.** The property is checked under
  weak fairness of the release, which the shard discharged only by the
  timeout of its wait. The configuration `hold-kept-liveness` checks the
  property without that fairness and is declared violated: a holder takes
  its hold and keeps it, a message is queued for a blocked reactor under
  it, and nothing gives the wake-up. In the code it was a delay of at most
  the wait of the holder, 20 ms, for a sender that holds nothing: a
  reactor thread that returns unused shard acknowledgement credit
  (`ShardAckBudget::release`) to a reader on another reactor thread.

Since the validation of the lot 10 head the guard covers the work of a
pass and drops before the wait, as in `Runtime::turn`, and the fairness
of `FairSpec` holds for every holder. Test builds assert, where a shard
waits, that it holds nothing:
`an_idle_shard_waits_without_holding_the_reactors_wake_ups` fails on
`9dfd568` and passes since. `hold-kept-liveness` stays as the
counterexample of the earlier behaviour.

## MLaneOwed

A transport task offers what it has for the core to a lane, marks
`Link::owed` when the lane has no room for all of it, and offers it once
more; what is refused twice is held in the task (`StalledState`). The
packets take this loop in `ConnCore::push_incoming_batch` and, for what
is already held, in `ConnCore::flush_held_incoming`; the write receipts
and the wire progress take it in `ConnCore::flush_reports`. The consumer
calls `Link::consumed` after it made room: `owed.swap(false)`, guarded by
a load, then `notify` if it was set. A task that holds anything reports
`waiting` and is run again every `TICK`.

For packets the core borrows a batch (`IncomingBatch::take`): the packets
it took still count against the lane until `IncomingBatch::finish` puts
back those it did not consume and clears `incoming_borrowed`. That store
is the step that makes room, `ConsumerTake` in the model, and
`Link::consumed` follows it. The task reads the count under the lock of
the lane, after its mark: the order the model needs is kept.

What follows a refusal depends on the value (decision record 0046):

- a packet for the input lane has no bound. The task holds it, reads
  nothing more from its socket, and the peer is slowed by its transport.
  The deadlines of a connection stay with the runtime, which cancels the
  task when one fires (`Connection::close` sets `cancelled` and notifies
  the link);
- a receipt has one: held for `RESULT_WAIT` it ends the task with
  `write_result_queue_full` or `wire_progress_unavailable`.

Modelled: one lane, the three steps of the loop, the two steps of the
consumer, cancellation by the core, the wait bound of a receipt as a bit
that time sets, the tick as a constant. `Bounded` selects receipts or
packets.

Abstracted away: `scheduled` stands for a notification on its way to the
task; `MReactorWake` is the model that shows it runs the task. One value
stands for what a batch still holds after an attempt. One lane stands for
the three that share the mark, on the argument that a run which still
finds a lane full marks it again. The wait bound of a receipt runs from
the first refusal with no receipt published since (`stalled_since`); the
model lets it elapse at any time a value is in hand, which is more than
the code allows and changes no invariant. The runtime's own deadlines are
one step, `CoreCancel`, about which nothing is assumed.

| Property | Meaning |
| - | - |
| `NoLostOwed` | A task resting on a held value has its next run assured without the tick: a notification on its way, or the mark set with the lane still full or the consumer between its take and its look at the mark. |
| `EndedOnlyAfterDeadline` | The queue-full end happens only after the wait bound elapsed. |
| `PacketNeverEndsTask` | Input pressure never ends a task: only a receipt has a wait bound. |
| `CancelRunsTask`, `CancelledEnds` | A cancelled task has its run assured and ends, with no tick and whatever it holds. |
| `HeldEndsOrPublishes` | A refused value does not stay held. `liveness-packet-consumer`: a held packet is delivered once the core takes values, with no tick and no deadline. `liveness-receipt-tick`: a held receipt is published or ends the task, with the tick and time passing, whatever the core does. |

So a held packet is eventually delivered or its task is cancelled, and
nothing else ends its wait:

| Configuration | What it shows |
| - | - |
| `packet-stalled-core` | A packet held while the core takes nothing and cancels nothing stays held for ever, tick or not. This is record 0046, not a defect: the property is declared violated for the unmutated protocol. In the runtime the step that ends such a wait is a deadline of the connection. Keep Alive is one when the client asked for it: its clock runs from the last complete packet the transport received (`Connection::last_heard`), and a task that holds a packet reads no other, so the clock is not refreshed while the wait lasts. |
| `receipt-no-tick-stalled-core` | A receipt held with no tick and a stalled core never reaches its deadline: the tick is what makes `RESULT_WAIT` fire. This is not the implementation, where a task that holds a receipt reports `waiting`. |
| `mut-input-deadline` | A packet with a wait bound, as before record 0046, ends its task under pressure: `PacketNeverEndsTask` is violated. |
| `mut-single-attempt`, `mut-single-attempt-liveness` | Without the second attempt and without the tick the wake-up is lost: the consumer empties the lane between the first attempt and the mark, sees no mark, and never takes another value. |
| `mut-single-attempt-ticked` | The same mutant passes with the tick: a timing test cannot see this defect, only 5 ms of delay. |

`liveness-packet-consumer` passes without the tick. The code still ticks
a task that holds a packet (it reports `waiting` while its `StalledState`
holds anything), although such a task has no deadline of its own since
record 0046: the tick is then a second way to the same run, not a
requirement.

## Trace check

Lot 14, slice 5 (ADR 0072 §4): MWake only. A run on real threads is
recorded under the test-only feature `model-trace` (`src/model_trace.rs`)
and judged against MWake (Mutation `none`) by `models/check_trace.py`
(the family's code is `models/trace_reactor_wake.py`) and the trace
specification `trace/MWakeTrace.tla`.

**What it establishes, and only that.** The recorded run of
`wake::tests::trace::wake_records_a_trace_of_the_reactor_wake_family` (two
producers publishing one value each through `Signalled::try_send`, one
consumer draining with `LaneReceiver::drain_into` and waiting with
`Wake::wait`, each on its own thread) has an interleaving that respects
each thread's order and the run's synchronisation edges, is an execution
of MWake with NumProducers 2, MaxPublish 1, LaneCap 4 and PassBudget 4,
consumes every record, matches every observation below, keeps TypeOK,
LaneBounded, NoLostWakeup and NoSleepOnSignal, ends with both publications
consumed and the lane empty, and witnesses every model
action of a correct run, a signal that coalesced and a notification of a
consumer blocked in the condvar's wait. The run with the planted
`PLANTED_CHECK_OUTSIDE_LOCK` (`wake.rs`, `cfg(test)`, MWake's mutant
CheckOutsideLock: `pending` tested before the lock, no test under it before
the wait) is refused by the model without coverage, at its first check:
its verdict is credited only if the same trace with its checks moved under
the lock is accepted.
Nothing is established about another schedule, the stress test
`no_published_item_waits_for_the_timeout`, the runtime's served loops
(`runtime.rs`, `writer.rs`, the shard workers) or a branch the run did not
take.

**The run.** It is ordered by the test without a sleep: producer2 takes the
Wake's lock once the consumer's first holding of it is over (nothing being
published, the consumer is in the condvar's wait), producer1 publishes,
sets `pending` and stops at the lock to notify; producer2 sees `pending`,
publishes, its signal coalesces, and lets the lock go; producer1 notifies
the waiting consumer, which relocks, consumes the signal and takes both
values in one pass, then joins both producers and reads the lane and
`pending`. producer2's taking of the Wake's lock is recorded (`Acquire`,
which lets producer1 go: `go`, received by producer1's `Go` before it
publishes), and so are its read of `pending` (`Seen`, receiving
producer1's swap `swap:1`) and its release of the lock (`Release`); every
record of producer2 from `Acquire` to `Release` names that one section of
`wl` (`model_trace::holding`), so producer1's `Notify` is in a later one.
The test's other uses of `pending` are not recorded.

**Collection on real threads.** Each thread installs its own recorder
(`model_trace::begin_thread`, the component `wake`) and hands its buffer
over when its work ends (`finish_thread`, returned through the thread's
join): no lock is taken on the emission path. A record names its `thread`
(one actor per thread), its `seq` and `ord` on that thread, and `sync`, the
lock sections it ran in: `wl:<n>` the `n`-th holding of the Wake's lock and
`ll:<n>` of the lane's lock, counted by the recorded holders under that
lock (`Inner::sections`, `LaneInner::sections`, fields of the feature
only). Across threads the only order is: section `n` of a lock before
section `n + 1` (on one thread too, so a thread's sections in reverse are a
cycle), a producer's `End` (sending `exit:<producer>`) before
the consumer's `Join` receiving it, a `Swap` (sending `swap:<n>`,
`Inner::swaps`) before the `Seen` receiving it, and producer2's `Acquire`
(sending `go`) before producer1's `Go`. No clock and no counter shared by the
threads orders them; the order between a producer's swap and the
consumer's check, outside both locks, is left to TLC and decided by the
values they read. The header's `order` is `real threads: per-thread order
and synchronisation edges`.

**Records and their linearisation points.**

| Record | Thread | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `Publish` | producer | `LaneSender::try_send`, after the push, under the lane's lock | `ProducerPublish(p)` | the lane's length after (`queued`), section `ll` |
| `Swap` | producer | `Wake::wake`: the load that read `pending` set, or the swap | `ProducerSwap(p)` | `pending` as read (true: the signal coalesces, no lock); sends `swap:<n>` |
| `Acquire` | producer2 | the fixture, the Wake's lock taken, before producer1 is let go | a stutter: the model's lock free; producer2 holds the lock until `Release`, and no other record that needs it is taken meanwhile | section `wl`; sends `go` |
| `Go` | producer1 | the fixture, let go, before it publishes | a stutter | receives `go` |
| `Seen` | producer2 | the fixture, `pending` read set under the lock it holds, before it publishes | a stutter: `pending` set | `pending`; receives producer1's raising swap; the held section |
| `Release` | producer2 | the fixture, before it lets the Wake's lock go | a stutter: the hold ends | the held section |
| `Notify` | producer | `Wake::wake`, after `notify_one`, under the lock | `ProducerNotify(p)` | section `wl` |
| `End` | producer | the end of the producer's work | a stutter: idle, MaxPublish published | sends `exit:<producer>` |
| `PassNoItems` | consumer | `LaneReceiver::drain_into`, the lane's flag read clear, no lock | `ConsumerPass` with the lane empty | the pass's limit |
| `Pass` | consumer | `LaneReceiver::drain_into`, after the take, under the lane's lock | `ConsumerPass` | taken, `queued` after, the limit, section `ll` |
| `Lock` | consumer | `Wake::wait` (and `wait_until`), the lock taken | `ConsumerLock` | section `wl` |
| `Check` | consumer | `Wake::wait`, the `swap(false)`, before a return or the condvar's wait | `ConsumerCheck` | `pending` as swapped, the section it ran in: its `Lock`'s or `Relock`'s (none: refused) |
| `Relock` | consumer | `Wake::wait`, `wait_timeout` returned, the lock taken again | `ConsumerRelock` | `timed_out`, required false; section `wl` |
| `Join` | consumer | after the producer's thread was joined | a stutter | receives `exit:<producer>` |
| `Final` | consumer | after both joins: the terminal record | a stutter: both joined, both publications consumed, the lane empty | the lane's length and `pending`, read |

`WaitExpired` (a wait whose deadline passed before it blocked) and
`PassDisconnected` are emitted and refused as unsupported: MWake has no
timeout and no disconnected lane. `Wake::wake` does not tell the load that
read `pending` set from a swap that returned true: both linearise as one
`ProducerSwap` that leaves `pending` set without the lock.

**Verdicts and evidence.** As for the other families
(`models/shard-stop/README.md`, "Trace check"); a real-thread trace is
also `malformed` for a thread hosting two actors or a record on another
thread than its actor's, ordinals not 1..n on a thread, a lock's sections
not numbered 1..N (a missing edge), a section split over threads or
interrupted, a cause no other thread sent or received twice, and edges
that, with each thread's order, form a cycle. A fixture recorded on real
threads is not the same text each time: `--record` runs
`wake_records_a_trace_of_the_reactor_wake_family` and
`wake_records_the_planted_check_outside_the_lock`, requires each fresh
recording, by its file name, to be of its family and run and to get its
verdict (`accepted`, `model-refused`), and does not compare it with the
kept `trace/wake.ndjson` and `trace/wake-check-outside-lock.ndjson`, which
the selftests use (`models/test_trace_reactor_wake.py`): every observation
deleted (malformed) or corrupted (refused by the model), every record
dropped, every step exchanged with its next on its thread (refused, except
the two joins and the pass with the join of a producer that had ended,
which the model does not order), a cut trace, every scope value, a
signal before its publication, one signal consumed twice, a time-out or a
missing notification taken for the notification, a missing edge, an edge
to no record, a cycle, a record claimed by two threads, a section split
over threads, identity edits, an unsupported step, fixtures substituted
for each other, the planted refusal tied to its check outside the lock,
a planted verdict not credited when its repaired trace is still refused, a
thread's own sections reversed, a check outside its guard's section, the
producers' publications exchanged, producer2's `Acquire`, `Seen` or
`Release` missing or a record of its hold outside the held section,
producer1's `Notify` in the held section or the hold moved after it (and,
past the checks before TLC, a notification ordered inside the hold,
refused by the model), producer1 not let go before it publishes,
publications left in the lane at the end, and a legal run without a
notified wait refused for coverage only.

**Not covered.** The single-owner branch of `Wake::wake` (`OWNER_SIGNAL`,
the alert), `Wake::take`, `try_recv`, `drain_into_deque`, `try_send_drain`,
the blocking `send`, a time-out or a spurious return of the condvar
(refused, not accepted), a pass that leaves residue (PassBudget is above
the values), the runtime's loops that wait on a `Wake`, the end of a lane
(since db3a8a4f the drop of its last sender, `LaneSender::drop`, sets
`has_items` and signals the consumer: MWake does not model it, and the
fixture keeps a third sender until after `Final`, so that no producer's
drop ends the lane inside the run); MReactorWake (the
per-thread hold and its debt, the owner's mark in `dirty`, the poll's
re-check) and MLaneOwed (both send
attempts) have no trace check.

## Correspondence

| Model action | Module | Code | Replay |
| - | - | - | - |
| `ProducerPublish` | `MWake`, `MReactorWake` | `Signalled::try_send` before its `wake` (`wake.rs`); the enqueue of `ConnCore::try_send_outgoing` before its `notify` (`net.rs`) | `no_published_item_waits_for_the_timeout` (`wake.rs`), a stress run; `a_publication_is_delivered_without_waiting_for_a_timer` (`tests/reactor_wake.rs`) on the executable |
| `ProducerSwap` | `MWake`, `MReactorWake` | `pending.swap(true)` in `Wake::wake`; `dirty.load()` and the decision on a marked link in `Link::notify` | `a_signal_raised_before_the_wait_is_consumed_without_waiting` (two signals, one consumed); `a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline` (two notifications, at most two turns); `a_run_asked_under_another_threads_hold_does_not_absorb_a_signal` (another producer's held mark) |
| `ProducerCas` | `MReactorWake` | `dirty.compare_exchange(0, mark)` in `Link::notify`, the mark from `HOLDING` and `thread_mark` | `a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline`; `a_run_asked_under_another_threads_hold_does_not_absorb_a_signal` (the holder's mark) |
| `ProducerNotify` | `MWake` | lock, `notify_one`, unlock in `Wake::wake` | `a_signal_from_another_thread_ends_the_wait_early` |
| `ProducerLate` | `MWake` | None: only the mutant `WakeBeforePublish` reaches it | No deterministic replay: the counterexample needs a chosen thread schedule |
| `ConsumerPass` | `MWake` | `runtime.turn()`, the `progress` counter and `Runtime::after_pass` (with `Runtime::settled`) in `run_inner`; the request lanes of the worker loop in `writer.rs` | `no_published_item_waits_for_the_timeout`; the guard of the settled wait: `a_peer_cut_short_by_the_lane_budget_is_served_before_a_wait` and `a_message_expiry_page_left_eligible_is_started_before_a_wait` (`runtime_tests/settled_wait.rs`) |
| `ConsumerClear` | `MWake` | None: only the mutant `ClearAfterPass` reaches it (`Wake::take` exists and is not called by the loops) | No deterministic replay |
| `ConsumerLock`, `ConsumerCheck` | `MWake` | `lock.lock()` and `pending.swap(false)` in `Wake::wait` | `a_signal_raised_before_the_wait_is_consumed_without_waiting` |
| `ConsumerRelock` | `MWake` | The return of `ready.wait_timeout` in `Wake::wait` | `a_signal_from_another_thread_ends_the_wait_early` |
| `ProducerHold` | `MReactorWake` | `Reactors::hold`: the thread-local `HOLDING` set to the pool (released: `held.store(true)`); `hold_wakes` of `net.rs`, called by `Runtime::turn` and `DeliveryShardWorker::pass` | `a_held_wake_up_is_given_when_the_hold_ends`; `a_hold_of_another_thread_does_not_defer_a_signal` (`net/reactor.rs`) |
| `ProducerPreload` | `MReactorWake` | None: only the mutant `CheckBeforePush` reaches it | No deterministic replay |
| `ProducerPush`, `ProducerOwe`, `ProducerReadHeld` | `MReactorWake` | `Link::ask_run`, `Shared::send`: push under the queue lock, `owing.store(true)`, `HOLDING.get() != self.pool` (released: `held.load()`) | `a_held_wake_up_is_given_when_the_hold_ends`: a notification under a hold; `a_hold_of_another_thread_does_not_defer_a_signal`: a send that holds nothing while another thread holds; the lost-message interleavings have no deterministic replay |
| `ProducerRelease` | `MReactorWake` | The drop of the guard of `Reactors::hold` (`Held`): `HOLDING` restored (released: `held.store(false)`), then `Shared::release`, which kicks | `a_held_wake_up_is_given_when_the_hold_ends`; no holder waits before its release: `an_idle_shard_waits_without_holding_the_reactors_wake_ups` (`hold-kept-liveness` is the earlier behaviour) |
| `ProducerKick`, `ProducerLoad`, `ProducerWake` | `MReactorWake` | `Shared::kick`: `owing.swap(false)`, `sleeping.load()`, `waker.wake()` | `a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline`; `a_held_wake_up_is_given_when_the_hold_ends` |
| `ProducerUnhold` | `MReactorWake` | None: only the mutant `DebtReadBeforeRelease` of the released `global` hold reaches it | No deterministic replay: it needs a second sending thread |
| `ReactorTake`, `ReactorHandle` | `MReactorWake` | `Shared::take` and the `Message::Run` arm of `run` | `a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline` |
| `ReactorRun` | `MReactorWake` | The `ready` loop of `run` and `Driven::turn` | `a_task_runs_on_readiness_and_rests_between_events` |
| `ReactorLateClear` | `MReactorWake` | None: only the mutant `ClearDirtyAfterRun` reaches it | No deterministic replay |
| `ReactorSleep`, `ReactorRecheck`, `ReactorPoll`, `ReactorAwake` | `MReactorWake` | `Shared::sleep`: `sleeping.store(true)`, `pending`, `poll.poll`, `sleeping.store(false)` | `a_task_runs_on_readiness_and_rests_between_events` (an idle task is not run); `an_idle_broker_rests` (`tests/reactor_wake.rs`) on the executable |
| `TaskProduce` | `MLaneOwed` | The packets framed by one input turn, handed to `ConnCore::push_incoming_batch`; the reports of one turn, handed to `ConnCore::flush_reports` | `input_saturation_is_backpressure_and_loses_no_packet` (`net.rs`) |
| `TaskRun` | `MLaneOwed` | `Message::Run` after `Link::consumed` or `Connection::close`, or the tick of a task that reported `waiting`; `ConnCore::is_cancelled` at the start of the turn | `a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline`: a task that reported a deadline is run at it without an event (the tick of the model, since 4a776e2e a deadline); `consumed` runs the task only after `owe`. `cancellation_ends_idle_and_partial_socket_tasks` (`net.rs`) |
| `TaskTry1`, `TaskOwe`, `TaskTry2` | `MLaneOwed` | The two attempts around `Link::owe` in `ConnCore::push_incoming_batch`, `ConnCore::flush_held_incoming`, `ConnCore::push_incoming_one` and `ConnCore::flush_reports` | `a_borrowed_ingress_batch_keeps_capacity_for_its_unconsumed_suffix`: a packet refused twice while the core holds a borrowed batch, and taken once the batch is finished; `input_saturation_is_backpressure_and_loses_no_packet`: the lane is full, what was read is held, and every packet arrives in order once the core takes values. The lost wake-up of `SingleAttempt` has no deterministic replay |
| `DeadlineElapses` | `MLaneOwed` | `stalled_since` and `RESULT_WAIT` in `ConnCore::flush_reports`; nothing in the packet functions | `input_saturation_is_backpressure_and_loses_no_packet` shows that a packet has no bound; no test lets a receipt wait for `RESULT_WAIT` |
| `ConsumerTake`, `ConsumerConsumed` | `MLaneOwed` | `IncomingBatch::finish` (the room, then `Link::consumed`); `ConnCore::drain_written` and `ConnCore::drain_wire_progress` (the pop, then `Link::consumed`) | `a_borrowed_ingress_batch_keeps_capacity_for_its_unconsumed_suffix` (`net.rs`); `a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline` |
| `CoreCancel` | `MLaneOwed` | `Connection::close`: `cancelled` set (`ConnCore::stop` for a plain task), `link.notify()` | `cancellation_ends_idle_and_partial_socket_tasks` |
| `PeerArrive`, `PeerClose` | `MWakeHold` | Not actions of the code: a value arrives on a peer's socket, or its stream ends (EOF) | The witnesses below write to the peer socket |
| `ReactorPick` | `MWakeHold` | The return of `Loop::wait_with` or the next iteration of `run`, then `Loop::run_ready`: `pop_next`, the lazy `hold_core_wakes` on a task that may hold with another runnable behind it, the drop of the hold before a task whose `may_hold` is false, and the task's first `Driven::turn` | `core_wake_end_of_pass_coalesces_two_connections_into_one_wake`; `core_wake_flushes_before_slow_turn_runs`, `custom_clock_plain_task_does_not_deadlock_waiting_for_held_wake` (`net.rs`), `core_wake_flushes_before_tls_handshake_turn_runs` (`net/tls.rs`) |
| `ReactorEndPass` | `MWakeHold` | `drop(core_hold)` at the end of `Loop::run_ready` (`CoreWakeHold` drop, `flush_core_wakes`) | `core_wake_flushes_before_wait_with_enters_unbounded_sleep`; `core_wake_end_of_pass_coalesces_two_connections_into_one_wake` |
| `ReactorIdleSleep` | `MWakeHold` | `Loop::wait_with` after `run_ready` in `run`; test builds assert `!has_held_core_wakes()` there | `core_wake_flushes_before_wait_with_enters_unbounded_sleep` |
| `ReactorTurn`, `ReactorAfterTurn` | `MWakeHold` | A further `Driven::turn` of a plain task in the `TURNS` loop of `Loop::run_ready` (or its first, after a flush): a lane push, then the flush `if may_hold && turn == 0` before a second turn; an `Err` drops the hold before `retire` | `interrupted_plain_reads_yield_across_turns_and_flush_core_wake`; `core_wake_mid_pass_retire_and_panic_flush_before_finish_completes` |
| `ReactorMark`, `ReactorPush` | `MWakeHold` | `ConnCore::mark_active`: the swap of `activity`, then `ConnCore::buffer_core_wake` under `HOLDING_CORE_WAKES`, otherwise `ReadyQueue::push` | `core_wake_panic_unwind_flushes_and_clears_hold` (an id and a wake held, then an unheld mark that pushes and wakes at once) |
| `ReactorSwap`, `ReactorNotify` | `MWakeHold` | `Wake::wake` of an unheld `ConnCore::mark_active` | `core_wake_panic_unwind_flushes_and_clears_hold` |
| `FlushIds`, `FlushSwap`, `FlushNotify` | `MWakeHold` | `flush_core_wakes`: `ReadyQueue::push_batch` of every held id, then `Wake::wake` of each held wake | `core_wake_end_of_pass_coalesces_two_connections_into_one_wake` (two ids, one wake); `core_wake_test_visible_rest_follows_batch_flush`; the order of the push and the wake has no deterministic replay |
| `ReactorRetire`, `ReactorFinished` | `MWakeHold` | `retire`: `task.finish` publishes the terminal fact unheld, then `finished.store(true)` | `core_wake_mid_pass_retire_and_panic_flush_before_finish_completes` |
| `CoordDrainQueue` | `MWakeHold` | `ReadyQueue::drain_into` in `Runtime::connections_at` | `core_wake_end_of_pass_coalesces_two_connections_into_one_wake` (the test drains as the coordinator does) |
| `CoordTakeActivity`, `CoordDrainLane` | `MWakeHold` | `Connection::take_activity` of each listed peer, then the drain of its lanes, in `Runtime::connections_at` | No test of this model; the coordinator's loop is exercised by the runtime suites |
| `CoordCheck`, `CoordRelock` | `MWakeHold` | `Wake::wait`, as `ConsumerLock`/`ConsumerCheck`/`ConsumerRelock` of `MWake` | `a_signal_from_another_thread_ends_the_wait_early` (`wake.rs`) |
| `Quiescent` | all four | The end of a run of the model | Not an action of the code |

The sidecars list under `replays` only tests that exist in the files they
name. The interleavings that lose a wake-up are not replayed by any
deterministic test: they need a chosen schedule of two or three threads,
which the crate has no harness for. `no_published_item_waits_for_the_timeout`
and the two tests of `tests/reactor_wake.rs` observe the property on real
threads and on the executable; they would not reliably fail on a mutant.
