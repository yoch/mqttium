# The password check off the coordinator

One model of the check of a CONNECT's user name and password, made by
worker threads while the coordinator serves everything else
(`crates/mqttiumd/src/auth/pool.rs`, `auth/gate.rs`, and in `runtime.rs`
the take of a CONNECT, the drain of the verdicts, the CONNECT deadline and
the wait). It is runtime-tier evidence: a TLA+ model of the thread and queue
protocol with defective configurations, not a proof of the Rust code and
not a replacement for its tests.

| Module | Status | Question |
| - | - | - |
| `MAuthPool` | refinement | Is every check submitted for a CONNECT ended exactly once, by a verdict judged under the table in force or by the CONNECT's budget; is every verdict on the lane received by the drain without a deadline's help; does the broker's stop end while a worker waits on a full lane? |

`MWake` and `MReactorWake` (`../reactor-wake`) own the mechanics of the
signal: the swap of `pending`, the lock and the condition variable, the
Dekker pair `sleeping` / `pending` of the single owner's poll. The pool's
own lock, its condition variable and the cancel flag's orderings are the
Loom harnesses' (`auth/pool/loom_tests.rs`). They are taken as given here:
each producer step below is one atomic step on the same variables.
`MDeadlineWait` (`../ready-deadline`) owns the bound of a wait in general;
here the bound is the one deadline the check owes.

## What is modelled

A CONNECT is published to the coordinator (`Arrive`), at any time that
leaves its deadline before the clock stops. The coordinator takes it in a
pass (`Take`: `Runtime::admit_connect`, `Runtime::wait_for_credentials`,
`AuthState::submit`); the take reads the clock afresh
(`Runtime::take_connect`), so a CONNECT published during a long pass is
taken later than it arrived. With no password file the CONNECT is not
checked. Otherwise, in this order and in the same coordinator step:

1. `SourceCounts::try_take` takes a slot of its source. At `PerSource` the
   CONNECT is answered busy.
2. `Pool::submit` queues the job with the current table generation and
   the CONNECT's deadline (take + budget). At depth the jobs of connections
   that have gone are removed first; still at depth the job is refused
   (`Refused::Full`), the slot is given back and the CONNECT is answered
   busy.
3. The entry of `AuthState::waiting` is inserted. A worker can finish the
   job before this insert. That is safe only because the coordinator reads
   the gate in a later step of its own (see `mut-insert-late`).

The branches of `Take` and of `Settle` are nested IF in the code's order of
tests, so that exactly one applies.

A worker (`auth::pool::work`) dequeues a job under the pool's lock
(`WorkerPop`), then, as a step of its own, reads the job's cancel flag and
the clock (`WorkerCheck`): a job whose connection has gone or whose deadline
has passed is dropped unhashed, and NOTHING is sent. Otherwise it hashes
(`WorkerHash`). A cancel seen by the check's `stop` or by the load after it
drops the verdict. `ResultSender::send` then pushes the verdict
(`WorkerPush`), waiting while the lane is full, and wakes the coordinator
after the push: `pending.swap(true)` (`WorkerSwap`), then, on the
clear-to-set edge only, the notification (`WorkerNotify`).

A coordinator pass (`Runtime::turn_at`, `Runtime::turn_from`) reads the
clock once (`passNow`) and runs in the code's order:

- the drain, only when `AuthState::has_waiting` (`DrainGate`).
  `AuthState::settle` reads the lane one verdict at a time with
  `ResultLane::try_next` until it finds it empty (`ReadVerdict`,
  `ReadDone`): a worker waiting on a full lane pushes as soon as a verdict
  is read, and its verdict joins the same batch. Settle then judges each
  verdict (`Settle`). A verdict whose connection no longer
  waits is discarded. One from a table a reload replaced goes to
  `AuthState::retry`: decided without a hash if the reload removed the
  file, queued again under the current table, or busy if the queue is
  full. Its submission is `Pool::submit`'s, like the take's: at depth the
  jobs of connections that have gone are removed first, so a job of a
  CONNECT closed since never keeps a retry out (`repaired-retain`,
  `reach-retained-retry`, `mut-keep-cancelled-on-retry`). The others are decided, and `Runtime::drain_auth_results` uses
  each decision at once (`Runtime::connect`). Without a waiting CONNECT
  the lane is not read: a verdict of a connection that has gone stays
  there until the next drain;
- the reload (`Reload`: `Runtime::reload_if_asked`, `AuthState::install`):
  a new table generation, the file kept or removed;
- the connections (`Take`, `Expire`): the published CONNECTs are taken,
  and a CONNECT whose check is pending past its deadline, judged on the
  pass's clock, is ended (`Runtime::peer_deadline_check`: cancel flag set,
  slot given back), answered busy and closed. Before the repair
  `e04b42dc7` it was closed silently (`Runtime::close_decided`). The
  model does not tell the two apart: either is the outcome `budget`.

The pass then ends and the coordinator sleeps, in one of two modes:

- threaded (`Mode = "threaded"`, the served loop of `run_inner_with`):
  `Runtime::served_end` consumes a signal raised during the pass with
  `Wake::take_pending`, and the next pass follows (`EndPass`). Otherwise
  `Wake::wait_until` swaps `pending` under its lock, and returns if it was
  set or the bound is reached, or blocks (`Wait`). A notification
  (`WorkerNotify`) or the bound (`TimerFire`) ends the block;
- single owner (`Mode = "single"`, `serve_single_owner`, `inline_wait`,
  `Shared::sleep`): the owner stores `sleeping` (`OwnerSleep`) and reads
  `pending` (`OwnerCheck`). If it is set, the eventfd is readable or the
  bound is reached, the poll does not block; otherwise `epoll_wait` blocks
  until the eventfd that `Shared::alert` writes for a sleeping owner
  (`OwnerWoken`) or the bound (`TimerFire`). After the poll the owner
  clears `sleeping` and consumes `pending` (`OwnerPolled`), then makes its
  pass.

The bound of the wait is the earliest CONNECT deadline of a check pending,
against the live clock: `Peer::connect_at`, armed in the deadline index and
settled again by the take (`Runtime::take_connect`, `PeerDeadlines::touch`).

Instead of sleeping, the broker may stop (`Shutdown`, `StopPool = TRUE`):
the coordinator's state that holds the pool and the lane is dropped. In the
repaired order the lane's receiver goes first (`DropLane`): a worker
waiting on a full lane gets an error and returns (`WorkerPushFail`); then
`Pool::stop` sets `stopped` and clears the queue (`PoolStop`), every worker
returns at its loop's head (`WorkerExit`) and is joined (`Join`). The order
as shipped before the repair `863b07020` (`released-pool-dropped-first`)
was the field `pool: Option<(Pool<PasswordFile>, ResultLane)>` of
`AuthState` alone: the tuple drops the pool first, and `Pool::stop` joins
the workers while the receiver still lives. The repair drops the receiver,
then the pool, in `AuthState`'s `Drop`.

The lane's capacity is `MAX_DEPTH + WORKERS` and the depth is at most
`MAX_DEPTH`, so `LaneCap >= Depth + NumWorkers` is production's floor; so
is `Depth >= NumWorkers` (`depth_for`). The module assumes both. Even at
that floor the lane can fill: in one pass the coordinator can take more
CONNECTs than the queue holds while the workers empty it and push, and the
drain of that pass has already run (`reach-full-lane`). The comment of
`result_lane` that said a worker never waits at that capacity did not
hold; the repair `863b07020` corrects it.

Time is a logical clock. A job is late when `clock >= take + Span`. The
coordinator closes the CONNECT when the pass's clock `>= take + Span + 1`:
its deadline is strict, one nanosecond after the job's (`fire_instant`),
and the model widens that nanosecond to one unit. The clock runs while a
published CONNECT waits to be taken, within a horizon: a tick leaves room
for that CONNECT's deadline before `MaxClock`. A reload is a SIGHUP that
raises the request and wakes the coordinator (`ReloadRequest::raise`,
`Sighup`). Connections are numbered by generation and never reused.
Connection `c` comes from source `((c - 1) % NumSources) + 1`.

## Properties

| Property | Kind | Meaning |
| - | - | - |
| `PerSourceBound` | invariant | At most `PerSource` checks pending per source. |
| `SourceCountMatchesWaiting` | invariant | `SourceCounts` holds exactly the checks waiting from each source, across submit, settle, retry and expiry. |
| `SourceCountsUnderLoad`, `SourceCountsUnderFullLoad` | invariant | The same, judged while every worker holds a job of another source and the queue holds at least `Depth - 1` of them, or is full (the two leak configurations). |
| `NoLiveEviction` | invariant | The removal at depth, at a submission or a retry, takes only jobs of gone connections: no live queued job is removed. |
| `NoBusyBesideCancelled` | invariant | A CONNECT is answered busy for a full queue, at its submission or at a retry, only when every queued job is of a live connection. |
| `NoStaleTableDecision` | invariant | No CONNECT is decided on a verdict computed under a table that is no longer in force when the decision is used. |
| `NeverTwoOutcomes` | invariant | A check gets at most one outcome: decided, decided without a hash, busy (source, full queue, full queue at a retry), or ended by its budget. |
| `NeverNoOutcome` | invariant | Before the stop, a waiting CONNECT has exactly one thing on its way to its outcome (its job queued or held by a worker, its verdict unpushed, on the lane or read by settle), or none because its job was dropped as late. In that case its deadline, which ends the CONNECT, has been reached by the job's. |
| `NoLostWakeup` | invariant | Blocked, the coordinator never has a verdict of a waiting CONNECT on the lane without a signal on its way: a worker about to set `pending`, one notifying, or the eventfd written. |
| `QuietAuthProgress` | temporal, `FairSpec` | Every check submitted ends, with no outside event: weak fairness of each worker, of the coordinator, of the wait's bound and of time; nothing is assumed of new CONNECTs, SIGHUPs or a stop. |
| `VerdictReceived` | temporal, `FairNoTime`, `FreezeBeforeExpiry` | Every verdict of job `<<c, g>>` on the lane while its CONNECT waits is received by settle (`takenVerdict[c] >= g`, written only by `Settle`). Time stops strictly before the job's deadline, so the CONNECT cannot expire: an expiry cannot discharge it, nor can a verdict left on the lane. |

The deadlock check is part of every repaired configuration: a state
without a step that is not `Terminal` (the broker stopped with every worker
returned, or nothing owed at `MaxClock`, a worker possibly waiting on a
full lane of verdicts of gone connections) is reported. In
`repaired-bounded-lane` it is what proves that the stop ends.

Weak fairness of a worker is an assumption about the scheduler: it holds
only while the worker's thread keeps running. A worker that is not
scheduled after its push leaves its notification for later, and the
verdict waits for it or for the bound.

## Lost wake-ups, late decisions, verdicts left behind

In the implementation's order a lost wake-up is impossible, in both modes:
`NoLostWakeup` holds at every state, and `VerdictReceived` holds with time
stopped before every deadline, so no verdict depends on the budget to be
read.

In the defective variants that lose the wake-up (`mut-wake-before-push`,
`mut-no-wake`), `QuietAuthProgress` still holds: the CONNECT deadline
bounds the loss. The CONNECT is NOT closed at its deadline in that case.
The bound's pass drains the lane before it judges the deadlines
(`runtime.rs`: `drain_auth_results` comes before `connections_at` in
`turn_from`), so the verdict already on the lane is received and the
CONNECT is decided, late: in the pass the bound began, on a clock past its
deadline (`mut-no-wake-late-decision`, whose witness asks for a verdict
pushed before the CONNECT deadline, so that the delay is the wake's and
not a late push's). A lost wake-up shows in the
product as an answer that comes at the deadline instead of at once.

The repaired order reaches both a late decision and a timer's late
decision as well (`reach-late-decision`, `reach-timer-late-decision`): a
verdict pushed while the pass that follows is already overdue, or the bound
beating a pending notification. Both are classified, not defects: the
decision is the verdict's, under the table in force.

A CONNECT is ended by its budget without a decision only when no verdict
of its job is on the lane at the drain of the pass that judges it: its job
was dropped as late, it is still queued, hashed, or waiting on a full lane,
it was queued again by a retry, or its verdict was pushed after that
pass's drain. The last case leaves the verdict on the lane after the
CONNECT has gone: a cancellation between publication and drain
(`reach-cancel-after-push`, whose witness is recorded at the close: the
verdict was on the lane when its CONNECT was closed), discarded by the
next drain, or left there while nothing waits (`reach-lingering`).

What the model proves about a job that gets no verdict: the code sends
nothing for a job dropped as late (`work` only counts it in `dropped`). The
CONNECT's wait is ended by its own deadline (`Runtime::peer_deadline_check`).
The job's deadline is the CONNECT's minus one nanosecond: a job is dropped
as late at most one nanosecond before the deadline that ends the wait
(`fire_instant`), which the model widens to one unit, so a dropped job's
CONNECT waits at most one unit more, with nothing on its way.
`NeverNoOutcome` states this (a CONNECT with nothing on its way has
reached its job's deadline), and `QuietAuthProgress` holds because the
coordinator's wait is bounded by the CONNECT deadline. Without the bound
(`mut-late-drop-no-budget`: the deadline left out of the wait, the check
in the pass kept) the check never ends.

## Configurations

All configurations keep two workers and a depth of two, except those of
the profiles `lane`, `retain`, `contend` and `contendP`: one worker, depth
one, a lane of two. They keep the floor relations (depth at least the
workers, a lane of depth plus workers) but sit below production's depth
and worker count. For `lane` these are the fewest CONNECTs that fill the
lane; two workers pushing on one lane are the Loom harness
`loom_auth_verdict_lane_of_two_workers_never_loses_wake`. For `retain`
they are the shape the eviction of a closed CONNECT's job on retry is
model-checked at: depth one, one worker. A live job queued beside it at
the production depth is not model-checked here (a run at two workers and
depth two did not finish within twenty minutes). That case is the runtime
replay
`runtime_tests/check_retry_order.rs::a_retry_takes_the_place_of_a_closed_connects_requeued_job`
(being integrated): a closed CONNECT's requeued job and a live one fill
the queue, and the retry takes the closed one's place. `NoLiveEviction` checks, in every repaired
configuration, that an eviction removes only jobs of gone connections.
For `contend`
they are the fewest with which a retry after a reload meets another
CONNECT holding the worker, the queue place or the lane under a temporal
check. `PerSource` is
one or two, below production's four: the bound is the same branch at any
value. Profiles:

| Profile | CONNECTs | Sources | `PerSource` | `Span` | `MaxClock` | SIGHUPs | Shows |
| - | - | - | - | - | - | - | - |
| sources0 | 3 | 2 (1 and 3 share one) | 1 | 1 | 0 | 1 | repaired safety, threaded: per-source refusal, reload, retry, hashless, three CONNECTs at once |
| sources01 | 3 | 2 | 1 | 1 | 0 | 0 | the same, single owner, without the reload |
| full0 | 3 | 3 | 1 | 1 | 0 | 1 | repaired safety: the queue full at a submission and at a retry |
| time | 2 | 2 | 1 | 1 | 2 | 1 | repaired safety with time: expiry, late drop, the bound, with a reload |
| time1 | 2 | 2 | 1 | 1 | 2 | 0 | the same, single owner, without the reload |
| sources | 3 | 2 | 1 | 1 | 2 | 1 | the reach configurations of the branches above, with time |
| full | 3 | 3 | 1 | 1 | 2 | 1 | the reach configurations of a full queue, with time |
| reuse | 2 | 1 | 1 | 1 | 4 | 0 | non-zero arrivals, a delayed take, a source reused after an expiry |
| progress | 2 | 1 | 2 | 1 | 2 | 0 | two checks of one source pending at once, both modes |
| prompt | 2 | 1 | 2 | 2 | 3 | 0 | the same, time frozen before every job deadline |
| progressR | 1 | 1 | 1 | 1 | 2 | 1 | one CONNECT across a reload: its retry must end, both modes |
| promptR | 1 | 1 | 1 | 2 | 3 | 1 | the same, time frozen: the verdict of the new table received |
| lane | 3 | 3 | 1 | 1 | 2 | 0 | a full lane, the stop (one worker, depth one, lane two) |
| contend | 2 | 2 | 1 | 1 | 2 | 1 | one worker, depth one: `QuietAuthProgress` with the retry contending with the other CONNECT's job |
| contendP | 2 | 2 | 1 | 2 | 3 | 1 | the same for `VerdictReceived`, time frozen |
| retain | 2 | 2 | 1 | 1 | 3 | 1 | one worker, depth one: staggered deadlines, a delayed take and a reload; a retry under a queue at depth held by a closed CONNECT's job |
| mut0 / mut1 | 1 | 1 | 1 | 1 | 2 | 0 / 1 | the shortest defective runs |
| mutprompt | 1 | 1 | 1 | 2 | 3 | 0 | the same, time frozen |
| load | 5 | 5 | 1 | 1 | 2 | 1 | a retry that fails while four other sources load the pool (time frozen) |

`MaxClock = 0` stops time: no tick, and a CONNECT may arrive without the
horizon that a running clock needs. With three CONNECTs a running clock
makes the repaired state space too large to cover with coverage counts in
a few minutes, so time is checked with two CONNECTs (`time`, `time1`,
`reuse`, `retain`, `progress`) and the three-CONNECT runs check every interleaving of
the pool, the lane, the drain and the reload at a fixed time. The reach
configurations, which stop at their first witness, keep time with three
CONNECTs.

The temporal properties are checked with two CONNECTs without a reload,
with one CONNECT across a reload, and with two CONNECTs across a reload
on one worker and one queue place (`contend`, `contendP`; their reach
witness `reach-contended-retry` shows a retry meeting the other CONNECT's
job). With the read loop, two workers, two CONNECTs and a reload under
the temporal check take more than a quarter of an hour. The safety invariants hold the two together (`time`, `retain`).

The two leak configurations search under the constraint `LoadPath`: only
the runs where connections 2 to 5 stay pending and only connection 1's
verdict reaches the lane. A constraint narrows the search and adds no
step: the violation found is one of the full specification. Under full
load (every worker held, the queue full) a retry decided without a hash is
unreachable with one listener: the verdict retried must be pushed after the
drain of the pass whose reload removed the file, no check is queued after
that reload, and before that push the pool held at most `Depth +
NumWorkers` jobs, that verdict's own included. The hashless leak is
therefore judged with every worker held and `Depth - 1` jobs queued.

"States" is the number of distinct states TLC found: the whole space for
a configuration that holds, the states explored up to the counterexample
for one that is violated. Times are those of one TLC worker, one check at a time, on a four-core
machine loaded by other work, with coverage counts for the repaired
configurations.

| Configuration | Kind | Profile, mode | Checks | Expected and reported | States | Time |
| - | - | - | - | - | - | - |
| `repaired-safety-sources` | repaired | 3 CONNECTs, 2W/D2, MaxClock 0, threaded | safety invariants | pass | 205523 | 1m10s |
| `repaired-safety-sources-single` | repaired | 3 CONNECTs, 2W/D2, MaxClock 0, single | safety invariants | pass | 17345 | 13s |
| `repaired-safety-full-retry` | repaired | 3 CONNECTs, 2W/D2, MaxClock 0, threaded | safety invariants | pass | 576705 | 3m12s |
| `repaired-safety-time` | repaired | 2 CONNECTs, 2W/D2, MaxClock 2, threaded | safety invariants | pass | 505415 | 11m26s |
| `repaired-safety-time-single` | repaired | 2 CONNECTs, 2W/D2, MaxClock 2, single | safety invariants | pass | 46493 | 15s |
| `repaired-safety-reuse` | repaired | 2 CONNECTs, 2W/D2, MaxClock 4, threaded | safety invariants | pass | 180554 | 50s |
| `repaired-progress` | repaired | 2 CONNECTs, 2W/D2, MaxClock 2, threaded | `QuietAuthProgress` | pass | 33575 | 48s |
| `repaired-progress-single` | repaired | 2 CONNECTs, 2W/D2, MaxClock 2, single | `QuietAuthProgress` | pass | 46493 | 1m08s |
| `repaired-progress-reload` | repaired | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `QuietAuthProgress` | pass | 15763 | 12s |
| `repaired-progress-reload-single` | repaired | 1 CONNECT, 2W/D2, MaxClock 2, single | `QuietAuthProgress` | pass | 22315 | 14s |
| `repaired-prompt` | repaired | 2 CONNECTs, 2W/D2, MaxClock 3, threaded | `VerdictReceived` | pass | 8032 | 13s |
| `repaired-prompt-single` | repaired | 2 CONNECTs, 2W/D2, MaxClock 3, single | `VerdictReceived` | pass | 10651 | 18s |
| `repaired-prompt-reload` | repaired | 1 CONNECT, 2W/D2, MaxClock 3, threaded | `VerdictReceived` | pass | 7485 | 15s |
| `repaired-prompt-reload-single` | repaired | 1 CONNECT, 2W/D2, MaxClock 3, single | `VerdictReceived` | pass | 10626 | 19s |
| `repaired-bounded-lane` | repaired | 3 CONNECTs, 1W/D1, MaxClock 2, threaded | safety invariants | pass | 71076 | 37s |
| `repaired-retain` | repaired | 2 CONNECTs, 1W/D1, MaxClock 3, threaded | safety invariants | pass | 443861 | 2m06s |
| `repaired-contend-progress` | repaired | 2 CONNECTs, 1W/D1, MaxClock 2, threaded | `QuietAuthProgress` | pass | 95854 | 1m42s |
| `repaired-contend-prompt` | repaired | 2 CONNECTs, 1W/D1, MaxClock 3, threaded | `VerdictReceived` | pass | 36986 | 54s |
| `repaired-contend-progress-single` | repaired | 2 CONNECTs, 1W/D1, MaxClock 2, single | `QuietAuthProgress` | pass | 140775 | 2m38s |
| `repaired-contend-prompt-single` | repaired | 2 CONNECTs, 1W/D1, MaxClock 3, single | `VerdictReceived` | pass | 52486 | 1m28s |
| `reach-contended-retry` | reach | 2 CONNECTs, 1W/D1, MaxClock 2, threaded | `NoContendedRetryWitness` | violation | 31349 | 11s |
| `reach-contended-retry-prompt` | reach | 2 CONNECTs, 1W/D1, MaxClock 3, threaded | `NoContendedRetryWitness` | violation | 13688 | 8s |
| `reach-waiting` | reach | 2 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoWaitingWitness` | violation | 16 | 1s |
| `reach-verdict-ready` | reach | 2 CONNECTs, 2W/D2, MaxClock 3, threaded | `NoVerdictReadyWitness` | violation | 119 | 1s |
| `reach-source-refusal` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoSourceRefusalWitness` | violation | 198 | 2s |
| `reach-submit-full` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoSubmitFullWitness` | violation | 388 | 3s |
| `reach-retry` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoRetryWitness` | violation | 246362 | 33s |
| `reach-retry-full` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoRetryFullWitness` | violation | 562598 | 1m38s |
| `reach-hashless` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoHashlessWitness` | violation | 118792 | 22s |
| `reach-late-drop` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoLateDropWitness` | violation | 275 | 3s |
| `reach-lingering` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoLingeringWitness` | violation | 92664 | 18s |
| `reach-reuse` | reach | 2 CONNECTs, 2W/D2, MaxClock 4, threaded | `NoPostExpiryReuseWitness` | violation | 9345 | 7s |
| `reach-delayed-take` | reach | 2 CONNECTs, 2W/D2, MaxClock 4, threaded | `NoDelayedTakeWitness` | violation | 14 | 7s |
| `reach-cancel-after-push` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoCancelAfterPushWitness` | violation | 38244 | 12s |
| `reach-late-decision` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoLateDecisionWitness` | violation | 27085 | 11s |
| `reach-timer-late-decision` | reach | 3 CONNECTs, 2W/D2, MaxClock 2, threaded | `NoTimerLateDecisionWitness` | violation | 121978 | 21s |
| `reach-retained-retry` | reach | 2 CONNECTs, 1W/D1, MaxClock 3, threaded | `NoRetainedRetryWitness` | violation | 377680 | 38s |
| `reach-full-lane` | reach | 3 CONNECTs, 1W/D1, MaxClock 2, threaded | `NoFullLaneWitness` | violation | 14472 | 4s |
| `reach-stop-on-full-lane` | reach | 3 CONNECTs, 1W/D1, MaxClock 2, threaded | `NoStopOnFullLaneWitness` | violation | 20151 | 7s |
| `released-pool-dropped-first` | released | 3 CONNECTs, 1W/D1, MaxClock 2, threaded | safety invariants | deadlock | 32074 | 3s |
| `mut-wake-before-push` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NoLostWakeup` | violation | 928 | 4s |
| `mut-wake-before-push-single` | guard | 1 CONNECT, 2W/D2, MaxClock 2, single | `NoLostWakeup` | violation | 1144 | 5s |
| `mut-wake-before-push-prompt` | guard | 1 CONNECT, 2W/D2, MaxClock 3, threaded | `VerdictReceived` | liveness | 566 | 11s |
| `mut-no-wake` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NoLostWakeup` | violation | 493 | 3s |
| `mut-no-wake-single` | guard | 1 CONNECT, 2W/D2, MaxClock 2, single | `NoLostWakeup` | violation | 647 | 3s |
| `mut-no-wake-prompt` | guard | 1 CONNECT, 2W/D2, MaxClock 3, threaded | `VerdictReceived` | liveness | 304 | 4s |
| `mut-insert-late` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NoLostWakeup` | violation | 902 | 3s |
| `mut-insert-late-prompt` | guard | 1 CONNECT, 2W/D2, MaxClock 3, threaded | `VerdictReceived` | liveness | 636 | 5s |
| `mut-late-drop-no-budget` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `QuietAuthProgress` | liveness | 1392 | 6s |
| `mut-discard-stale-verdict` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NeverNoOutcome` | violation | 8036 | 5s |
| `mut-accept-stale-generation` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NoStaleTableDecision` | violation | 8036 | 6s |
| `mut-use-after-reload` | guard | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NoStaleTableDecision` | violation | 5133 | 5s |
| `mut-leak-source-on-retry-hashless` | guard | 5 CONNECTs, 2W/D2, MaxClock 2, threaded | `SourceCountsUnderLoad` (LoadPath) | violation | 261640 | 42s |
| `mut-leak-source-on-retry-full` | guard | 5 CONNECTs, 2W/D2, MaxClock 2, threaded | `SourceCountsUnderFullLoad` (LoadPath) | violation | 291740 | 48s |
| `mut-keep-cancelled-on-retry` | guard | 2 CONNECTs, 1W/D1, MaxClock 3, threaded | `NoBusyBesideCancelled` | violation | 377680 | 41s |
| `mut-wake-before-push-progress` | comparison | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `QuietAuthProgress` | pass | 1311 | 8s |
| `mut-no-wake-progress` | comparison | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `QuietAuthProgress` | pass | 710 | 5s |
| `mut-no-wake-late-decision` | comparison | 1 CONNECT, 2W/D2, MaxClock 2, threaded | `NoOnTimeTimerLateDecisionWitness` | violation | 676 | 2s |

## Counterexamples

Each line is a step and the variables it changed.

`mut-wake-before-push`: a pass consumes the wake, sees an empty lane and
sleeps; the push comes after.

```
Arrive          conn=sent, pending=TRUE
DrainGate, Reload
Take            conn=waiting, queue=<<[c1,g1]>>, waiting={1}, held=<<1>>
WorkerPop, WorkerCheck, WorkerHash   worker at "wake" (before its push)
WorkerSwap      pending already set: coalesced; worker at "push"
ConnsDone, EndPass   pending=FALSE, another pass
DrainGate       a CONNECT waits: settle reads the lane (empty)
WorkerPush      lane=<<[c1,g1]>>, worker idle
SettleDone, Reload, ConnsDone, EndPass (nothing pending)
Wait            blocked, the verdict on the lane, no signal on its way
```

`mut-no-wake`: the worker pushes and goes idle; the pass ends with nothing
pending and `Wait` blocks with the verdict on the lane. The single-owner
traces end the same way in `OwnerCheck` (`blocked`).

`mut-no-wake-late-decision` (22 states): `Take` at clock 0, the worker
pops and checks the job, `Tick`, the worker hashes and pushes at clock 1,
before the CONNECT deadline, without a wake; `Tick`; the pass ends with
nothing pending and `Wait` finds its bound reached (clock 2, the CONNECT's
deadline 1): the pass it begins runs
`DrainGate` first, and `Settle` decides the CONNECT on its verdict, late,
before `Expire` could run. With the clock read before the push, the same
ends in `TimerFire` from `blocked`.

`mut-insert-late`: `Take` queues the job, its entry owed; the worker
pushes and signals; `EndPass` consumes the signal; `DrainGate` finds
`waiting` empty and does not read the lane; the entry is inserted in
that pass, which cannot end before it does (`ConnsDone`); the next
`Wait` blocks with the verdict on the lane. The variant only moves the
insert after the gate: it never leaves an entry out.

`mut-late-drop-no-budget`: `Take` at clock 0; `Tick` to 1; the worker pops
and drops the late job; `Wait` blocks without a bound, and nothing ends the
wait or the check (stuttering).

`mut-discard-stale-verdict`, `mut-accept-stale-generation`: `Take`, the
worker hashes under table 1, a SIGHUP comes after the pass's reload, the
worker pushes after the next pass's gate; that pass reloads (table 2);
the next `DrainGate` reads the verdict of table 1 and `Settle` discards it
with its CONNECT still waiting (`NeverNoOutcome`), or decides on it
(`staleUse`).

`mut-use-after-reload`: the SIGHUP comes while the pass takes the CONNECT;
`Settle` decides on the verdict of table 1 and keeps the decision; the
`Reload` of the same pass installs table 2; the decision is then used.

`mut-leak-source-on-retry-hashless` (28 states): connections 1 and 2 are
queued and popped by the two workers, 3 and 4 queued; the SIGHUP removing
the file comes after the pass; worker 1 pushes connection 1's verdict after the next
pass's gate, that pass reloads, worker 1 pops connection 3; the next drain
reads connection 1's verdict of table 1 and `retry` decides it without a
hash with both workers holding connections 2 and 3 and connection 4
queued: the slot of connection 1's source is kept (`held` 1 for a source
with nothing waiting).

`mut-leak-source-on-retry-full` (30 states): the same with a SIGHUP that
keeps the file, and a fifth CONNECT; after the reload connection 5 is queued under table 2; the
next drain reads connection 1's verdict of table 1 while workers hold
connections 3 and 2 and the queue holds 4 and 5: `retry` finds the queue
full and answers busy, keeping the slot.

`mut-keep-cancelled-on-retry` (41 states; `reach-retained-retry` is the
same run in the repaired order, where the retry is queued): connection 1
is taken at clock 0 and its job hashed under table 1; after a tick
connection 2 is taken; the SIGHUP that keeps the file comes; connection
1's verdict is pushed and retried under table 2 (queued again, its
deadline kept); the worker hashes connection 2's job under table 1; after
another tick the pass closes connection 1 at its budget, its retried job
still queued; the next drain reads connection 2's verdict of table 1 and
retries it under a queue at depth held only by that job: removed, the
retry is queued; without the removal it is answered busy.

`released-pool-dropped-first`: connections 1, 2, 3 are taken in one pass
while the worker pops, hashes and pushes 1 and 2 (lane full) and pops and
hashes 3; it waits on the full lane. The broker stops: `PoolStop` sets
`stopped`, `Join` waits for a worker that waits for a receiver the
coordinator drops only after the join: no step is left.

## Replays

The sidecar names the evidence of each configuration. In short:

- the repaired order: `verdicts_name_connection_and_table`,
  `expired_jobs_dropped_unhashed` (a late or cancelled job is dropped and
  sends nothing), `full_queue_answers_busy`, `per_source_cap`,
  `a_cancelled_check_stops_while_running` (`auth/pool/tests.rs`);
  `per_source_bound_answers_busy` and
  `a_flood_of_costly_connects_does_not_starve_a_good_one`
  (`tests/credentials_wire.rs`, the served loop end to end);
- `mut-accept-stale-generation` and `mut-discard-stale-verdict`:
  `reconcile_a_password_changed_by_a_second_reload_is_not_admitted_by_the_first_ones_check`
  and `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table`
  (`runtime_tests/reconcile_schedules.rs`) fail under either: the old
  password is admitted, or no CONNACK comes before the budget;
  `reconcile_hash_in_flight_across_sighup_retry_hold_busy` runs the retry
  queued again;
- the parts of `mut-late-drop-no-budget` that turns can show, not the
  served wait: `a_password_check_runs_on_the_take_clock`
  (`runtime_tests/connect_take_budget.rs`, the CONNECT deadline ends a
  CONNECT whose check is pending, one nanosecond after the job's deadline,
  driving `connections_at` without a sleep) and
  `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again`
  (`runtime_tests/connect_take_settle.rs`, the deadline index settled at
  the take);
- the signal the model assumes: `a_signal_raised_before_the_wait_is_consumed_without_waiting`
  (`wake.rs`, model `MWake`).

- the busy answer at the budget: `a_password_check_past_its_budget_is_answered_busy_then_closed`
  (`runtime_tests/check_deadline_busy.rs`: the workers hold the jobs past
  the deadline; one nanosecond after the budget each client reads busy);
- the submission half of `mut-keep-cancelled-on-retry`:
  `a_flood_of_costly_connects_does_not_starve_a_good_one`
  (`tests/credentials_wire.rs`: the jobs of closed clients make room for
  a good CONNECT at its submission);
- `mut-use-after-reload`: `a_verdict_and_a_reload_of_one_pass_decide_under_the_table_in_force_at_use`,
  and `mut-leak-source-on-retry-hashless`:
  `a_retry_decided_without_a_hash_gives_back_its_sources_slot`
  (`runtime_tests/check_retry_order.rs`; the latter without the load of the
  model's trace);
- `released-pool-dropped-first`: `a_full_verdict_lane_does_not_hold_the_pools_stop`
  (`runtime_tests/check_pool_shutdown.rs`, the real `sync_channel` and
  joins), and the Loom harnesses `loom_auth_pool_stop_with_a_full_lane_drops_the_lane_first`
  and `loom_auth_pool_stop_with_a_full_lane_pool_first_mutant_fails`;
  `orphaned_verdicts_and_a_wave_fill_the_lane_until_the_next_read` fills
  the lane on the product's paths (`reach-full-lane`);
- `mut-wake-before-push` and `mut-no-wake`: the Loom harnesses
  `loom_auth_verdict_lane_wake_before_push_mutant_fails`,
  `loom_auth_verdict_lane_never_loses_wake` and
  `loom_auth_verdict_lane_without_fence_mutant_fails`
  (`auth/pool/loom_tests.rs`); the cancel between the hash and the push is
  `loom_auth_cancel_after_the_hash_never_decides`.

No test replays these yet; the schedule a test must force:

- `mut-insert-late`: the waiting entry written a pass after its job, the
  verdict pushed and signalled in between, the signal consumed by
  `Runtime::served_end`, the next gate finding nothing waiting, the wait
  blocking with the verdict on the lane;
- `mut-leak-source-on-retry-full`: both workers held and the queue full
  when a verdict of a replaced table is retried; then `SourceCounts` read;
- `mut-late-drop-no-budget` in the served loop, both serving modes: a job
  dropped unhashed as late, no other wake-up, the coordinator asleep; the
  CONNECT answered busy and closed on the wait's bound alone;
- `mut-keep-cancelled-on-retry`: a CONNECT hashed under table 1, a SIGHUP
  that keeps the file, the queue at depth held by the job of a CONNECT
  closed since, then the drain that retries the first: it is queued again
  and decided, not answered busy;
- the lost wake-ups in the served loop itself (the runtime tests drive the
  coordinator by turns and never sleep on its `Wake`; the Loom harnesses
  above cover the lane and the signal), and the single-owner sleep.

`tests/client_id_busy_wire.rs` pins what comes before the submission (the
ClientID's own rules judged before a check is queued), which the model
does not contain.

## Left out

The cryptography and its calibration (`passwd.rs`, `depth_for`). The
queue's depth recomputed by a reload (`Pool::set_depth`; jobs already
queued stay). Several listeners: a reload changes one file here, so a
retry decided without a hash never meets a pool filled by checks of
another listener. The ClientID rules before the submission. A client's own
close, which is the same `forget` as `Expire` without time: a job of a
closed CONNECT behind a retry needs the staggered deadlines of
`repaired-retain` here (a CONNECT taken after another, the first retried
and closed at its budget while its job is queued again behind the
second). What a
decision does after it is used: the hold of a CONNECT by a reload under
way and its judgement by the next reload are `MPolicyReload`'s. The
acceptance part of the CONNECT deadline and the read deferral are
`MReadDeferral`'s. The mutex and condition variable of `Wake` and of the
pool, `Pool::stop`'s notification and the memory orderings are `MWake`'s
and the Loom harnesses'; the actual `sync_channel` receiver drop and the
thread joins are the runtime teardown test's.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/auth-pool --list
python ../tools/formal/run_tlc.py --models-dir models/auth-pool
```

The runner turns coverage on for the repaired configurations and refuses
one in which an action fires no step without being listed in its
`disabled_actions`; `InsertWaiting` and `UseDecision` exist only in a
defective variant and must not fire in a repaired one. With coverage the
whole set takes about half an hour of one TLC worker on a loaded
four-core machine; every configuration takes less than four minutes of
TLC time (`repaired-safety-time`'s 11 minutes include a suspension by
another job).

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Arrive` | a transport publishes a CONNECT to the coordinator, then signals (single owner: the socket's readiness ends the poll; the model raises the same signal) | `per_source_bound_answers_busy` |
| `Sighup` | `ReloadRequest::raise`, then the coordinator's `Wake::wake` | `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table` |
| `Tick` | time | none |
| `WorkerPop` | `auth::pool::work`: `jobs.pop_front()` under the queue's lock, `stopped` read first | Loom: `loom_auth_pool_stop_wakes_waiting_worker` |
| `WorkerCheck` | `auth::pool::work`: the cancel flag, then `now >= job.deadline`: dropped unhashed, nothing sent | `expired_jobs_dropped_unhashed` |
| `WorkerHash` | `Verifier::check` with its `stop`, then the cancel load after it | `a_cancelled_check_stops_while_running` |
| `WorkerPush` | `ResultSender::send`: `sender.send(verdict)`, waiting while the lane is full | `verdicts_name_connection_and_table` |
| `WorkerPushFail` | `ResultSender::send` after the receiver dropped: `work` returns | `a_full_verdict_lane_does_not_hold_the_pools_stop` |
| `WorkerSwap` | `Wake::wake`: `pending.swap(true)` | `a_signal_raised_before_the_wait_is_consumed_without_waiting` (model MWake) |
| `WorkerNotify` | `Wake::wake`: lock, `notify_one`; single owner: `Shared::alert` | none: no replay of the interleaving |
| `WorkerExit` | `auth::pool::work`: the loop's head finds `stopped` and returns | Loom: `loom_auth_pool_stop_wakes_waiting_worker` |
| `DrainGate` | `Runtime::turn_from`: `AuthState::has_waiting`, then `AuthState::settle` | `reconcile_hash_in_flight_across_sighup_retry_hold_busy` |
| `ReadVerdict` | `AuthState::settle`: one `ResultLane::try_next` that returns a verdict | `orphaned_verdicts_and_a_wave_fill_the_lane_until_the_next_read` |
| `ReadDone` | `AuthState::settle`: `try_next` finds the lane empty | none |
| `Settle` | `AuthState::settle`, `AuthState::retry`, `SourceCounts::release`, `Runtime::drain_auth_results`, `Runtime::end_authenticating`, `Runtime::connect` | `reconcile_a_password_changed_by_a_second_reload_is_not_admitted_by_the_first_ones_check`, `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table` |
| `SettleDone` | the end of `Runtime::drain_auth_results` | none |
| `Reload` | `Runtime::reload_if_asked`, `AuthState::install` | `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table` |
| `Take` | `Runtime::admit_connect`, `Runtime::wait_for_credentials`, `Runtime::take_connect`, `AuthState::submit`, `SourceCounts::try_take`, `Pool::submit` | `per_source_bound_answers_busy`, `full_queue_answers_busy`, `per_source_cap` |
| `Expire` | `Runtime::connections_at` on the pass's `now`, `Runtime::peer_deadline_check` (`connect_deadline`), `Runtime::close_decided`, the busy answer (`Runtime::connect_refusal`), then the close | `a_password_check_past_its_budget_is_answered_busy_then_closed`, `a_password_check_runs_on_the_take_clock` |
| `InsertWaiting` | defective variant only: the entry of `AuthState::waiting` inserted in the pass after its job's, before that pass ends | none: no implementation |
| `UseDecision` | defective variant only: a decision kept past the reload of the pass | none: no implementation |
| `ConnsDone` | the end of the pass's connection visits | none |
| `EndPass` | `Runtime::served_end` (`Wake::take_pending`); single owner: `owner_step_end` | none: no replay of the interleaving |
| `Wait` | `Wake::wait_until`: `pending.swap(false)` under the lock, `wait_left`, block | `a_signal_raised_before_the_wait_is_consumed_without_waiting` (model MWake) |
| `OwnerSleep` | `Shared::sleep`: `sleeping.store(true)` | none: no replay of the interleaving |
| `OwnerCheck` | `Shared::sleep`: `also()` reads `Wake::is_pending`, the timeout, `poll` | none: no replay of the interleaving |
| `OwnerWoken` | `epoll_wait` returns for the eventfd `Shared::alert` wrote | none: no replay of the interleaving |
| `OwnerPolled` | `sleeping.store(false)`, then `Wake::take_pending` in `inline_wait` | none: no replay of the interleaving |
| `TimerFire` | the bound of the wait, `Peer::connect_at` through the deadline index (`PeerDeadlines::touch` at the take) | `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `Shutdown` | the coordinator leaves its loop and its state, `AuthState` with it, is dropped | `a_full_verdict_lane_does_not_hold_the_pools_stop` |
| `DropLane` | the drop of `ResultLane` (its `sync_channel` receiver) | `a_full_verdict_lane_does_not_hold_the_pools_stop` |
| `PoolStop` | `Pool::stop`: `stopped` set, the queue cleared, `notify_all` | Loom: `loom_auth_pool_stop_while_a_job_runs` |
| `Join` | `Pool::stop`: `handle.join()` of each worker | Loom: `loom_auth_pool_stop_while_a_job_runs` |
| `Quiescent` | the end of a run: nothing owed | none |
