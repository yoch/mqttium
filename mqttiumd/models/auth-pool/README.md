# The password check off the coordinator

One model of the check of a CONNECT's user name and password, made by
worker threads while the coordinator serves everything else
(`crates/mqttiumd/src/auth/pool.rs`, `auth/gate.rs`, and in `runtime.rs`
the take of a CONNECT, the drain of the verdicts and the CONNECT deadline).
It is runtime-tier evidence: a TLA+ model of the thread and queue protocol
with defective configurations, not a proof of the Rust code and not a
replacement for its tests.

| Module | Status | Question |
| - | - | - |
| `MAuthPool` | refinement | Is every check submitted for a CONNECT ended exactly once, by a verdict judged under the table in force or by the CONNECT's budget, with no verdict left waiting for a deadline while the coordinator sleeps? |

`MWake` and `MReactorWake` (`../reactor-wake`) own the mechanics of the
signal: the swap of `pending`, the lock and the condition variable, the
Dekker pair `sleeping` / `pending` of the single owner's poll. They are
taken as given here: each producer step below is one atomic step on the
same variables. `MDeadlineWait` (`../ready-deadline`) owns the bound of a
wait in general; here the bound is the one deadline the check owes.

## What is modelled

A CONNECT is published to the coordinator (`Arrive`). The coordinator takes
it in a pass (`Take`: `Runtime::admit_connect`,
`Runtime::wait_for_credentials`, `AuthState::submit`). With no password file
the CONNECT is not checked. Otherwise, in this order and in the same
coordinator step:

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

A worker (`auth::pool::work`, `WorkerTake`) pops a job. It drops the job
unhashed if its cancel flag is set or `now >= job.deadline`, and then sends
NOTHING. Otherwise it hashes (`WorkerHash`). A cancel seen by the check's
`stop` or by the load after it drops the verdict. `ResultSender::send`
then pushes the verdict (`WorkerPush`) and wakes the coordinator after the
push: `pending.swap(true)` (`WorkerSwap`), then, on the clear-to-set edge
only, the notification (`WorkerNotify`).

A coordinator pass (`Runtime::turn_from`) runs in the code's order:

- the drain, only when `AuthState::has_waiting` (`DrainGate`).
  `AuthState::settle` reads the whole lane with `ResultLane::try_next` and
  then judges each verdict (`Settle`). A verdict whose connection no longer
  waits is discarded. One from a table a reload replaced goes to
  `AuthState::retry`: decided without a hash if the reload removed the
  file, queued again under the current table, or busy if the queue is
  full. The others are decided, and `Runtime::drain_auth_results` uses
  each decision at once (`Runtime::connect`). Without a waiting CONNECT
  the lane is not read: a verdict of a connection that has gone stays
  there until the next drain;
- the reload (`Reload`: `Runtime::reload_if_asked`, `AuthState::install`):
  a new table generation, the file kept or removed;
- the connections (`Take`, `Expire`): the published CONNECTs are taken,
  and a CONNECT whose check is pending past its deadline is closed
  (`Runtime::peer_deadline_check`, `close_decided`, `AuthState::forget`:
  cancel flag set, slot given back).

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

The bound of the wait is the earliest CONNECT deadline of a check pending:
`Peer::connect_at`, armed in the deadline index and settled again by the
take (`Runtime::take_connect`, `PeerDeadlines::touch`).

Time is a logical clock. A job is late when `clock >= take + Span`. The
coordinator closes the CONNECT when `clock >= take + Span + 1`: its
deadline is strict, one nanosecond after the job's (`fire_instant`), and the
model widens that nanosecond to one unit. Time does not pass while a
published CONNECT waits to be taken, so every take happens at
`MaxClock - Span - 1` at the latest and every deadline is reachable before
the clock stops. A reload is a SIGHUP that raises the request and wakes the
coordinator (`ReloadRequest::raise`, `Sighup`). Connections are numbered by
generation and never reused. Connection `c` comes from source
`((c - 1) % NumSources) + 1`.

## Properties

| Property | Kind | Meaning |
| - | - | - |
| `PerSourceBound` | invariant | At most `PerSource` checks pending per source. |
| `SourceCountMatchesWaiting` | invariant | `SourceCounts` holds exactly the checks waiting from each source, across submit, settle, retry and forget. |
| `NoStaleTableDecision` | invariant | No CONNECT is decided on a verdict computed under a table that is no longer in force when the decision is used. |
| `NeverTwoOutcomes` | invariant | A check gets at most one outcome: decided, decided without a hash, busy, or closed by its budget. |
| `NeverNoOutcome` | invariant | A waiting CONNECT has exactly one thing on its way to its outcome (its job queued or hashed, its verdict unpushed, on the lane or read by settle), or none because its job was dropped as late. In that case its deadline, which closes the CONNECT, has been reached by the job's. |
| `NoLostWakeup` | invariant | Blocked, the coordinator never has a verdict of a waiting CONNECT on the lane without a signal on its way: a worker about to set `pending`, one notifying, or the eventfd written. |
| `QuietAuthProgress` | temporal, `FairSpec` | Every check submitted ends, with no outside event: weak fairness of each worker, of the coordinator, of the wait's bound and of time; nothing is assumed of new CONNECTs or SIGHUPs. |
| `VerdictTaken` | temporal, `FairNoTime` | A verdict of a waiting CONNECT on the lane is taken (read by settle) without the help of any deadline: the same fairness without time. |

What the model proves about a lost wake-up: in the implementation's order
it is impossible, in both modes. `NoLostWakeup` holds at every state, and
`VerdictTaken` holds even in behaviours where time stops, so no verdict
ever depends on the budget to be read. It is not merely bounded by the
budget. In the defective variants that lose the wake-up (`mut-wake-before-push`,
`mut-no-wake`), `QuietAuthProgress` still holds: the CONNECT deadline
bounds the loss. The client is then closed at its budget instead of being
answered. A lost wake-up would therefore show in the product as a CONNECT
closed silently at its deadline, not as a late verdict.

What the model proves about a job that gets no verdict: the code sends
nothing for a job dropped as late (`work` only counts it in `dropped`). The
CONNECT's wait is ended by its own deadline: `Runtime::peer_deadline_check`
closes it silently (`close_decided` with `connect_deadline`; only a CONNECT
held by a reload is answered busy, `reload_busy`). Because the job's
deadline is the CONNECT's minus one nanosecond, a job can be dropped as late
only once the deadline that ends the wait is reached. `NeverNoOutcome`
states this, and `QuietAuthProgress` holds because the coordinator's wait
is bounded by that deadline. Without the bound (`mut-late-drop-no-budget`)
the check never ends.

## Configurations

Constants of the repaired safety and witness configurations: three
CONNECTs (connections 1 and 3 share source 1), two sources, two workers,
`PerSource` 1, depth 1, `Span` 1, `MaxClock` 2, one SIGHUP. The temporal
repaired configurations take two CONNECTs, from two sources, so two checks
are pending at once. Three CONNECTs make the progress check about twenty
times slower than safety, and the per-source refusal is covered by the
safety runs. The defective configurations take one CONNECT and one worker,
and one SIGHUP where a reload is needed: the shortest counterexample.
"States" is the number of distinct states TLC found: the whole space for
a configuration that holds, the states explored up to the counterexample
for one that is violated.

| Configuration | Expected | States | What it shows |
| - | - | - | - |
| `repaired-safety` | `TypeOK`, `PerSourceBound`, `SourceCountMatchesWaiting`, `NoStaleTableDecision`, `NeverTwoOutcomes`, `NeverNoOutcome`, `NoLostWakeup` hold | 628,434 | the implementation's order, threaded |
| `repaired-safety-single` | the same hold | 930,539 | the same, single owner |
| `repaired-progress` | `QuietAuthProgress` holds | 122,287 | every check ends, threaded |
| `repaired-progress-single` | `QuietAuthProgress` holds | 179,810 | the same, single owner |
| `repaired-prompt` | `VerdictTaken` holds | 122,287 | no verdict waits for time, threaded |
| `repaired-prompt-single` | `VerdictTaken` holds | 179,810 | the same, single owner |
| `reach-retry` | `NoRetryWitness` violated | 37,690 | a verdict of a replaced table is queued again under the new one |
| `reach-late-drop` | `NoLateDropWitness` violated | 138 | a job dropped as late: the CONNECT waits with nothing on its way |
| `reach-lingering` | `NoLingeringWitness` violated | 37,556 | the coordinator sleeps with a verdict of a closed connection on the lane: the gate does not read it |
| `reach-hashless` | `NoHashlessWitness` violated | 37,680 | a CONNECT decided without a hash after a reload removed the file |
| `mut-wake-before-push` | `NoLostWakeup` violated | 303 | `ResultSender::send` wakes before it pushes |
| `mut-wake-before-push-single` | `NoLostWakeup` violated | 415 | the same, single owner |
| `mut-wake-before-push-prompt` | `VerdictTaken` violated | 350 | the verdict waits for a deadline |
| `mut-wake-before-push-progress` | `QuietAuthProgress` holds | 350 | the budget bounds the lost wake-up |
| `mut-no-wake` | `NoLostWakeup` violated | 193 | `send` pushes and never wakes |
| `mut-no-wake-single` | `NoLostWakeup` violated | 283 | the same, single owner |
| `mut-no-wake-prompt` | `VerdictTaken` violated | 213 | the verdict waits for a deadline |
| `mut-no-wake-progress` | `QuietAuthProgress` holds | 213 | the budget bounds the lost wake-up |
| `mut-insert-late` | `NoLostWakeup` violated | 418 | the entry of `waiting` is inserted in a later pass than the job: the gate says nothing waits while the verdict is on the lane |
| `mut-insert-late-prompt` | `VerdictTaken` violated | 573 | the same, as progress |
| `mut-late-drop-no-budget` | `QuietAuthProgress` violated | 305 | a job dropped as late, and the coordinator's wait not bounded by the CONNECT deadline: the check never ends |
| `mut-discard-stale-verdict` | `NeverNoOutcome` violated | 1,734 | a verdict of a replaced table discarded as stale, its CONNECT left waiting with nothing on its way |
| `mut-accept-stale-generation` | `NoStaleTableDecision` violated | 1,734 | `settle` decides on a verdict of a replaced table |
| `mut-use-after-reload` | `NoStaleTableDecision` violated | 1,256 | the decision is used after the reload of the same pass |
| `mut-leak-source-on-retry-fail` | `SourceCountMatchesWaiting` violated | 1,734 | `retry` decides without a hash (or busy) and keeps the source's slot |

## Counterexamples

Each line is a step and the variables it changed (one CONNECT, one
worker).

`mut-wake-before-push`: a pass consumes the wake, sees an empty lane and
sleeps; the push comes after.

```
Arrive          conn=sent, pending=TRUE
DrainGate, Reload
Take            conn=waiting, queue=<<[c1,g1]>>, waiting={1}, held=<<1,0>>
WorkerTake      worker hashes c1
WorkerHash      worker at "wake" (before its push)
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

`mut-insert-late`: `Take` queues the job (`insertOwed={1}`); the worker
pushes and signals; `EndPass` consumes the signal; `DrainGate` finds
`waiting` empty and does not read the lane; the next `Wait` blocks with
the verdict on the lane.

`mut-late-drop-no-budget`: `Take` at clock 0; `Tick` to 1; `WorkerTake`
drops the late job; `Tick` to 2; `Wait` blocks, and nothing ends the wait
or the check (stuttering).

`mut-discard-stale-verdict`, `mut-accept-stale-generation`,
`mut-leak-source-on-retry-fail`: `Take`, the worker hashes under table 1,
a SIGHUP removes the file (`Reload`: `tableGen=2`, `filePresent=FALSE`),
`DrainGate` reads the verdict of table 1, and `Settle` then discards it
with its CONNECT still waiting (`NeverNoOutcome`), decides on it
(`staleUse`), or decides without a hash keeping the slot (`held` stays 1,
`waiting={}`).

`mut-use-after-reload`: the SIGHUP comes while the pass takes the CONNECT;
`Settle` decides on the verdict of table 1 and keeps the decision; the
`Reload` of the same pass installs table 2; the decision is then used.

## Replays

The sidecar names the tests. In short:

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
- `mut-late-drop-no-budget`: `a_password_check_runs_on_the_take_clock`
  (`runtime_tests/connect_take_budget.rs`, the CONNECT deadline closes a
  CONNECT whose check is pending, one nanosecond after the job's deadline)
  and `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again`
  (`runtime_tests/connect_take_settle.rs`, the wait is bounded by it).
  They pin the two halves; no test drops a job as late and then requires
  the close;
- the signal the model assumes: `a_signal_raised_before_the_wait_is_consumed_without_waiting`
  (`wake.rs`, model `MWake`).

No test replays these:

- the three lost wake-ups (`mut-wake-before-push`, `mut-no-wake`,
  `mut-insert-late`). The runtime tests drive the coordinator by turns
  (`turns_until`) and never sleep on its `Wake`. The wire tests run the
  served loop without forcing the interleaving;
- `mut-use-after-reload`. The tests install a reload outside the pass, so
  the window between the drain and the reload of one pass is never forced;
- `mut-leak-source-on-retry-fail`. No test reads `SourceCounts` after a
  retry that is busy or decided without a hash; `per_source_cap` and
  `per_source_bound_answers_busy` pin the bound and the release when a
  connection ends;
- the single-owner sleep, which has no replay of its own.

`tests/client_id_busy_wire.rs` pins what comes before the submission (the
ClientID's own rules judged before a check is queued), which the model
does not contain.

## Left out

The cryptography and its calibration (`passwd.rs`, `depth_for`). The
queue's depth recomputed by a reload (`Pool::set_depth`; jobs already
queued stay). `Pool::stop` and a worker that finds the coordinator gone.
A full verdict lane: its capacity is `MAX_DEPTH + WORKERS`, and a verdict
left by the gate needs a connection that went in the window between its
cancel check and its push. The ClientID rules before the submission.
A client's own close, which is the same `forget` as `Expire` without time.
What a decision does after it is used: the hold of a CONNECT by a reload
under way and its judgement by the next reload are `MPolicyReload`'s. The
acceptance part of the CONNECT deadline and the read deferral are
`MReadDeferral`'s. The mutex and condition variable of `Wake` and the
memory orderings are `MWake`'s and the Loom suites'.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/auth-pool --list
python ../tools/formal/run_tlc.py --models-dir models/auth-pool
```

25 configurations, one TLC worker. The largest explores 930,539 states
(`repaired-safety-single`), the temporal ones at most 179,810. On a
loaded four-core machine each repaired configuration took two to five
minutes and the whole directory about 25 minutes; the defective and
witness configurations take seconds.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Arrive` | a transport publishes a CONNECT to the coordinator, then signals (single owner: the socket's readiness ends the poll; the model raises the same signal) | `per_source_bound_answers_busy` |
| `Sighup` | `ReloadRequest::raise`, then the coordinator's `Wake::wake` | `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table` |
| `Tick` | time | none |
| `WorkerTake` | `auth::pool::work`: `jobs.pop_front()`, then the cancel flag and `now >= job.deadline` drop the job unhashed and send nothing | `expired_jobs_dropped_unhashed` |
| `WorkerHash` | `Verifier::check` with its `stop`, then the cancel load after it | `a_cancelled_check_stops_while_running` |
| `WorkerPush` | `ResultSender::send`: `sender.send(verdict)` | `verdicts_name_connection_and_table` |
| `WorkerSwap` | `Wake::wake`: `pending.swap(true)` | `a_signal_raised_before_the_wait_is_consumed_without_waiting` (model MWake) |
| `WorkerNotify` | `Wake::wake`: lock, `notify_one`; single owner: `Shared::alert` | none: no replay of the interleaving |
| `DrainGate` | `Runtime::turn_from`: `AuthState::has_waiting`, then `AuthState::settle` reads the lane (`ResultLane::try_next`) | `reconcile_hash_in_flight_across_sighup_retry_hold_busy` |
| `Settle` | `AuthState::settle`, `AuthState::retry`, `SourceCounts::release`, `Runtime::drain_auth_results`, `Runtime::end_authenticating`, `Runtime::connect` | `reconcile_a_password_changed_by_a_second_reload_is_not_admitted_by_the_first_ones_check`, `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table` |
| `SettleDone` | the end of `Runtime::drain_auth_results` | none |
| `Reload` | `Runtime::reload_if_asked`, `AuthState::install` | `reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table` |
| `Take` | `Runtime::admit_connect`, `Runtime::wait_for_credentials`, `Runtime::take_connect`, `AuthState::submit`, `SourceCounts::try_take`, `Pool::submit` | `per_source_bound_answers_busy`, `full_queue_answers_busy`, `per_source_cap` |
| `Expire` | `Runtime::peer_deadline_check` (`connect_deadline`), `Runtime::close_decided`, `AuthState::forget` | `a_password_check_runs_on_the_take_clock` |
| `InsertWaiting` | defective variant only: the entry of `AuthState::waiting` inserted in a later pass | none: no implementation |
| `UseDecision` | defective variant only: a decision kept past the reload of the pass | none: no implementation |
| `ConnsDone` | the end of the pass's connection visits | none |
| `EndPass` | `Runtime::served_end` (`Wake::take_pending`); single owner: `owner_step_end` | none: no replay of the interleaving |
| `Wait` | `Wake::wait_until`: `pending.swap(false)` under the lock, `wait_left`, block | `a_signal_raised_before_the_wait_is_consumed_without_waiting` (model MWake) |
| `OwnerSleep` | `Shared::sleep`: `sleeping.store(true)` | none: no replay of the interleaving |
| `OwnerCheck` | `Shared::sleep`: `also()` reads `Wake::is_pending`, the timeout, `poll` | none: no replay of the interleaving |
| `OwnerWoken` | `epoll_wait` returns for the eventfd `Shared::alert` wrote | none: no replay of the interleaving |
| `OwnerPolled` | `sleeping.store(false)`, then `Wake::take_pending` in `inline_wait` | none: no replay of the interleaving |
| `TimerFire` | the bound of the wait, `Peer::connect_at` through the deadline index (`PeerDeadlines::touch` at the take) | `the_take_of_a_connect_waiting_for_its_password_check_settles_its_deadline_again` |
| `Quiescent` | the end of a run: nothing owed | none |
