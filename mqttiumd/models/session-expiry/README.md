# Finite session expiry and temporal continuity

Two modules. [`MBrokerClock`](#the-time-of-the-broker-mbrokerclock) is the
broker's one time across its stops: how long a stop is counted.
`MSessionExpiry`, described first, is the end of a session in that time.

`MSessionExpiry` is a finite specification model of the new session-expiry
mechanism. It extends the decision coverage of
[`MSessionLifecycle`](../session-lifecycle/README.md) without changing that
model's eight expected results or the earlier receipt/PI models. It is not a
Rust refinement, an MQTT conformance proof, or evidence about the host clock,
SQLite commit latency or a real process crash.

```bash
# From the repository root, with the pinned tool environment:
python tools/formal/run_tlc.py --models-dir mqttiumd/models/session-expiry --list
python tools/formal/run_tlc.py --models-dir mqttiumd/models/session-expiry
cd mqttiumd
python models/check_models.py
python -m unittest discover -s models -p 'test_*.py'
```

## State and abstraction of time

The workload has one reusable session name, a finite number of distinct
incarnation/operation identities and a finite BOOTTIME tick domain. The model
uses a TTL of two integer ticks. A tick is an abstract unit: the product uses
checked nanoseconds and also tests maximum wire intervals and arithmetic
failures. The model does not establish numeric overflow, precision or procfs
parsing correctness.

`session.attached` is durable attachment state; `active` says whether its
transport is still live. An observed close sets `active` false and records
one immutable request with its original incarnation, attachment token and
observed logical instant. Commit can occur after additional ticks. Its
fixed deadline is `request.observed + TTL`, never commit time plus TTL.
A later open installs a fresh attachment token; a new incarnation also gets
a fresh session identity. Identity exhaustion suspends this finite workload;
it does not permit a production causal counter to wrap.

The broker has one time (record 0030). As long as the monotonic clock is the
same one, it is:

```
anchor.logical + (current_tick - anchor.tick)
```

`Tick` can occur while the process is stopped. A restart of the process on the
same clock therefore counts the stop, including after repeated crashes.
`Checkpoint` coalesces that progress into the one anchor. It adds no per-tick
row or receipt history. This model has no real-time scheduling/fairness
assumption and does not establish the product's checkpoint-age bound.

`Reboot` gives another monotonic clock, whose tick says nothing. `Restart` then
counts the real length of the stop, or nothing: `MBrokerClock` says which.
`real` is the real time, which no action of the broker reads. With one monotonic
clock the broker's time is the real time (`RealTime`). Whatever restarts, it is
never ahead (`NeverAhead`), and no session ends before its interval has passed
(`NoEarlyExpiry`).

Production recognizes the monotonic clock by a boot identity and an effective
time-namespace BOOTTIME origin; unreadable or unrecognized origin information
is another clock. That identification is a separate provider test obligation.

If a process dies while a finite session is still durably attached, recovery
uses its first reliable observation to establish detachment. A session already
durably detached preserves its deadline instead. `Crash` may discard an
uncommitted close request, but not a committed detachment or the clock anchor.
This distinction is intentional: the model cannot infer an unrecorded exact
transport-loss instant.

## Ordering, old facts and scope

`Open` and `ApplyTimer` are alternative atomic steps in one durable order.
An open at or after the current detached deadline creates a fresh incarnation
and does not depend on whether `QueueTimer` has run. A winning earlier resume
clears the detached state and advances the attachment token. A saved timer
carries its original session, attachment token, detachment identity and
deadline. Applying it rechecks all of those values, offline state and time.

Only one saved timer exists. It represents one duplicate of an already
associated internal fact, not a historical timer heap or a promise about
unobserved socket bytes. It may survive an original expiry and a new open.
It cannot acquire authority over that new incarnation or attachment.

The model collapses submission/result consumption for Open and Expire into
an atomic authoritative cut. `CommitDetach` separates observed close time
from engagement, but does not duplicate the complete receipted command
machine. Genuine held results, same-OperationId resolution, ownership of
results, bounded Outbox reservations and collection remain covered by their
existing models and concrete tests. The prior lifecycle model retains its
shared-payload cancellation, target-only cleanup, zero/infinite retention and
receipt-hole properties. This model does not replace those obligations.

`h` variables are verifier histories used for invariants and one reachability
witness. Normal enabling predicates do not use them. No fairness is assumed;
`Idle` permits no progress. Passing a finite configuration does not prove
universal liveness, indefinite service, a monotonic physical clock on every
Linux environment or a bound during storage unavailability.

## Expected results

| Configuration | Expected result and question |
| - | - |
| `safety` | All invariants pass with no crash, and `RealTime`: delayed detach, active immunity, exact deadline boundaries, reopening and copied timers. |
| `continuity` | All invariants and `RealTime` pass with up to two process losses on one clock, including clock progress while stopped. |
| `machine-restart` | All invariants, `NeverAhead` and `NoEarlyExpiry` pass across three restarts of the machine, each stop counted or not. |
| `mut-deadline-at-commit` | `FixedDetachDeadline` fails when delayed COMMIT rearms from its later time. |
| `mut-stale-timer` | `NoStaleTimer` fails when a saved old timer can delete the current occupant without checking its immutable occurrence. |
| `mut-wait-for-timer` | `NoExpiredResume` fails when Open resumes an expired session because the timer has not applied. |
| `mut-lose-progress` | `NeverBackwards` fails when a restart on the same clock discards elapsed ticks by reanchoring without accounting for them. |
| `reach-boundary` | `NoBoundaryWitness` is intentionally violated after a delayed detachment, restart of that already-detached session and a queued due timer. This guards against vacuous timing/crash exploration. |

The sidecar requires the exact named invariant for every negative result.
A syntax error, timeout, unexpected invariant or incomplete exploration is
not a successful mutation detection. The specification mutations are distinct
from compiled product mutations and their system reception.

## The time of the broker: MBrokerClock

A stop is counted by the monotonic clock if it is still the same one, or else
between two civil times that are both known to be right. An anchor holds a civil
time only if it was known. Everywhere else nothing is counted: what is stored
lives longer, and nothing expires early.

| Line | Monotonic clock | Last anchor | Civil clock at the start | Counted | The new anchor's civil time |
| - | - | - | - | - | - |
| 1 | the same | known | known by the anchor | its ticks | the clock now |
| 2 | the same | not known | known | its ticks | the clock now |
| 3 | the same | not known | not known | its ticks | none |
| 4 | another | none (new store) | known | 0 | the clock now |
| 5 | another | none (new store) | not known | 0 | none |
| 6 | another | known | known | the civil time now less that of the anchor, or 0 | the clock now |
| 7 | another | known | not known | 0 | none |
| 8 | another | not known | known | 0 | the clock now |
| 9 | another | not known | not known | 0 | none |

A civil clock before 2026 is never known. Otherwise it is known if the time
server left its mark, if it changed against the monotonic clock during the run,
if the anchor of the same monotonic clock was known, if the administrator says
so, or if a hardware clock agrees with it at the start and it is not behind the
anchor. This last sign counts only after an anchor that was known, or with a new
store: a system without a battery may have written its own wrong time into the
hardware clock.

| Property | It says |
| - | - |
| `NothingExpiresEarly` | A message is never older for the broker than it is. |
| `LateAsTheTableSays` | The broker's time is late by what passed between the last anchor and the start at the lines 7 to 9, and by nothing else. |
| `NeverBackwards` | After a restart no time is before an instant at which something was decided. |
| `NeverAhead` | The broker's time is never ahead of the real time since its first start. |
| `NothingKnownIsLost` | A restart of the broker alone keeps a time that was known, and a clean stop leaves the time that the clock shows. |
| `KnownIsRight` | A clock that is said to be known is right: in `repaired-right` and `repaired-trusted` this is what the machines allow. |
| `EarlyByTheErrors` | With clocks that are wrong and said to be known, a message is too old by the sum of the errors of the stops counted, and of the pauses, at most. |

### What it does not protect from

What follows is known and accepted. Each has a configuration that reaches it.

- **A hardware clock written wrong.** A machine without a battery starts with a
  saved time, writes it into its hardware clock and restarts warm: the two
  agree. The sign is not used after a run whose clock was not known, but two
  cases remain: the store is new (`reach-written-back-before-a-new-store`), or
  that start of the machine left no anchor, since the broker did not run
  (`reach-written-back-without-an-anchor`). What is received then expires early,
  by the error, at the next right start. Without this sign, a server whose time
  comes from another program than systemd-timesyncd would by default count no
  stop.
- **Errors add up.** A hardware clock that is ahead at each start is counted
  again each time (`reach-errors-add-up`). Nothing worse than the sum happens
  (`repaired-wrong-three-stops`, `repaired-wrong-with-a-pause`).
- **A virtual machine that goes on after a pause.** Its civil clock is known,
  and behind by the pause until somebody corrects it (`reach-pause`).
- **Not known stays not known.** After one start without a known clock, the
  hardware clock says nothing any more, even if it is right
  (`reach-unknown-again`): no stop is counted until the time server leaves its
  mark, the clock changes during a run, or the administrator says that it is
  right. This is late, never early.

### Expected results

| Configuration | Expected result and question |
| - | - |
| `repaired-right` | All properties hold over three stops and three restarts of the machine, with a hardware clock that is right or says 1970, a saved time that is behind or ahead, or none, set right at any moment or never. |
| `repaired-trusted` | The same with the setting, on a machine whose clock is right at each start. |
| `repaired-wrong-three-stops`, `repaired-wrong-with-a-pause` | `EarlyByTheErrors`, `NeverBackwards` and `NothingKnownIsLost` hold with hardware clocks that are slow, ahead or written back, and a clock set wrong. |
| `released-restart-of-the-broker` | The rule before: a clock that is not set goes on from the anchor, but a restart of the broker alone forgets it and records the wrong time. The next right start counts too much, and the broker's time is ahead. |
| `released-clock-never-set` | The rule before: what a run received whose clock was never set expires early at the next right start. |
| `reach-a-wait-that-helps` | The time server answers while the start waits, and the stop is counted. |

The model gives no bound to the age of an anchor. At the lines 7 to 9 what
passed since the last one is lost. The product writes one every thirty seconds
while something can expire. The first message after a quiet time asks for one at
once, and a cut before it is written loses that quiet time.

## Correspondence

Concrete predicates live in the shared `SessionLifecycle` actions, the
owner's serialized lifecycle flight, the stores' lifecycle staging and the
product `session_time` provider/runtime. The table names the separate
implementation obligations rather than claiming that this model-only lot
executed their tests. The sidecar remains `specification`, with `tests: []`:
no TLC-to-Rust trace refinement is registered.

| Model action | Implementation predicate | Replay |
| - | - | - |
| `Tick` | `BrokerClock::now`: the monotonic clock from the anchor of the start. | Clock tests of `session_time`; every configuration. |
| `ObserveClose` | One closure observation retained with original session/attachment while Open or Detach is pending. | Real writer-result DISCONNECT0 drainage regression and finite-close runtime regressions; `safety` and boundary witness. |
| `CommitDetach` | Canonical Detach preserves captured close time despite delayed commit or result. | Store deterministic delayed-detach checks and product prepared/committed barriers; `mut-deadline-at-commit`. |
| `QueueTimer` | At most one bounded current wake per detached finite session; periodic maintenance is a fallback. | Runtime timer-cardinality and rearming tests; all positive configurations. |
| `ApplyTimer` | Expire checks current session, attachment, detachment identity, deadline, offline state and admissible time in the same order as Open. | Store/core stale-occurrence and deadline-boundary tests; `mut-stale-timer`. |
| `Open` | OpenAt decides due-before-resume without relying on prior timer execution and installs a new attachment token. | Before/exactly-at/after deadline and held-timer CONNECT tests; `mut-wait-for-timer`. |
| `Checkpoint` | One CAS-protected clock anchor advances monotonically without generating receipt history. | Store clock-checkpoint CAS/repetition tests; `continuity` and `machine-restart` configurations. |
| `Crash` | A process loss destroys transports and volatile close requests, retaining committed session/clock state. | Each product crash reception has its own SIGKILL/same-file witness; this action is only an abstract store cut. |
| `Reboot` | Another boot identity or BOOTTIME origin (`recognize_domain`). | `tests/restart_time_wire.rs`, on another boot-time clock; `machine-restart`. |
| `Restart` | `SessionClockAnchor::advance`, the one place that counts a stop (`MBrokerClock`), committed before temporal decisions or readiness; attached finite sessions get one first-recovery detachment. | The stores' common test of a stop, `tests/restart_time_wire.rs`; `continuity`, `machine-restart`, `mut-lose-progress`. |
| `Idle` | No implicit fairness, time or progress guarantee. | Every configuration; real capacity and public-client receptions remain separate system evidence. |
| `MBrokerClock`: `Tick` | The clocks of the host go on, whether the broker runs or not. `BrokerClock::now` reads the monotonic one alone. | Clock tests of `session_time`; every configuration. |
| `MBrokerClock`: `Pause` | A virtual machine stopped with its memory. | No test: `reach-pause` is a known limit. |
| `MBrokerClock`: `ServerSets` | The mark of systemd-timesyncd (`SessionClock::synchronized`). | `the_start_waits_for_a_civil_clock_only_while_it_can_count_the_stop`. |
| `MBrokerClock`: `SetClock` | A change of the civil clock against the monotonic one (`CivilClock::record`). | `a_clean_stop_anchors_a_clock_that_was_set`. |
| `MBrokerClock`: `Reboot` | Another boot identity or BOOTTIME origin (`recognize_domain`). | `tests/restart_time_wire.rs`, on another boot-time clock. |
| `MBrokerClock`: `Begin` | The first reading of `start_reading`, before its wait. | `the_start_waits_for_a_civil_clock_only_while_it_can_count_the_stop`; `reach-a-wait-that-helps`. |
| `MBrokerClock`: `SameClock` | `SessionClockAnchor::advance` on the same monotonic clock. | `a_stop_is_counted_between_two_civil_times_that_are_known` (`mut-known-is-forgotten`, `mut-same-clock-by-the-civil-one`), `the_brokers_time_follows_its_clock_and_counts_a_break_by_the_civil_one`. |
| `MBrokerClock`: `NewStore` | The same without an anchor. | `a_stop_is_counted_between_two_civil_times_that_are_known`. |
| `MBrokerClock`: `Counted` | The same across a break, both civil times known. | `the_brokers_time_follows_its_clock_and_counts_a_break_by_the_civil_one` (`mut-a-stop-can-be-negative`), `a_stop_is_counted_between_two_civil_times_that_are_known` (`mut-a-clock-of-1970-is-known`, `mut-the-hardware-clock-counts-after-an-unknown-run`). |
| `MBrokerClock`: `NotCounted` | The same across a break, one civil time not known. | `a_stop_is_counted_between_two_civil_times_that_are_known` (`mut-unknown-is-counted`, `mut-not-counted-keeps-the-time`), `a_run_whose_clock_was_not_set_counts_no_stop_on_either_side` (`released-clock-never-set`, `released-restart-of-the-broker`). |
| `MBrokerClock`: `Receive` | The instant of a publication, stored without an anchor. | Every configuration. |
| `MBrokerClock`: `Command` | `SessionClockAnchor::at`: the anchor advances with the instant of a command, and reads no clock. | `a_command_leaves_the_anchor_at_its_instant_and_never_before_it` (`mut-a-command-advances-an-unknown-time`). |
| `MBrokerClock`: `Checkpoint` | The anchor written every thirty seconds, from `CivilClock::record`. | `a_stop_is_counted_between_two_civil_times_that_are_known` (`mut-unknown-is-recorded`). |
| `MBrokerClock`: `CleanStop` | The anchor of a clean stop, when the clock does not say what the last one says. | `a_clean_stop_anchors_a_clock_that_was_set` (`mut-a-clean-stop-writes-nothing`). |
| `MBrokerClock`: `Cut` | The broker is killed, the machine loses its power, or the store refuses the anchor of the stop. | Process-crash receptions of the product; every configuration. |
| `MBrokerClock`: `Done` | The end of the modelled time. | Not an action of the product. |
