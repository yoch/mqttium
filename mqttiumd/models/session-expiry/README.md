# Finite session expiry and temporal continuity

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

The broker has one time (record 0030). The global durable anchor holds the
identity of the monotonic clock (`domain`), its tick, the civil clock read with
it, and the broker's time at that instant. As long as the monotonic clock is the
same one, the broker's time is:

```
anchor.logical + (current_tick - anchor.tick)
```

`Tick` can occur while the process is stopped. A restart of the process on the
same clock therefore counts the stop, including after repeated crashes.
`Checkpoint` coalesces that progress into the one anchor. It adds no per-tick
row or receipt history. This model has no real-time scheduling/fairness
assumption and does not establish the product's checkpoint-age bound.

`Reboot` gives another monotonic clock, whose tick says nothing. `Restart` then
advances the broker's time by what the civil clock did since the anchor, never
backwards, before any expiry or open is decided. `real` is the real time, which
no action of the broker reads: the properties compare the broker's time to it.
The constant `Civil` says what the civil clock may be after a reboot: right,
behind (a machine without a battery) or ahead. `SetCivil` sets it right, before
the start (which waits for that) or during the run. A start that does not know
that the clock was set (`known`) and finds it behind the anchor takes the
anchor's civil clock instead, and records what follows from it (`behind`) until
somebody sets the clock.

A configuration whose civil clock is always right has the invariant `RealTime`:
the broker's time is the real time, whatever restarted. With a clock that may be
behind the invariant is `NeverAhead`: a stop is counted in part or not at all.
`NoEarlyExpiry` says it of a session; it holds over one reboot. Over two it has
one known limit, `reach-unset-run`: what a run observed whose clock was never
set can expire early, by the stop before that run, once the next start has the
right time.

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
| `machine-restart` | All invariants, `RealTime` and `NoEarlyExpiry` pass across two restarts of the machine, the civil clock right at each. |
| `civil-behind` | All invariants, `NeverAhead` and `NoEarlyExpiry` pass across one restart of the machine with a civil clock that is behind, set at any time or never. |
| `civil-behind-twice` | All invariants and `NeverAhead` pass across two such restarts. |
| `mut-deadline-at-commit` | `FixedDetachDeadline` fails when delayed COMMIT rearms from its later time. |
| `mut-stale-timer` | `NoStaleTimer` fails when a saved old timer can delete the current occupant without checking its immutable occurrence. |
| `mut-wait-for-timer` | `NoExpiredResume` fails when Open resumes an expired session because the timer has not applied. |
| `mut-lose-progress` | `NeverBackwards` fails when a restart on the same clock discards elapsed ticks by reanchoring without accounting for them. |
| `mut-stop-not-counted` | `RealTime` fails when a stop across a restart of the machine counts for nothing. |
| `mut-negative-stop` | `NeverBackwards` fails when a civil clock that is behind the anchor takes time back. |
| `mut-record-unset` | `NeverAhead` fails when an anchor records a civil clock that was never set: the next start counts the difference as a stop. |
| `reach-boundary` | `NoBoundaryWitness` is intentionally violated after a delayed detachment, restart of that already-detached session and a queued due timer. This guards against vacuous timing/crash exploration. |
| `reach-unset-run` | `NoEarlyExpiry` is violated over two restarts of the machine: the known limit above. |
| `reach-civil-ahead` | `NeverAhead` is violated by a civil clock that is ahead: sessions end early by as much. |

The sidecar requires the exact named invariant for every negative result.
A syntax error, timeout, unexpected invariant or incomplete exploration is
not a successful mutation detection. The specification mutations are distinct
from compiled product mutations and their system reception.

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
| `SetCivil` | `CivilClock::record` sees the civil clock change against the monotonic one; `start_reading` waits for it. | `a_civil_clock_that_was_not_set_goes_on_from_the_anchor`, `the_start_waits_until_the_civil_clock_is_known_to_be_set`; `civil-behind`, `mut-record-unset`. |
| `ObserveClose` | One closure observation retained with original session/attachment while Open or Detach is pending. | Real writer-result DISCONNECT0 drainage regression and finite-close runtime regressions; `safety` and boundary witness. |
| `CommitDetach` | Canonical Detach preserves captured close time despite delayed commit or result. | Store deterministic delayed-detach checks and product prepared/committed barriers; `mut-deadline-at-commit`. |
| `QueueTimer` | At most one bounded current wake per detached finite session; periodic maintenance is a fallback. | Runtime timer-cardinality and rearming tests; all positive configurations. |
| `ApplyTimer` | Expire checks current session, attachment, detachment identity, deadline, offline state and admissible time in the same order as Open. | Store/core stale-occurrence and deadline-boundary tests; `mut-stale-timer`. |
| `Open` | OpenAt decides due-before-resume without relying on prior timer execution and installs a new attachment token. | Before/exactly-at/after deadline and held-timer CONNECT tests; `mut-wait-for-timer`. |
| `Checkpoint` | One CAS-protected clock anchor advances monotonically without generating receipt history. | Store clock-checkpoint CAS/repetition tests; `continuity` and `machine-restart` configurations. |
| `Crash` | A process loss destroys transports and volatile close requests, retaining committed session/clock state. | Each product crash reception has its own SIGKILL/same-file witness; this action is only an abstract store cut. |
| `Reboot` | Another boot identity or BOOTTIME origin (`recognize_domain`). | `tests/restart_time_wire.rs`, on another boot-time clock; `machine-restart`, `civil-behind`. |
| `Restart` | `SessionClockAnchor::advance`, the one place that counts a stop, committed before temporal decisions or readiness; attached finite sessions get one first-recovery detachment. | The stores' common test of a stop, `tests/restart_time_wire.rs`; `continuity`, `machine-restart`, `mut-lose-progress`, `mut-stop-not-counted`, `mut-negative-stop`. |
| `Idle` | No implicit fairness, time or progress guarantee. | Every configuration; real capacity and public-client receptions remain separate system evidence. |
