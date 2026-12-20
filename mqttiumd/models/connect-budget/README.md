# The CONNECT budget in one turn

One model of a coordinator turn whose clock has passed the budget of a
CONNECT the coordinator has taken, while that CONNECT's answer (busy,
refusal or CONNACK) has not yet entered its connection's output queue. It
is runtime-tier evidence: a TLA+ model with one configuration per defect,
not a proof of the Rust code and not a replacement for its tests.

| Module | Status | Question |
| - | - | - |
| `MConnectBudget` | refinement | Does the outcome of an overdue taken CONNECT (frame on the wire, close code, reconciliation of a committed open) depend on the order of the turn's steps or on drains nested in them, and can anything advance it past its budget? |

The sidecar applies to the proposed repair (`applies_to: proposed`): the
released configurations are the code of the head, the repaired ones are
the design that replaces its scattered checks. The gate refuses
`proposed`; the sidecar moves to `head`, with `fixed_by` set, once the
repair is merged.

## Scope and abstractions

- **Peers.** P1 is the overdue taken CONNECT; its state is one record.
  P2 is an unrelated TLS connection, present only as the place where its
  close re-enters `drain_inputs` (`Runtime::close` drains for a TLS peer):
  at Step 0 (P2 also overdue), in `reload_if_asked`, in `connections_at`,
  or not at all (`P2Sites`). In the shutdown configurations P2 is the
  other peer closed by `shutdown_sessions`, before or after P1 by
  generation.
- **Initial stages** (the rows of the design's table, `Stages`): password
  check queued or running (`auth_wait`), its verdict unread
  (`auth_verdict`), held by a policy reload (`reload_hold`), waiting for
  the Will barrier (`will_wait`), its open unplanned in the lifecycle
  queue (`open_queue`), the open with the owner or the writer
  (`open_owner`), the store's answer already in `control_inputs`
  (`result_input`), `SessionChanged(Opened)` and the CONNACK in the
  outbox (`opened_outbox`), the session installed and the CONNACK alone
  retained (`connack_outbox`), `Effect::SessionRefused` in the outbox
  (`refusal_outbox`), a busy CONNACK already on the output
  (`refusal_queued`), a success CONNACK already on the output
  (`connack_queued`), and a takeover closed in an earlier turn whose TLS
  close has not finished (`retiring`), closed either by its budget's
  terminal decision or by another cause first (its input ended, a reload)
  while it waited for its Will barrier. The planned row is empty
  at the start of a turn and is not an initial stage.
- **Fixed external outcomes** (record `f`, chosen in `Init`, never changed):
  takeover begun, TLS or plain, the store's answer (commit or certain
  rejection), the Will barrier's answer or a due retry, an earlier effect
  blocking the outbox for the whole turn, a busy offer that fails (full
  lane or over the client's maximum packet size), a reload that ends in
  the turn and a SIGHUP read meanwhile (chained), a reload whose file
  closes P1's principal, an earlier due deadline of another kind at the
  heap's head. Only the order of the steps varies.
- **Adversarial transport.** A frame queued on the output is not written
  during the turn (the output is held), and a TLS close does not finish
  during the turn (`finish_close` does not run for a TLS P1).
- **Released order.** The released configurations take the steps in the
  order of `Runtime::turn_from`: `writer_results`, `drain_auth_results`,
  `reload_if_asked`, `dispatch`, `reload_progress`, `connections_at`,
  `drain_inputs`, `dispatch`. The repaired configurations take Step 0
  first, then the same steps in any order; the shutdown configurations
  take `shutdown_sessions`' closes first, then `writer_results`,
  `drain_inputs` and `dispatch` in any order.
- **Real predicates.** Each operator encodes the predicate of the function
  its comment names: `Overdue` is `Runtime::connect_overdue` (taken,
  `pending || !connected`, no closing reply); `Withdrawable` is
  `Runtime::peer_deadline_check`'s three withdrawals (`reload_release`
  with no takeover begun, `auth.expire`, `withdraw_cancellable_attempt`
  through `attempt_withdrawable`); `Close` is `close` (an earlier latched
  code wins, as in `latch_close_facts`; the transport closed, a queued
  frame cancelled; TLS drains again); `Finish` is `finish_close` (seal of
  a submitted open, DetachSession / EndSessionWill for an installed
  session, waiter and request removed); `Busy` is `connect_refusal`
  (`pending_peers` insertion on a successful offer, `close` on a failed
  one); `ApplyOpened` is `session_changed` with the head's
  `expire_overdue` fence (released only) and the sink's `SendFrame`
  filter; `ApplyRefused` is the sink's `Effect::SessionRefused` (no filter
  on the head; closing and retiring peers dropped in the repair);
  `ReloadCloses` is `reload_begin`'s `live` filter, its `expire_overdue`
  (released) and its close with `policy_reload`; `FinishHeld` is
  `reload_finish`'s `expire_held` and its skip of a closing peer; `WillAnswer` is the Will barrier branch
  of `apply_control_response` (its `expire_overdue` on the head; in the
  repair, a closing peer's answer ignored); `Pump` is `pump_will_connects`' skip;
  `PlanOpen` is `lifecycle_plan`'s overdue filter and
  `classify_other_input`'s drop; `StepResult` is the owner's step of a
  store answer (a commit leaves the session request, a certain rejection
  runs `lifecycle_result_applied`).

## Properties

- `TurnOrderIndependence`: at the end of the turn, `<<wire, close code,
  committed open left unreconciled>>` is the table's cell for the initial
  state: busy and `server_busy` (silent `server_busy` when the offer
  fails) for a withdrawable attempt with no takeover begun; no CONNACK and
  `connect_deadline` otherwise; an answer already queued keeps its outcome,
  except that a success CONNACK may be revoked by a reload (`policy_reload`)
  and is closed by a shutdown; nothing committed is left unreconciled.
- `NoCancelledPreConnackFlush`: a busy or refusal offered to the output
  before any success CONNACK is not cancelled in the turn. A success
  CONNACK already queued is an established peer, which a reload may still
  revoke: the property does not cover it.
- `CloseIntentPreservedOnLateOpened`: a committed open whose peer is closed
  keeps its close obligation, as a seal or queued DetachSession /
  EndSessionWill once the peer has left the table, as its kept request or
  installed session while it retires.
- `NoPostBudgetAdvance`: nothing advances P1 past its budget: no
  admission, open queued or planned, Will barrier, incumbent closed,
  CONNACK or refusal frame, beyond the expiry's own busy.
- `NoDrainInsideSessionChanged`: `session_changed` never re-enters
  `drain_inputs`.
- `BusyFlushScheduled`: a busy on the output has its peer in
  `pending_peers`, so the turn's settle arms its flush and close-flush
  fallback.
- `Step0Complete`: once Step 0 is done, no CONNECT due at the turn's clock
  is left unexpired.

## What the model does not cover

One turn shows safety at the turn's end, nothing over later turns: not the
eventual write of a queued frame, not the reconciliation carried out
(DetachSession, EndSessionWill, ResolveAndFence executed), not the cleanup
of a TLS peer that retires later, not the timing of the 250 ms write
deadline or the 2-second close-flush fallback. It does not model the
decoded prefix that may decide the close before `connect_deadline`
(`judge_prefix`, the snapshot of the bounded incoming prefix): Step 0's
pass 1 is taken to preserve it. It does not model the saved CONNECT version
and maximum packet size used for a busy before the peer's own are set, the
assigned identifier kept across a full lane, nor the order of the
survivors of `event.held`. A queued frame that the transport writes
within the turn is not modelled: it can only make the outcome closer to
the cell. Several overdue CONNECTs are modelled only as P2's close at Step
0. The heap is reduced to one flag (an earlier due entry of another kind):
the repaired design stashes and restores such entries, so the flag changes
nothing there and `repaired` holds it false; only `mut-heap-stops-at-head`
sets it.

## Configurations

Every configuration checks deadlocks (`TurnEnded` stutters once the turn is
over).

| Configuration | Kind | Constants | Expected | Shows |
| - | - | - | - | - |
| `repaired` | repaired | every stage, every P2 site | every property holds | the serving turn |
| `repaired-shutdown` | repaired | `Shutdown`, every stage, P2 absent or closed | every property holds | the shutdown path with its classification first |
| `released-chained-reload` | released | `reload_hold` | `NoCancelledPreConnackFlush` violated | a chained reload cancels the busy that `expire_held` queued |
| `released-refusal-order` | released | `open_owner`, P2 absent or closed by a reload | `TurnOrderIndependence` violated | a certain rejection read past the budget is sent, or not, by the order |
| `released-reentry-opened` | released | `open_owner`, `opened_outbox`, P2 absent or closed by a reload | `NoDrainInsideSessionChanged` violated | `session_changed` closes a TLS peer and drains inside itself |
| `mut-early-drop-req` | guard | `open_owner` | `CloseIntentPreservedOnLateOpened` violated | a commit that drops the request before its change is applied loses the close obligation |
| `mut-keep-will-waiter` | guard | `will_wait`, `retiring` | `NoPostBudgetAdvance` violated | correction 1 removed: the Will waiter of a silently expired takeover begins its open |
| `mut-answer-unguarded` | guard | `retiring` | `NoPostBudgetAdvance` violated | the waiter removed at the budget's decision only, the barrier's answer not checked for a closing peer |
| `mut-shutdown-unbatched` | guard | `Shutdown`, owner stages | `NoPostBudgetAdvance` violated | correction 3 removed: a lower TLS peer's close sends P1's retained answer |
| `mut-busy-unscheduled` | guard | `reload_hold`, `will_wait` | `BusyFlushScheduled` violated | correction 5 removed: Step 0's busy offer leaves no visit to arm its flush |
| `mut-heap-stops-at-head` | guard | `auth_verdict`, `open_owner`, heap head of another kind | `Step0Complete` violated | Step 0 stops at an earlier due entry of another kind |
| `mut-one-pass` | guard | `open_queue`, P2 overdue | `NoPostBudgetAdvance` violated | Step 0 in one pass: P2's close drains before P1 is latched |

## Counterexamples

- `released-chained-reload`: a CONNECT held by a reload, no takeover;
  `reload_progress` ends the event, `expire_held` queues busy, the SIGHUP
  read meanwhile begins a reload whose file closes the principal;
  `reload_begin`'s `live` filter selects the peer (no retire code yet),
  `expire_overdue` is false (closing), and the close cancels the busy.
- `released-refusal-order`: the open with the owner, the store refuses it
  for certain; `writer_results` reads the answer; a reload closes P2 (TLS),
  whose drain steps the rejection and dispatches `Effect::SessionRefused`
  while P1 is not closing: 0x97 is sent and the close is
  `session_refused`. Without P2's close, the sweep closes P1 first and the
  refusal is dropped: `connect_deadline`, no frame.
- `released-reentry-opened`: `SessionChanged(Opened)` in the outbox, P1 on
  TLS; the first `dispatch` applies it, `session_changed`'s
  `expire_overdue` closes P1, and the TLS close drains inside
  `session_changed`, before the session tables are updated.
- `mut-early-drop-req`: the commit's answer arrives while an earlier
  effect blocks the outbox; P1 is closed at Step 0 and sealed; stepping
  the commit drops the request and resolves the seal; `Opened` stays
  queued and nothing remains to reconcile it.
- `mut-keep-will-waiter`: a takeover waiting for its Will barrier, on TLS;
  Step 0 latches it silently and keeps its waiter, its close does not
  finish; the barrier's answer then begins its open.
- `mut-answer-unguarded`: a takeover closed by another cause while it
  waited for its Will barrier, its TLS close unfinished; past its budget
  it is already closing, so Step 0 does not select it and its waiter is
  still indexed; the barrier's answer begins its open. Removing the waiter
  at the budget's decision is not enough: the answer must be ignored for
  any closing peer (or every close must remove the waiter).
- `mut-shutdown-unbatched`: `opened_outbox` at shutdown, P2 of a lower
  generation on TLS; P2's close drains and dispatches the outbox while P1
  is live: its session is installed and its CONNACK sent.
- `mut-busy-unscheduled`: a held CONNECT; Step 0 offers busy and latches
  the close without putting the peer in `pending_peers`.
- `mut-heap-stops-at-head`: a verdict waiting, an earlier due entry of
  another kind; Step 0 finds nothing and ends with P1 overdue.
- `mut-one-pass`: P1's open in the lifecycle queue, P2 overdue on TLS;
  Step 0 closes P2 first and its drain plans P1's open.

The head shows more in the same model, outside the configurations above
(each found with `Mode = "released"` and one stage): a retained CONNACK
(`connack_outbox`) is sent by the first `dispatch` before the sweep; a
`refusal_outbox` is sent by it too; a busy already on the output is
cancelled by a fresh reload (`refusal_queued`); a takeover's waiter left
by an unfinished TLS close is answered or retried and begins its open
(`will_wait`, `retiring`); a takeover's unsubmitted open is planned by the
drain nested in its own close (`open_queue`).

## Replays

The runtime tests are under `crates/mqttiumd/src/runtime_tests/`.

| Configuration | Replayed by |
| - | - |
| `released-chained-reload` | `admitted_open_deadline.rs`: `chained_reload_keeps_queued_busy_while_output_held` |
| `released-refusal-order` | `admitted_open_deadline.rs`: `capacity_refusal_past_deadline_closes_silently_in_both_orders` |
| `released-reentry-opened` | `admitted_open_deadline.rs`: `committed_open_past_deadline_reconciles_persistent_will_without_reentry` (TLS, a finite session expiry, a Will, a blocked outbox; the reconnect finds its session and the Will is published once) |
| `mut-early-drop-req` | the same test |
| `mut-keep-will-waiter`, `mut-answer-unguarded`, `mut-shutdown-unbatched`, `mut-busy-unscheduled`, `mut-heap-stops-at-head`, `mut-one-pass` | pending in the sidecar: each is written with the repair |

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Step0Pass1` | the top of `Runtime::turn_from`, pass 1 (proposed): classify and latch every due taken CONNECT, no close, no drain | every repaired configuration; `mut-one-pass`, `mut-heap-stops-at-head`, `mut-busy-unscheduled` |
| `Step0Pass2` | pass 2 (proposed): the deferred closes | the replays of the released configurations, on the repair |
| `ShutdownClassify` | `shutdown_sessions` before its first close (proposed) | `mut-shutdown-unbatched` (pending) |
| `ShutdownClose` | `shutdown_sessions`: `close_decided` on every peer in generation order | `mut-shutdown-unbatched` (pending) |
| `Writer` | `writer_results`: a store answer into `control_inputs`; the Will barrier answer (`apply_control_response`) | `capacity_refusal_past_deadline_closes_silently_in_both_orders` |
| `Auth` | `drain_auth_results` (`check_overdue` on the head) | `a_verdict_read_past_the_deadline_does_not_displace_an_incumbent` |
| `ReloadAsk` | `reload_if_asked`, `reload_begin` | `capacity_refusal_past_deadline_closes_silently_in_both_orders` |
| `DispatchFirst` | the first `dispatch` of the turn | `committed_open_past_deadline_reconciles_persistent_will_without_reentry` |
| `ReloadProgress` | `reload_progress`: `reload_finish`, `expire_held`, `reload_read`, `reload_begin` | `chained_reload_keeps_queued_busy_while_output_held` |
| `Conns` | `connections_at`: the deadline sweep (`Runtime::peer_deadline_check`) and `pump_will_connects` | `capacity_refusal_past_deadline_closes_silently_in_both_orders` |
| `DrainStep` | `drain_inputs`: the owner's step of an input, `lifecycle_plan`, `classify_other_input`, then `dispatch_returning_accepted` | `committed_open_past_deadline_reconciles_persistent_will_without_reentry` |
| `DispatchSecond` | the last `dispatch` of the turn | `committed_open_past_deadline_reconciles_persistent_will_without_reentry` |
| `TurnEnded` | the turn's end (`settle_peer_deadlines` arms what `pending_peers` lists) | none: no state changes |

## Running

From `mqttiumd/`:

```bash
python3 -B models/check_models.py
python3 ../tools/formal/run_tlc.py --models-dir models/connect-budget --coverage
```
