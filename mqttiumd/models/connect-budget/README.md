# The CONNECT budget in one turn

Two models of what the coordinator does with a CONNECT it has taken once
the CONNECT's budget has passed and its answer (busy, refusal or CONNACK)
has not yet entered the connection's output queue. Their repaired mode is
the code of the repair (`Runtime::expire_overdue_connects` and the guards
around it, commits 29f72e585 and c5df93a30), checked beside the code it
replaced. They are
runtime-tier evidence, not a proof of the Rust code and not a replacement
for its tests.

| Module | Status | Question |
| - | - | - |
| `MConnectBudget` | refinement | In one serving turn, or on the shutdown path, does the outcome of an overdue taken CONNECT depend on the order of the steps or on drains nested in them; can anything move it on past its budget; does a closing peer stay in a waiting structure; is a committed open's close obligation kept; is a queued pre-CONNACK refusal cancelled or left unscheduled? |
| `MConnectHeap` | refinement | Does the top-of-turn selection (`PeerDeadlines::take_due_connects`) select exactly the overdue CONNECTs from the mixed deadline index, and leave the index as it found it? |

Both sidecars apply to the head (`applies_to: head`). Every released
configuration names the commit that fixed it and the test that replays
it; every guard names its replay, except `mut-early-drop-req`, held by a
neighbouring test whose schedule differs (see its sidecar entry). All the
tests are in `crates/mqttiumd/src/runtime_tests/admitted_open_deadline.rs`.

## Scope and abstractions of `MConnectBudget`

- **Peers.** P1 is the CONNECT under study; its state is one record. P2 is
  an unrelated TLS connection, present only as the place where its close
  re-enters `drain_inputs` (`P2Sites`): at the top-of-turn latch (P2 also
  due), in `reload_if_asked`, in a chained reload inside
  `reload_progress`, in `connections_at`, in the close list of the
  dispatch that applied P1's session change (`tail`), or nowhere; before or
  after P1's own handling in that step. On the shutdown path P2 is the other peer
  `shutdown_sessions` closes, of lower or higher generation. Only P1's own
  close and P2's close drain; several independently placed nested drains
  are not modelled.
- **Initial stages** (`Stages`, the rows of the design's table, plus
  `result_fresh`: a certain rejection in `control_inputs` for a CONNECT not
  yet due, a reload victim): the
  CONNECT waiting for a place in the password check pool, its check
  queued, running, its verdict unread, a stale Retry unread; held by a
  reload; waiting for the Will barrier; the open
  unplanned or parked in the lifecycle queue; the open with the owner or
  the writer, with no store answer in the turn (Persist unsent, reply
  unread or undecided) or with its answer coming (commit, certain
  rejection); the answer already in `control_inputs`;
  `SessionChanged(Opened)` and the CONNACK in the outbox; the session
  installed and the CONNACK alone retained; a refusal in the outbox; a busy
  or not-authorized CONNACK on the output; a success CONNACK on the output;
  a takeover whose close was decided earlier (latched, or retired with its
  TLS close unfinished; by its budget or by another cause) while it was in
  one waiting structure (Will waiter, held set, lifecycle queue, or the
  password check for a latched close). A Will waiter may also be in the
  second Will index (a positive answer read earlier, its retry due or its
  next answer awaited). `pending` is set as the code sets it: at admission
  and by an installed session until its CONNACK enters the output; a
  password check or a reload hold is not pending. The planned row is empty
  at the start of a turn.
- **Fixed external facts** (record `f`): takeover begun, TLS or plain, the
  output's answer to an offer (accepted, or full / oversized), an earlier
  effect blocking the outbox at the start, the store's answer, the owner
  having applied ConnectionClosed first (it then suppresses the CONNACK
  frame of a commit, never its session change, and a rejection's
  refusal), the Will barrier's answer (clear,
  positive) or a due retry with or without room, a reload touching the
  principal when the open would begin (rehold), a reload event ending, a
  SIGHUP read meanwhile (chained) and whether its file closes P1's
  principal, a fresh reload whose file closes P1's principal, the
  generation order at shutdown, and on the shutdown path
  whether P1 is due. Only the order of the steps varies.
- **Held state.** `wire` is the held queue state of P1's output: a frame
  offered and accepted stays queued for the whole turn (the output is
  held), and a close cancels it. `offered` records every offer attempted,
  whether the output takes it or not. A TLS close does not finish in the turn.
  A write made before a revocation, which changes the bytes the client
  sees, is not modelled.
- **Orders.** Released: the steps in the order of `Runtime::turn_from`,
  then `settle_peer_deadlines`; inside `connections_at` the pump first,
  then the visits. Repaired: pass 1 and pass 2 of the latch, then the same
  steps in any order, the settle last. A dispatch stops at a session
  change: `session_changed` applies it and returns, the dispatch's close
  list runs, and the CONNACK behind the change waits for the next
  dispatch (`drain_inputs` dispatches again). Shutdown: the closes of
  `shutdown_sessions` first (preceded in the repair by the latch of every
  taken, unanswered CONNECT, overdue or not, closing with `shutdown`
  unless a decoded packet of its prefix decides the close, which is not
  modelled; nothing is offered; the budget is a serving rule),
  then `writer_results`, `connections()`, `drain_inputs` and `dispatch` in
  any order (in code order before the repair and for its mutant).

Each operator encodes the predicate of the function its comment names:
`Overdue` is `Runtime::connect_overdue_at`; `BusyClass` the classification
of `expire_taken_connect` (and of the released `peer_deadline_check`,
same order: a held CONNECT busy unless a takeover began, a password check
busy, `withdraw_cancellable_attempt` busy, any other closed without
CONNACK); `Latch` is pass 1 (`expire_busy`, `expire_silently`); `Close` is
`close` (an earlier latched code wins, a queued frame cancelled, TLS
drains again); `Finish` is `finish_close` (a submitted open sealed, its
request kept beside the seal; DetachSession / EndSessionWill for an
installed session; every waiting structure emptied); `Answer` is a
pre-CONNACK refusal offer (accepted: the closing reply latched and the
peer listed, or visited at once for a refusal of the sink; full or
oversized: `close`) or, with no frame, a close; `Drain` is `drain_inputs`
(the owner's step of a store answer, the rejection's cleanup after the
drain's dispatches; `lifecycle_plan` and `classify_other_input`);
`ApplyChange` is `session_changed` (connected set, pending kept; a closed
peer's commit reconciled from its seal and kept request); `ApplyConnack`
is the sink's `SendFrame` (filter, offer, retained when full, pending
cleared on acceptance); `Refuse` is the sink's `Effect::SessionRefused`
(table presence only before the repair); `Victims` and `VictimAct` are
`reload_begin` (the `live` selection first, a carried CONNECT searched
among the selected victims only, the victims then handled in order);
`FirstRelease` and `SecondRelease` are `reload_finish`'s `expire_held`
(released only; a takeover closed directly) and its second release check;
`WillAnswer` is the Will barrier branch of `apply_control_response`
(ignored once the waiter is gone; second index, rehold or open); `Pump` is
`pump_will_connects`; `Abandon` is `abandon_pending_connect`.

## Scope of `MConnectHeap`

Two peers, instants 0 to 3, the pass at instant 2. Each peer is taken or
not, closing or not, answered or not (a success CONNACK queued in an
earlier turn), with its actual CONNECT instant. An owed CONNECT has its
entry at that instant or earlier (stale, as after a takeover extension),
or none in one configuration; an answered or closing one may keep its
armed entry at any earlier instant, or have none. Each peer may have one
entry of another kind. The pass takes due entries in the order of their
instants (ties either way) as `take_due_connects` does: another kind put
back; a CONNECT no longer owed dropped, one moved later put back at its
actual instant, one not taken put back, a taken one selected. The code
leaves an entry it passes over in its place, where the model takes it out
and puts it back at the end of the pass; the model calls the ordered index
`heap`. The overdue set is computed from the peers, not from the index.
Real maintenance of the index (`touch`, `prune`, the armed bits, cache
invalidation) is not modelled.

## Properties

`MConnectBudget`:

- `TurnOrderIndependence`: every completed modelled schedule ends with
  `<<wire, close code, committed open left unreconciled>>` equal to the
  table's cell for its initial state. Serving: busy and `server_busy`
  (silent `server_busy` when the offer fails) for a withdrawable attempt
  with no takeover; no CONNACK and `connect_deadline` otherwise; a queued
  answer keeps its outcome, except that a success CONNACK may be revoked
  by a fresh reload. Shutdown: nothing left queued; the earlier latched
  code, else `shutdown`. Independence here means agreement with this
  expected table over every completed modelled schedule; the serving
  table covers a CONNECT past its budget (the `result_fresh` stage, not
  yet due, is checked by the other properties only).
- `NoCancelledPreConnackFlush` (serving only): a busy or refusal accepted
  before any success CONNACK is not cancelled in the turn, also when a
  reload victim, not yet due, has its refusal queued by a drain nested in
  an earlier victim's close (each victim is revalidated at its own turn). On the shutdown
  path every queued frame is cancelled by the peer's close: the design
  does not say how a queued refusal would be flushed there, and nothing is
  claimed.
- `CloseIntentPreservedOnLateOpened`: a committed open whose peer is
  closing keeps its obligation. Before its change is applied: its
  submitted request and, once the peer has left the table, its seal beside
  it. After: DetachSession / EndSessionWill queued once the peer has left,
  its installed session while it retires. The contents of the intent are
  not modelled.
- `NoPostBudgetAdvance`: nothing moves an overdue P1 on (admission, open
  queued or planned, rehold, barrier, incumbent closed, CONNACK, refusal
  frame), beyond its expiry's own busy.
- `NoDrainInsideSessionChanged`: `session_changed` never re-enters
  `drain_inputs` (a flag set by the call; the repaired design has no close
  there, so it holds there by construction).
- `NoClosingPeerWaiting`: a closing peer is in no waiting structure; only
  its submitted request row may stay.
- `FlushArmed` (serving): at the end of the turn a pre-CONNACK frame on the
  output has had its visit (closing flush begun) and its peer listed in
  `pending_peers` (fallback armed by the settle).
- `NoDrainBeforeLatch`: no drain runs in pass 1 while a due CONNECT is
  still unlatched, and none is still overdue when pass 1 ends.
- `NoOfferDuringShutdown`: on the shutdown path no frame is offered
  (attempted, accepted or not): no busy, no CONNACK, no refusal.

`MConnectHeap`: `SelectedIsOverdue` (when the pass ends, before any close
of pass 2 can drain, the selected set equals the overdue set; the
conjunction of `AllDueLatched` and `NoEarlyLatch`), `EntriesRestored`,
`NotDueKeepsEntry`.

## What the models do not cover

One turn shows safety at its end, nothing over later turns: not the write
of a queued frame, not the reconciliation carried out, not the cleanup of
a TLS peer that retires later, not the timing of the write deadline or of
the close-flush fallback, not the next stop boundary. Also outside: an
outbox whose backpressure changes during the turn (it is blocked from the
start or by a retained CONNACK); several nested drains placed
independently; a stop request in the middle of a turn; partial drains of
the writer's results; real index maintenance; the contents of the close
intent; plain peers that drain in their close because they hold frames or
terminal facts (only TLS drains here); the decoded prefix that may decide
a close (`judge_prefix`, `latch_prefix_decision`; on the shutdown path the
prefix's code instead of `shutdown`, and the drain of the inputs before a
prefix's close in pass 2); planning refused for room or by a takeover (a
planned open is admitted); writes made before a revocation; the saved
CONNECT version and maximum packet size for a busy; the assigned
identifier kept across a full lane; the order of the survivors of the
held set; several CONNECTs selected by one `pump_will_connects`, whose
selections the pump checks again after each refusal or close; an input
end reserved for a CONNECT not yet answered, taken as the first terminal
decision for its unsubmitted work (the abandon at the reservation).

What is exercised: every branch a reach configuration names is reached.
The classify drop of a closing peer's planned open (row 7) is reached only
under `skip_lifecycle` (`reach-plan-drop`, which checks no other
property): once the attempt leaves the lifecycle queue at its first
terminal decision, no closing open reaches the planner. The reload fence
(`expire_overdue` in `reload_begin`) exists only before the repair. The
dropped verdict branch assumes the password results are drained in the
turn, which needs another waiter whose verdict is ready; otherwise the
verdict stays unread. In the repaired mode, live verdicts, held admissions
and the re-entry of `session_changed` are unreachable by construction (the
latch comes first), and so is the refusal of a carried CONNECT by a chained
reload (an overdue held CONNECT has left the hold).

## Configurations

| Configuration | Kind | Constants | Expected | Shows |
| - | - | - | - | - |
| `MConnectBudget-repaired-local` | repaired | password check, held, Will wait (second index or not), lifecycle queue; P2 at the latch, a reload, a chained reload, the visits | every property holds | |
| `MConnectBudget-repaired-owner` | repaired | owner, store answer (also `result_fresh`), outbox stages, the owner told of the close first; the same P2 sites and `tail` | the same | |
| `MConnectBudget-repaired-answered` | repaired | queued refusal or CONNACK, retiring; the P2 sites of `local` | the same | |
| `MConnectBudget-repaired-shutdown` | repaired | `Shutdown`, every stage, P1 due or not | the same | the latch before the first close, nothing offered |
| `MConnectBudget-released-chained-reload` | released | held, chained reload | `NoCancelledPreConnackFlush` violated | |
| `MConnectBudget-released-refusal-order` | released | owner, store answer; P2 by a reload | `TurnOrderIndependence` violated | |
| `MConnectBudget-released-reentry-opened` | released | owner, change in the outbox | `NoDrainInsideSessionChanged` violated | |
| `MConnectBudget-released-shutdown-order` | released | `Shutdown`, a CONNACK or a refusal retained | `NoOfferDuringShutdown` violated | |
| `MConnectBudget-released-shutdown-expiry` | released | `Shutdown`, withdrawable stages, due | `NoOfferDuringShutdown` violated | the shutdown path as first built (`shutdown_expiry`): an overdue CONNECT's busy offered |
| `MConnectBudget-released-victim-recheck` | released | `result_fresh`; P2 by a reload | `NoCancelledPreConnackFlush` violated | |
| `MConnectBudget-mut-early-drop-req` | guard | owner, store answer | `CloseIntentPreservedOnLateOpened` violated | a commit cleaned up like a rejection |
| `MConnectBudget-mut-skip-will-retry` | guard | retiring, retry due | `NoPostBudgetAdvance` violated | the Will indexes not emptied; retry only |
| `MConnectBudget-mut-skip-will-answer` | guard | retiring, clear answer | the same | the same; answer only |
| `MConnectBudget-mut-skip-will-pending` | guard | retiring Will waiter with an earlier positive answer | `NoClosingPeerWaiting` violated | the second Will index alone not emptied |
| `MConnectBudget-mut-skip-held` | guard | retiring, held | the same | the held set not emptied |
| `MConnectBudget-mut-skip-lifecycle` | guard | retiring, lifecycle queue | the same | the lifecycle queue not emptied |
| `MConnectBudget-mut-shutdown-unbatched` | guard | `Shutdown`, a CONNACK or a refusal retained | `NoOfferDuringShutdown` violated | no latch before the first close |
| `MConnectBudget-mut-no-victim-recheck` | guard | `result_fresh`; P2 by a reload | `NoCancelledPreConnackFlush` violated | victims not revalidated at their own turn |
| `MConnectBudget-mut-busy-unscheduled` | guard | held, Will wait | `FlushArmed` violated | the busy not listed |
| `MConnectBudget-mut-one-pass` | guard | lifecycle queue, P2 due | `NoDrainBeforeLatch` violated | P2 closed before P1 is latched |
| `MConnectBudget-mut-miss-latch` | guard | password verdict unread | `NoDrainBeforeLatch` violated | pass 1 ends with P1 unlatched |
| `MConnectBudget-reach-*` | reach | one stage each | its witness violated | the branch it names is reached in the repair: refusal consumed, CONNACK filtered, the reload's live filter skipping a queued refusal, a store answer stepped in a closing peer's nested drain, a Will answer ignored, a failed busy offer, a verdict dropped |
| `MConnectBudget-reach-plan-drop` | reach | `skip_lifecycle`; lifecycle queue, retiring | its witness violated | the planner's drop of a closing peer's open (only that witness checked) |
| `MConnectBudget-reach-released-reload-fence` | reach | live lookup, open, owner, installed; P2 by a reload | its witness violated | the released reload fence runs |
| `MConnectHeap-repaired` | repaired | stale entries, answered and closing peers | every property holds | |
| `MConnectHeap-mut-stop-at-head` | guard | | `AllDueLatched` violated | the pass stops at an entry of another kind |
| `MConnectHeap-mut-no-revalidate` | guard | | `NoEarlyLatch` violated | a stale entry selected early |
| `MConnectHeap-mut-no-answer-check` | guard | | `NoEarlyLatch` violated | an answered CONNECT's old entry selected |
| `MConnectHeap-mut-drop-stash` | guard | | `EntriesRestored` violated | entries set aside lost |
| `MConnectHeap-mut-drop-stale` | guard | | `NotDueKeepsEntry` violated | a stale entry not armed again |
| `MConnectHeap-mut-missing-entry` | guard | `AllowMissing` | `AllDueLatched` violated | an index that lost an entry: the completeness the debug scan checks |

## Counterexamples

- `released-chained-reload`: held, no takeover; `reload_finish`'s
  `expire_held` queues busy; the chained `reload_begin` selects the peer
  (no retire code), `expire_overdue` is false (closing), and the close with
  `policy_reload` cancels the busy.
- `released-refusal-order`: certain rejection, TLS, no P2; the sweep in
  `connections_at` closes P1, its own drain steps the rejection, and the
  sink, which tests table presence only, offers 0x97 to the retiring peer:
  accepted, against the silent cell.
- `released-reentry-opened`: the change of an overdue TLS P1 applied by
  the first `dispatch`; `session_changed`'s `expire_overdue` closes it and
  the close drains inside `session_changed`.
- `released-shutdown-order`: a P1 not yet due whose CONNACK is retained, a
  lower P2 closed first; P2's drain dispatches the CONNACK, offered during
  shutdown.
- `mut-early-drop-req`: the commit stepped in P1's own TLS close (pass 2)
  while an earlier effect blocks the outbox; the cleanup drops the request
  before the change is applied, leaving nothing to carry the close
  obligation.
- `mut-skip-will-retry` / `-answer`: a takeover closed earlier, its TLS
  close unfinished, still in the Will indexes; the pump sends its barrier
  again / the clear answer queues its open.
- `mut-skip-will-pending`, `mut-skip-held`, `mut-skip-lifecycle`: a
  takeover whose close was decided by another cause (its input ended), its
  TLS close unfinished, still in the second Will index / the held set /
  the lifecycle queue when the turn begins.
- `mut-shutdown-unbatched`: as `released-shutdown-order`, on the repair.
- `released-shutdown-expiry`: a withdrawable CONNECT past its budget at
  shutdown; the path as first built expires it and offers its busy.
- `released-victim-recheck` / `mut-no-victim-recheck`: a reload closes the
  TLS P2 first; its drain steps the rejection of P1, not yet due, and 0x97
  is queued; P1's own victim close then cancels it.
- `mut-busy-unscheduled`: the busy is accepted but its peer is not listed:
  no visit, no fallback at the settle.
- `mut-one-pass`: P2 closed before P1 is latched; its drain runs while P1
  is due.
- `mut-miss-latch`: the index misses P1, its verdict unread; pass 1 ends
  with it overdue.
- `MConnectHeap` guards: each the one-step counterexample its name says.

## Replays

All in `crates/mqttiumd/src/runtime_tests/admitted_open_deadline.rs`.

| Configuration | Test | Fixed by |
| - | - | - |
| `released-chained-reload` | `chained_reload_keeps_queued_busy_while_output_held` | 29f72e585 |
| `released-refusal-order` | `capacity_refusal_past_deadline_closes_silently_in_both_orders` | 29f72e585 |
| `released-reentry-opened` | `committed_open_past_deadline_reconciles_persistent_will_without_reentry` | 29f72e585 |
| `released-shutdown-order`, `mut-shutdown-unbatched` | `shutdown_offers_no_connack_to_a_connect_not_yet_due` | c5df93a30 |
| `released-shutdown-expiry` | `shutdown_offers_no_busy_to_an_overdue_held_connect` | c5df93a30 |
| `released-victim-recheck`, `mut-no-victim-recheck` | `a_refusal_queued_by_an_earlier_victims_close_is_flushed` (the other order: `a_victim_closed_by_the_reload_drops_its_later_refusal`) | c5df93a30 |
| `mut-busy-unscheduled` | `a_busy_answer_past_its_budget_is_scheduled_with_no_other_event` | |
| `mut-one-pass` | `two_connects_past_their_budget_are_decided_before_either_closes` | |
| `mut-miss-latch`, `MConnectHeap-mut-missing-entry` | `a_connect_deadline_missing_from_the_index_fails_the_turn` | |
| `mut-skip-will-answer` | `abandon_on_input_end_leaves_the_will_indexes_at_once` | |
| `mut-skip-will-retry`, `mut-skip-will-pending` | `abandon_on_input_end_drops_a_due_will_retry` (the second index seeded) | |
| `mut-skip-held` | `abandon_on_input_end_leaves_the_reload_hold_at_once` | |
| `mut-skip-lifecycle` | `abandon_on_input_end_leaves_the_lifecycle_queue_at_once` | |
| `mut-early-drop-req` | neighbour: `committed_open_past_deadline_reconciles_persistent_will_without_reentry` | |
| `MConnectHeap-mut-stop-at-head`, `-mut-drop-stash` | `a_due_connect_behind_an_earlier_entry_of_another_kind_is_expired` | |
| `MConnectHeap-mut-no-revalidate`, `-mut-drop-stale` | `a_connect_deadline_extended_by_its_takeover_expires_at_its_extension` | |
| `MConnectHeap-mut-no-answer-check` | `every_state_of_a_taken_connect_ends_as_the_budget_table_says` (its success-queued cell plants a stale armed entry) | |

The table of the repaired mode's initial stages is
`every_state_of_a_taken_connect_ends_as_the_budget_table_says`; the
shutdown of a CONNECT past its budget is
`shutdown_decides_a_connect_past_its_budget_before_its_first_close`.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Step0Pass1` | `Runtime::expire_overdue_connects` at the top of `turn_from`: `take_due_connects`, then `expire_taken_connect` for each (no close, no drain) | `two_connects_past_their_budget_are_decided_before_either_closes`, `every_state_of_a_taken_connect_ends_as_the_budget_table_says` |
| `Step0Pass2` | `after_connect_expiry`: the latched closes | `two_connects_past_their_budget_are_decided_before_either_closes` |
| `ShutdownLatch` | `shutdown_sessions` before its first close: every taken unanswered CONNECT latched closing with `shutdown` | `shutdown_offers_no_connack_to_a_connect_not_yet_due`, `shutdown_offers_no_busy_to_an_overdue_held_connect` |
| `ShutdownClose` | `shutdown_sessions`: `close_decided` on every peer in generation order | `shutdown_offers_no_connack_to_a_connect_not_yet_due` |
| `Writer` | `writer_results`: a store answer into `control_inputs`; the Will barrier answer | `abandon_on_input_end_leaves_the_will_indexes_at_once` |
| `Auth` | `drain_auth_results` (`check_overdue` before the repair) | `a_connect_deadline_missing_from_the_index_fails_the_turn` |
| `ReloadAsk` | `reload_if_asked`, `reload_begin` | `a_refusal_queued_by_an_earlier_victims_close_is_flushed` |
| `DispatchFirst` | the first `dispatch` of the turn | `committed_open_past_deadline_reconciles_persistent_will_without_reentry` |
| `ReloadProgress` | `reload_progress`: `reload_finish` (`expire_held` before the repair), `reload_read`, `reload_begin` | `chained_reload_keeps_queued_busy_while_output_held`, `abandon_on_input_end_leaves_the_reload_hold_at_once` |
| `Conns` | `connections_at`: `pump_will_connects`, then the due entries (`peer_deadline_check`) and the listed peers' visits | `abandon_on_input_end_drops_a_due_will_retry`, `a_busy_answer_past_its_budget_is_scheduled_with_no_other_event` |
| `DrainStep` | `drain_inputs`: the owner's step of an input, `lifecycle_plan`, `classify_other_input`, `dispatch_returning_accepted` until it stops | `capacity_refusal_past_deadline_closes_silently_in_both_orders`, `abandon_on_input_end_leaves_the_lifecycle_queue_at_once` |
| `DispatchSecond` | the last `dispatch` of the turn | `committed_open_past_deadline_reconciles_persistent_will_without_reentry` |
| `Settle` | `settle_peer_deadlines`: the listed peers armed | `a_busy_answer_past_its_budget_is_scheduled_with_no_other_event` |
| `TurnEnded` | the turn's end | none: no state changes |
| `Pop` | `PeerDeadlines::take_due_connects`: one due entry popped and revalidated | `a_due_connect_behind_an_earlier_entry_of_another_kind_is_expired`, `a_connect_deadline_extended_by_its_takeover_expires_at_its_extension` |
| `Restore` | the entries set aside put back | `a_due_connect_behind_an_earlier_entry_of_another_kind_is_expired` |
| `PassEnded` | the pass's end | none: no state changes |

## Running

From `mqttiumd/`:

```bash
MQTTIUM_MODELS_ALLOW_PENDING=1 python3 -B models/check_models.py
python3 ../tools/formal/run_tlc.py --models-dir models/connect-budget --coverage
```
