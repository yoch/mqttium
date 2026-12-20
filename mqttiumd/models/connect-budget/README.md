# The CONNECT budget in one turn

Two models of what the coordinator does with a CONNECT it has taken once
the CONNECT's budget has passed and its answer (busy, refusal or CONNACK)
has not yet entered the connection's output queue. They specify the
proposed repair, checked beside the code of the head it replaces. They are
runtime-tier evidence, not a proof of the Rust code and not a replacement
for its tests.

| Module | Status | Question |
| - | - | - |
| `MConnectBudget` | specification | In one serving turn, or on the shutdown path, does the outcome of an overdue taken CONNECT depend on the order of the steps or on drains nested in them; can anything move it on past its budget; does a closing peer stay in a waiting structure; is a committed open's close obligation kept; is a queued pre-CONNACK refusal cancelled or left unscheduled? |
| `MConnectHeap` | specification | Does the top-of-turn selection latch exactly the due taken CONNECTs from the mixed deadline index, and leave the index as it found it? |

Both sidecars apply to the proposed repair (`applies_to: proposed`), whose
code and deterministic tests are not merged yet: every released and guard
configuration names its replay as `pending`. The checker accepts them only
with `MQTTIUM_MODELS_ALLOW_PENDING=1`; the gate refuses `proposed` and
`pending`. Once the repair and its tests are merged, the sidecars become
`refinement` and `applies_to: head`, with `tests`, `replays`, `replayed_by`
and `fixed_by`.

## Scope and abstractions of `MConnectBudget`

- **Peers.** P1 is the CONNECT under study; its state is one record. P2 is
  an unrelated TLS connection, present only as the place where its close
  re-enters `drain_inputs` (`P2Sites`): at the top-of-turn latch (P2 also
  due), in `reload_if_asked`, in a chained reload inside
  `reload_progress`, in `connections_at`, or nowhere; before or after P1's
  own handling in that step. On the shutdown path P2 is the other peer
  `shutdown_sessions` closes, of lower or higher generation. Only P1's own
  close and P2's close drain; several independently placed nested drains
  are not modelled.
- **Initial stages** (`Stages`, the rows of the design's table): the
  password check queued, running, its verdict unread, a stale Retry
  unread; held by a reload; waiting for the Will barrier; the open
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
  password check for a latched close). The planned row is empty at the
  start of a turn.
- **Fixed external facts** (record `f`): takeover begun, TLS or plain, the
  output's answer to an offer (accepted, or full / oversized), an earlier
  effect blocking the outbox at the start, the store's answer, the owner
  having applied ConnectionClosed first, the Will barrier's answer (clear,
  positive) or a due retry with or without room, a reload touching the
  principal when the open would begin (rehold), a reload event ending, a
  SIGHUP read meanwhile (chained), a fresh reload whose file closes P1's
  principal, the generation order at shutdown, and on the shutdown path
  whether P1 is due. Only the order of the steps varies.
- **Held state.** `wire` is the queue state of P1's output: a frame
  offered and accepted stays queued for the whole turn (the output is
  held), and a close cancels it. A TLS close does not finish in the turn.
  A write made before a revocation, which changes the bytes the client
  sees, is not modelled.
- **Orders.** Released: the steps in the order of `Runtime::turn_from`,
  then `settle_peer_deadlines`; inside `connections_at` the pump first,
  then the visits. Repaired: pass 1 and pass 2 of the latch, then the same
  steps in any order, the settle last. Shutdown: the closes of
  `shutdown_sessions` first (preceded by the all-peer latch in the repair),
  then `writer_results`, `connections()`, `drain_inputs` and `dispatch` in
  any order (in code order for the head and its mutant).

Each operator encodes the predicate of the function its comment names:
`Overdue` is `Runtime::connect_overdue`; `Withdrawable` the withdrawals of
`Runtime::peer_deadline_check`; `Close` is `close` (an earlier latched code
wins, the password check forgotten, a queued frame cancelled, TLS drains
again); `Finish` is `finish_close` (a submitted open sealed, its request
kept beside the seal; DetachSession / EndSessionWill for an installed
session; every waiting structure emptied); `Reply` is a pre-CONNACK refusal
offer (accepted: the closing reply latched and the peer listed, or visited
at once for a refusal of the sink; full or oversized: `close`);
`StepResult` is the owner's step of a store answer, the rejection's cleanup
after the dispatch; `ApplyChange` is `session_changed` (the change leaves
the outbox, the CONNACK stays behind it; connected set, pending kept);
`ApplyConnack` is the sink's `SendFrame` (filter, offer, retained when
full, pending cleared on acceptance); `Refuse` is the sink's
`Effect::SessionRefused` (table presence only on the head); `ReloadCloses`
is `reload_begin` (a carried CONNECT removed and refused, the `live`
filter, `expire_overdue` on the head); `FirstRelease` and `SecondRelease`
are `reload_finish`'s `expire_held` (a takeover closed directly) and its
second release check; `WillAnswer` is the Will barrier branch of
`apply_control_response` (ignored once the waiter is gone; reschedule,
rehold or open); `Pump` is `pump_will_connects` (the head's skip of an
overdue waiter, a retry waiting for room); `Abandon` is the proposed
`abandon_pending_connect`.

## Scope of `MConnectHeap`

Two peers, instants 0 to 3, the pass at instant 2. Each peer is taken or
not, closing or not, with its actual CONNECT instant. Its CONNECT entry is
at that instant or earlier (stale, as after a takeover extension), or
missing in one configuration; each peer may have one entry of another
kind. The pass pops due entries in heap order (ties either way), latches a
due taken CONNECT, arms a stale one again at its actual instant, stashes
the rest and restores them. The due set is computed from the peers, not
from the heap. Real heap maintenance (`touch`, `prune`, the armed bits,
cache invalidation) is not modelled.

## Properties

`MConnectBudget`:

- `TurnOrderIndependence`: every completed modelled schedule ends with
  `<<wire, close code, committed open left unreconciled>>` equal to the
  table's cell for its initial state. Serving: busy and `server_busy`
  (silent `server_busy` when the offer fails) for a withdrawable attempt
  with no takeover; no CONNACK and `connect_deadline` otherwise; a queued
  answer keeps its outcome, except that a success CONNACK may be revoked
  by a fresh reload. Shutdown: nothing left queued, the earlier latched
  code or `shutdown`.
- `NoCancelledPreConnackFlush` (serving only): a busy or refusal accepted
  before any success CONNACK is not cancelled in the turn. On the shutdown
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
- `NoDrainBeforeLatch`: no drain runs during the top-of-turn latch while a
  due CONNECT is still unlatched.
- `NoOfferDuringShutdown`: no frame is offered on the shutdown path.

`MConnectHeap`: `AllDueLatched`, `NoEarlyLatch`, `EntriesRestored`,
`NotDueKeepsEntry`.

## What the models do not cover

One turn shows safety at its end, nothing over later turns: not the write
of a queued frame, not the reconciliation carried out, not the cleanup of
a TLS peer that retires later, not the timing of the write deadline or of
the close-flush fallback, not the next stop boundary. Also outside: an
outbox whose backpressure changes during the turn (it is blocked from the
start or by a retained CONNACK); several nested drains placed
independently; a stop request in the middle of a turn; partial drains of
the writer's results; real heap maintenance; the contents of the close
intent; plain peers that drain in their close because they hold frames or
terminal facts (only TLS drains here); the decoded prefix that may decide
a close (`judge_prefix`); planning refused for room or by a takeover (a
planned open is admitted); the saved CONNECT version and maximum packet
size for a busy; the assigned identifier kept across a full lane; the
order of the survivors of the held set.

What is exercised: every branch a reach configuration names is reached in
the repaired mode. The classify drop of a closing peer's planned open (row
7) is reached only under `mut-skip-lifecycle`: once the attempt leaves the
lifecycle queue at its first terminal decision, no closing open reaches
the planner. In the repaired mode, live verdicts, held admissions and the
re-entry of `session_changed` are unreachable by construction (the latch
comes first).

## Configurations

| Configuration | Kind | Constants | Expected | Shows |
| - | - | - | - | - |
| `MConnectBudget-repaired-local` | repaired | password check, held, Will wait, lifecycle queue; every P2 site | every property holds | |
| `MConnectBudget-repaired-owner` | repaired | owner, store answer, outbox stages; every P2 site | the same | |
| `MConnectBudget-repaired-answered` | repaired | queued refusal or CONNACK, retiring; every P2 site | the same | |
| `MConnectBudget-repaired-shutdown` | repaired | `Shutdown`, every stage, P1 due or not | the same | the all-peer latch |
| `MConnectBudget-released-chained-reload` | released | held, chained reload | `NoCancelledPreConnackFlush` violated | |
| `MConnectBudget-released-refusal-order` | released | owner, store answer; P2 by a reload | `TurnOrderIndependence` violated | |
| `MConnectBudget-released-reentry-opened` | released | owner, change in the outbox | `NoDrainInsideSessionChanged` violated | |
| `MConnectBudget-released-shutdown-order` | released | `Shutdown`, answers retained | `NoOfferDuringShutdown` violated | |
| `MConnectBudget-mut-early-drop-req` | guard | owner, store answer | `CloseIntentPreservedOnLateOpened` violated | a commit cleaned up like a rejection |
| `MConnectBudget-mut-skip-will-retry` | guard | retiring, retry due | `NoPostBudgetAdvance` violated | the Will indexes not emptied; retry only |
| `MConnectBudget-mut-skip-will-answer` | guard | retiring, clear answer | the same | the same; answer only |
| `MConnectBudget-mut-skip-held` | guard | retiring | the same | the held set not emptied |
| `MConnectBudget-mut-skip-lifecycle` | guard | retiring | `NoClosingPeerWaiting` violated | the lifecycle queue not emptied |
| `MConnectBudget-mut-shutdown-unbatched` | guard | `Shutdown`, answers retained | `NoOfferDuringShutdown` violated | no all-peer latch |
| `MConnectBudget-mut-busy-unscheduled` | guard | held, Will wait | `FlushArmed` violated | the latch's busy not listed |
| `MConnectBudget-mut-one-pass` | guard | lifecycle queue, P2 due | `NoDrainBeforeLatch` violated | P2 closed before P1 is latched |
| `MConnectBudget-reach-*` | reach | one stage each | its witness violated | the branch it names is reached in the repair: refusal dropped, CONNACK filtered, reload's live filter skipping a queued refusal, a store answer stepped in a closing peer's drain, a Will answer ignored, a failed busy offer, a verdict dropped |
| `MConnectBudget-reach-released-reload-fence` | reach | live lookup, open, owner, installed; P2 by a reload | its witness violated | the head's reload fence runs |
| `MConnectHeap-repaired` | repaired | stale entries | every property holds | |
| `MConnectHeap-mut-stop-at-head` | guard | | `AllDueLatched` violated | the pass stops at an entry of another kind |
| `MConnectHeap-mut-no-revalidate` | guard | | `NoEarlyLatch` violated | a stale entry latched early |
| `MConnectHeap-mut-drop-stash` | guard | | `EntriesRestored` violated | stashed entries lost |
| `MConnectHeap-mut-drop-stale` | guard | | `NotDueKeepsEntry` violated | a stale entry not armed again |
| `MConnectHeap-mut-missing-entry` | guard | `AllowMissing` | `AllDueLatched` violated | an index that lost an entry: the debug full scan the design asks for |

## Counterexamples

- `released-chained-reload`: held, no takeover; `reload_finish`'s
  `expire_held` queues busy; the chained `reload_begin` selects the peer
  (no retire code), `expire_overdue` is false (closing), and the close with
  `policy_reload` cancels the busy.
- `released-refusal-order`: certain rejection, TLS; the sweep closes P1,
  its own drain steps the rejection, and the sink, which tests table
  presence only, offers 0x97 to the retiring peer: accepted, against the
  silent cell.
- `released-reentry-opened`: the change of an overdue TLS P1 applied by
  the first `dispatch`; `session_changed`'s `expire_overdue` closes it and
  the close drains inside `session_changed`.
- `released-shutdown-order`: a pending P1 not yet due, its commit in
  `control_inputs`, a lower P2 closed first; P2's drain steps the commit,
  the change is applied and the CONNACK offered during shutdown.
- `mut-early-drop-req`: the commit stepped while an earlier effect blocks
  the outbox, P1 closing on TLS; the cleanup drops the request before the
  change is applied, leaving nothing to carry the close obligation.
- `mut-skip-will-retry` / `-answer`: a takeover closed earlier, its TLS
  close unfinished, still in the Will indexes; the pump sends its barrier
  again / the clear answer queues its open.
- `mut-skip-held`: a held takeover closed on TLS, still in the held set;
  the chained reload carries it and refuses it not-authorized: a refusal
  frame for a closing peer.
- `mut-skip-lifecycle`: the closing peer is still in the lifecycle queue
  (the planner's guard then drops its open).
- `mut-shutdown-unbatched`: as `released-shutdown-order`, on the repair.
- `mut-busy-unscheduled`: the latch's busy is accepted but its peer is not
  listed: no visit, no fallback at the settle.
- `mut-one-pass`: P2 closed before P1 is latched; its drain runs while P1
  is due.
- `MConnectHeap` guards: each the one-step counterexample its name says.

The head also fails outside these configurations (one stage with
`Mode = "released"`): a retained CONNACK or refusal sent by the first
`dispatch` before the sweep; a queued busy cancelled by a fresh reload; a
retiring takeover's waiter answered or retried; a takeover's unsubmitted
open planned by the drain of its own close.

## Replays

None yet: each released and guard configuration names a dated `pending`
in its sidecar with the schedule its replay must force.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Step0Pass1` | the top of `Runtime::turn_from`, pass 1 (proposed): latch every due taken CONNECT, no close, no drain | pending |
| `Step0Pass2` | pass 2 (proposed): the deferred closes | pending |
| `ShutdownLatch` | `shutdown_sessions` before its first close (proposed): every peer latched terminal | pending |
| `ShutdownClose` | `shutdown_sessions`: `close_decided` on every peer in generation order | pending |
| `Writer` | `writer_results`: a store answer into `control_inputs`; the Will barrier answer | pending |
| `Auth` | `drain_auth_results` (`check_overdue` on the head) | pending |
| `ReloadAsk` | `reload_if_asked`, `reload_begin` | pending |
| `DispatchFirst` | the first `dispatch` of the turn | pending |
| `ReloadProgress` | `reload_progress`: `reload_finish`, `expire_held`, `reload_read`, `reload_begin` | pending |
| `Conns` | `connections_at`: `pump_will_connects`, then the due entries (`Runtime::peer_deadline_check`) and the listed peers' visits | pending |
| `DrainStep` | `drain_inputs`: the owner's step of an input, `lifecycle_plan`, `classify_other_input`, `dispatch_returning_accepted` | pending |
| `DispatchSecond` | the last `dispatch` of the turn | pending |
| `Settle` | `settle_peer_deadlines`: the listed peers armed | pending |
| `TurnEnded` | the turn's end | none: no state changes |
| `Pop` | the pass's take of one due entry from the deadline index (proposed revalidation) | pending |
| `Restore` | the stashed entries put back | pending |
| `PassEnded` | the pass's end | none: no state changes |

## Running

From `mqttiumd/`:

```bash
MQTTIUM_MODELS_ALLOW_PENDING=1 python3 -B models/check_models.py
python3 ../tools/formal/run_tlc.py --models-dir models/connect-budget --coverage
```
