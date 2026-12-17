# The configuration reload event

`MPolicyReload` models the event a SIGHUP begins when the access
configuration is read again (`runtime/reload.rs`): the request flag of the
signal thread, the coordinator's pass and its wait, the writer's ordinary
lane, the paged purge of the copies a subscriber may no longer read with
the store's claim fence, the deferral of a page and its retry instant, the
purged deliveries handed to the core, the session of a principal the
reload removes, the CONNECT of a principal it touches, the Will gate, and
the message-expiry sweep whose input slot the purge once shared.

Each released configuration puts back, alone, one defect as it was shipped
in December 2026, the rest of the code as on this head, and keeps its
counterexample; the repaired configurations are the code on this head.

## Questions

- Once the store holds the new policy, can a copy be claimed for a
  subscriber that may no longer read it? (`NoForbiddenClaim`)
- Does an admission drafted under the old policy commit before the purge?
  (`OldPolicyAdmitsBeforePurge`)
- Can a CONNECT of a principal the reload touches be admitted while an
  event is in force, or while a SIGHUP waits for its own event?
  (`NoTouchedConnectAdmittedDuringReload`)
- Can a session of a removed principal exist once the event that removed
  it has ended? (`NoRemovedSessionAfterEventEnd`)
- Is the Will gate shut exactly while an event is in force, and is there
  at most one event at a time? (`WillGatedExactlyDuringEvent`,
  `OneEventAtATime`)
- Does the wait end by a deferred page's instant, and does the
  coordinator never wait, with no signal pending, while the event's step
  could act? (`WaitBoundCoversRetry`, `NoSleepOverImmediateWork`, the
  latter stating `Runtime::reload_immediate_work` as on this head)
- Is the sweep's answer ever discarded? (`NoSweepAnswerDiscarded`)
- In a quiet system (nothing comes from outside after some point), does
  every event complete, does a SIGHUP raised during an event start one
  that completes, is a held CONNECT released or refused, is the sweep's
  answer applied? (`QuietProgress`)

## Scope and abstractions

One coordinator, one writer and its store, the signal thread, one
narrowed live subscriber with one copy queued on each page of the purge
(`Pages = 2`), one removed principal whose session is bound to a live
connection or whose open is in flight at the start, one touched client
that may connect at any time, one admission that may be drafted under the
old policy, one message-expiry sweep request outstanding. At most two
SIGHUPs (`MaxGen = 2`), one deferred page (`MaxDefers = 1`; the clock
moves only towards its retry instant, `PAGE_RETRY` being one tick), one
time other traffic fills the writer's ordinary lane (`MaxFills = 1`), one
refusal of a batch of purged deliveries by the core (`MaxRefusals = 1`).
These bounds make every external event finite, so the system becomes
quiet; fairness is given to the broker's own threads and the store, never
to a SIGHUP, a CONNECT, a claim or other traffic (`FairBroker`).

The coordinator's pass is three steps in the order of `Runtime::turn_from`:

- `CoordHead`: `Runtime::writer_results` (the page's answer,
  `Runtime::reconcile_page_done`; the sweep's answer,
  `Runtime::apply_control_response`), `Runtime::reload_if_asked`
  (`Runtime::reload_begin`), the outbox's `Runtime::dispatch`;
- `CoordStep`: `Runtime::reload_progress`, with `Runtime::reload_send_page`,
  the revocations it queues and `Runtime::reload_complete`, which reads a
  pending SIGHUP and begins its event in the same call;
- `CoordDrain`: `Runtime::drain_inputs` (a lifecycle answer applied, a
  batch of purged deliveries taken by `Runtime::reload_expired_take` and
  accepted or refused, a CONNECT met by `Runtime::reload_hold` where it is
  read or by `Runtime::reload_rehold` where its open would go on), then
  the end of the pass: `Runtime::served_end` consumes a pending signal and
  makes another pass; otherwise `Runtime::end_pass` makes another pass when
  `Runtime::pass_runnable` holds (`Runtime::reload_immediate_work`), and
  waits otherwise, armed at the bound of `Runtime::wait_bound`, whose
  reload part is `Runtime::reload_due`.

The other threads act between two passes (`Between`), except that the
room of the writer's ordinary lane changes at any instant (`LaneFills`,
`WriterFrees`): the pass reads it at each `try_send`, the dispatch's and
then the page's. What the others publish during a pass is read by a
later pass, which their signal starts (`Wake`), and the store's state,
which a claim reads, is changed only by the writer, never by the
coordinator's pass. What matters is whether
another thread acted before a pass or after it, and both orders are
explored. The pass reads one clock (`turn_from(now)`), as the model does.

Abstractions, each stated where the code is richer:

- an answer of the store to the removed principal's open, close or
  revocation is read and applied in the same drain (`StoreAnswers` wakes;
  the code reads it in `writer_results` and applies it in the drain; an
  answer that comes after `writer_results` of a pass is read by the next
  pass, which its signal starts);
- an open of the removed principal answered during the event gives an
  unbound session (its connection was closed by `reload_begin`); answered
  before it, a bound one. A refused open (no session) is not modelled:
  it is the easier case;
- the sweep's answer carries no expired copy: the defect is its
  discarding, whatever it carries;
- the purge of the second event finds nothing (the first purged both
  copies or they were claimed before it), and the second file always
  touches the client (it refuses a carried CONNECT or holds it again,
  chosen by TLC);
- a frame that a client that does not read refuses is always in the
  outbox: it matters only to `FlushWaitsForFrames`;
- claims are switched off (`Claims = FALSE`) where no claim is in
  question: a claim has no fairness, and a claimed copy only makes a page
  remove less; the sweep (`Sweep`) is out only where its answer is in
  question (on this head the purge never takes its slot);
- progress is checked in two configurations so that each stays small:
  `repaired-liveness` (two SIGHUPs, a deferred page, a refused batch) and
  `repaired-liveness-full-lane` (one SIGHUP, a deferred page, the writer's
  lane full once). Both at once (227,289 states without the property)
  take TLC's periodic liveness checks past the runner's 15 minutes.

## Configurations

| Configuration | Mutation (shipped until) | Expected |
| - | - | - |
| `repaired-safety` | `none` | every safety invariant holds, deadlock checking on |
| `repaired-liveness` | `none`, `MaxFills = 0` | `QuietProgress` holds under `FairSpec`, deadlock checking on |
| `repaired-liveness-full-lane` | `none`, `MaxGen = 1`, `MaxRefusals = 0` | `QuietProgress` holds under `FairSpec`, deadlock checking on |
| `reach-claim-in-window` | `none` | `NeverClaimInWindow` violated: a claim between SIGHUP and the visibility point is reachable (by design) |
| `released-missing-retry-instant` | `MissingRetryInstant` (d80757ada) | `WaitBoundCoversRetry` violated |
| `released-missing-retry-instant-liveness` | `MissingRetryInstant` (d80757ada) | `QuietProgress` violated |
| `released-second-request-not-runnable` | `SecondRequestNotRunnable` (d80757ada) | `QuietProgress` violated |
| `released-late-commit-not-runnable` | `LateCommitNotRunnable` (d80757ada) | `QuietProgress` violated |
| `released-shared-expiry-slot` | `SharedExpirySlot` (d80757ada) | `NoSweepAnswerDiscarded` violated |
| `released-fence-absent` | `FenceAbsent` (log store until 023449919, every store until e9a893b68) | `NoForbiddenClaim` violated |
| `released-fence-on-page-answer` | `FenceOnPageAnswer` (SQLite and volatile stores, e9a893b68 to 023449919) | `NoForbiddenClaim` violated |
| `released-ignore-opening` | `IgnoreOpening` (c7ad704ae) | `NoRemovedSessionAfterEventEnd` violated |
| `released-no-waiting-open-hold` | `NoWaitingOpenHold` (ceb1bacc3) | `NoTouchedConnectAdmittedDuringReload` violated |
| `released-release-held-before-next` | `ReleaseHeldBeforeNext` (ceb1bacc3) | `NoTouchedConnectAdmittedDuringReload` violated |
| `released-no-connect-hold` | `NoConnectHold` (3df097fc8) | `NoTouchedConnectAdmittedDuringReload` violated |
| `released-flush-waits-for-frames` | `FlushWaitsForFrames` (1c386f985) | `QuietProgress` violated |
| `mut-no-business-drain` | `NoBusinessDrain` (never shipped: the guard removed) | `OldPolicyAdmitsBeforePurge` violated |

`NoForbiddenClaim` is stated from the instant the store holds the new
policy, the event's visibility point (the request on the writer's
ordinary lane). Between SIGHUP and that instant a claim runs under the old
policy, as every admission sent before the request does; the design lets
such a copy finish, as the copies claimed before SIGHUP
(`reach-claim-in-window` shows the window,
`reconcile_claimed_finishes_unclaimed_purged` the rule).

Every configuration gives its declared outcome. The largest are
`repaired-safety` (1,681,847 distinct states, about 3 minutes with one
worker on a loaded machine), `repaired-liveness` (60,776 states, under 3
minutes) and `repaired-liveness-full-lane` (33,620 states, under 2
minutes); each released configuration finds its counterexample in under
2 minutes.

## Counterexamples and their replays

Each released trace below is the defect as it happened; the short ones are
given whole (one step a line, the variables that change). `Spec` begins
with an idle broker; the removed principal's open is in flight
(`rs = "opening"`).

**`released-missing-retry-instant`** (`WaitBoundCoversRetry`): SIGHUP;
the event begins and sends its first page; the store defers it; the
coordinator applies the deferral (`retry_at` one tick later), finds
nothing to do before that instant and waits with no bound.

```
2 RaiseSighup        reqFlag sighups=1 wake
3 CoordHead          eventActive eventGen=1 willGated
4 CoordStep          lane=<<page>> pageOut swapped
6 WriterRun          resp=deferred storeGen=1 purging
7 CoordHead          pageOut=FALSE retryAt=1
12 CoordDrain        phase=sleep (armed: none)
```

The liveness configuration ends the same way: the clock passes the
instant and the coordinator sleeps for ever. Replayed by
`a_deferred_page_is_sent_again_in_a_quiet_run` and
`the_wait_ends_when_a_deferred_page_is_due` (`reload_progress.rs`).

**`released-second-request-not-runnable`** (`QuietProgress`): a second
SIGHUP is taken during the first event (`pending`); the first event's
last step completes it and `reload_complete` begins the second event,
not yet swapped; the drain finds nothing and the pass waits: no signal,
no instant, the second event never sends its request. Replayed by
`a_second_sighup_taken_at_the_end_of_the_first_event_completes`.

**`released-late-commit-not-runnable`** (`QuietProgress`): the purge is
done and the removed principal's revocation is queued; the store's
answer wakes the coordinator, whose step finds the session still held;
the drain then applies the revocation, the event is done, and the pass
waits for ever. Replayed by
`a_reload_ends_after_revoking_the_session_of_a_removed_user`. The other
shape, the removed principal's open applied in the drain after the step,
is reachable in the same configuration and has no replaying test of its
own (`reconcile_waits_for_an_open_in_flight_of_a_removed_user` drives the
passes by hand).

**`released-shared-expiry-slot`** (`NoSweepAnswerDiscarded`):

```
6 WriterRun          page 1 purges copy 1: resp=more respRemoved
7 CoordHead          expiredN=1
8 CoordStep          the batch moved into the sweep's slot; page 2 sent
9 CoordDrain         the core refuses the batch: slotRefused
10 SweepAnswers      sweep=answered wake
11 CoordHead         the answer is discarded as stale: sweep=lost
```

The sweep's request stays outstanding and no later sweep is sent.
Replayed by `a_purge_page_read_before_a_sweeps_answer_loses_neither`
(the answer read before the drain took the batch).

**`released-fence-absent`** (`NoForbiddenClaim`, no deferral): page 1
runs under the new policy and answers that more follow; the log store
never raised the fence; a claim of copy 2 succeeds.

```
4 CoordStep          lane=<<page>> pageOut swapped
6 WriterRun          storeGen=1 page 1 purges copy 1, purging stays FALSE
7 Claim              copy 2 claimed_bad
```

Replayed by `purge_claims_nothing_new_between_pages_in_log_storage`,
`reconcile_claims_nothing_new_for_a_narrowed_subscriber_during_the_purge`
(SQLite, the state before e9a893b68) and the stores' conformance case
`purge_fences_claims_until_its_last_page`
(`ownership_conformance_on_the_log_store`,
`ownership_conformance_on_the_volatile_store`,
`ownership_conformance_on_sqlite`).

**`released-fence-on-page-answer`** (`NoForbiddenClaim`): the first page
is deferred after the policy was installed; the fence goes up only on a
page that answers `more`; a claim succeeds during the retry delay.

```
6 WriterRun          resp=deferred storeGen=1, purging stays FALSE
7 Claim              copy 1 claimed_bad
```

Replayed by `purge_claims_nothing_new_while_its_first_page_is_deferred`,
`purge_claims_nothing_new_while_its_first_page_is_deferred_in_log_storage`
and the conformance case above.

**`released-ignore-opening`** (`NoRemovedSessionAfterEventEnd`): the
purge's two pages complete while the removed principal's open is in
flight; the store commits it (`StoreAnswers`); the next step ends the
event (`reload_done` without `!opening`) before the answer is applied:
the session is durable after the event. Replayed by
`reconcile_waits_for_an_open_in_flight_of_a_removed_user` and
`reconcile_ends_once_a_resolved_open_of_a_removed_user_is_revoked`.

**`released-no-waiting-open-hold`** (`NoTouchedConnectAdmittedDuringReload`):

```
2 ConnectArrives     tc=arrived
5 CoordDrain         no event: admitted, its open waits (tc=barrier)
6 RaiseSighup
7 BarrierAnswered    tc=goes_on
8 CoordHead          the event begins
10 CoordDrain        the open goes on: tc=admitted_mid
```

Replayed by `reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge`
and `reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge`.

**`released-release-held-before-next`** (`NoTouchedConnectAdmittedDuringReload`):
a second SIGHUP is pending; a touched CONNECT arrives and is held; the
first event completes and releases it before the second event begins.
Replayed by `reconcile_second_sighup_refuses_a_held_connect_its_file_removes`
and `reconcile_second_sighup_holds_a_held_connect_its_file_narrows`.

**`released-no-connect-hold`** (`NoTouchedConnectAdmittedDuringReload`):

```
2 RaiseSighup
3 ConnectArrives     tc=arrived
4 CoordHead          the event begins
6 CoordDrain         tc=admitted_mid
```

Replayed by `reconcile_a_user_connecting_between_swap_and_purge_is_held`.

**`released-flush-waits-for-frames`** (`QuietProgress`): a frame a client
that does not read refused stays in the outbox; the step never finds the
outbox empty, never sends the request, and the coordinator sleeps for
ever with the Will gate shut. Replayed by
`reconcile_completes_while_a_client_does_not_read`,
`reconcile_completes_while_a_client_that_does_not_read_keeps_writing` and
`reconcile_flushes_drafted_persist_behind_refused_frame`.

**`mut-no-business-drain`** (`OldPolicyAdmitsBeforePurge`, never
shipped): the dispatch finds the lane full, the writer frees it, the step
sends the page before the drafted admission, which commits after the
store took the new policy. `reconcile_selection_before_swap_commits_before_purge`
shows the order the guard keeps.

**`reach-claim-in-window`** (`NeverClaimInWindow`): after SIGHUP, before
the writer runs the request, a claim runs under the old policy.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/policy-reload
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `RaiseSighup` | `ReloadRequest::raise` (`signals.rs`: the flag set, the coordinator's `Wake` signalled) | `a_second_sighup_taken_at_the_end_of_the_first_event_completes` |
| `CoordWake` | `Wake::wait_until` returning on a signal or at the armed instant | `the_wait_ends_when_a_deferred_page_is_due`, `a_deferred_page_is_sent_again_in_a_quiet_run` |
| `CoordHead` | `Runtime::writer_results` (`Runtime::reconcile_page_done`; the sweep's answer in `Runtime::apply_control_response`), `Runtime::reload_if_asked` with `ReloadRequest::take` and `Runtime::reload_begin` (`Owner::set_will_gated`, the removed principal's connections closed without Will), `Runtime::dispatch` | `a_second_sighup_taken_at_the_end_of_the_first_event_completes`, `a_purge_page_read_before_a_sweeps_answer_loses_neither`, `reconcile_flushes_drafted_persist_behind_refused_frame` |
| `CoordStep` | `Runtime::reload_progress`: the flush judged by `Outbox::business_persists`, `Runtime::reload_send_page` (`page_out`, `retry_at`, `page_blocked`), `Runtime::reload_revocations` with `Owner::opening_owners`, `Runtime::reload_done`, `Runtime::reload_complete` (a pending SIGHUP's `Runtime::reload_read` before the held CONNECTs are released) | `a_reload_ends_after_revoking_the_session_of_a_removed_user`, `reconcile_waits_for_an_open_in_flight_of_a_removed_user`, `reconcile_second_sighup_refuses_a_held_connect_its_file_removes`, `reconcile_second_sighup_holds_a_held_connect_its_file_narrows` |
| `CoordDrain` | `Runtime::drain_inputs` (`Runtime::reload_expired_take`, `Runtime::reload_expired_refused`), `Runtime::reload_hold`, `Runtime::reload_rehold`; `Runtime::served_end`, `Runtime::end_pass`, `Runtime::pass_runnable` with `Runtime::reload_immediate_work`, `Runtime::wait_bound` with `Runtime::reload_due` | `a_reload_ends_after_revoking_the_session_of_a_removed_user`, `reconcile_a_user_connecting_between_swap_and_purge_is_held`, `reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge`, `reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge` |
| `WriterRun` | the writer's `Request::PolicyReconcile` arm (`writer.rs`: the policy installed, `SqliteStore::begin_policy_purge`, `VolatileStore::begin_policy_purge`, `LogStore::begin_policy_purge`, then `SqliteStore::purge_unreadable`, `VolatileStore::purge_unreadable` or the log store's `LogStore::fenced_until_last`, or the test seam's deferral); a business `Persist` committed | `purge_claims_nothing_new_while_its_first_page_is_deferred`, `reconcile_selection_before_swap_commits_before_purge`, `ownership_conformance_on_sqlite` |
| `LaneFills` | the writer's ordinary lane refusing `try_send` as full (`page_blocked`) | none deterministic for a page refused by a full lane |
| `WriterFrees` | the writer's answer to other traffic, which signals the coordinator | none deterministic for a page refused by a full lane |
| `StoreAnswers` | the store's answer to the removed principal's open, to its connection's detach, or to `Input::RevokeSession` | `reconcile_waits_for_an_open_in_flight_of_a_removed_user`, `a_reload_ends_after_revoking_the_session_of_a_removed_user` |
| `Claim` | a delivery shard's claim, refused as fenced (`RejectReason::Fenced`) by the SQLite store (`pubsub.rs`) and the volatile store while `purging` and the copy is unreadable | `reconcile_claims_nothing_new_for_a_narrowed_subscriber_during_the_purge`, `purge_claims_nothing_new_between_pages_in_log_storage` |
| `ConnectArrives` | a CONNECT of a touched principal read by the coordinator (`Event::touches`) | `reconcile_a_user_connecting_between_swap_and_purge_is_held` |
| `BarrierAnswered` | an admitted open's Will barrier answered, or the open taken from the lifecycle queue | `reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge`, `reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge` |
| `SweepAnswers` | the store's answer to the message-expiry sweep (`ControlResponse::MessageExpiry`) | `a_purge_page_read_before_a_sweeps_answer_loses_neither` |
| `CoreRelease` | `Runtime::reload_forget_refusal` on a release that signals the coordinator | none deterministic for a refused batch of purged deliveries |
| `Tick` | the monotonic clock reaching a deferred page's instant | `a_deferred_page_is_sent_again_in_a_quiet_run` |
| `Quiescent` | an idle broker (a stutter that keeps deadlock checking meaningful) | `a_deferred_page_is_sent_again_in_a_quiet_run` |
