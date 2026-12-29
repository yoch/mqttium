# The configuration reload event

`MPolicyReload` models the event a SIGHUP begins when the access
configuration is read again (`runtime/reload.rs`): the request flag and
the counters of requests and generations, the coordinator's pass and its
wait, the writer's ordinary lane and its answers, the paged purge of the
copies a subscriber may no longer read with the store's claim fence, the
deferral of a page and its retry instant, the purged deliveries handed
to a core that may have no room, the session of a principal the reload
removes and the lifecycle's room for its revocation, the CONNECT of a
principal it touches, the Wills gated during the event, an unread frame
in the outbox, and the message-expiry sweep whose input slot the purge
once shared.

Each released configuration puts back one defect as it was shipped in
December 2026, the rest of the code as on this head, and keeps its
counterexample; each guard configuration removes one step of this head;
the repaired configurations are the code on this head.

## Questions

- Once the store holds the new policy, can a copy be claimed for a
  subscriber that may no longer read it? (`NoForbiddenClaim`)
- Does an admission drafted under the old policy commit before the purge?
  (`OldPolicyAdmitsBeforePurge`)
- Can the open of a principal the reload touches go on while an event is
  in force, or while a SIGHUP waits for its own event?
  (`NoTouchedConnectAdmittedDuringReload`)
- Can a session of a removed principal exist once the event that removed
  it has ended? (`NoRemovedSessionAfterEventEnd`) Is its revocation
  handed to the core once, never again while the first is in flight?
  (`OneRevocationHandedOver`)
- Is a Will published while an event is in force, and is there at most
  one event at a time? (`NoWillPublishedDuringEvent`, `OneEventAtATime`)
- Does the wait end by a deferred page's instant, and does the
  coordinator never wait, with no signal pending, while the event's step
  could act? (`WaitBoundCoversRetry`, `NoSleepOverImmediateWork`, the
  latter stating `Runtime::reload_immediate_work` as on this head)
- Is the sweep's answer ever discarded, and is every page answer the
  coordinator reads the one of its event's page out?
  (`NoSweepAnswerDiscarded`, `RespMatchesActiveEvent`). The code checks
  the answer's generation and `page_out` only, and takes the cursor the
  answer gives; the invariant also states that the answer is to the
  cursor of the page out, which holds because one page at most is out:
  the model never feeds the coordinator an answer of an earlier page, and
  makes no claim about what the code would do with one.
- In a quiet system (nothing comes from outside after some point): does
  every event complete; does every SIGHUP taken end in a completed event
  or a failed read; does a SIGHUP pending at an event's end begin a newer
  event or fail its read; does a held CONNECT go on or get refused; is a
  due Will published; does the core take the sweep's answer?
  (`QuietProgress`)

## Scope and abstractions

**A SIGHUP of the model is a file that has been read for one.** The signal
thread asks the coordinator, which has another thread read the configuration
file and the access files (`runtime/reading.rs`): `RaiseSighup` is the moment
that thread hands over what it read, by a channel and then the coordinator's
wake, as the signal thread does with its flag. What it read may be refused
(`AllowReadFail`). Nothing of a reload is in force before that moment: a
CONNECT that goes on while the file is read comes before the reload, and is
judged with the other connections when its event begins. The channels are those
of the standard library and are not modelled.

One coordinator, one writer and its store, the signal thread, one
narrowed live subscriber with one copy queued on each page of the purge,
one removed principal whose session, at the start, is bound to a live
connection, offline (detached before SIGHUP: the step must queue its
revocation with no answer of the store to start from), or being opened, one touched client that may connect
at any time, one admission that may be drafted under the old policy, one
frame a client does not read, one Will that may become due, one sweep
request. At most two SIGHUPs (`MaxGen`), one deferred page (`MaxDefers`;
the clock moves only towards its retry instant, `PAGE_RETRY` being one
tick), one time other traffic fills the writer's ordinary lane
(`MaxFills`), the core's room (`MaxRefusals`) and the lifecycle's room
(`MaxLcFills`). These bounds make every external event finite, so the
system becomes quiet; fairness is given to the broker's own threads and to
the store, never to a SIGHUP, a CONNECT, a claim, a due Will, other
traffic filling a room, or a client reading its frame (`FairBroker`).
Each part is switched on by a constant (`Claims`, `Sweep`, `Removed`,
`Touched`, `Wills`, `Frames`, `AllowReadFail`) so that every
configuration stays under about five minutes; the sidecar names, for each
repaired configuration, the actions its constants switch off.

The coordinator's pass is three steps in the order of `Runtime::turn_from`:

- `CoordHead`: `Runtime::writer_results` (a page's answer,
  `Runtime::reconcile_page_done`, which checks its generation and
  `page_out` and takes the cursor it gives; the sweep's answer, put in the
  sweep's input slot by `Runtime::apply_control_response`; an answer that
  frees the core's room), `Runtime::reload_if_asked` (`Runtime::reload_read`,
  which may find no usable file, then `Runtime::reload_begin`), the
  outbox's `Runtime::dispatch`;
- `CoordStep`: `Runtime::reload_progress`. Before the swap it returns at
  once while `Outbox::business_persists` is not zero or the lane refuses
  the request (`Runtime::reload_send_page`); after it, it sends the next
  page when its instant came, queues the revocation of an unbound session
  of the removed principal when the lifecycle neither holds it nor lacks
  room (`Runtime::revocation_queueable`), and ends the event
  (`Runtime::reload_done`, `Runtime::reload_complete`, which reads a
  pending SIGHUP before the held CONNECTs go on);
- `CoordDrain`: `Runtime::drain_inputs` (the lifecycle's answers applied,
  the queued revocation taken to the store, the sweep's input and a batch
  of purged deliveries taken by `Runtime::reload_expired_take` and refused
  while the core has no room, `Runtime::reload_expired_refused`; a CONNECT
  met by `Runtime::reload_hold` where it is read, and its open met by
  `Runtime::reload_rehold` where it would go on, in one transition shared
  by every path; the Wills discovered once not gated); then the end of
  `Runtime::turn_at`, where a pass that moved `Runtime::progress` forgets
  the refusals (`Runtime::forget_refusals`); then `Runtime::served_end`
  consumes a pending signal and makes another pass; otherwise another pass
  follows when `Runtime::pass_runnable` holds
  (`Runtime::reload_immediate_work`, an untried input), and the wait
  otherwise, armed at the bound of `Runtime::wait_bound`, whose reload
  part is `Runtime::reload_due`.

Every other thread acts between any two steps of the model, inside a pass
as well as between passes: the signal thread, the writer (which executes
a page, `WriterExec`, and sends its answer later, `WriterDeliverResp`),
the store's answers, other traffic, a connection, a claim and the
clock. A pass reads one clock at its start (`turn_from(now)`, `passNow`),
and the step judges a deferred page's instant by it, while the answer's
retry instant is taken from a fresh reading (`Runtime::clock_now` in
`Runtime::reconcile_page_done`): an instant that passes during a pass is
acted on by another pass, which the wait's bound starts
(`reach-due-crossed-in-pass`).

What makes a refused batch tried again is the code's: a pass that made
progress (an answer read by `writer_results`, a request or a dispatch the
writer accepted, an input the core applied) forgets every refusal at its
end. The room the core lacked is freed by an answer that comes back to
the coordinator (`CoreFrees`, read in `CoordHead`); its signal is what
makes that pass happen (`mut-no-release-wake`).

Abstractions, each stated where the code is richer:

- the store's answer to the removed principal's open, close or
  revocation, and to other expiries, is read by `writer_results`
  (`CoordHead`) and applied by the drain; one that comes after the
  pass's `writer_results` waits for the next pass, which its signal
  starts (`reach-late-room-answer`). The code frees the lifecycle's room
  earlier than `LcFrees`: an expiry leaves it when the core accepts it,
  before the store's answer, and since 662a7b017 a revocation is queued
  only once nothing of its session's lifecycle is owed, so the room is
  never held by the removed principal's own revocation either; the
  configuration is not replayed;
- an open of the removed principal answered during the event gives an
  unbound session (its connection was closed by `reload_begin`); answered
  before it, a bound one. A refused open (no session) is the easier case;
- the purge of the second event finds nothing (the first purged both
  copies or they were claimed before it), and the second file always
  touches the client (it refuses a carried CONNECT or holds it again,
  chosen by TLC);
- one removed session: the per-turn budget of revocations
  (`SESSION_EXPIRY_PER_TURN`) is left to the runtime and store tests;
- the writer's page is one step over the store (`begin_policy_purge`, then
  the page or the deferral): a claim between the two calls finds the fence
  already up, and the order on each store is checked by the stores'
  conformance case and `purge_claim_fence.rs`; the writer's answer and its
  signal are one step (`WriterDeliverResp`), the wake protocol having its
  own models (`models/reactor-wake/`);
- a pass that made progress is not made runnable by that progress alone
  (`pass_runnable` also runs another pass after a productive one that is
  not settled): the model runs fewer passes than the code, so every
  progress it proves holds with more.

## Configurations

| Configuration | Kind | Mutation (shipped until) | Expected |
| - | - | - | - |
| `repaired-safety-purge` | repaired | `none`: claims, sweep, deferral, full lane, core refusal | every safety invariant holds |
| `repaired-safety-sessions` | repaired | `none`: removed session, lifecycle room, core refusal, read failures | every safety invariant holds |
| `repaired-safety-connects` | repaired | `none`: touched CONNECT, Will, unread frame, read failures | every safety invariant holds |
| `repaired-liveness-sessions` | repaired | `none`: two SIGHUPs, removed session, lifecycle room, read failures | `QuietProgress` holds under `FairSpec` |
| `repaired-liveness-connects` | repaired | `none`: two SIGHUPs, touched CONNECT, Will, read failures | `QuietProgress` holds under `FairSpec` |
| `repaired-liveness-sweep` | repaired | `none`: the sweep, a refused batch, two pages | `QuietProgress` holds under `FairSpec` |
| `repaired-liveness-lane` | repaired | `none`: deferral, full lane, unread frame, two pages | `QuietProgress` holds under `FairSpec` |
| `reach-*` (13) | reach | `none` | each `No…Witness` violated: the state is reachable |
| `released-missing-retry-instant` | released | `MissingRetryInstant` (d80757ada) | `WaitBoundCoversRetry` violated |
| `released-missing-retry-instant-liveness` | released | `MissingRetryInstant` (d80757ada) | `QuietProgress` violated |
| `released-second-request-not-runnable` | released | `SecondRequestNotRunnable` (d80757ada) | `QuietProgress` violated |
| `released-late-commit-not-runnable` | released | `LateCommitNotRunnable` (d80757ada) | `QuietProgress` violated |
| `released-revoke-in-flight-queueable` | released | `RevokeInFlightQueueable` (662a7b017) | `OneRevocationHandedOver` violated |
| `released-shared-expiry-slot` | released | `SharedExpirySlot` (d80757ada) | `NoSweepAnswerDiscarded` violated |
| `released-fence-absent` | released | `FenceAbsent` (log store until 023449919, every store until e9a893b68) | `NoForbiddenClaim` violated |
| `released-fence-on-page-answer` | released | `FenceOnPageAnswer` (SQLite and volatile stores, e9a893b68 to 023449919) | `NoForbiddenClaim` violated |
| `released-ignore-opening` | released | `IgnoreOpening` (c7ad704ae) | `NoRemovedSessionAfterEventEnd` violated |
| `released-no-waiting-open-hold` | released | `NoWaitingOpenHold` (ceb1bacc3) | `NoTouchedConnectAdmittedDuringReload` violated |
| `released-no-connect-hold` | released | `NoConnectHold` (3df097fc8) | `NoTouchedConnectAdmittedDuringReload` violated |
| `released-flush-waits-for-frames` | released | `FlushWaitsForFrames` (1c386f985) | `QuietProgress` violated |
| `comparison-release-held-before-next` | comparison | `ReleaseHeldBeforeNext` (the other half of ceb1bacc3) | passes: `reload_rehold` holds the released open |
| `mut-no-business-drain` | guard | `NoBusinessDrain` | `OldPolicyAdmitsBeforePurge` violated |
| `mut-drop-pending` | guard | `DropPending` | `QuietProgress` violated |
| `mut-no-will-gate` | guard | `NoWillGate` | `NoWillPublishedDuringEvent` violated |
| `mut-will-stays-gated` | guard | `WillStaysGated` | `QuietProgress` violated |
| `mut-no-release-wake` | guard | `NoReleaseWake` | `QuietProgress` violated |

The witnesses: `reach-claim-in-window` (a claim between SIGHUP and the
visibility point, under the old policy, which the design lets finish),
`reach-refused-frame-complete` (an event completes while a frame its
client does not read is still in the outbox), `reach-sweep-done-after-refusal`
(the core refuses a purge batch while the sweep's answer is not yet
taken; the sweep's input is taken afterwards and the event completes),
`reach-initial-offline-revoked` (a session offline before SIGHUP is
revoked and the event completes), `reach-due-crossed-in-pass` (a
deferred page's instant passes during a pass that the step judged by its
earlier instant), `reach-late-room-answer` (the lifecycle's room freed by
an answer the drain cannot use yet), and one for each antecedent of `QuietProgress`
(`reach-last-event`, `reach-all-accepted`, `reach-pending-during-event`,
`reach-request`, `reach-held-connect`, `reach-gated-will`,
`reach-sweep-answered`). The antecedent of the third clause is stated for
the first event: with `MaxGen = 2` no SIGHUP is left to be pending during
the second.

`NoForbiddenClaim` is stated from the instant the store holds the new
policy, the event's visibility point (the request on the writer's
ordinary lane). Between SIGHUP and that instant a claim runs under the old
policy, as every admission sent before the request does; the design lets
such a copy finish, as the copies claimed before SIGHUP
(`reach-claim-in-window` shows the window,
`reconcile_claimed_finishes_unclaimed_purged` the rule). The consumption of
a stored QoS 0 copy is a claim here: the stores refuse it by the same check
(`purge_fences_consumptions_until_its_last_page`).

`ReleaseHeldBeforeNext` alone does not break the invariant on this head:
the CONNECT released under the first file goes to its Will barrier or the
lifecycle queue, and where its open would go on, `reload_rehold` meets it
with the second event in force. Both halves came with ceb1bacc3; the
released configuration of that commit is `released-no-waiting-open-hold`,
and the order of the release is compared, not released.

Every configuration gives its declared outcome. The largest are
`repaired-safety-purge` (430,856 distinct states, about 3 minutes with one
worker and coverage), `repaired-safety-sessions` (407,830 states, under 6
minutes on a loaded machine) and `repaired-safety-connects` (63,086
states); the liveness configurations have 2,556 to 24,060 states and take
under 2 minutes; each released, guard and reach configuration ends in
under 30 seconds. With `-coverage 1`, every action of `Next` fires in the
repaired configurations taken together, and each repaired configuration
fires every action its constants do not switch off (the sidecar's
`disabled_actions`). Two parts together (the touched CONNECT with the
Will and the removed session with the lifecycle's room, both with two
SIGHUPs) took the liveness check past 15 minutes: they are checked apart.

## Counterexamples and their replays

Each released trace below is the defect as it happened; the short ones are
given whole (one step a line, the variables that change). `Spec` begins
with an idle broker.

**`released-missing-retry-instant`** (`WaitBoundCoversRetry`): SIGHUP;
the event begins and sends its first page; the store defers it; the
coordinator applies the deferral (`retry_at` one tick later), finds
nothing to do before that instant and waits with no bound.

```
2 RaiseSighup        reqFlag sighups=1 wake
3 CoordHead          eventActive eventGen=1 willGated
4 CoordStep          lane=<<page>> pageOut swapped
5 WriterExec         ans=deferred storeGen=1 purging
6 WriterDeliverResp  the answer sent, wake
8 CoordHead          pageOut=FALSE retryAt=1
10 CoordDrain        phase=sleep (armed: none)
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

**`released-late-commit-not-runnable`** (`QuietProgress`): the step
queues the removed principal's revocation, the drain takes it to the
store; the page's answer and the store's answer to the revocation both
come while the coordinator waits; the next pass reads the page (the purge
is done), its step finds the session still being revoked, and its drain
then applies the revocation: the event is done, and the pass waits for
ever.

```
9 CoordStep          rs=revoke_queued
10 CoordDrain        rs=revoking, phase=sleep
11 WriterDeliverResp the last page's answer, wake
12 StoreAnswers      the revocation answered
14 CoordHead         purgeDone
16 CoordDrain        rs=revoked, phase=sleep
```

Replayed by `a_reload_ends_after_revoking_the_session_of_a_removed_user`.
The other shape, the removed principal's open applied in the drain after
the step, is reachable in the same configuration.


**`released-revoke-in-flight-queueable`** (`OneRevocationHandedOver`):
`revocation_queueable` asked only whether the lifecycle queue holds the
revocation. Once the drain took it to the core, its close not yet
answered by the store, the queue no longer held it: the pass was
runnable again (`reload_immediate_work`) and its step queued the same
revocation, which the next drain handed over a second time (the core
leaves it waiting behind the first). The session's end was not
affected; a pass and a lifecycle input were spent for nothing. The same
held while the session's own close waited for the store (the core
unbinds the session when the transport's close is applied, before the
detach is answered), the state the model calls `closing`: the mutation
puts back the revoking case only, since `rs` cannot be closing and
queued at once. The revocation is now queueable only while the
lifecycle queue holds no close of the session
(`LifecycleQueue::closes_session`) and the core no operation of its
incarnation (`Owner::session_operation_in_flight`); a refused operation
leaves the lifecycle and the session may be revoked again.

```
2 RaiseSighup        reqFlag sighups=1 wake (rs=held: offline at the start)
3 CoordHead          eventActive eventGen=1
4 CoordStep          lane=<<page>> pageOut swapped, rs=revoke_queued
5 CoordDrain         rs=revoking handed=1, the pass runnable
7 CoordStep          rs=revoke_queued (the same revocation)
8 CoordDrain         rs=revoking handed=2
```

Replayed by `a_revocation_in_flight_is_handed_to_the_core_once`
(`reload_revocation.rs`): with the store's answer withheld, no pass is
made and nothing is queued while the session's close is owed, nor while
the revocation is in flight; the revocation is handed over in the pass
after the close's answer.

**`released-shared-expiry-slot`** (`NoSweepAnswerDiscarded`):

```
8 CoordHead          the last page read: expiredN=1, purgeDone
9 CoordStep          the batch moved into the sweep's slot; the event ends
10 CoreFills         the core has no room
11 CoordDrain        the core refuses the batch: slotRefused
12 SweepAnswers      sweep=answered wake
13 CoordHead         the answer finds the slot taken: sweep=lost
```

The sweep's request stays outstanding and no later sweep is sent.
Replayed by `a_purge_page_read_before_a_sweeps_answer_loses_neither`
(the answer read before the drain took the batch).

**`released-fence-absent`** (`NoForbiddenClaim`): page 1 runs under the
new policy and answers that more follow; the log store never raised the
fence; a claim of copy 2 succeeds before the coordinator even reads the
answer.

```
4 CoordStep          lane=<<page>> pageOut swapped
5 WriterExec         storeGen=1 page 1 purges copy 1, purging stays FALSE
6 Claim              copy 2 claimed_bad
```

Replayed by `purge_claims_nothing_new_between_pages_in_log_storage`,
`reconcile_claims_nothing_new_for_a_narrowed_subscriber_during_the_purge`
(SQLite, the state before e9a893b68) and the stores' conformance case
`purge_fences_claims_until_its_last_page`
(`ownership_conformance_on_the_log_store`,
`ownership_conformance_on_the_volatile_store`,
`ownership_conformance_on_the_log_store`).

**`released-fence-on-page-answer`** (`NoForbiddenClaim`): the first page
is deferred after the policy was installed; the fence goes up only on a
page that answers `more`; a claim succeeds during the retry delay.

```
5 WriterExec         ans=deferred storeGen=1, purging stays FALSE
6 Claim              copy 1 claimed_bad
```

Replayed by `purge_claims_nothing_new_while_its_first_page_is_deferred`,
`purge_claims_nothing_new_while_its_first_page_is_deferred_in_log_storage`
and the conformance case above.

**`released-ignore-opening`** (`NoRemovedSessionAfterEventEnd`): the
purge completes while the removed principal's open is in flight; the
step ends the event (`reload_done` without `!opening`); the store then
commits the open: the session is durable after the event. Replayed by
`reconcile_waits_for_an_open_in_flight_of_a_removed_user` and
`reconcile_ends_once_a_resolved_open_of_a_removed_user_is_revoked`.

**`released-no-waiting-open-hold`** (`NoTouchedConnectAdmittedDuringReload`):

```
5 ConnectArrives     tc=arrived
6 CoordDrain         no event: admitted, its open in the lifecycle queue
7 CoordHead          a SIGHUP read: the event begins
9 CoordDrain         the open taken from the queue goes on: tcDuring
```

The other path, the open's Will barrier answered during the event, gives
the same violation a few steps later. Replayed by
`reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge`
and `reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge`.

**`released-no-connect-hold`** (`NoTouchedConnectAdmittedDuringReload`):
the event's predicate misses the principal, who had neither a connection
nor a session at SIGHUP; her CONNECT is admitted during the event, and
`reload_rehold`, judging by the same predicate, lets its open go on.

```
3 CoordHead          the event begins
5 ConnectArrives     tc=arrived
6 CoordDrain         not held: its open queued
9 CoordDrain         its open goes on: tcDuring
```

Replayed by `reconcile_a_user_connecting_between_swap_and_purge_is_held`.

**`released-flush-waits-for-frames`** (`QuietProgress`): a frame its
client does not read stays in the outbox; the step never finds the outbox
empty, never sends the request, and the coordinator sleeps for ever with
the Wills gated (the client never reads: `FrameFlushed` has no
fairness). Replayed by `reconcile_completes_while_a_client_does_not_read`,
`reconcile_completes_while_a_client_that_does_not_read_keeps_writing` and
`reconcile_flushes_drafted_persist_behind_refused_frame`.

**`mut-no-business-drain`** (`OldPolicyAdmitsBeforePurge`, a guard): the
dispatch finds the lane full, the writer frees it, the step sends the page
before the drafted admission, which commits after the store took the new
policy. `reconcile_selection_before_swap_commits_before_purge` shows the
order the guard keeps.

**`mut-drop-pending`** (`QuietProgress`, a guard): a second SIGHUP taken
during the first event is kept pending; `reload_complete` drops it: no
newer event, no failed read. `a_second_sighup_taken_at_the_end_of_the_first_event_completes`
shows the second event completing.

**`mut-no-will-gate`** (`NoWillPublishedDuringEvent`, a guard):
`reload_begin` leaves the Wills ungated; a Will due during the event is
discovered by the drain and published.

**`mut-will-stays-gated`** (`QuietProgress`, a guard): `reload_complete`
leaves the Wills gated; a Will made due during the event is never
published.

**`mut-no-release-wake`** (`QuietProgress`, a guard): the core refuses
the last page's batch; the answer that frees the core's room comes while
the coordinator waits, without a signal: no pass reads it, the event never
ends.

```
2 CoreFills          the core has no room
9 CoordHead          the last page read: expiredN=1
11 CoordDrain        refused; the pass made progress: refusal forgotten
13 CoreFrees         the room freed, its answer sent without a wake
15 CoordDrain        refused again, no progress: phase=sleep
```

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/policy-reload
```

## Trace check

A family of `models/check_trace.py` kept in its own module
(`models/trace_policy_reload.py`, selftests
`models/test_trace_policy_reload.py`, also run by `test_check_trace.py`),
with the mechanism of the other families: records emitted under the
test-only feature `model-trace`, one thread, the recorded order followed,
two TLC runs (legality without coverage, then coverage) on
`trace/MPolicyReloadTrace.tla`, whose comment states each record's step.

**What it establishes, and only that.** The recorded run `full`
(`reload_records_a_trace_of_the_policy_reload_family`,
`crates/mqttiumd/src/runtime_tests/reload_trace.rs`: the coordinator and
the threaded writer stepped on the durable log store under the replay's frozen clock,
`runtime_tests/replay`) is, in its recorded order, an execution of
MPolicyReload (two SIGHUPs, two pages per event, one deferral, a removed
principal with a bound session, a touched CONNECT; no claim, sweep, Will,
unread frame, failed read or full room; no mutation) that consumes every
record and keeps the model's safety invariants. The run: `alice`, removed
by the first file, holds a session with a connection; an offline
anonymous subscriber holds four copies, two of which the first file's
rules no longer let it read. The first event pages its purge two copies at
a time; the store defers its first page, sent again at its instant; an
anonymous CONNECT arrives and is held, and a second SIGHUP waits for the
end of the event; `alice`'s session is revoked; the second event begins as
the first ends, holds the CONNECT, pages its purge (which finds nothing to
remove) one copy at a time, and releases the CONNECT at its end. The same
run under the writer mutant `NoFenceOnDeferral` (the deferred page run
without `begin_policy_purge`) is refused by the model without coverage,
at that page's record. A clean reload whose purge is one page
(`one-page`) is legal and refused for coverage only. Nothing is
established about another schedule, a claim, a refusal of the core or the
lifecycle, a failed read, the log or volatile store or
real threads.

`--record` runs the tests `reload_records*` and requires `reload.ndjson`
(`accepted`), `reload-no-fence-on-deferral.ndjson` (`model-refused`) and
`reload-one-page.ndjson` (`coverage-refused`), each pinned by its file
name to its run and planted defect, and the traces identical to the kept
`trace/*.ndjson`.

**Scope.** K = 0, durable log store (trace label `sqlite`), from the run at rest after its set-up (not
recorded: the password check of `alice`'s CONNECT runs on the
verification pool's threads), the coordinator about to make a pass, to the
run at rest with no event under way. The recording keeps the records of
this family only (`model_trace::begin_exclusive`). The constants are read
from the trace: `MaxGen` (the SIGHUPs), `Pages` (the pages each event's
purge answered, the same count for every event), `MaxDefers` (the deferred
pages), `Removed` (a session or an open of a removed principal observed),
`Touched` (a CONNECT recorded); the configuration's generation when the
record begins is the model's 0 (`GenBase`).

| Record | Actor | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `Head` | coord | `Runtime::turn_from`, after `dispatch` | `CoordHead`; receives the answer to a page exactly when the model's answer was delivered (`reconcile_page_done` took it) | the state below |
| `Step` | coord | `Runtime::turn_from`, after `reload_progress` | `CoordStep`; sends a page exactly when the model's lane grew (`reload_send_page` accepted) | the state below |
| `Drain` | coord | `Runtime::served_end`, the pass's end decided | `CoordDrain`: a wait is the model's (`phase` "sleep"), armed at the deferred page's instant, which the code's wait does not pass; another pass is accepted whether the model goes on or waits there | the state below; how the pass ends (`signal`, `scan`, `progress`, `untried`, `wait`), `reload_immediate_work` (equal to `ImmediateWorkCode` after the step), `reload_due` in milliseconds from the pass, whether the wait ends no later |
| `Exec` | writer | the writer's `Request::PolicyReconcile` arm, its page run or deferred | `WriterExec` of the page at the head of the lane | the request's generation, whether it resumes after a cursor, the store's answer (`deferred`, `more`, `done`), a copy removed, `log.store().policy_purging()` after it |
| `Deliver` | writer | `WriterLoop::turn`, the answer moved to the coordinator's lane | `WriterDeliverResp` | the generation |
| `Sighup` | env | the replay, before `ReloadRequest::raise` | `RaiseSighup` | nothing |
| `Connect` | client | the replay, the CONNECT queued for the coordinator and signalled | `ConnectArrives` | nothing |
| `Tick` | env | the replay, before the clock moves 50 ms (`PAGE_RETRY`) | `Tick` | nothing |
| `Quiet` | env | the replay, the run at rest | `Quiescent` | nothing |
| (hidden) | | | `StoreAnswers`, `BarrierAnswered`, and `Respin`: the coordinator, waiting, makes a pass, its clock read at the start (`passNow`) (a wait the code ends for a signal outside the model, or a pass after a productive one) | |

The coordinator's records observe the configuration's generation, the
pending SIGHUP and the event: its generation, `swapped`, `page_out`, the
pages answered (the model's `cursor`), `purge_done`, a retry instant,
`page_blocked`, the purged batches held and `expired_refused`; the removed
principal's sessions (how many, unbound, with a revocation the lifecycle
holds) and an open of one in flight, related to `rs` by `RsObserved`; and
the CONNECTs it holds (`tc` is "held" exactly when there is one).

Mandatory: an event begun, a SIGHUP kept pending, a page's answer read, a
page deferred, a wait until its instant, the tick, the page sent again,
pages answering `more` and `done`, a copy purged, a CONNECT held, a
revocation queued and its session revoked, an event completed, the next
event begun by it, the held CONNECT released, the run at rest.

`models/test_trace_policy_reload.py` (class `PolicyReload`) shows the
four verdicts on the kept traces and their edits: the planted refusal is
the deferred page's record (the planted run with the fence observed up is
accepted); the fence down after a page with more, a page's removal
flipped, an answer delivered before its page ran, an event completed with
its removed session still held, a wait without the deferred page's instant
or past it, a wait over immediate work, the CONNECT released during the
second event, and records dropped are refused; a cut trace, scope values
changed, an unknown label, a third SIGHUP and an answer received twice are
malformed.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `RaiseSighup` | `ReloadRequest::raise` (`signals.rs`: the flag set, the coordinator's `Wake` signalled) | `a_second_sighup_taken_at_the_end_of_the_first_event_completes` |
| `CoordWake` | `Wake::wait_until` returning on a signal or at the armed instant | `the_wait_ends_when_a_deferred_page_is_due`, `a_deferred_page_is_sent_again_in_a_quiet_run` |
| `CoordHead` | `Runtime::writer_results` (`Runtime::reconcile_page_done`; the sweep's answer in `Runtime::apply_control_response`), `Runtime::reload_if_asked` with `ReloadRequest::take` and `Runtime::reload_begin` (`Owner::set_will_gated`, the removed principal's connections closed without Will), `Runtime::dispatch` | `a_second_sighup_taken_at_the_end_of_the_first_event_completes`, `a_purge_page_read_before_a_sweeps_answer_loses_neither`, `reconcile_flushes_drafted_persist_behind_refused_frame` |
| `CoordStep` | `Runtime::reload_progress`: the flush judged by `Outbox::business_persists`, `Runtime::reload_send_page` (`page_out`, `retry_at`, `page_blocked`), `Runtime::reload_revocations` with `Owner::opening_owners`, `Runtime::reload_done`, `Runtime::reload_complete` (a pending SIGHUP's `Runtime::reload_read` before the held CONNECTs are released) | `a_reload_ends_after_revoking_the_session_of_a_removed_user`, `reconcile_waits_for_an_open_in_flight_of_a_removed_user`, `reconcile_second_sighup_refuses_a_held_connect_its_file_removes`, `reconcile_second_sighup_holds_a_held_connect_its_file_narrows` |
| `CoordDrain` | `Runtime::drain_inputs` (`Runtime::reload_expired_take`, `Runtime::reload_expired_refused`), `Runtime::reload_hold`, `Runtime::reload_rehold`; `Runtime::served_end`, `Runtime::end_pass`, `Runtime::pass_runnable` with `Runtime::reload_immediate_work`, `Runtime::wait_bound` with `Runtime::reload_due` | `a_reload_ends_after_revoking_the_session_of_a_removed_user`, `reconcile_a_user_connecting_between_swap_and_purge_is_held`, `reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge`, `reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge` |
| `WriterExec` | the writer's `Request::PolicyReconcile` arm (`writer.rs`: the policy installed, `VolatileStore::begin_policy_purge`, `LogStore::begin_policy_purge`, then `LogStore::purge_unreadable`, `VolatileStore::purge_unreadable` or the log store's `LogStore::fenced_until_last`, or the test seam's deferral); a business `Persist` committed and answered | `purge_claims_nothing_new_while_its_first_page_is_deferred`, `reconcile_selection_before_swap_commits_before_purge`, `ownership_conformance_on_the_log_store` |
| `WriterDeliverResp` | the writer sending `Response::PolicyReconcileDone` on its response channel and signalling the coordinator | `purge_claims_nothing_new_while_its_first_page_is_deferred`, `reconcile_selection_before_swap_commits_before_purge`, `ownership_conformance_on_the_log_store` |
| `LaneFills` | the writer's ordinary lane refusing `try_send` as full (`page_blocked`) | `a_page_a_full_writer_lane_refuses_goes_once_the_lane_has_room` |
| `WriterFrees` | the writer's answer to other traffic, which signals the coordinator | `a_page_a_full_writer_lane_refuses_goes_once_the_lane_has_room` |
| `FrameFlushed` | a client that did not read its frame reads it at last (it may never) | `reconcile_completes_while_a_client_does_not_read` |
| `StoreAnswers` | the store's answer to the removed principal's open, to its connection's detach, or to `Input::EndAbsentSession` | `reconcile_waits_for_an_open_in_flight_of_a_removed_user`, `a_reload_ends_after_revoking_the_session_of_a_removed_user` |
| `LcFills` | other session expiries taking the lifecycle's room (`LifecycleQueue::expiries_waiting` at `SESSIONS`) | `a_revocation_waits_for_room_in_the_lifecycle_and_is_queued_once` |
| `LcFrees` | the store's answer to those expiries, which signals the coordinator | not replayed: an expiry leaves the room when the core accepts it, before the store's answer (`reach-late-room-answer`) |
| `Claim` | a claim of a copy (by a delivery shard in the model, by the owner in the broker, which has no shards any more), refused as fenced (`RejectReason::Fenced`) by the log and volatile stores while `purging` and the copy is unreadable | `reconcile_claims_nothing_new_for_a_narrowed_subscriber_during_the_purge`, `purge_claims_nothing_new_between_pages_in_log_storage` |
| `ConnectArrives` | a CONNECT of a touched principal read by the coordinator (`Event::touches`) | `reconcile_a_user_connecting_between_swap_and_purge_is_held` |
| `BarrierAnswered` | an admitted open's Will barrier answered (the open taken from the lifecycle queue is the drain's) | `reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge`, `reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge` |
| `WillDue` | a Will becoming due (its delay elapsed, or its client lost), planned by the owner only while not gated (`Owner::set_will_gated`, `Runtime::continue_will_discovery`) | `a_will_due_during_an_event_is_published_once_the_event_ends` |
| `SweepAnswers` | the store's answer to the message-expiry sweep (`ControlResponse::MessageExpiry`) | `a_purge_page_read_before_a_sweeps_answer_loses_neither` |
| `CoreFills` | other work taking the core's room: the core hands a batch of purged deliveries back for want of capacity (`Runtime::requeue_needing_capacity`) | `a_refused_batch_of_purged_deliveries_is_applied_once_after_a_release`, `a_refused_batch_of_purged_deliveries_goes_on_at_the_signal_of_a_writer_answer`, `a_purge_batch_refused_while_a_sweeps_answer_is_outstanding_is_taken_before_it` |
| `CoreFrees` | the answer that frees the core's room coming back to the coordinator with its signal; read by `Runtime::writer_results`, a pass that made progress, whose end calls `Runtime::forget_refusals` (`Runtime::reload_forget_refusal`) | `a_refused_batch_of_purged_deliveries_goes_on_at_the_signal_of_a_writer_answer`, `a_purge_batch_refused_while_a_sweeps_answer_is_outstanding_is_taken_before_it` |
| `Tick` | the monotonic clock reaching a deferred page's instant | `a_deferred_page_is_sent_again_in_a_quiet_run` |
| `Quiescent` | an idle broker (a stutter that keeps deadlock checking meaningful) | `a_deferred_page_is_sent_again_in_a_quiet_run` |
