# Will with a delay (`will-delay`)

`MWillDelay` models MQTT 5.0 Will Delay Interval under one fixed due time
`due = observed_at + min(delay, session_remaining)` in the broker's logical
clock (record 0030). It covers four `(delay, expiry)` profiles — immediate
`(0, 0)`, delay shorter than session `(1, 3)`, delay longer than session
`(3, 1)`, and delay with an infinite session `(2, INF)` — across abnormal
close, normal `DISCONNECT 0x00`, resumption, clean start, takeover, refusal of
another user for the same ClientID, session expiry, policy revocation, retained
online/offline publication, and broker restarts (both preserving time and
losing the clock).

Session `Open` commands and Will reads (`ControlRequest::Wills`) share one FIFO
lane; the owner records `latest`, the greatest instant given to a Will read,
and raises every `Open` to `max(stamp, latest)`. A CONNECT whose Will becomes
due between the barrier answer and its step is parked again before anything
reaches the store (`NoStoreWillRefusal`). Each Will publication advances
`store.session_clock` (`SessionClockAnchor::at`) so a restart that loses its
clock cannot resurrect a session whose end already released its Will. Session
ends may wait in the owner's box while a read overtakes them; the single
runtime wake is set when the end command's answer is applied (after
`Effect::ResolveAndFence` if the answer was lost), cleared only when a pass
begins, and only brought nearer by a read reply.

## Not modelled

- Will properties encoding, message expiry ageing after publication, payload
  memory budgets, and multi-page batches beyond two due Wills (`w2`).
- Multiple concurrent sessions with distinct ClientIDs beyond `w2` sharing the
  single runtime wake.
- Wire framing, QoS 1/2 delivery queues, and receipt retirement (`MWill`).

## Correspondence

`MWillDelay`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Tick` | Logical broker clock advances (while running or stopped). | `a_will_waits_for_its_delay_or_the_end_of_its_session` (`mut-read-no-time`) |
| `StageOpen` | CONNECT passes the Will barrier and stamps `now`. | `a_connect_too_late_to_take_its_will_back_waits_for_it` |
| `SendOpen` | Parks a newly-due CONNECT (`open_blocked_again`) or emits `Open` with `max(stamp, latest)`. | `a_connect_too_late_to_take_its_will_back_waits_for_it` (`mut-open-no-wait-due`); `an_open_is_no_earlier_than_a_read_before_it` (`mut-no-latest`) |
| `IssueCloseForCleanStart` | Clean Start before `at` ends the absent old session first. | `a_new_session_sends_the_will_of_the_last_one_first`; `the_end_of_an_absent_session_makes_its_will_due`; `a_session_resumed_in_time_takes_its_will_back` (`mut-clean-start-removes`) |
| `ClientPublishOnline` | Returning client publishes retained `"online"` after CONNACK. | none |
| `IssueNormalDisconnect` | `DISCONNECT 0x00` queues Will cancellation and session end/detach. | `a_normal_disconnect_fenced_twice_publishes_no_will` |
| `IssueAbnormalClose` | Lost connection or `DISCONNECT != 0x00` queues `EndWill` (`publish = true`). | `a_will_goes_when_it_is_due_with_its_properties` |
| `TakeoverBegin` | Same-user takeover closes the incumbent and queues its abnormal `EndWill`. | `an_incumbent_taken_over_by_a_connect_that_expires_still_detaches_and_publishes_its_will` |
| `TakeoverAdvance` | Incoming takeover CONNECT proceeds (or ends session on Clean Start) once incumbent finishes. | `a_takeover_waiting_for_its_will_barrier_ignores_the_late_answer` |
| `ForeignConnectRefused` | Another user requesting the same ClientID is refused with no state change. | `another_user_cannot_take_over_a_connected_session` |
| `IssueExpireSession` | Expiry timer queues session expiration once `now >= deadline`. | `a_will_waits_for_its_delay_or_the_end_of_its_session` |
| `PolicyRevoke` | Policy revocation ends the session and removes its Will without publishing. | `a_will_that_waits_goes_with_its_user` |
| `CommitEnd` | Store commits a boxed `EndWill`, `Close`, or `Expire` (`VolatileStore::apply`). | `a_will_waits_for_its_delay_or_the_end_of_its_session` |
| `ApplyEndAnswer` | Owner applies a committed end answer and lowers the single wake. | `a_will_that_waits_owes_a_read_when_it_is_due`; `a_page_brings_the_next_read_nearer_only` (`mut-wake-at-issue`, `mut-wake-cleared-at-end`) |
| `LoseEndAnswer` | End command answer is lost (indeterminate outcome). | `a_will_end_on_loss_fenced_twice_publishes_the_will_once` |
| `ResolveEndAnswer` | `Effect::ResolveAndFence` resolves the lost answer and lowers the wake. | `a_will_end_on_loss_fenced_twice_publishes_the_will_once` |
| `InstallSecondWill` | Second ClientID installs a due Will sharing the single runtime wake. | `a_store_keeps_wills_as_the_reference_does` |
| `SendReadWills` | Begins a Will pass (`ControlRequest::Wills`), raises `latest`, clears wake at pass start. | `a_will_that_waits_owes_a_read_when_it_is_due`; `an_open_is_no_earlier_than_a_read_before_it` |
| `ExecLaneHead` | Store executes the head of the FIFO lane (`Open` or `ControlRequest::Wills`). | `a_read_of_the_wills_stays_behind_the_opens_before_it`; `a_session_resumed_in_time_takes_its_will_back` (`mut-open-ignores-time`) |
| `ApplyReadReply` | Owner applies the page reply and brings the wake nearer (`min`). | `a_page_brings_the_next_read_nearer_only` |
| `CommitWillPublish` | Store publishes the due Will, removes it, writes retained `"offline"`, and advances `storeClock`. | `the_time_of_a_published_will_is_not_forgotten` (`mut-will-pub-no-clock`) |
| `Crash` | Broker stops at any moment, wiping volatile state while keeping durable state. | `a_will_that_waits_goes_after_a_restart` |
| `Restart` | Startup (`VolatileStore::open_epoch`) with clock intact turns `WillState::Armed` into `Due`, keeps `Due` fixed, and re-arms the wake. | `a_restart_does_not_count_a_delay_again` (`mut-recompute-restart`); `a_will_that_waits_goes_after_a_restart` (`mut-no-wake-restart`) |
| `RestartLostClock` | Startup that lost its clock resumes at `storeClock` (record 0030). | `the_time_of_a_published_will_is_not_forgotten` |
| `Done` | Stuttering bound once `now = MaxTime` and all due Wills within the horizon resolve. | none |

## Configurations

- `MWillDelay-safety.cfg`: passes `NoEarlyWill`, `NoAfterResumeOrTwice`,
  `NoOlderWillReplacesRetained`, `DueTimeFixed`, and `NoStoreWillRefusal`.
- `MWillDelay-liveness.cfg`: passes `DueWillEventuallyPublishes` across two
  broker stops (including lost-clock restarts, lost end answers, and shared
  wake with `w2`).
- `MWillDelay-mut-read-no-time.cfg`: reading without `at <= T` violates `NoEarlyWill`.
- `MWillDelay-mut-open-ignores-time.cfg`: `Open` removing a Will without checking `now < at` violates `NoAfterResumeOrTwice`.
- `MWillDelay-mut-clean-start-removes.cfg`: Clean Start removing a due Will violates `NoAfterResumeOrTwice`.
- `MWillDelay-mut-open-no-wait-due.cfg`: returning client opening without waiting for its due Will violates `NoOlderWillReplacesRetained`.
- `MWillDelay-mut-recompute-restart.cfg`: recomputing `at` on restart violates `DueTimeFixed`.
- `MWillDelay-mut-no-wake-restart.cfg`: omitting wake re-arm on restart violates `DueWillEventuallyPublishes`.
- `MWillDelay-mut-wake-at-issue.cfg`: setting wake at command issue (overtaken by a read) violates `DueWillEventuallyPublishes`.
- `MWillDelay-mut-wake-cleared-at-end.cfg`: clearing wake at pass end violates `DueWillEventuallyPublishes`.
- `MWillDelay-mut-no-latest.cfg`: not raising `Open` to `latest` lets an older `Open` resume a session whose Will already published, violating `NoEarlyWill`.
- `MWillDelay-mut-will-pub-no-clock.cfg`: Will publication not advancing `storeClock` lets a lost-clock restart resurrect an expired session, violating `NoEarlyWill`.
- `MWillDelay-reach-*.cfg`: witnesses for `Open` raised to `latest`, `open_blocked_again` parking, lost-clock restart, read overtaking a boxed end with lost-answer resolution, empty read re-arming wake for `w2`, and retained online + Will publication.
