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

Session `Open` commands and Will reads (`Effect::LoadWills`) share one FIFO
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
| `Tick` | Logical broker clock advances (while running or stopped). | `REPLAY-TEST-PENDING` |
| `StageOpen` | CONNECT passes the Will barrier and stamps `now`. | `REPLAY-TEST-PENDING` |
| `SendOpen` | Parks a newly-due CONNECT (`open_blocked_again`) or emits `Open` with `max(stamp, latest)`. | `REPLAY-TEST-PENDING` |
| `IssueCloseForCleanStart` | Clean Start before `at` ends the absent old session first. | `REPLAY-TEST-PENDING` |
| `ClientPublishOnline` | Returning client publishes retained `"online"` after CONNACK. | `REPLAY-TEST-PENDING` |
| `IssueNormalDisconnect` | `DISCONNECT 0x00` queues Will cancellation and session end/detach. | `REPLAY-TEST-PENDING` |
| `IssueAbnormalClose` | Lost connection or `DISCONNECT != 0x00` queues `EndWill` (`publish = true`). | `REPLAY-TEST-PENDING` |
| `TakeoverBegin` | Same-user takeover closes the incumbent and queues its abnormal `EndWill`. | `REPLAY-TEST-PENDING` |
| `TakeoverAdvance` | Incoming takeover CONNECT proceeds (or ends session on Clean Start) once incumbent finishes. | `REPLAY-TEST-PENDING` |
| `ForeignConnectRefused` | Another user requesting the same ClientID is refused with no state change. | `REPLAY-TEST-PENDING` |
| `IssueExpireSession` | Expiry timer queues session expiration once `now >= deadline`. | `REPLAY-TEST-PENDING` |
| `PolicyRevoke` | Policy revocation ends the session and removes its Will without publishing. | `REPLAY-TEST-PENDING` |
| `CommitEnd` | Store commits a boxed `EndWill`, `Close`, or `Expire` (`VolatileStore::apply`). | `REPLAY-TEST-PENDING` |
| `ApplyEndAnswer` | Owner applies a committed end answer and lowers the single wake. | `REPLAY-TEST-PENDING` |
| `LoseEndAnswer` | End command answer is lost (indeterminate outcome). | `REPLAY-TEST-PENDING` |
| `ResolveEndAnswer` | `Effect::ResolveAndFence` resolves the lost answer and lowers the wake. | `REPLAY-TEST-PENDING` |
| `InstallSecondWill` | Second ClientID installs a due Will sharing the single runtime wake. | `REPLAY-TEST-PENDING` |
| `SendReadWills` | Begins a Will pass (`Effect::LoadWills`), raises `latest`, clears wake at pass start. | `REPLAY-TEST-PENDING` |
| `ExecLaneHead` | Store executes the head of the FIFO lane (`Open` or `Effect::LoadWills`). | `REPLAY-TEST-PENDING` |
| `ApplyReadReply` | Owner applies the page reply and brings the wake nearer (`min`). | `REPLAY-TEST-PENDING` |
| `CommitWillPublish` | Store publishes the due Will, removes it, writes retained `"offline"`, and advances `storeClock`. | `REPLAY-TEST-PENDING` |
| `Crash` | Broker stops at any moment, wiping volatile state while keeping durable state. | `REPLAY-TEST-PENDING` |
| `Restart` | Startup (`VolatileStore::open_epoch`) with clock intact turns `WillState::Armed` into `Due`, keeps `Due` fixed, and re-arms the wake. | `REPLAY-TEST-PENDING` |
| `RestartLostClock` | Startup that lost its clock resumes at `storeClock` (record 0030). | `REPLAY-TEST-PENDING` |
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
