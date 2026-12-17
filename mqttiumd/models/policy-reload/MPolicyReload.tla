---------------------------- MODULE MPolicyReload ----------------------------
(***************************************************************************)
(* The event of a configuration reload (SIGHUP) of mqttiumd: the request   *)
(* flag, the coordinator's pass and its wait, the writer's ordinary lane,  *)
(* the paged purge with the store's claim fence, the held CONNECTs, the    *)
(* revocation of a removed principal's session and the Will gate.          *)
(*                                                                         *)
(* A coordinator pass is three steps, in the order of `Runtime::turn_from`:*)
(*   head  -- `writer_results` (a page's answer, the sweep's answer),      *)
(*            `reload_if_asked`, the outbox's `dispatch`;                  *)
(*   step  -- `reload_progress`;                                           *)
(*   drain -- `drain_inputs` (lifecycle answers, purged deliveries, the    *)
(*            CONNECTs met by `reload_hold` / `reload_rehold`);            *)
(*            then `served_end` / `end_pass`: a pending wake or a runnable *)
(*            pass (`pass_runnable`) makes another pass, otherwise the     *)
(*            wait is bounded by `wait_bound` (the reload's `reload_due`). *)
(* Everything else runs in other threads and may interleave between those *)
(* steps: the writer, the store's lifecycle answers, a connection, a shard *)
(* claiming a copy, the message-expiry sweep, the signal thread.           *)
(*                                                                         *)
(* `Mutation` puts back, alone, one defect of the code as it was shipped   *)
(* (the rest as on this head), or removes one guard (NoBusinessDrain).    *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxGen,       \* SIGHUPs raised at most (2: a reload and a second one)
    Pages,        \* pages of the purge; page p reaches the copy p
    MaxDefers,    \* pages the store defers at most (ReadError::Unavailable)
    MaxFills,     \* times other traffic fills the writer's ordinary lane
    MaxRefusals,  \* times the core refuses a batch of purged deliveries
    Claims,       \* whether shards claim copies (FALSE where only progress is asked)
    Sweep,        \* whether a message-expiry sweep request is out at the start
    Mutation

Mutations == {
    "none",
    "MissingRetryInstant",       \* wait bound without the deferred page (before d80757ada)
    "SecondRequestNotRunnable",  \* an event begun by reload_complete is not runnable (before d80757ada)
    "LateCommitNotRunnable",     \* a revoke or open applied after the step is not runnable (before d80757ada)
    "SharedExpirySlot",          \* purged deliveries take the sweep's input slot (before d80757ada)
    "FenceAbsent",               \* no claim fence: the log store at e9a893b68, every store before it
    "FenceOnPageAnswer",         \* fence raised by a page answering `more` only (e9a893b68..023449919)
    "IgnoreOpening",             \* reload_done without `!opening` (before c7ad704ae)
    "NoWaitingOpenHold",         \* an open waiting at SIGHUP goes on (before ceb1bacc3)
    "ReleaseHeldBeforeNext",     \* held CONNECTs released before a pending SIGHUP's event (before ceb1bacc3)
    "NoConnectHold",             \* an arriving touched CONNECT is admitted (before 3df097fc8)
    "FlushWaitsForFrames",       \* the flush waits for an empty outbox (before 1c386f985)
    "NoBusinessDrain"            \* guard removed: the page goes before the drafted admission
}
ASSUME Mutation \in Mutations
ASSUME MaxGen \in 1..2 /\ Pages \in 1..2 /\ MaxDefers \in 0..2
ASSUME MaxFills \in 0..1 /\ MaxRefusals \in 0..1 /\ Claims \in BOOLEAN /\ Sweep \in BOOLEAN

\* The clock moves only towards a deferred page's retry instant
\* (PAGE_RETRY is one tick), so it never passes MaxDefers.
NoDue == MaxDefers + 1
Time == 0..NoDue

VARIABLES
    clock,
    phase,          \* the coordinator: "head", "step", "drain", "sleep"
    wake,           \* Wake's pending signal
    armed,          \* the instant the wait ends at (NoDue: a signal only)
    reqFlag,        \* ReloadRequest's flag
    sighups,
    pending,        \* Reload::pending
    eventActive,    \* Reload::event is Some
    eventGen,       \* Event::generation
    gen,            \* Reload::generation
    swapped,        \* Event::swapped
    pageOut,        \* Event::page_out
    cursor,         \* pages answered `more` (Event::cursor)
    purgeDone,      \* Event::purge_done
    retryAt,        \* Event::retry_at (NoDue: None)
    pageBlocked,    \* Event::page_blocked
    expiredN,       \* Event::expired.len()
    expiredRefused, \* Event::expired_refused
    refusals,
    willGated,      \* Owner::will_gated
    lane,           \* the writer's ordinary lane: "biz", "page"
    laneFull,       \* other traffic leaves the lane no room
    fills,
    resp,           \* the page's answer: "none", "deferred", "more", "done"
    respRemoved,    \* the answered page removed a copy
    defers,
    storeGen,       \* the policy the store holds (0: the one before any reload)
    purging,        \* the store's claim fence
    oldBiz,         \* an admission drafted under the old policy
    bizAfterPurge,  \* it committed after the store took the new policy
    deliv,          \* the copies queued for a narrowed live subscriber
    rs,             \* the removed principal's session
    lcAnswer,       \* the store answered rs's lifecycle operation
    tc,             \* a CONNECT of a principal the reload touches
    sweep,          \* the message-expiry sweep's request
    slotHeld,       \* the sweep's input slot holds the purge's batch
    slotRefused

vars == <<clock, phase, wake, armed, reqFlag, sighups, pending, eventActive,
          eventGen, gen, swapped, pageOut, cursor, purgeDone, retryAt,
          pageBlocked, expiredN, expiredRefused, refusals, willGated, lane,
          laneFull, fills, resp, respRemoved, defers, storeGen, purging,
          oldBiz, bizAfterPurge, deliv, rs, lcAnswer, tc, sweep, slotHeld,
          slotRefused>>

eventVars == <<eventActive, eventGen, swapped, pageOut, cursor, purgeDone,
               retryAt, pageBlocked, expiredN, expiredRefused, willGated>>

Pass == {"head", "step", "drain"}
DelivStates == {"queued", "claimed_window", "claimed_bad", "purged"}
RsStates == {"opening", "bound", "closing", "held", "revoking", "revoked"}
TcStates == {"absent", "arrived", "barrier", "goes_on", "held", "admitted",
             "admitted_mid", "refused"}

TypeOK ==
    /\ clock \in 0..MaxDefers
    /\ phase \in Pass \cup {"sleep"}
    /\ wake \in BOOLEAN /\ armed \in Time
    /\ reqFlag \in BOOLEAN /\ sighups \in 0..MaxGen /\ pending \in BOOLEAN
    /\ eventActive \in BOOLEAN /\ eventGen \in 0..MaxGen /\ gen \in 0..MaxGen
    /\ swapped \in BOOLEAN /\ pageOut \in BOOLEAN /\ cursor \in 0..Pages
    /\ purgeDone \in BOOLEAN /\ retryAt \in Time /\ pageBlocked \in BOOLEAN
    /\ expiredN \in 0..Pages /\ expiredRefused \in BOOLEAN
    /\ refusals \in 0..MaxRefusals /\ willGated \in BOOLEAN
    /\ lane \in Seq({"biz", "page"}) /\ Len(lane) <= 2
    /\ laneFull \in BOOLEAN /\ fills \in 0..MaxFills
    /\ resp \in {"none", "deferred", "more", "done"} /\ respRemoved \in BOOLEAN
    /\ defers \in 0..MaxDefers /\ storeGen \in 0..MaxGen /\ purging \in BOOLEAN
    /\ oldBiz \in {"none", "drafted", "in_lane", "committed"}
    /\ bizAfterPurge \in BOOLEAN
    /\ deliv \in [1..Pages -> DelivStates]
    /\ rs \in RsStates /\ lcAnswer \in BOOLEAN /\ tc \in TcStates
    /\ sweep \in {"out", "answered", "lost", "done"}
    /\ slotHeld \in BOOLEAN /\ slotRefused \in BOOLEAN

(***************************************************************************)
(* The code's predicates.                                                  *)
(***************************************************************************)

\* `business_persists() == 0`: the drafted admission is with the writer.
\* Before 1c386f985 the step waited for `outbox_is_empty()`, which a frame
\* refused by a client that does not read keeps false for ever.
FlushDone ==
    CASE Mutation = "FlushWaitsForFrames" -> FALSE
      [] Mutation = "NoBusinessDrain" -> TRUE
      [] OTHER -> oldBiz # "drafted"

\* `reload_revocations`: a session of the removed principal is held (bound
\* until its connection's close is applied), or an open of it is in flight.
Revoking(r) == r \in {"bound", "closing", "held", "revoking"}
Opening(r) == r = "opening"
\* A revocation the step may queue: an unbound session, none queued.
CanQueueRevoke == rs = "held"
CanQueueRevokeAt(r) == r = "held"

\* `Runtime::reload_done`.
Done(sw, po, pd, en, r) ==
    /\ sw /\ pd /\ ~po /\ en = 0 /\ ~Revoking(r)
    /\ (Mutation = "IgnoreOpening" \/ ~Opening(r))

\* `Runtime::reload_immediate_work`, as on this head.
ImmediateWorkCode ==
    /\ eventActive
    /\ IF ~swapped
       THEN ~pageBlocked /\ oldBiz # "drafted"
       ELSE \/ (~pageOut /\ ~purgeDone /\ ~pageBlocked /\ retryAt = NoDue)
            \/ (expiredN > 0 /\ ~expiredRefused)
            \/ CanQueueRevoke
            \/ Done(swapped, pageOut, purgeDone, expiredN, rs)

\* The same predicate as the configuration's code has it, at the session
\* state r and the purged batches en (er: the first refused).
ImmediateWorkAt(r, en, er) ==
    /\ eventActive
    /\ IF ~swapped
       THEN /\ Mutation # "SecondRequestNotRunnable"
            /\ ~pageBlocked /\ FlushDone
       ELSE \/ (~pageOut /\ ~purgeDone /\ ~pageBlocked /\ retryAt = NoDue)
            \/ (Mutation # "SharedExpirySlot" /\ en > 0 /\ ~er)
            \/ (/\ Mutation # "LateCommitNotRunnable"
                /\ (CanQueueRevokeAt(r) \/ Done(swapped, pageOut, purgeDone, en, r)))

\* `pass_runnable`: another pass at once. Before d80757ada the purge's
\* batch in the sweep's slot was an input the drain had not tried.
RunnableAt(r, en, er, sh, sr) ==
    \/ ImmediateWorkAt(r, en, er)
    \/ (Mutation = "SharedExpirySlot" /\ sh /\ ~sr)

\* `Runtime::reload_due`.
ReloadDue ==
    IF eventActive /\ ~pageOut /\ ~purgeDone /\ ~pageBlocked THEN retryAt ELSE NoDue

\* `Runtime::wait_bound`'s part of the reload.
Bound == IF Mutation = "MissingRetryInstant" THEN NoDue ELSE ReloadDue

\* A session of the removed principal is durable in the store.
RemovedSessionExists == Revoking(rs) \/ (Opening(rs) /\ lcAnswer)

(***************************************************************************)
(* Initial state: the coordinator is about to make a pass; an admission    *)
(* may be drafted under the old policy; the removed principal has a bound  *)
(* session, or an open of one in flight; one sweep request is out.         *)
(***************************************************************************)
Init ==
    /\ clock = 0 /\ phase = "head" /\ wake = FALSE /\ armed = NoDue
    /\ reqFlag = FALSE /\ sighups = 0 /\ pending = FALSE
    /\ eventActive = FALSE /\ eventGen = 0 /\ gen = 0
    /\ swapped = FALSE /\ pageOut = FALSE /\ cursor = 0 /\ purgeDone = FALSE
    /\ retryAt = NoDue /\ pageBlocked = FALSE /\ expiredN = 0
    /\ expiredRefused = FALSE /\ refusals = 0 /\ willGated = FALSE
    /\ lane = <<>> /\ laneFull = FALSE /\ fills = 0
    /\ resp = "none" /\ respRemoved = FALSE /\ defers = 0
    /\ storeGen = 0 /\ purging = FALSE
    /\ oldBiz \in {"none", "drafted"} /\ bizAfterPurge = FALSE
    /\ deliv = [p \in 1..Pages |-> "queued"]
    /\ rs \in {"opening", "bound"} /\ lcAnswer = FALSE
    /\ tc = "absent"
    /\ sweep = IF Sweep THEN "out" ELSE "done"
    /\ slotHeld = FALSE /\ slotRefused = FALSE

\* The other threads act between two passes of the coordinator, but for the
\* room of the writer's ordinary lane, which the pass reads at each
\* `try_send` (the dispatch, then the page) and which the writer and other
\* traffic change at any instant (`LaneFills`, `WriterFrees`). What the
\* others publish during a pass is read by a later pass, which their signal
\* starts (`Wake`); the store's state, which a claim reads, changes only by
\* the writer, never by the coordinator's pass. So what matters is whether
\* they acted before a pass or after it, and both orders are explored.
Between == phase \in {"head", "sleep"}

(***************************************************************************)
(* The signal thread: `ReloadRequest::raise` sets the flag and wakes.      *)
(***************************************************************************)
RaiseSighup ==
    /\ Between
    /\ sighups < MaxGen /\ ~reqFlag
    /\ reqFlag' = TRUE /\ sighups' = sighups + 1 /\ wake' = TRUE
    /\ UNCHANGED <<clock, phase, armed, pending, eventVars, gen, refusals, lane,
                   laneFull, fills, resp, respRemoved, defers, storeGen,
                   purging, oldBiz, bizAfterPurge, deliv, rs, lcAnswer, tc,
                   sweep, slotHeld, slotRefused>>

(***************************************************************************)
(* The coordinator.                                                        *)
(***************************************************************************)

\* `Wake::wait_until` returns: a signal, or the armed instant.
CoordWake ==
    /\ phase = "sleep" /\ (wake \/ armed <= clock)
    /\ phase' = "head" /\ wake' = FALSE /\ armed' = NoDue
    /\ UNCHANGED <<clock, reqFlag, sighups, pending, eventVars, gen, refusals,
                   lane, laneFull, fills, resp, respRemoved, defers, storeGen,
                   purging, oldBiz, bizAfterPurge, deliv, rs, lcAnswer, tc,
                   sweep, slotHeld, slotRefused>>

\* `writer_results` (`reconcile_page_done`, the sweep's answer),
\* `reload_if_asked` (`reload_begin`), `dispatch`.
CoordHead ==
    /\ phase = "head"
    /\ phase' = "step"
    \* The sweep's answer: discarded as stale while its slot is taken
    \* (`message_expiry_result_ignored`, its request left outstanding).
    /\ sweep' = IF sweep = "answered"
                THEN IF slotHeld THEN "lost" ELSE "done"
                ELSE sweep
    /\ resp' = "none" /\ respRemoved' = FALSE
    /\ reqFlag' = FALSE
    /\ pending' = (pending \/ (reqFlag /\ eventActive))
    /\ IF reqFlag /\ ~eventActive
       THEN \* `reload_begin`: connections of the removed principal closed
            \* without their Will, Wills gated, the event installed.
            /\ resp = "none"
            /\ eventActive' = TRUE /\ eventGen' = gen + 1
            /\ swapped' = FALSE /\ pageOut' = FALSE /\ cursor' = 0
            /\ purgeDone' = FALSE /\ retryAt' = NoDue /\ pageBlocked' = FALSE
            /\ expiredN' = 0 /\ expiredRefused' = FALSE /\ willGated' = TRUE
            /\ rs' = IF rs = "bound" THEN "closing" ELSE rs
       ELSE \* `reconcile_page_done` for the page out, if answered.
            /\ pageOut' = IF resp # "none" THEN FALSE ELSE pageOut
            /\ retryAt' = IF resp = "deferred" THEN clock + 1 ELSE retryAt
            /\ cursor' = IF resp = "more" THEN cursor + 1 ELSE cursor
            /\ purgeDone' = (purgeDone \/ resp = "done")
            /\ expiredN' = IF resp \in {"more", "done"} /\ respRemoved
                           THEN expiredN + 1 ELSE expiredN
            /\ UNCHANGED <<eventActive, eventGen, swapped, pageBlocked,
                           expiredRefused, willGated, rs>>
    \* `dispatch`: the drafted admission goes to the ordinary lane.
    /\ IF oldBiz = "drafted" /\ ~laneFull
       THEN oldBiz' = "in_lane" /\ lane' = Append(lane, "biz")
       ELSE UNCHANGED <<oldBiz, lane>>
    /\ UNCHANGED <<clock, wake, armed, sighups, gen, refusals, laneFull, fills,
                   defers, storeGen, purging, bizAfterPurge, deliv, lcAnswer,
                   tc, slotHeld, slotRefused>>

\* The event that begins at the end of another (`reload_complete` reading
\* a pending SIGHUP, `reload_read` then `reload_begin`).
NextEvent(eg) ==
    /\ eventActive' = TRUE /\ eventGen' = eg + 1
    /\ swapped' = FALSE /\ pageOut' = FALSE /\ cursor' = 0
    /\ purgeDone' = FALSE /\ retryAt' = NoDue /\ pageBlocked' = FALSE
    /\ expiredN' = 0 /\ expiredRefused' = FALSE /\ willGated' = TRUE

\* `reload_progress`: the request once the flush is done, or the next page
\* when its instant came; a revocation; the end (`reload_complete`).
CoordStep ==
    /\ phase = "step"
    /\ phase' = "drain"
    /\ IF ~eventActive
       THEN UNCHANGED <<eventVars, gen, pending, lane, rs, tc, expiredN,
                        slotHeld, slotRefused>>
       ELSE
         LET sendable == IF ~swapped
                         THEN FlushDone
                         ELSE ~pageOut /\ ~purgeDone /\ (retryAt = NoDue \/ clock >= retryAt)
             sent == sendable /\ ~laneFull
             sw1 == swapped \/ sent
             po1 == pageOut \/ sent
             \* Before d80757ada the step moved a batch into the sweep's slot.
             toSlot == Mutation = "SharedExpirySlot" /\ ~slotHeld /\ expiredN > 0
             en1 == IF toSlot THEN expiredN - 1 ELSE expiredN
             rs1 == IF CanQueueRevoke THEN "revoking" ELSE rs
             done == Done(sw1, po1, purgeDone, en1, rs1)
         IN
         /\ lane' = IF sent THEN Append(lane, "page") ELSE lane
         /\ slotHeld' = (slotHeld \/ toSlot)
         /\ slotRefused' = IF toSlot THEN FALSE ELSE slotRefused
         /\ rs' = rs1
         /\ IF ~done
            THEN /\ swapped' = sw1 /\ pageOut' = po1
                 /\ retryAt' = IF sent THEN NoDue ELSE retryAt
                 /\ pageBlocked' = IF sent THEN FALSE
                                   ELSE IF sendable THEN TRUE ELSE pageBlocked
                 /\ expiredN' = en1
                 /\ UNCHANGED <<eventActive, eventGen, cursor, purgeDone,
                                expiredRefused, willGated, gen, pending, tc>>
            ELSE /\ gen' = eventGen
                 /\ pending' = FALSE
                 /\ IF pending
                    THEN /\ NextEvent(eventGen)
                         /\ IF tc = "held"
                            THEN IF Mutation = "ReleaseHeldBeforeNext"
                                 THEN tc' = "admitted_mid"
                                 \* The next file refuses it, or holds it.
                                 ELSE tc' \in {"held", "refused"}
                            ELSE UNCHANGED tc
                    ELSE /\ eventActive' = FALSE /\ willGated' = FALSE
                         /\ tc' = IF tc = "held" THEN "admitted" ELSE tc
                         /\ UNCHANGED <<eventGen, swapped, pageOut, cursor,
                                        purgeDone, pageBlocked, expiredRefused>>
                         /\ expiredN' = en1 /\ retryAt' = NoDue
    /\ UNCHANGED <<clock, wake, armed, reqFlag, sighups, refusals, laneFull,
                   fills, resp, respRemoved, defers, storeGen, purging,
                   oldBiz, bizAfterPurge, deliv, lcAnswer, sweep>>

\* `drain_inputs`: a lifecycle answer applied; a batch of purged deliveries
\* taken (`reload_expired_take`; the sweep's slot before d80757ada),
\* accepted or refused; a CONNECT met by `reload_hold` where it is read, or
\* an admitted open met by `reload_rehold` where it would go on. Then the
\* end of the pass (`served_end`, `end_pass`): a pending signal is consumed
\* and another pass follows; so does a runnable pass (`pass_runnable`);
\* otherwise the wait, bounded by `wait_bound`. What another thread does
\* between the drain and that decision wakes the coordinator in either
\* order, so the two are one step.
CoordDrain ==
    /\ phase = "drain"
    /\ LET rs1 == IF ~lcAnswer THEN rs
                  ELSE CASE rs = "opening" -> IF eventActive THEN "held" ELSE "bound"
                         [] rs = "closing" -> "held"
                         [] rs = "revoking" -> "revoked"
                         [] OTHER -> rs
           takeEv == Mutation # "SharedExpirySlot" /\ expiredN > 0 /\ ~expiredRefused
           takeSlot == slotHeld /\ ~slotRefused
           take == takeEv \/ takeSlot
       IN
       \E refuse \in IF take /\ refusals < MaxRefusals THEN BOOLEAN ELSE {FALSE} :
       LET en1 == IF takeEv /\ ~refuse THEN expiredN - 1 ELSE expiredN
           er1 == expiredRefused \/ (takeEv /\ refuse)
           sh1 == IF takeSlot /\ ~refuse THEN FALSE ELSE slotHeld
           sr1 == slotRefused \/ (takeSlot /\ refuse)
       IN
       /\ rs' = rs1 /\ lcAnswer' = FALSE
       /\ tc' = CASE tc = "arrived" ->
                       IF ~eventActive THEN "barrier"
                       ELSE IF Mutation = "NoConnectHold" THEN "admitted_mid" ELSE "held"
                  [] tc = "goes_on" ->
                       IF ~eventActive THEN "admitted"
                       ELSE IF Mutation = "NoWaitingOpenHold" THEN "admitted_mid" ELSE "held"
                  [] OTHER -> tc
       /\ expiredN' = en1 /\ expiredRefused' = er1
       /\ slotHeld' = sh1 /\ slotRefused' = sr1
       /\ refusals' = IF refuse THEN refusals + 1 ELSE refusals
       /\ IF wake
          THEN phase' = "head" /\ wake' = FALSE /\ UNCHANGED armed
          ELSE IF RunnableAt(rs1, en1, er1, sh1, sr1)
               THEN phase' = "head" /\ UNCHANGED <<wake, armed>>
               ELSE phase' = "sleep" /\ armed' = Bound /\ UNCHANGED wake
    /\ UNCHANGED <<clock, reqFlag, sighups, pending, eventActive, eventGen, gen,
                   swapped, pageOut, cursor, purgeDone, retryAt, pageBlocked,
                   willGated, lane, laneFull, fills, resp, respRemoved, defers,
                   storeGen, purging, oldBiz, bizAfterPurge, deliv, sweep>>

(***************************************************************************)
(* The writer and the store.                                               *)
(***************************************************************************)

\* The writer runs the head of its ordinary lane: the admission, or a page
\* of `Request::PolicyReconcile` (policy installed, `begin_policy_purge`,
\* then `purge_unreadable`, or a deferral).
WriterRun ==
    /\ Between
    /\ lane # <<>>
    /\ lane' = Tail(lane)
    /\ wake' = TRUE
    /\ IF Head(lane) = "biz"
       THEN /\ oldBiz' = "committed"
            /\ bizAfterPurge' = (bizAfterPurge \/ storeGen >= 1)
            /\ UNCHANGED <<resp, respRemoved, defers, storeGen, purging, deliv>>
       ELSE LET p == cursor + 1
                fence == IF Mutation \in {"FenceAbsent", "FenceOnPageAnswer"}
                         THEN purging ELSE TRUE
            IN
            /\ resp = "none"
            /\ storeGen' = eventGen
            /\ \/ /\ defers < MaxDefers
                  /\ resp' = "deferred" /\ respRemoved' = FALSE
                  /\ defers' = defers + 1
                  /\ purging' = fence
                  /\ UNCHANGED deliv
               \/ /\ resp' = IF p < Pages THEN "more" ELSE "done"
                  /\ respRemoved' = (deliv[p] = "queued")
                  /\ deliv' = [deliv EXCEPT ![p] = IF @ = "queued" THEN "purged" ELSE @]
                  /\ purging' = IF Mutation = "FenceAbsent" THEN FALSE ELSE p < Pages
                  /\ UNCHANGED defers
            /\ UNCHANGED <<oldBiz, bizAfterPurge>>
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, laneFull, fills, rs, lcAnswer, tc, sweep,
                   slotHeld, slotRefused>>

\* Other traffic fills the lane; the writer's answer to it frees the lane
\* and wakes the coordinator.
LaneFills ==
    /\ ~laneFull /\ fills < MaxFills
    /\ laneFull' = TRUE /\ fills' = fills + 1
    /\ UNCHANGED <<clock, phase, wake, armed, reqFlag, sighups, pending,
                   eventVars, gen, refusals, lane, resp, respRemoved, defers,
                   storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   lcAnswer, tc, sweep, slotHeld, slotRefused>>

WriterFrees ==
    /\ laneFull
    /\ laneFull' = FALSE /\ wake' = TRUE
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, lane, fills, resp, respRemoved, defers,
                   storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   lcAnswer, tc, sweep, slotHeld, slotRefused>>

\* The store answers the removed principal's open, its connection's close
\* (detach), or its revocation (`Input::RevokeSession`); the answer wakes.
StoreAnswers ==
    /\ Between
    /\ rs \in {"opening", "closing", "revoking"} /\ ~lcAnswer
    /\ lcAnswer' = TRUE /\ wake' = TRUE
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, lane, laneFull, fills, resp, respRemoved,
                   defers, storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   tc, sweep, slotHeld, slotRefused>>

\* A delivery shard claims copy p of the narrowed subscriber while an event
\* is under way (a claim before it is outside the question). The store
\* refuses it as fenced while it holds the new policy and `purging`.
Claim(p) ==
    /\ Between
    /\ Claims /\ eventActive /\ deliv[p] = "queued"
    /\ ~(storeGen >= 1 /\ purging)
    /\ deliv' = [deliv EXCEPT ![p] = IF storeGen >= 1 THEN "claimed_bad"
                                     ELSE "claimed_window"]
    /\ UNCHANGED <<clock, phase, wake, armed, reqFlag, sighups, pending,
                   eventVars, gen, refusals, lane, laneFull, fills, resp,
                   respRemoved, defers, storeGen, purging, oldBiz,
                   bizAfterPurge, rs, lcAnswer, tc, sweep, slotHeld,
                   slotRefused>>

\* The touched principal's client: its CONNECT arrives; once admitted, its
\* Will barrier is answered and its open would go on.
ConnectArrives ==
    /\ Between
    /\ tc = "absent"
    /\ tc' = "arrived" /\ wake' = TRUE
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, lane, laneFull, fills, resp, respRemoved,
                   defers, storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   lcAnswer, sweep, slotHeld, slotRefused>>

BarrierAnswered ==
    /\ Between
    /\ tc = "barrier"
    /\ tc' = "goes_on" /\ wake' = TRUE
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, lane, laneFull, fills, resp, respRemoved,
                   defers, storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   lcAnswer, sweep, slotHeld, slotRefused>>

\* The store answers the message-expiry sweep's request; only an answer
\* that comes during an event is in question.
SweepAnswers ==
    /\ Between
    /\ eventActive /\ sweep = "out"
    /\ sweep' = "answered" /\ wake' = TRUE
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, lane, laneFull, fills, resp, respRemoved,
                   defers, storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   lcAnswer, tc, slotHeld, slotRefused>>

\* The core releases what made it refuse a batch (`reload_forget_refusal`,
\* `forget_refusals`); the release wakes the coordinator.
CoreRelease ==
    /\ Between
    /\ expiredRefused \/ slotRefused
    /\ wake' = TRUE
    /\ slotRefused' = FALSE
    /\ IF eventActive THEN expiredRefused' = FALSE ELSE UNCHANGED expiredRefused
    /\ UNCHANGED <<clock, phase, armed, reqFlag, sighups, pending, eventActive,
                   eventGen, gen, swapped, pageOut, cursor, purgeDone, retryAt,
                   pageBlocked, expiredN, refusals, willGated, lane, laneFull,
                   fills, resp, respRemoved, defers, storeGen, purging, oldBiz,
                   bizAfterPurge, deliv, rs, lcAnswer, tc, sweep, slotHeld>>

\* Time passes towards a deferred page's instant.
Tick ==
    /\ Between
    /\ retryAt # NoDue /\ clock < retryAt
    /\ clock' = clock + 1
    /\ UNCHANGED <<phase, wake, armed, reqFlag, sighups, pending, eventVars,
                   gen, refusals, lane, laneFull, fills, resp, respRemoved,
                   defers, storeGen, purging, oldBiz, bizAfterPurge, deliv, rs,
                   lcAnswer, tc, sweep, slotHeld, slotRefused>>

\* Nothing left to do: the broker idles.
Quiescent ==
    /\ phase = "sleep" /\ ~wake /\ armed = NoDue
    /\ ~eventActive /\ ~reqFlag /\ ~pending
    /\ lane = <<>> /\ resp = "none" /\ ~laneFull /\ ~lcAnswer
    /\ rs \in {"bound", "revoked"}
    /\ tc \in {"absent", "admitted", "admitted_mid", "refused"}
    /\ ~slotHeld \/ slotRefused
    /\ UNCHANGED vars

Next ==
    \/ RaiseSighup
    \/ CoordWake
    \/ CoordHead
    \/ CoordStep
    \/ CoordDrain
    \/ WriterRun
    \/ LaneFills
    \/ WriterFrees
    \/ StoreAnswers
    \/ \E p \in 1..Pages : Claim(p)
    \/ ConnectArrives
    \/ BarrierAnswered
    \/ SweepAnswers
    \/ CoreRelease
    \/ Tick
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* A quiet system: no fairness for what comes from outside (SIGHUP, a
\* CONNECT, a claim, other traffic); every step of the broker's own
\* threads and of the store that is enabled is eventually taken.
FairBroker ==
    /\ WF_vars(CoordWake) /\ WF_vars(CoordHead) /\ WF_vars(CoordStep)
    /\ WF_vars(CoordDrain)
    /\ WF_vars(WriterRun) /\ WF_vars(WriterFrees) /\ WF_vars(StoreAnswers)
    /\ WF_vars(BarrierAnswered) /\ WF_vars(SweepAnswers)
    /\ WF_vars(CoreRelease) /\ WF_vars(Tick)

FairSpec == Spec /\ FairBroker

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

\* No copy is claimed for a subscriber that may no longer read it once the
\* store holds the new policy (the event's visibility point).
NoForbiddenClaim == \A p \in 1..Pages : deliv[p] # "claimed_bad"

\* An admission drafted under the old policy commits before the purge.
OldPolicyAdmitsBeforePurge == ~bizAfterPurge

\* A touched principal's CONNECT is never admitted while an event is in
\* force or a SIGHUP waits for its own.
NoTouchedConnectAdmittedDuringReload == tc # "admitted_mid"

\* No session of a removed principal exists once the event that removed it
\* ended.
NoRemovedSessionAfterEventEnd == (gen >= 1 /\ ~eventActive) => ~RemovedSessionExists

\* The Will gate is shut exactly while an event is in force.
WillGatedExactlyDuringEvent == willGated = eventActive

\* At most one event at a time: the one under way is the next generation.
OneEventAtATime == eventActive => eventGen = gen + 1

\* The wait ends no later than a deferred page's instant.
WaitBoundCoversRetry == (phase = "sleep" /\ ReloadDue # NoDue) => armed <= ReloadDue

\* The coordinator never waits, with no signal pending, while the event's
\* step could act at once.
NoSleepOverImmediateWork == (phase = "sleep" /\ ~wake) => ~ImmediateWorkCode

\* The sweep's answer is never discarded.
NoSweepAnswerDiscarded == sweep # "lost"

(***************************************************************************)
(* Reachability: a claim between SIGHUP and the visibility point, under    *)
(* the old policy, which the design lets finish.                           *)
(***************************************************************************)
NeverClaimInWindow == \A p \in 1..Pages : deliv[p] # "claimed_window"

(***************************************************************************)
(* Progress in a quiet system.                                             *)
(***************************************************************************)
QuietProgress ==
    /\ eventActive ~> ~eventActive
    /\ reqFlag ~> (~reqFlag /\ ~pending /\ ~eventActive)
    /\ pending ~> (~pending /\ ~eventActive)
    /\ (tc = "held") ~> (tc \in {"admitted", "refused"})
    /\ (sweep = "answered") ~> (sweep = "done")

=============================================================================
