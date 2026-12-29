---------------------------- MODULE MPolicyReload ----------------------------
(***************************************************************************)
(* The event of a configuration reload (SIGHUP) of mqttiumd: the request   *)
(* flag, the coordinator's pass and its wait, the writer's ordinary lane,  *)
(* the paged purge with the store's claim fence, the held CONNECTs, the    *)
(* revocation of a removed principal's session, the Will gate, the core's  *)
(* refusal of a batch and the message-expiry sweep's answer.              *)
(*                                                                         *)
(* A coordinator pass is three steps, in the order of `Runtime::turn_from`:*)
(*   head  -- `writer_results` (a page's answer, the sweep's answer, an    *)
(*            answer that frees the core's room), `reload_if_asked`, the   *)
(*            outbox's `dispatch`;                                         *)
(*   step  -- `reload_progress`;                                           *)
(*   drain -- `drain_inputs` (lifecycle answers and operations, the        *)
(*            sweep's input, purged deliveries, the CONNECTs met by        *)
(*            `reload_hold` / `reload_rehold`, the Wills' discovery); then *)
(*            the end of `turn_at` (a pass that made progress forgets the  *)
(*            refusals) and of the loop: a pending wake or a runnable pass *)
(*            (`pass_runnable`) makes another pass, otherwise the wait is  *)
(*            bounded by `wait_bound` (the reload's `reload_due`).         *)
(* Everything else runs in other threads and interleaves with every step  *)
(* of the pass: the writer, the store's answers, a connection, a shard     *)
(* claiming a copy, the signal thread, other traffic and the clock.        *)
(*                                                                         *)
(* `Mutation` puts back one defect of the code as it was shipped (the rest *)
(* as on this head), or removes one guard of this head.                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxGen,        \* SIGHUPs raised at most (2: a reload and a second one)
    Pages,         \* pages of the purge; page p reaches the copy p
    MaxDefers,     \* pages the store defers at most (ReadError::Unavailable)
    MaxFills,      \* times other traffic fills the writer's ordinary lane
    MaxRefusals,   \* times other work fills the core's room
    MaxLcFills,    \* times other session expiries fill the lifecycle's room
    Claims,        \* shards claim copies during an event
    Sweep,         \* a message-expiry sweep request is out at the start
    Removed,       \* the reload removes a principal that has a session
    Touched,       \* a CONNECT of a principal the reload touches arrives
    Wills,         \* a Will becomes due
    Frames,        \* a frame a client does not read may sit in the outbox
    AllowReadFail, \* the configuration file may fail to read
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
    "NoWaitingOpenHold",         \* no `reload_rehold` where an open goes on (before ceb1bacc3)
    "ReleaseHeldBeforeNext",     \* held CONNECTs released before a pending SIGHUP is read (before
                                 \* ceb1bacc3, which also added `reload_rehold`: compared, not released)
    "NoConnectHold",             \* the event's predicate misses a principal with neither connection
                                 \* nor session at SIGHUP (before 3df097fc8)
    "FlushWaitsForFrames",       \* the flush waits for an empty outbox (before 1c386f985)
    "NoBusinessDrain",           \* guard removed: the page goes before the drafted admission
    "DropPending",               \* guard removed: reload_complete drops a pending SIGHUP
    "NoWillGate",                \* guard removed: reload_begin leaves the Wills ungated
    "WillStaysGated",            \* guard removed: reload_complete leaves the Wills gated
    "NoReleaseWake",             \* guard removed: the answer that frees the core's room does not wake
    "RevokeInFlightQueueable"    \* a revocation the core holds in flight is queueable again
                                 \* (before 662a7b017)
}
ASSUME Mutation \in Mutations
ASSUME MaxGen \in 1..2 /\ Pages \in 1..2 /\ MaxDefers \in 0..2
ASSUME MaxFills \in 0..1 /\ MaxRefusals \in 0..1 /\ MaxLcFills \in 0..1
ASSUME \A c \in {Claims, Sweep, Removed, Touched, Wills, Frames, AllowReadFail} : c \in BOOLEAN

\* The clock moves only towards a deferred page's retry instant
\* (PAGE_RETRY is one tick), so it never passes MaxDefers.
NoDue == MaxDefers + 1
Time == 0..NoDue

NoAns == [st |-> "none", kind |-> "none", removed |-> FALSE, g |-> 0, after |-> 0, next |-> 0]
Biz == [k |-> "biz", g |-> 0, c |-> 0]

VARIABLES
    clock,
    passNow,        \* the instant the pass read at its start (`turn_from(now)`)
    rsStart,        \* the removed principal's session at the start (a ghost)
    phase,          \* the coordinator: "head", "step", "drain", "sleep"
    wake,           \* Wake's pending signal
    armed,          \* the instant the wait ends at (NoDue: a signal only)
    prog,           \* this pass made progress so far (`Runtime::progress` moved)
    reqFlag,        \* ReloadRequest's flag
    sighups,
    pending,        \* Reload::pending
    acceptedReqs,   \* SIGHUPs taken that begin an event or are kept pending
    failedReads,    \* reload_read found no usable file (reload_failed)
    eventActive,    \* Reload::event is Some
    eventGen,       \* Event::generation
    gen,            \* Reload::generation: the events completed
    swapped,        \* Event::swapped
    pageOut,        \* Event::page_out
    cursor,         \* Event::cursor: the copies the answered pages passed
    purgeDone,      \* Event::purge_done
    retryAt,        \* Event::retry_at (NoDue: None)
    pageBlocked,    \* Event::page_blocked
    expiredN,       \* Event::expired.len()
    expiredRefused, \* Event::expired_refused
    willGated,      \* Owner::will_gated
    willPending,    \* a due Will: "none", "waiting", "published"
    willDuring,     \* a Will was published while an event was in force
    lane,           \* the writer's ordinary lane: Biz, or a page [g, c]
    laneFull,       \* other traffic leaves the lane no room
    fills,
    refusedFrame,   \* the outbox holds a frame its client does not read
    ans,            \* the page's answer: executed by the writer, then delivered
    defers,
    storeGen,       \* the policy the store holds (0: the one before any reload)
    purging,        \* the store's claim fence
    oldBiz,         \* an admission drafted under the old policy
    bizAfterPurge,  \* it committed after the store took the new policy
    deliv,          \* the copies queued for a narrowed live subscriber
    rs,             \* the removed principal's session
    lcAnswer,       \* the store's answer to rs's lifecycle operation: "none",
                    \* "sent" (on the writer's channel), "read" (by writer_results)
    lcRoom,         \* the lifecycle's room: "free", "full", "answered" (its answer
                    \* sent), "read" (read by writer_results, applied by the drain)
    lcFills,
    handed,         \* revocations of rs handed to the core (the drain's take)
    tc,             \* a CONNECT of a principal the reload touches
    tcDuring,       \* its open went on while an event was in force or pending
    sweep,          \* the sweep's request: "out", "answered", "taken", "lost", "done"
    slot,           \* the sweep's input slot: "empty", "sweep", "reload"
    slotRefused,    \* message_expiry_refused
    sawRefusal,     \* the core refused a purge batch before the sweep's input was taken
    coreFull,       \* the core has no room for a batch
    coreAns,        \* an answer that frees the core's room waits to be read
    refusals

vars == <<clock, passNow, rsStart, phase, wake, armed, prog, reqFlag, sighups, pending,
          acceptedReqs, failedReads, eventActive, eventGen, gen, swapped,
          pageOut, cursor, purgeDone, retryAt, pageBlocked, expiredN,
          expiredRefused, willGated, willPending, willDuring, lane, laneFull,
          fills, refusedFrame, ans, defers, storeGen, purging, oldBiz,
          bizAfterPurge, deliv, rs, lcAnswer, lcRoom, lcFills, handed, tc, tcDuring,
          sweep, slot, slotRefused, sawRefusal, coreFull, coreAns, refusals>>

eventVars == <<eventActive, eventGen, swapped, pageOut, cursor, purgeDone,
               retryAt, pageBlocked, expiredN, expiredRefused>>
reqVars == <<reqFlag, sighups, pending, acceptedReqs, failedReads>>
willVars == <<willGated, willPending, willDuring>>
storeVars == <<defers, storeGen, purging, oldBiz, bizAfterPurge, deliv>>
rsVars == <<rs, lcAnswer, lcRoom, lcFills, handed>>
sweepVars == <<sweep, slot, slotRefused, sawRefusal>>
coreVars == <<coreFull, coreAns, refusals>>

Pass == {"head", "step", "drain"}
DelivStates == {"queued", "claimed_window", "claimed_bad", "purged"}
RsStates == {"none", "opening", "bound", "closing", "held", "revoke_queued",
             "revoking", "revoked"}
\* "barrier": admitted, its Will barrier out; "queued": admitted, its open in
\* the lifecycle queue; "ready": its barrier answered, the open goes on.
TcStates == {"absent", "arrived", "barrier", "queued", "ready", "held",
             "admitted", "refused"}
AnsKinds == {"none", "deferred", "more", "done"}

TypeOK ==
    /\ clock \in 0..MaxDefers
    /\ phase \in Pass \cup {"sleep"}
    /\ wake \in BOOLEAN /\ armed \in Time /\ prog \in BOOLEAN
    /\ reqFlag \in BOOLEAN /\ sighups \in 0..MaxGen /\ pending \in BOOLEAN
    /\ acceptedReqs \in 0..MaxGen /\ failedReads \in 0..MaxGen
    /\ eventActive \in BOOLEAN /\ eventGen \in 0..MaxGen /\ gen \in 0..MaxGen
    /\ swapped \in BOOLEAN /\ pageOut \in BOOLEAN /\ cursor \in 0..Pages
    /\ purgeDone \in BOOLEAN /\ retryAt \in Time /\ pageBlocked \in BOOLEAN
    /\ expiredN \in 0..Pages /\ expiredRefused \in BOOLEAN
    /\ willGated \in BOOLEAN /\ willPending \in {"none", "waiting", "published"}
    /\ willDuring \in BOOLEAN
    /\ Len(lane) <= 2 /\ laneFull \in BOOLEAN /\ fills \in 0..MaxFills
    /\ refusedFrame \in BOOLEAN
    /\ ans.st \in {"none", "executed", "delivered"} /\ ans.kind \in AnsKinds
    /\ defers \in 0..MaxDefers /\ storeGen \in 0..MaxGen /\ purging \in BOOLEAN
    /\ oldBiz \in {"none", "drafted", "in_lane", "committed"}
    /\ bizAfterPurge \in BOOLEAN
    /\ deliv \in [1..Pages -> DelivStates]
    /\ rs \in RsStates /\ lcAnswer \in {"none", "sent", "read"} /\ handed \in 0..2
    /\ lcRoom \in {"free", "full", "answered", "read"} /\ lcFills \in 0..MaxLcFills
    /\ passNow \in 0..MaxDefers /\ rsStart \in RsStates
    /\ tc \in TcStates /\ tcDuring \in BOOLEAN
    /\ sweep \in {"out", "answered", "taken", "lost", "done"}
    /\ slot \in {"empty", "sweep", "reload"} /\ slotRefused \in BOOLEAN
    /\ sawRefusal \in BOOLEAN
    /\ coreFull \in BOOLEAN /\ coreAns \in BOOLEAN /\ refusals \in 0..MaxRefusals

(***************************************************************************)
(* The code's predicates.                                                  *)
(***************************************************************************)

\* The events completed: `reload_complete` sets Reload::generation to the
\* event's, one more than the last; a read that fails leaves it.
CompletedGens == gen

\* `business_persists() == 0`: the drafted admission is with the writer.
\* Before 1c386f985 the step waited for `outbox_is_empty()`, which a frame
\* refused by a client that does not read keeps false.
FlushDone ==
    IF Mutation = "NoBusinessDrain" THEN TRUE
    ELSE IF Mutation = "FlushWaitsForFrames" THEN oldBiz # "drafted" /\ ~refusedFrame
    ELSE oldBiz # "drafted"

\* `Event::touches` for the touched principal. Before 3df097fc8 the event
\* held only the principals with a connection or a session at SIGHUP.
Touches == Mutation # "NoConnectHold"

\* `reload_rehold`, where an open would go on (`begin_session_open`, an
\* open taken from the lifecycle queue, `open_blocked_again`).
Rehold == Mutation # "NoWaitingOpenHold"

\* `reload_revocations`: a session of the removed principal held (bound
\* until its connection's close is applied, queued, or being revoked); an
\* open of it in flight.
Revoking(r) == r \in {"bound", "closing", "held", "revoke_queued", "revoking"}
Opening(r) == r = "opening"

\* The step queues a revocation (after the swap, `revocation_queueable`):
\* an unbound session whose revocation the lifecycle does not hold, with
\* no close of it waiting in the lifecycle queue (`closes_session`) and no
\* operation of its incarnation in flight in the core
\* (`session_operation_in_flight`), with room among the lifecycle's
\* expiries. Before 662a7b017 the code asked the lifecycle queue for the
\* revocation only: one the drain took to the core, its close not
\* answered ("revoking"), was queued again (the core leaves it waiting
\* behind the first) and made the pass runnable; so was one while the
\* session's own close was owed ("closing", which `rs` cannot hold
\* together with a queued revocation: not put back).
CanQueueRevoke(sw, r, lcr) ==
    /\ sw /\ lcr = "free"
    /\ \/ r = "held"
       \/ (Mutation = "RevokeInFlightQueueable" /\ r = "revoking" /\ lcAnswer = "none")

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
            \/ CanQueueRevoke(swapped, rs, lcRoom)
            \/ (/\ swapped /\ purgeDone /\ ~pageOut /\ expiredN = 0
                /\ ~Revoking(rs) /\ ~Opening(rs))

\* The same predicate as the configuration's code has it.
ImmediateWorkAt(r, en, er, lcr) ==
    /\ eventActive
    /\ IF ~swapped
       THEN /\ Mutation # "SecondRequestNotRunnable"
            /\ ~pageBlocked /\ FlushDone
       ELSE \/ (~pageOut /\ ~purgeDone /\ ~pageBlocked /\ retryAt = NoDue)
            \/ (Mutation # "SharedExpirySlot" /\ en > 0 /\ ~er)
            \/ (/\ Mutation # "LateCommitNotRunnable"
                /\ \/ CanQueueRevoke(swapped, r, lcr)
                   \/ Done(swapped, pageOut, purgeDone, en, r))

\* `pass_runnable`: the reload's immediate work, or an input of the core's
\* lanes not tried since the last productive pass (`untried_inputs`: the
\* sweep's slot, an open in the lifecycle queue).
RunnableAt(r, en, er, lcr, sl, sr, t) ==
    \/ ImmediateWorkAt(r, en, er, lcr)
    \/ (sl # "empty" /\ ~sr)
    \/ t = "queued"

\* `Runtime::reload_due`.
ReloadDue ==
    IF eventActive /\ ~pageOut /\ ~purgeDone /\ ~pageBlocked THEN retryAt ELSE NoDue

\* `Runtime::wait_bound`'s part of the reload.
Bound == IF Mutation = "MissingRetryInstant" THEN NoDue ELSE ReloadDue

\* A session of the removed principal is durable in the store.
RemovedSessionExists == Revoking(rs) \/ (Opening(rs) /\ lcAnswer # "none")

ReadOutcomes == IF AllowReadFail THEN BOOLEAN ELSE {TRUE}

(***************************************************************************)
(* Initial state: the coordinator is about to make a pass; an admission    *)
(* may be drafted under the old policy and a frame may sit unread in the   *)
(* outbox; the removed principal has a bound session or an open of one in  *)
(* flight; a sweep request may be out.                                     *)
(***************************************************************************)
Init ==
    /\ clock = 0 /\ phase = "head" /\ wake = FALSE /\ armed = NoDue
    /\ prog = FALSE
    /\ reqFlag = FALSE /\ sighups = 0 /\ pending = FALSE
    /\ acceptedReqs = 0 /\ failedReads = 0
    /\ eventActive = FALSE /\ eventGen = 0 /\ gen = 0
    /\ swapped = FALSE /\ pageOut = FALSE /\ cursor = 0 /\ purgeDone = FALSE
    /\ retryAt = NoDue /\ pageBlocked = FALSE /\ expiredN = 0
    /\ expiredRefused = FALSE
    /\ willGated = FALSE /\ willPending = "none" /\ willDuring = FALSE
    /\ lane = <<>> /\ laneFull = FALSE /\ fills = 0
    /\ refusedFrame \in (IF Frames THEN BOOLEAN ELSE {FALSE})
    /\ ans = NoAns /\ defers = 0
    /\ storeGen = 0 /\ purging = FALSE
    /\ oldBiz \in {"none", "drafted"} /\ bizAfterPurge = FALSE
    /\ deliv = [p \in 1..Pages |-> "queued"]
    /\ rs \in (IF Removed THEN {"opening", "bound", "held"} ELSE {"none"})
    /\ rsStart = rs /\ passNow = 0
    /\ lcAnswer = "none" /\ lcRoom = "free" /\ lcFills = 0 /\ handed = 0
    /\ tc = "absent" /\ tcDuring = FALSE
    /\ sweep = IF Sweep THEN "out" ELSE "done"
    /\ slot = "empty" /\ slotRefused = FALSE /\ sawRefusal = FALSE
    /\ coreFull = FALSE /\ coreAns = FALSE /\ refusals = 0

(***************************************************************************)
(* The signal thread: `ReloadRequest::raise` sets the flag and wakes.      *)
(***************************************************************************)
RaiseSighup ==
    /\ sighups < MaxGen /\ ~reqFlag
    /\ reqFlag' = TRUE /\ sighups' = sighups + 1 /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, pending, acceptedReqs,
                   failedReads, eventVars, gen, willVars, lane, laneFull,
                   fills, refusedFrame, ans, storeVars, rsVars, tc, tcDuring,
                   sweepVars, coreVars>>

(***************************************************************************)
(* The coordinator.                                                        *)
(***************************************************************************)

\* `Wake::wait_until` returns: a signal, or the armed instant.
CoordWake ==
    /\ phase = "sleep" /\ (wake \/ armed <= clock)
    /\ phase' = "head" /\ wake' = FALSE /\ armed' = NoDue /\ passNow' = clock
    /\ UNCHANGED <<clock, rsStart, prog, reqVars, eventVars, gen, willVars, lane,
                   laneFull, fills, refusedFrame, ans, storeVars, rsVars, tc,
                   tcDuring, sweepVars, coreVars>>

\* An event begins (`reload_begin`): the connections of the removed
\* principal are closed without their Will, the Wills gated.
BeginEvent(g) ==
    /\ eventActive' = TRUE /\ eventGen' = g
    /\ swapped' = FALSE /\ pageOut' = FALSE /\ cursor' = 0
    /\ purgeDone' = FALSE /\ retryAt' = NoDue /\ pageBlocked' = FALSE
    /\ expiredN' = 0 /\ expiredRefused' = FALSE
    /\ willGated' = (Mutation # "NoWillGate")

\* The event ends: its fields are dropped.
EndEvent ==
    /\ eventActive' = FALSE /\ UNCHANGED eventGen
    /\ swapped' = FALSE /\ pageOut' = FALSE /\ cursor' = 0
    /\ purgeDone' = FALSE /\ retryAt' = NoDue /\ pageBlocked' = FALSE
    /\ expiredN' = 0 /\ expiredRefused' = FALSE
    /\ willGated' = IF Mutation = "WillStaysGated" THEN willGated ELSE FALSE

\* `writer_results` (`reconcile_page_done`, the sweep's answer, an answer
\* that frees the core's room: each one read is progress),
\* `reload_if_asked` (`reload_read`, `reload_begin`), `dispatch`.
CoordHead ==
    /\ phase = "head"
    /\ phase' = "step"
    /\ LET pageAns == ans.st = "delivered"
           sweepAns == sweep = "answered"
           took == reqFlag /\ ~(eventActive /\ pending)
           dispatched == oldBiz = "drafted" /\ ~laneFull
       IN
       /\ prog' = (\/ prog \/ pageAns \/ sweepAns \/ coreAns \/ dispatched
                   \/ lcAnswer = "sent" \/ lcRoom = "answered")
       \* The store's lifecycle answers are read here, applied by the drain.
       /\ lcAnswer' = IF lcAnswer = "sent" THEN "read" ELSE lcAnswer
       /\ lcRoom' = IF lcRoom = "answered" THEN "read" ELSE lcRoom
       \* The sweep's answer goes to its input slot; one that finds the
       \* slot taken is discarded (`message_expiry_result_ignored`).
       /\ IF sweepAns
          THEN IF slot = "empty"
               THEN sweep' = "taken" /\ slot' = "sweep" /\ slotRefused' = FALSE
               ELSE sweep' = "lost" /\ UNCHANGED <<slot, slotRefused>>
          ELSE UNCHANGED <<sweep, slot, slotRefused>>
       /\ coreFull' = (coreFull /\ ~coreAns) /\ coreAns' = FALSE
       /\ ans' = IF pageAns THEN NoAns ELSE ans
       /\ reqFlag' = FALSE
       /\ acceptedReqs' = IF took THEN acceptedReqs + 1 ELSE acceptedReqs
       /\ IF reqFlag /\ ~eventActive
          THEN \E ok \in ReadOutcomes :
                 IF ok
                 THEN /\ BeginEvent(gen + 1)
                      /\ rs' = IF rs = "bound" THEN "closing" ELSE rs
                      /\ UNCHANGED <<pending, failedReads>>
                 ELSE /\ failedReads' = failedReads + 1
                      /\ UNCHANGED <<eventVars, willGated, pending, rs>>
          ELSE
            /\ pending' = (pending \/ (reqFlag /\ eventActive))
            /\ UNCHANGED <<failedReads, eventActive, eventGen, swapped,
                           pageBlocked, expiredRefused, willGated, rs>>
            \* `reconcile_page_done` for the page out, if answered: its
            \* generation and `page_out` checked, the cursor its `next`.
            /\ IF pageAns
               THEN /\ pageOut' = FALSE
                    /\ retryAt' = IF ans.kind = "deferred" THEN clock + 1 ELSE retryAt
                    /\ cursor' = ans.next
                    /\ purgeDone' = (purgeDone \/ ans.kind = "done")
                    /\ expiredN' = IF ans.removed THEN expiredN + 1 ELSE expiredN
               ELSE UNCHANGED <<pageOut, retryAt, cursor, purgeDone, expiredN>>
       \* `dispatch`: the drafted admission goes to the ordinary lane.
       /\ IF dispatched
          THEN oldBiz' = "in_lane" /\ lane' = Append(lane, Biz)
          ELSE UNCHANGED <<oldBiz, lane>>
    /\ UNCHANGED <<clock, passNow, rsStart, wake, armed, sighups, gen, willPending, willDuring,
                   laneFull, fills, refusedFrame, defers, storeGen, purging,
                   bizAfterPurge, deliv, lcFills, handed, tc,
                   tcDuring, sawRefusal, refusals>>

\* What `connect_admitted` does with a CONNECT: its Will barrier is sent,
\* or its open queued with the lifecycle.
Admitted == {"barrier", "queued"}

\* `reload_complete`: a pending SIGHUP is read first (`reload_read`), its
\* event begun before the held CONNECTs go on, which it holds or refuses;
\* when no event begins, the Wills are ungated and the held CONNECTs go on.
Complete ==
    /\ gen' = eventGen
    /\ LET relFirst == Mutation = "ReleaseHeldBeforeNext" /\ tc = "held"
       IN
       IF pending /\ Mutation # "DropPending"
       THEN \E ok \in ReadOutcomes :
              /\ pending' = FALSE
              /\ IF ok
                 THEN /\ BeginEvent(eventGen + 1)
                      /\ UNCHANGED failedReads
                      /\ IF relFirst THEN tc' \in Admitted
                         ELSE IF tc = "held" THEN tc' \in {"held", "refused"}
                         ELSE UNCHANGED tc
                 ELSE /\ EndEvent
                      /\ failedReads' = failedReads + 1
                      /\ IF tc = "held" THEN tc' \in Admitted ELSE UNCHANGED tc
       ELSE /\ EndEvent /\ pending' = FALSE /\ UNCHANGED failedReads
            /\ IF tc = "held" THEN tc' \in Admitted ELSE UNCHANGED tc

\* `reload_progress`. Before the swap: the step returns while a drafted
\* admission is in the outbox or the lane refuses the request. After it:
\* the next page when its instant came; the revocation; the end.
CoordStep ==
    /\ phase = "step"
    /\ phase' = "drain"
    /\ IF ~eventActive \/ (~swapped /\ ~(FlushDone /\ ~laneFull))
       THEN \* No event, or the early return (`reload_send_page` refused:
            \* page_blocked).
            /\ pageBlocked' = IF eventActive /\ ~swapped /\ FlushDone
                              THEN TRUE ELSE pageBlocked
            /\ UNCHANGED <<prog, reqVars, eventActive, eventGen, gen, swapped,
                           pageOut, cursor, purgeDone, retryAt, expiredN,
                           expiredRefused, willGated, lane, rs, tc, slot,
                           slotRefused>>
       ELSE
         LET tried == IF ~swapped THEN TRUE
                      ELSE ~pageOut /\ ~purgeDone /\ (retryAt = NoDue \/ passNow >= retryAt)
             sent == tried /\ ~laneFull
             po1 == pageOut \/ sent
             \* Before d80757ada the step moved a batch into the sweep's slot.
             toSlot == Mutation = "SharedExpirySlot" /\ slot = "empty" /\ expiredN > 0
             en1 == IF toSlot THEN expiredN - 1 ELSE expiredN
             rs1 == IF CanQueueRevoke(TRUE, rs, lcRoom) THEN "revoke_queued" ELSE rs
         IN
         /\ prog' = (prog \/ sent)
         /\ lane' = IF sent THEN Append(lane, [k |-> "page", g |-> eventGen, c |-> cursor])
                    ELSE lane
         /\ slot' = IF toSlot THEN "reload" ELSE slot
         /\ slotRefused' = IF toSlot THEN FALSE ELSE slotRefused
         /\ rs' = rs1
         /\ IF ~Done(TRUE, po1, purgeDone, en1, rs1)
            THEN /\ swapped' = TRUE /\ pageOut' = po1
                 /\ retryAt' = IF sent THEN NoDue ELSE retryAt
                 /\ pageBlocked' = IF sent THEN FALSE
                                   ELSE IF tried THEN TRUE ELSE pageBlocked
                 /\ expiredN' = en1
                 /\ UNCHANGED <<reqVars, eventActive, eventGen, gen, cursor,
                                purgeDone, expiredRefused, willGated, tc>>
            ELSE /\ Complete
                 /\ UNCHANGED <<reqFlag, sighups, acceptedReqs>>
    /\ UNCHANGED <<clock, passNow, rsStart, wake, armed, willPending, willDuring, laneFull, fills,
                   refusedFrame, ans, storeVars, lcAnswer, lcRoom, lcFills,
                   handed, tcDuring, sweep, sawRefusal, coreVars>>

\* `drain_inputs`, then the end of the pass. In the drain: the lifecycle's
\* answers applied (rs's operation, other expiries); the queued revocation
\* taken to the store; the touched CONNECT met by `reload_hold` where it is
\* read, its open met by `reload_rehold` where it would go on (one shared
\* transition: the open goes on, or waits with the held CONNECTs); the
\* Wills discovered when not gated; the sweep's input and a batch of purged
\* deliveries taken, each refused while the core has no room. At the end of
\* `turn_at` a pass that made progress forgets the refusals; then a pending
\* signal or a runnable pass makes another pass, otherwise the wait.
CoordDrain ==
    /\ phase = "drain"
    /\ LET rs1 == IF lcAnswer # "read" THEN rs
                  ELSE IF rs = "opening" THEN (IF eventActive THEN "held" ELSE "bound")
                  ELSE IF rs = "closing" THEN "held"
                  ELSE IF rs = "revoking" THEN "revoked"
                  ELSE rs
           rs2 == IF rs1 = "revoke_queued" THEN "revoking" ELSE rs1
           lcr1 == IF lcRoom = "read" THEN "free" ELSE lcRoom
           opens == tc \in {"ready", "queued"}
           heldAtOpen == eventActive /\ Touches /\ Rehold
           discovers == willPending = "waiting" /\ ~willGated
           takeSlot == slot # "empty" /\ ~slotRefused
           takeEv == Mutation # "SharedExpirySlot" /\ expiredN > 0 /\ ~expiredRefused
           took == (takeSlot \/ takeEv) /\ ~coreFull
           sl1 == IF takeSlot /\ ~coreFull THEN "empty" ELSE slot
           sr1 == slotRefused \/ (takeSlot /\ coreFull)
           en1 == IF takeEv /\ ~coreFull THEN expiredN - 1 ELSE expiredN
           er1 == expiredRefused \/ (takeEv /\ coreFull)
           progressed == \/ prog \/ lcAnswer = "read" \/ lcRoom = "read"
                         \/ rs1 = "revoke_queued" \/ opens \/ discovers \/ took
           sr2 == sr1 /\ ~progressed
           er2 == er1 /\ ~progressed
       IN
       \E tc1 \in IF tc = "arrived"
                  THEN (IF eventActive /\ Touches THEN {"held"} ELSE Admitted)
                  ELSE IF opens
                  THEN (IF heldAtOpen THEN {"held"} ELSE {"admitted"})
                  ELSE {tc} :
       /\ rs' = rs2 /\ lcRoom' = lcr1
       /\ handed' = IF rs1 = "revoke_queued" THEN handed + 1 ELSE handed
       /\ lcAnswer' = IF lcAnswer = "read" THEN "none" ELSE lcAnswer
       /\ tc' = tc1
       /\ tcDuring' = (tcDuring \/ (opens /\ tc1 = "admitted" /\ (eventActive \/ pending)))
       /\ willPending' = IF discovers THEN "published" ELSE willPending
       /\ willDuring' = (willDuring \/ (discovers /\ eventActive))
       /\ slot' = sl1 /\ slotRefused' = sr2
       /\ sweep' = IF takeSlot /\ ~coreFull /\ slot = "sweep" THEN "done" ELSE sweep
       /\ expiredN' = en1 /\ expiredRefused' = er2
       /\ sawRefusal' = (sawRefusal \/ (takeEv /\ coreFull /\ sweep # "done"))
       /\ prog' = FALSE
       /\ IF wake
          THEN phase' = "head" /\ wake' = FALSE /\ passNow' = clock /\ UNCHANGED armed
          ELSE IF RunnableAt(rs2, en1, er2, lcr1, sl1, sr2, tc1)
               THEN phase' = "head" /\ passNow' = clock /\ UNCHANGED <<wake, armed>>
               ELSE phase' = "sleep" /\ armed' = Bound /\ UNCHANGED <<wake, passNow>>
    /\ UNCHANGED <<clock, rsStart, reqVars, eventActive, eventGen, gen, swapped, pageOut,
                   cursor, purgeDone, retryAt, pageBlocked, willGated, lane,
                   laneFull, fills, refusedFrame, ans, storeVars, lcFills,
                   coreVars>>

(***************************************************************************)
(* The writer and the store.                                               *)
(***************************************************************************)

\* The writer runs the head of its ordinary lane: the admission (its answer
\* wakes the coordinator), or a page of `Request::PolicyReconcile` (the
\* policy installed, `begin_policy_purge`, then `purge_unreadable`, or a
\* deferral), whose answer it sends later (`WriterDeliverResp`).
WriterExec ==
    /\ lane # <<>>
    /\ LET h == Head(lane) IN
       /\ lane' = Tail(lane)
       /\ IF h.k = "biz"
          THEN /\ oldBiz' = "committed" /\ wake' = TRUE
               /\ bizAfterPurge' = (bizAfterPurge \/ storeGen >= 1)
               /\ UNCHANGED <<ans, defers, storeGen, purging, deliv>>
          ELSE LET p == h.c + 1
                   fence == IF Mutation \in {"FenceAbsent", "FenceOnPageAnswer"}
                            THEN purging ELSE TRUE
               IN
               /\ ans.st = "none"
               /\ storeGen' = h.g
               /\ \/ /\ defers < MaxDefers
                     /\ ans' = [st |-> "executed", kind |-> "deferred",
                                removed |-> FALSE, g |-> h.g, after |-> h.c, next |-> h.c]
                     /\ defers' = defers + 1
                     /\ purging' = fence
                     /\ UNCHANGED deliv
                  \/ /\ ans' = [st |-> "executed",
                                kind |-> IF p < Pages THEN "more" ELSE "done",
                                removed |-> deliv[p] = "queued", g |-> h.g, after |-> h.c,
                                next |-> p]
                     /\ deliv' = [deliv EXCEPT ![p] = IF @ = "queued" THEN "purged" ELSE @]
                     /\ purging' = IF Mutation = "FenceAbsent" THEN FALSE ELSE p < Pages
                     /\ UNCHANGED defers
               /\ UNCHANGED <<oldBiz, bizAfterPurge, wake>>
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   laneFull, fills, refusedFrame, rsVars, tc, tcDuring,
                   sweepVars, coreVars>>

\* The writer sends the page's answer on its response channel and wakes the
\* coordinator.
WriterDeliverResp ==
    /\ ans.st = "executed"
    /\ ans' = [ans EXCEPT !.st = "delivered"] /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, defers, storeVars,
                   rsVars, tc, tcDuring, sweepVars, coreVars>>

\* Other traffic fills the lane; the writer's answer to it frees the lane
\* and wakes the coordinator.
LaneFills ==
    /\ ~laneFull /\ fills < MaxFills
    /\ laneFull' = TRUE /\ fills' = fills + 1
    /\ UNCHANGED <<clock, passNow, rsStart, phase, wake, armed, prog, reqVars, eventVars, gen,
                   willVars, lane, refusedFrame, ans, storeVars, rsVars, tc,
                   tcDuring, sweepVars, coreVars>>

WriterFrees ==
    /\ laneFull
    /\ laneFull' = FALSE /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen,
                   willVars, lane, fills, refusedFrame, ans, storeVars, rsVars,
                   tc, tcDuring, sweepVars, coreVars>>

\* The client of the unread frame reads it at last (it may never).
FrameFlushed ==
    /\ refusedFrame
    /\ refusedFrame' = FALSE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, wake, armed, prog, reqVars, eventVars, gen,
                   willVars, lane, laneFull, fills, ans, storeVars, rsVars, tc,
                   tcDuring, sweepVars, coreVars>>

\* The store answers the removed principal's open, its connection's close
\* (detach), or its revocation (`Input::EndAbsentSession`); the answer wakes.
StoreAnswers ==
    /\ rs \in {"opening", "closing", "revoking"} /\ lcAnswer = "none"
    /\ lcAnswer' = "sent" /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rs,
                   lcRoom, lcFills, handed, tc, tcDuring, sweepVars, coreVars>>

\* Other session expiries take the lifecycle's room; the store's answer to
\* them frees it (read by the drain) and wakes.
LcFills ==
    /\ lcRoom = "free" /\ lcFills < MaxLcFills
    /\ lcRoom' = "full" /\ lcFills' = lcFills + 1
    /\ UNCHANGED <<clock, passNow, rsStart, phase, wake, armed, prog, reqVars, eventVars, gen,
                   willVars, lane, laneFull, fills, refusedFrame, ans, storeVars,
                   rs, lcAnswer, handed, tc, tcDuring, sweepVars, coreVars>>

LcFrees ==
    /\ lcRoom = "full"
    /\ lcRoom' = "answered" /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rs,
                   lcAnswer, lcFills, handed, tc, tcDuring, sweepVars, coreVars>>

\* Other work takes the core's room; an answer that frees it comes back to
\* the coordinator and wakes it (`writer_results` reads it: progress).
CoreFills ==
    /\ ~coreFull /\ ~coreAns /\ refusals < MaxRefusals
    /\ coreFull' = TRUE /\ refusals' = refusals + 1
    /\ UNCHANGED <<clock, passNow, rsStart, phase, wake, armed, prog, reqVars, eventVars, gen,
                   willVars, lane, laneFull, fills, refusedFrame, ans, storeVars,
                   rsVars, tc, tcDuring, sweepVars, coreAns>>

CoreFrees ==
    /\ coreFull /\ ~coreAns
    /\ coreAns' = TRUE
    /\ wake' = IF Mutation = "NoReleaseWake" THEN wake ELSE TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rsVars,
                   tc, tcDuring, sweepVars, coreFull, refusals>>

\* A delivery shard claims copy p of the narrowed subscriber while an event
\* is under way (a claim before it is outside the question). The store
\* refuses it as fenced while it holds the new policy and `purging`.
Claim(p) ==
    /\ Claims /\ eventActive /\ deliv[p] = "queued"
    /\ ~(storeGen >= 1 /\ purging)
    /\ deliv' = [deliv EXCEPT ![p] = IF storeGen >= 1 THEN "claimed_bad"
                                     ELSE "claimed_window"]
    /\ UNCHANGED <<clock, passNow, rsStart, phase, wake, armed, prog, reqVars, eventVars, gen,
                   willVars, lane, laneFull, fills, refusedFrame, ans, defers,
                   storeGen, purging, oldBiz, bizAfterPurge, rsVars, tc,
                   tcDuring, sweepVars, coreVars>>

\* The touched principal's client: its CONNECT arrives; once admitted, its
\* Will barrier is answered.
ConnectArrives ==
    /\ Touched /\ tc = "absent"
    /\ tc' = "arrived" /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rsVars,
                   tcDuring, sweepVars, coreVars>>

BarrierAnswered ==
    /\ tc = "barrier"
    /\ tc' = "ready" /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rsVars,
                   tcDuring, sweepVars, coreVars>>

\* A Will becomes due (its delay elapsed, or its client lost).
WillDue ==
    /\ Wills /\ willPending = "none"
    /\ willPending' = "waiting" /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen,
                   willGated, willDuring, lane, laneFull, fills, refusedFrame,
                   ans, storeVars, rsVars, tc, tcDuring, sweepVars, coreVars>>

\* The store answers the message-expiry sweep's request.
SweepAnswers ==
    /\ sweep = "out"
    /\ sweep' = "answered" /\ wake' = TRUE
    /\ UNCHANGED <<clock, passNow, rsStart, phase, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rsVars,
                   tc, tcDuring, slot, slotRefused, sawRefusal, coreVars>>

\* Time passes towards a deferred page's instant.
Tick ==
    /\ retryAt # NoDue /\ clock < retryAt
    /\ clock' = clock + 1
    /\ UNCHANGED <<passNow, rsStart, phase, wake, armed, prog, reqVars, eventVars, gen, willVars,
                   lane, laneFull, fills, refusedFrame, ans, storeVars, rsVars,
                   tc, tcDuring, sweepVars, coreVars>>

\* Nothing left to do: the broker idles.
Quiescent ==
    /\ phase = "sleep" /\ ~wake /\ armed = NoDue
    /\ ~eventActive /\ ~reqFlag /\ ~pending
    /\ UNCHANGED vars

Next ==
    \/ RaiseSighup
    \/ CoordWake
    \/ CoordHead
    \/ CoordStep
    \/ CoordDrain
    \/ WriterExec
    \/ WriterDeliverResp
    \/ LaneFills
    \/ WriterFrees
    \/ FrameFlushed
    \/ StoreAnswers
    \/ LcFills
    \/ LcFrees
    \/ CoreFills
    \/ CoreFrees
    \/ \E p \in 1..Pages : Claim(p)
    \/ ConnectArrives
    \/ BarrierAnswered
    \/ WillDue
    \/ SweepAnswers
    \/ Tick
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* A quiet system: no fairness for what comes from outside (SIGHUP, a
\* CONNECT, a claim, a due Will, other traffic filling a room, a client
\* reading); every step of the broker's own threads and of the store that
\* is enabled is eventually taken.
FairBroker ==
    /\ WF_vars(CoordWake) /\ WF_vars(CoordHead) /\ WF_vars(CoordStep)
    /\ WF_vars(CoordDrain)
    /\ WF_vars(WriterExec) /\ WF_vars(WriterDeliverResp) /\ WF_vars(WriterFrees)
    /\ WF_vars(StoreAnswers) /\ WF_vars(LcFrees) /\ WF_vars(CoreFrees)
    /\ WF_vars(BarrierAnswered) /\ WF_vars(SweepAnswers) /\ WF_vars(Tick)

FairSpec == Spec /\ FairBroker

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

\* No copy is claimed for a subscriber that may no longer read it once the
\* store holds the new policy (the event's visibility point).
NoForbiddenClaim == \A p \in 1..Pages : deliv[p] # "claimed_bad"

\* An admission drafted under the old policy commits before the purge.
OldPolicyAdmitsBeforePurge == ~bizAfterPurge

\* A touched principal's open never goes on while an event is in force or
\* a SIGHUP waits for its own.
NoTouchedConnectAdmittedDuringReload == ~tcDuring

\* No session of a removed principal exists once the event that removed it
\* ended.
NoRemovedSessionAfterEventEnd == (gen >= 1 /\ ~eventActive) => ~RemovedSessionExists

\* The removed principal's session is revoked by one input to the core: no
\* second revocation is handed over while the first is in flight (a
\* revocation the core refuses at admission goes back to the lifecycle
\* queue, which hands the same input over again: not modelled).
OneRevocationHandedOver == handed <= 1

\* No Will is published while an event is in force.
NoWillPublishedDuringEvent == ~willDuring

\* At most one event at a time: the one under way is the next generation.
OneEventAtATime == eventActive => eventGen = gen + 1

\* The wait ends no later than a deferred page's instant.
WaitBoundCoversRetry == (phase = "sleep" /\ ReloadDue # NoDue) => armed <= ReloadDue

\* The coordinator never waits, with no signal pending, while the event's
\* step could act at once.
NoSleepOverImmediateWork == (phase = "sleep" /\ ~wake) => ~ImmediateWorkCode

\* The sweep's answer is never discarded.
NoSweepAnswerDiscarded == sweep # "lost"

\* A page's answer delivered to the coordinator is the one of the event's
\* page out (`reconcile_page_done` fails the run otherwise).
RespMatchesActiveEvent ==
    ans.st = "delivered" => (eventActive /\ pageOut /\ ans.g = eventGen /\ ans.after = cursor)

(***************************************************************************)
(* Reachability witnesses: each is violated by a state the repaired        *)
(* configuration must reach.                                               *)
(***************************************************************************)
\* A claim between SIGHUP and the visibility point, under the old policy,
\* which the design lets finish.
NoClaimInWindowWitness == \A p \in 1..Pages : deliv[p] # "claimed_window"
\* An event completes while a frame its client does not read is unflushed.
NoRefusedFrameCompleteWitness == ~(refusedFrame /\ CompletedGens >= 1)
\* The sweep is done after the core refused a batch, an event completed.
NoSweepDoneAfterRefusalWitness ==
    ~(sweep = "done" /\ sawRefusal /\ CompletedGens >= 1 /\ ~eventActive)
\* A session of the removed principal offline at the start (no detach nor
\* open answered during the event) is revoked and the event completes.
NoInitialOfflineRevokedWitness ==
    ~(rsStart = "held" /\ rs = "revoked" /\ CompletedGens >= 1 /\ ~eventActive)
\* A deferred page's instant passes during a pass that began before it: the
\* step judged it by the pass's instant and did not send.
NoDueCrossedInPassWitness ==
    ~(/\ phase = "drain" /\ eventActive /\ swapped /\ ~pageOut /\ ~purgeDone
      /\ retryAt # NoDue /\ passNow < retryAt /\ retryAt <= clock)
\* The lifecycle's room is freed by an answer that comes after this pass's
\* writer_results: the drain cannot use it, the revocation waits a pass.
NoLateRoomAnswerWitness ==
    ~(phase = "drain" /\ lcRoom = "answered" /\ rs = "held" /\ eventActive /\ swapped)
\* The antecedents of QuietProgress.
NoLastEventWitness == ~(eventActive /\ eventGen = MaxGen)
NoAllAcceptedWitness == ~(acceptedReqs = MaxGen)
NoPendingDuringEventWitness == ~(eventActive /\ eventGen = 1 /\ pending)
NoRequestWitness == ~(reqFlag /\ eventActive)
NoHeldConnectWitness == ~(tc = "held")
NoGatedWillWitness == ~(willPending = "waiting" /\ willGated)
NoSweepAnsweredWitness == ~(sweep = "answered" /\ eventActive)

(***************************************************************************)
(* Progress in a quiet system.                                             *)
(***************************************************************************)
QuietProgress ==
    /\ \A g \in 1..MaxGen :
           (eventActive /\ eventGen = g) ~> (CompletedGens >= g)
    /\ \A k \in 1..MaxGen :
           (acceptedReqs >= k) ~> (CompletedGens + failedReads >= k /\ ~eventActive)
    /\ \A g \in 1..MaxGen :
           (eventActive /\ eventGen = g /\ pending)
               ~> (CompletedGens > g \/ (CompletedGens = g /\ failedReads > 0))
    /\ reqFlag ~> (~reqFlag /\ ~pending /\ ~eventActive)
    /\ (tc = "held") ~> (tc \in {"admitted", "refused"})
    /\ (willPending = "waiting") ~> (willPending = "published")
    /\ (sweep = "answered") ~> (sweep = "done")

=============================================================================
