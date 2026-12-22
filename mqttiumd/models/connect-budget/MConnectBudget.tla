---------------------------- MODULE MConnectBudget ----------------------------
(***************************************************************************)
(* MConnectBudget: one coordinator turn (or the shutdown path) at a clock  *)
(* that has passed the budget of a taken CONNECT, peer P1, whose answer    *)
(* has not entered its connection's output queue. Peer P2 is an unrelated  *)
(* TLS connection whose close re-enters drain_inputs (Runtime::close       *)
(* drains for a TLS peer) at a place and in an order fixed for the run.    *)
(*                                                                         *)
(* Mode "released" is the code before the repair: the steps in order of   *)
(* Runtime::turn_from (writer_results, drain_auth_results,                 *)
(* reload_if_asked, dispatch, reload_progress, connections_at,             *)
(* drain_inputs, dispatch, then settle_peer_deadlines), the budget judged  *)
(* by the deadline sweep (peer_deadline_check) and by the scattered checks *)
(* on connect_overdue (expire_overdue in lifecycle_plan, session_changed,  *)
(* the Will barrier answer and reload_begin; check_overdue for a verdict;  *)
(* expire_held in reload_finish; the skip in pump_will_connects). Close    *)
(* forgets only the password check; finish_close removes the rest.         *)
(*                                                                         *)
(* Mode "repaired" is the design as built (expire_overdue_connects): every *)
(* due taken CONNECT classified and latched at the top of the turn before  *)
(* any close (pass 1, expire_taken_connect), then closed (pass 2,          *)
(* after_connect_expiry), then the same steps in any order, settle last;   *)
(* the scattered checks gone; three terminal guards (reload_begin's live   *)
(* filter, Effect::SessionRefused, classify_other_input); at the first     *)
(* terminal decision on a connection (latch_close_facts, any close, any    *)
(* pre-CONNACK refusal) the attempt is removed from every waiting          *)
(* structure (abandon_pending_connect), a submitted request row kept for   *)
(* reconciliation; the busy of the latch listed for its visit; reload     *)
(* victims revalidated at their own turn; the shutdown path latching every *)
(* taken unanswered CONNECT closing (shutdown) before its first close,     *)
(* overdue or not, with nothing offered (the budget is a serving rule).    *)
(*                                                                         *)
(* The external outcomes of the turn are fixed in Init (record f); only    *)
(* the order of the steps varies. A frame offered to the output stays      *)
(* queued for the whole turn (`wire` is the held queue state), and a TLS   *)
(* close does not finish in the turn: the adversarial cases.               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Mode,       \* "released" or "repaired"
    Mutation,   \* "none" or one element of the repaired design removed
    Shutdown,   \* TRUE: the shutdown path instead of a serving turn
    Stages,     \* initial stages of P1 explored
    P2Sites,    \* where P2's close re-enters drain_inputs
    WillEvents  \* the Will barrier's answers or retries explored

Mutations == {"none", "early_drop_req", "skip_will", "skip_will_pending", "skip_held",
              "skip_lifecycle", "shutdown_unbatched", "busy_unscheduled", "one_pass",
              "miss_latch", "shutdown_expiry", "no_victim_recheck"}

ASSUME Mode \in {"released", "repaired"}
ASSUME Mutation \in Mutations
ASSUME Mutation /= "none" => Mode = "repaired"

\* The rows of the design's table, as initial stages. auth_deferred,
\* auth_queued, auth_running, auth_verdict, auth_stale: the CONNECT waiting
\* for a place in the password check pool, its check queued, running, its
\* verdict unread, a stale Retry unread; reload_hold: held by
\* a policy reload; will_wait: waiting for the Will barrier; open_queue:
\* the open unplanned or parked in the lifecycle queue; open_owner: the open
\* with the owner or the writer (Persist unsent, reply unread or undecided);
\* result_input: the store's answer read into control_inputs, unstepped;
\* opened_outbox: SessionChanged(Opened) and the CONNACK in the outbox;
\* connack_outbox: the session installed, the CONNACK alone retained;
\* refusal_outbox: Effect::SessionRefused in the outbox; refusal_queued: a
\* busy or not-authorized CONNACK on the output; connack_queued: a success
\* CONNACK on the output; retiring: a takeover whose close was decided in
\* an earlier turn (latched, or retired with its TLS close unfinished), by
\* its budget or by another cause. The planned row is empty at the start
\* of a turn and is no initial stage.
AuthStages == {"auth_deferred", "auth_queued", "auth_running", "auth_verdict", "auth_stale"}
LocalStages == {"reload_hold", "will_wait", "open_queue"}
\* result_fresh: as result_input with a certain rejection, the CONNECT not
\* yet due (a reload victim whose refusal a nested drain queues).
OwnerStages == {"open_owner", "result_input", "result_fresh", "opened_outbox", "connack_outbox",
                "refusal_outbox"}
AllStages == AuthStages \cup LocalStages \cup OwnerStages
             \cup {"refusal_queued", "connack_queued", "retiring"}
ASSUME Stages \subseteq AllStages
\* tail: P2 closed from the close list of the dispatch that applied P1's
\* session change, before the CONNACK behind it is offered.
ASSUME P2Sites \subseteq {"none", "step0", "reload", "chain", "conns", "tail"}
ASSUME WillEvents \subseteq {"clear", "pending", "retry", "retry_full"}

ServingSteps == <<"writer", "auth", "reloadAsk", "dispatch", "reloadProgress",
                  "conns", "drain", "dispatch2", "settle">>
ShutdownSteps == <<"sdclose", "writer", "conns", "drain", "dispatch">>
Steps == IF Shutdown THEN ShutdownSteps ELSE ServingSteps
StepSet == {Steps[i] : i \in 1..Len(Steps)}

VARIABLES
    f,      \* the run's fixed external facts
    p,      \* P1's state
    done,   \* the steps taken
    s0      \* the top-of-turn latch: "none" (absent), "todo", "pass1", "done"

vars == <<f, p, done, s0>>

-----------------------------------------------------------------------------
(* Fixed facts, by initial stage: a fact that cannot change a run is held  *)
(* at one value.                                                           *)

TakeoverOf(st) == IF st \in LocalStages \cup OwnerStages THEN BOOLEAN
                  ELSE IF st = "retiring" THEN {TRUE} ELSE {FALSE}
TlsOf(st) == IF st = "retiring" THEN {TRUE} ELSE BOOLEAN
OfferOf(st) == IF st \in AuthStages \cup LocalStages \cup {"opened_outbox", "connack_outbox",
                                                         "refusal_outbox", "result_input",
                                                         "open_owner", "retiring", "result_fresh"}
               THEN {"accept", "full"} ELSE {"accept"}
BlockedOf(st) == IF st \in OwnerStages THEN BOOLEAN ELSE {FALSE}
ResultOf(st) == IF st = "open_owner" THEN {"none", "commit", "reject"}
                ELSE IF st = "result_input" THEN {"commit", "reject"}
                ELSE IF st = "result_fresh" THEN {"reject"} ELSE {"none"}
\* The owner applied ConnectionClosed before stepping the answer (a plain
\* peer closed before its answer was stepped, owner Change::TransportClosed):
\* it still emits SessionChanged for a commit and suppresses only the
\* CONNACK frame; it suppresses a certain rejection's SessionRefused.
CcFirstOf(st, res, tl) == IF res \in {"commit", "reject"} /\ ~tl THEN BOOLEAN ELSE {FALSE}
WillOf(st, held) ==
    IF st = "will_wait" \/ (st = "retiring" /\ held = "will")
    THEN {"none"} \cup WillEvents ELSE {"none"}
\* A positive barrier answer read in an earlier turn: the waiter is also in
\* the second Will index (will_pending_connects), its retry due or its next
\* answer awaited.
WpOf(st, held) == IF st = "will_wait" \/ (st = "retiring" /\ held = "will") THEN BOOLEAN ELSE {FALSE}
ActiveOf(st, we) == IF we = "clear" /\ ~Shutdown THEN BOOLEAN ELSE {FALSE}
EndsOf(st, held) == IF (st = "reload_hold" \/ (st = "retiring" /\ held = "held")) /\ ~Shutdown
                    THEN BOOLEAN ELSE {FALSE}
ChainedOf(ends) == IF ends THEN BOOLEAN ELSE {FALSE}
ChainAffectsOf(ch) == IF ch THEN BOOLEAN ELSE {FALSE}
AffectsOf(st) == IF ~Shutdown /\ st \in {"will_wait", "open_queue", "open_owner", "connack_outbox",
                                         "refusal_queued", "connack_queued", "result_fresh"}
                 THEN BOOLEAN ELSE {FALSE}
HeldInOf(st) == IF st = "retiring" THEN {"will", "held", "lifecycle", "auth"} ELSE {"none"}
RetireOf(st, held) == IF st /= "retiring" THEN {"retired"}
                      ELSE IF held = "auth" THEN {"latched"} ELSE {"latched", "retired"}
ClosedByOf(st) == IF st = "retiring" THEN {"budget", "other"} ELSE {"budget"}
KindOf(st) == IF st = "refusal_queued" THEN {"busy", "refusal_auth"} ELSE {"busy"}
DueOf(st) == IF st = "result_fresh" THEN {FALSE}
             ELSE IF Shutdown /\ st \notin {"retiring", "refusal_queued", "connack_queued"}
             THEN BOOLEAN ELSE {TRUE}
FirstOf(site) == IF site \in {"step0", "reload", "chain", "conns"} THEN BOOLEAN ELSE {TRUE}
LowerOf(site) == IF Shutdown /\ site /= "none" THEN BOOLEAN ELSE {TRUE}

\* The structures a closed attempt is still in at turn entry: every one in
\* the released code (finish_close has not run), none in the repaired
\* design (removed at its first terminal decision) unless a mutation skips
\* that structure ("willpending": the second Will index alone).
Kept(r, s) ==
    \/ Mode = "released" /\ ~(s = "auth" /\ r.retire = "retired")
    \/ s \in {"will", "willpending"} /\ Mutation = "skip_will"
    \/ s = "willpending" /\ Mutation = "skip_will_pending"
    \/ s = "held" /\ Mutation = "skip_held"
    \/ s = "lifecycle" /\ Mutation = "skip_lifecycle"

InitP(r) ==
    LET st == r.initStage
        ret == st = "retiring"
        member(s) == ret /\ r.heldIn = s /\ Kept(r, s)
    IN
    [stage |-> IF st \in AuthStages THEN "auth"
               ELSE IF st = "reload_hold" THEN "held"
               ELSE IF st = "will_wait" THEN "will"
               ELSE IF st = "open_queue" THEN "lcopen"
               ELSE IF st = "open_owner" THEN "owner"
               ELSE IF st \in {"result_input", "result_fresh"} THEN "result"
               ELSE IF st = "opened_outbox" THEN "change"
               ELSE IF st = "connack_outbox" THEN "connack"
               ELSE IF st = "refusal_outbox" THEN "refusal"
               ELSE IF member("will") THEN "will"
               ELSE IF member("held") THEN "held"
               ELSE IF member("lifecycle") THEN "lcopen"
               ELSE IF member("auth") THEN "auth"
               ELSE "none",
     inAuth |-> st \in AuthStages \/ member("auth"),
     verdict |-> st \in {"auth_verdict", "auth_stale"},
     inHeld |-> st = "reload_hold" \/ member("held"),
     waiter |-> st = "will_wait" \/ member("will"),
     willPending |-> r.willPending0 /\ (st = "will_wait" \/ (ret /\ r.heldIn = "will" /\ Kept(r, "willpending"))),
     inLc |-> st = "open_queue" \/ member("lifecycle"),
     reqOp |-> IF st \in {"will_wait", "open_queue"} \/ member("will") \/ member("lifecycle")
               THEN "unsubmitted"
               ELSE IF st \in {"open_owner", "result_input", "result_fresh", "opened_outbox"} THEN "submitted"
               ELSE "none",
     wire |-> IF st = "refusal_queued" THEN r.queuedKind
              ELSE IF st = "connack_queued" THEN "connack" ELSE "none",
     closeCode |-> IF st = "refusal_queued"
                   THEN (IF r.queuedKind = "busy" THEN "server_busy" ELSE "not_authorized")
                   ELSE IF ret THEN (IF r.closedBy = "other" THEN "input_ended" ELSE "connect_deadline")
                   ELSE "none",
     retired |-> ret /\ r.retire = "retired",
     finished |-> FALSE,
     connected |-> st \in {"connack_outbox", "connack_queued"},
     \* peer.pending: set at admission (connect_admitted) and by an installed
     \* session until its CONNACK enters the output; a password check or a
     \* hold for a reload (reload_rehold clears it) is not pending.
     pending |-> st \in {"will_wait", "open_queue"} \cup OwnerStages
                 \/ (ret /\ r.heldIn \in {"will", "lifecycle"}),
     sealed |-> FALSE,
     installed |-> st = "connack_outbox",
     changeApplied |-> st = "connack_outbox",
     reconcileQueued |-> FALSE,
     suppress |-> FALSE,
     blocked |-> r.outboxBlocked,
     sched |-> st = "refusal_queued",
     wm |-> st = "refusal_queued",
     fb |-> st = "refusal_queued",
     needClose |-> FALSE,
     preQueued |-> st = "refusal_queued",
     offered |-> {},
     advanced |-> FALSE,
     inChange |-> FALSE,
     drainedInChange |-> FALSE,
     inStep0 |-> FALSE,
     drainBeforeLatch |-> FALSE,
     unlatched |-> FALSE,
     hits |-> {}]

Init ==
    /\ \E st \in Stages :
       \E tk \in TakeoverOf(st), tl \in TlsOf(st), site \in P2Sites, off \in OfferOf(st),
          ob \in BlockedOf(st), res \in ResultOf(st), held \in HeldInOf(st),
          aff \in AffectsOf(st), by \in ClosedByOf(st), kind \in KindOf(st), due \in DueOf(st) :
       \E first \in FirstOf(site), ccf \in CcFirstOf(st, res, tl), we \in WillOf(st, held),
          wp \in WpOf(st, held), ends \in EndsOf(st, held), ret \in RetireOf(st, held),
          low \in LowerOf(site) :
       \E act \in ActiveOf(st, we), ch \in ChainedOf(ends) :
       \E chaff \in ChainAffectsOf(ch) :
        f = [initStage |-> st, takeover |-> tk, tls1 |-> tl, p2At |-> site, p2First |-> first,
             offer |-> off, outboxBlocked |-> ob, result |-> res, ccFirst |-> ccf,
             heldIn |-> held, willEvent |-> we, willPending0 |-> wp, reloadActive |-> act,
             reloadEnds |-> ends, chained |-> ch, chainAffects |-> chaff, freshAffects |-> aff,
             retire |-> ret, closedBy |-> by, queuedKind |-> kind, due |-> due, p1Lower |-> low]
    /\ p = InitP(f)
    /\ done = {}
    /\ s0 = IF Mode = "released" \/ (Shutdown /\ Mutation = "shutdown_unbatched")
            THEN "none" ELSE "todo"

-----------------------------------------------------------------------------
(* The runtime's operations on P1, as functions of its state.              *)

Hit(q, b) == [q EXCEPT !.hits = q.hits \cup {b}]

\* Runtime::connect_overdue_at: taken, pending or not connected, no closing
\* reply, at or past its budget (`f.due`: every serving run; shutdown runs
\* also have a P1 not yet due).
Overdue(q) == f.due /\ q.closeCode = "none" /\ ~q.retired /\ ~q.finished
              /\ (q.pending \/ ~q.connected)

Closing(q) == q.closeCode /= "none" \/ q.retired \/ q.finished

\* A step that moves P1 on: past its budget an advance, during a shutdown a
\* frame or an operation for a closing system.
Adv(q) == [q EXCEPT !.advanced = q.advanced \/ f.due]

\* The classification of an overdue CONNECT (expire_taken_connect; the
\* released peer_deadline_check has the same order): held for a reload
\* (reload_release), busy unless a takeover began for it; else its password
\* check waiting (auth.expire), busy; else withdraw_cancellable_attempt
\* (attempt_withdrawable: not connected, pending, no closing reply, no
\* takeover, its one request unsubmitted; its Will waiter or its open in
\* the lifecycle queue), busy; any other closed without CONNACK.
BusyClass(q) ==
    IF q.inHeld THEN ~f.takeover
    ELSE IF q.inAuth THEN TRUE
    ELSE (q.waiter \/ q.inLc) /\ ~q.connected /\ q.pending /\ ~Closing(q) /\ ~f.takeover
         /\ q.reqOp = "unsubmitted"

\* The attempt out of its stage (reload_release, auth.expire, both Will
\* indexes, forget_open_of), then withdraw_attempt.
Withdraw(q) ==
    [q EXCEPT !.inAuth = FALSE, !.inHeld = FALSE, !.waiter = FALSE,
              !.willPending = FALSE, !.inLc = FALSE,
              !.reqOp = IF q.reqOp = "unsubmitted" THEN "none" ELSE q.reqOp,
              !.pending = FALSE, !.stage = "none"]

\* The hold ends either way (reload_release).
OutOfHeld(q) == [q EXCEPT !.inHeld = FALSE, !.stage = IF q.stage = "held" THEN "none" ELSE q.stage]

\* Repaired, at the first terminal decision (abandon_pending_connect): out
\* of auth waiting, the reload's held set, both Will indexes, the lifecycle
\* queue's opens and parked, and the unsubmitted request rows; a submitted
\* request kept. A skip_* mutation leaves one structure.
Abandon(q) ==
    IF Mode = "released" THEN q
    ELSE LET kw == Mutation = "skip_will" /\ q.waiter
             kp == Mutation \in {"skip_will", "skip_will_pending"} /\ q.willPending
             kh == Mutation = "skip_held" /\ q.inHeld
             kl == Mutation = "skip_lifecycle" /\ q.inLc
         IN [q EXCEPT !.inAuth = FALSE, !.inHeld = kh,
                      !.waiter = kw, !.willPending = kp, !.inLc = kl,
                      !.reqOp = IF q.reqOp = "unsubmitted" /\ ~(kw \/ kl) THEN "none" ELSE q.reqOp,
                      !.stage = IF q.stage \in {"auth", "held", "will", "lcopen"} /\ ~(kw \/ kh \/ kl)
                                THEN "none" ELSE q.stage]

\* Runtime::finish_close: the peer leaves the table; a submitted open not
\* yet changed is sealed (ClosingGeneration with its close intent, record
\* 0071) and its request kept beside the seal; an installed session gets
\* DetachSession / EndSessionWill queued; every waiting structure emptied.
Finish(q) ==
    [q EXCEPT !.finished = TRUE,
              !.sealed = q.reqOp = "submitted" /\ ~q.changeApplied,
              !.reconcileQueued = q.reconcileQueued \/ q.installed,
              !.reqOp = IF q.reqOp = "submitted" THEN "submitted" ELSE "none",
              !.inAuth = FALSE, !.inHeld = FALSE, !.waiter = FALSE,
              !.willPending = FALSE, !.inLc = FALSE,
              !.stage = IF q.stage \in {"auth", "held", "will", "lcopen"} THEN "none" ELSE q.stage]

\* Helpers taking a step's result as a parameter (a LET-bound result read
\* twice would be expanded twice by TLC's coverage).
Cleanup(e, c) == IF c THEN [e EXCEPT !.reqOp = "none", !.sealed = FALSE] ELSE e
AdvIf(a, c) == IF c THEN Adv(a) ELSE a
ChangeApplied(e) ==
    IF e.finished
    THEN [e EXCEPT !.changeApplied = TRUE,
                   !.reconcileQueued = e.reconcileQueued \/ (e.sealed /\ e.reqOp = "submitted"),
                   !.sealed = FALSE, !.reqOp = "none"]
    ELSE [e EXCEPT !.changeApplied = TRUE, !.installed = TRUE, !.connected = TRUE,
                   !.reqOp = "none"]

RECURSIVE Close(_, _), Answer(_, _, _, _), Expire(_), PlanOpen(_), Drain(_, _),
          ApplyChange(_), Refuse(_), Dispatch(_), DrainDispatch(_), TailDrain(_)

\* Runtime::close: close facts latched (an earlier code wins,
\* latch_close_facts), retire code set, the transport closed and a queued
\* frame cancelled. Repaired: abandon_pending_connect (in
\* latch_close_facts). TLS: drain_inputs again (a nested drain), the close
\* unfinished; plain: finish_close.
Close(q, code) ==
    IF q.retired \/ q.finished THEN q
    ELSE LET c == Abandon([q EXCEPT !.closeCode = IF q.closeCode = "none" THEN code ELSE q.closeCode,
                                    !.retired = TRUE, !.wire = "none", !.needClose = FALSE,
                                    !.inAuth = FALSE])
         IN IF f.tls1 THEN Drain(c, TRUE) ELSE Finish(c)

\* A pre-CONNACK refusal offered to the output (`frame`; the attempt
\* recorded before room is tested): on acceptance the closing reply
\* latched (Peer::set_closing keeps an earlier code), the attempt abandoned
\* and, for connect_refusal, the peer put in pending_peers (`arm`); a
\* refusal of the sink is visited at once (sink_marked_pending: its flush
\* begins, `wm`). On a full lane or an oversized frame, or with no frame
\* (`frame = "none"`: a close decided without reply), Runtime::close with
\* the code.
Answer(q, code, frame, arm) ==
    LET o == IF frame = "none" THEN q
             ELSE [q EXCEPT !.offered = q.offered \cup {frame}]
    IN IF frame = "none" \/ f.offer = "full"
       THEN Close(IF frame = "none" THEN o ELSE Hit(o, "offer_full"), code)
       ELSE Abandon([o EXCEPT !.wire = frame,
                              !.closeCode = IF q.closeCode = "none" THEN code ELSE q.closeCode,
                              !.preQueued = TRUE,
                              !.sched = q.sched \/ arm \in {"listed", "visited"},
                              !.wm = q.wm \/ arm = "visited"])

\* Released, the deadline sweep and the scattered checks
\* (peer_deadline_check for an overdue taken CONNECT): busy
\* (connect_refusal) when the classification says so, else the hold
\* released and close_decided with connect_deadline.
Expire(q) ==
    LET b == BusyClass(q) IN
    Answer(IF b THEN Withdraw(q) ELSE OutOfHeld(q), IF b THEN "server_busy" ELSE "connect_deadline",
           IF b THEN "busy" ELSE "none", "listed")

\* lifecycle_plan, then classify_other_input for the planned open.
\* Released: lifecycle_plan expires an overdue unplanned open first; a peer
\* still in the table is planned (classify drops only an absent peer).
\* Repaired: classify drops the open of a closing peer (peer_terminal).
PlanOpen(q) ==
    IF ~q.inLc THEN q
    ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF Mode = "repaired" /\ Closing(q)
    THEN Hit([q EXCEPT !.inLc = FALSE, !.stage = "none", !.reqOp = "none"], "plan_drop")
    ELSE Adv([q EXCEPT !.inLc = FALSE, !.stage = "owner", !.reqOp = "submitted"])

\* drain_inputs: P1's input stepped, then the outbox dispatched until it
\* stops; `nested`: a drain inside a close. The owner's step of a store
\* answer: a commit always emits SessionChanged(Opened), the CONNACK behind
\* it suppressed when the owner already applied ConnectionClosed
\* (`suppress`, carried through the change's dispatch); a certain
\* rejection emits Effect::SessionRefused, suppressed likewise; after the
\* drain's dispatches the cleanup of a rejection (lifecycle_result_applied:
\* request removed, seal resolved). Mutation early_drop_req: the same
\* cleanup for a commit. Otherwise its open planned (lifecycle_plan).
Drain(q, nested) ==
    LET d == [q EXCEPT !.drainedInChange = q.drainedInChange \/ q.inChange,
                       !.drainBeforeLatch = q.drainBeforeLatch \/ (q.inStep0 /\ Overdue(q))]
        res == d.stage = "result"
        com == f.result = "commit"
        sup == d.finished /\ f.ccFirst
        s == IF res
             THEN [Hit(d, IF nested /\ Closing(d) THEN "nested_step" ELSE "step")
                   EXCEPT !.stage = IF com THEN "change" ELSE IF sup THEN "none" ELSE "refusal",
                          !.suppress = com /\ sup]
             ELSE PlanOpen(d)
    IN Cleanup(DrainDispatch(s), res /\ (~com \/ Mutation = "early_drop_req"))

\* session_changed for SessionChanged(Opened): the change leaves the outbox,
\* the CONNACK (unless suppressed) stays behind it for a later dispatch.
\* Released: an overdue peer is expired first, inside session_changed (its
\* close may drain and dispatch the CONNACK). A closed peer's commit is
\* reconciled from its seal and its kept request (closure input and
\* ConnectionClosed queued); a peer in the table gets its session
\* installed, connected set (closing or not), pending left until the
\* CONNACK enters the output.
ApplyChange(q) ==
    LET c == [q EXCEPT !.stage = IF q.suppress THEN "none" ELSE "connack", !.suppress = FALSE]
    IN ChangeApplied(IF Mode = "released" /\ Overdue(c)
                     THEN [Expire([c EXCEPT !.inChange = TRUE]) EXCEPT !.inChange = FALSE]
                     ELSE c)

\* SendFrame(CONNACK): the sink's filter (in the table, no closing reply,
\* binding current) before any offer; offered (recorded): accepted, pending
\* cleared (sink, CONNACK branch); full: retained, the outbox blocked
\* behind it; filtered: failed.
ApplyConnack(q) ==
    IF q.finished \/ Closing(q) THEN Hit([q EXCEPT !.stage = "none"], "connack_fail")
    ELSE LET o == [q EXCEPT !.offered = q.offered \cup {"connack"}] IN
         IF f.offer = "full" THEN [o EXCEPT !.blocked = TRUE]
         ELSE Adv([o EXCEPT !.stage = "none", !.wire = "connack", !.pending = FALSE])

\* Effect::SessionRefused: released tests table presence only, then offers
\* 0x97 (accepted even by a TLS peer whose close is requested) or closes;
\* repaired consumes it for a closing peer before any offer.
Refuse(q) ==
    LET r == [q EXCEPT !.stage = "none"] IN
    IF q.finished THEN r
    ELSE IF Mode = "repaired" /\ Closing(q) THEN Hit(r, "refusal_drop")
    ELSE Adv(Answer(r, "session_refused", "refusal_97", "visited"))

\* One dispatch_returning_accepted, unless the outbox is blocked behind a
\* retained frame: the sink stops at a session change, which is applied
\* (session_changed) before the dispatch's close list runs (`tail`: P2's
\* close, draining); the CONNACK behind the change waits for the next
\* dispatch.
Dispatch(q) ==
    IF q.blocked THEN q
    ELSE IF q.stage = "change"
    THEN TailDrain(ApplyChange(q))
    ELSE IF q.stage = "connack" THEN ApplyConnack(q)
    ELSE IF q.stage = "refusal" THEN Refuse(q)
    ELSE q

TailDrain(a) == IF f.p2At = "tail" THEN Drain(a, TRUE) ELSE a

\* drain_inputs dispatches again while the outbox holds an effect it can
\* take: after a session change, the CONNACK behind it.
ConnackTail(a) == IF ~a.blocked /\ a.stage = "connack" THEN ApplyConnack(a) ELSE a
DrainDispatch(q) == ConnackTail(Dispatch(q))

\* Runtime::connect_refusal for busy.
Busy(q, arm) == Answer(Withdraw(q), "server_busy", "busy", arm)

\* reload_begin: the victims are selected once, before any of them is
\* closed (the `live` filter: version known, not authenticating, no retire
\* code; repaired: and connected or no closing reply), and a CONNECT
\* carried from the event before (the chained reload's held set, a local
\* vector) is searched among the selected victims only: refused
\* not_authorized (connect_refusal). Any other selected victim: released
\* expire_overdue, else its close facts latched and closed with
\* policy_reload.
VictimAct(q, carried) ==
    LET ov == ~carried /\ Mode = "released" /\ Overdue(q)
        b == ov /\ BusyClass(q)
        x == IF ov THEN Hit(q, "reload_fence") ELSE q
        a == Answer(IF carried \/ (ov /\ ~b) THEN OutOfHeld(x) ELSE IF b THEN Withdraw(x) ELSE x,
                    IF carried THEN "not_authorized" ELSE IF b THEN "server_busy"
                    ELSE IF ov THEN "connect_deadline" ELSE "policy_reload",
                    IF carried THEN "refusal_auth" ELSE IF b THEN "busy" ELSE "none", "listed")
    IN AdvIf(a, carried)

Live(q) == ~q.retired /\ ~q.finished /\ ~q.inAuth
           /\ (Mode = "released" \/ q.connected \/ q.closeCode = "none")

\* A reload whose file closes P1's principal (`affects`) and P2 (TLS): the
\* selection snapshot, then the victims in the order of the run; repaired,
\* each victim revalidated (`live`) at its own turn, a carried hold
\* included (mutation no_victim_recheck: not revalidated).
Victims(q, site, affects) ==
    LET sel == affects /\ Live(q)
        carried == site = "chain" /\ q.inHeld
        q0 == IF affects /\ ~sel THEN Hit(q, "reload_skip") ELSE q
        r(x) == IF sel /\ (Mode = "released" \/ Mutation = "no_victim_recheck" \/ Live(x))
                THEN VictimAct(x, carried) ELSE x
        d(x) == IF f.p2At = site THEN Drain(x, TRUE) ELSE x
    IN IF f.p2First THEN r(d(q0)) ELSE d(r(q0))

\* The Will barrier's answer (apply_control_response): ignored when the
\* waiter is gone; released expires an overdue waiter; a positive or
\* blocked answer puts it in the second index and reschedules it; a clear
\* answer takes it out of both and begins the open (begin_session_open:
\* reload_rehold, which removes its request and its pending flag, into the
\* held set when a reload touches the principal; else the open queued).
WillAnswer(q) ==
    IF ~q.waiter THEN Hit(q, "answer_ignored")
    ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF f.willEvent = "pending"
    THEN [q EXCEPT !.willPending = TRUE]
    ELSE IF f.reloadActive
    THEN Adv([q EXCEPT !.waiter = FALSE, !.willPending = FALSE, !.inHeld = TRUE, !.stage = "held",
                       !.reqOp = "none", !.pending = FALSE])
    ELSE Adv([q EXCEPT !.waiter = FALSE, !.willPending = FALSE, !.inLc = TRUE, !.stage = "lcopen"])

\* pump_will_connects for a due retry: released skips an overdue waiter;
\* a selected one sends its barrier, closes an incumbent or is refused as a
\* foreign takeover, unless the lane has no room.
Pump(q) ==
    IF f.willEvent \notin {"retry", "retry_full"} \/ ~q.waiter THEN q
    ELSE IF Mode = "released" /\ Overdue(q) THEN q
    ELSE IF f.willEvent = "retry_full" THEN Hit(q, "pump_full")
    ELSE Adv(Hit(q, "pump_sent"))

-----------------------------------------------------------------------------
(* The steps.                                                              *)

\* writer_results: a store answer into control_inputs; the Will barrier's
\* answer.
WriterBody(q) ==
    IF q.stage = "owner" /\ f.result /= "none" THEN [q EXCEPT !.stage = "result"]
    ELSE IF f.willEvent \in {"clear", "pending"} THEN WillAnswer(q)
    ELSE q

\* drain_auth_results: released answers an overdue verdict busy
\* (check_overdue); a verdict whose waiter is gone is dropped (the gate).
AuthBody(q) ==
    IF ~q.verdict THEN q
    ELSE IF ~q.inAuth THEN Hit([q EXCEPT !.verdict = FALSE], "verdict_dropped")
    ELSE IF Mode = "released" /\ Overdue(q) THEN Busy(q, "listed")
    ELSE Adv([q EXCEPT !.verdict = FALSE, !.inAuth = FALSE, !.waiter = TRUE,
                       !.reqOp = "unsubmitted", !.pending = TRUE, !.stage = "will"])

\* reload_if_asked: a reload begins; its file may close P1's principal and
\* P2 (TLS), in either order.
ReloadAskBody(q) == Victims(q, "reload", f.freshAffects)

\* reload_progress: reload_finish. Released: expire_held on the held
\* CONNECTs (busy, or close_decided directly for a takeover). Then a SIGHUP
\* read meanwhile begins the next event (reload_read, reload_begin: the
\* held ones carried); otherwise the second release check (in the table,
\* no retire code, no closing reply; released: expire_held again) and
\* connect_admitted.
FirstRelease(q) ==
    IF q.inHeld /\ Mode = "released" /\ Overdue(q)
    THEN Answer(IF f.takeover THEN OutOfHeld(q) ELSE Withdraw(q),
                IF f.takeover THEN "connect_deadline" ELSE "server_busy",
                IF f.takeover THEN "none" ELSE "busy", "listed")
    ELSE q

\* (Released, an overdue held CONNECT has left the hold in FirstRelease.)
SecondRelease(q) ==
    IF ~q.inHeld THEN q
    ELSE IF Closing(q) THEN Hit(OutOfHeld(q), "release_skip")
    ELSE Adv([q EXCEPT !.inHeld = FALSE, !.waiter = TRUE, !.pending = TRUE,
                       !.reqOp = "unsubmitted", !.stage = "will"])

ReloadProgressBody(q) ==
    IF ~f.reloadEnds THEN q
    ELSE LET r == IF Mode = "released" THEN FirstRelease(q) ELSE q IN
         IF f.chained THEN Victims(r, "chain", f.chainAffects) ELSE SecondRelease(r)

\* connections_at: pump_will_connects first, then the due entries: P2's
\* visit before or after P1's, P1's due CONNECT judged
\* (peer_deadline_check, released), a listed peer visited (its closing
\* flush begun, `wm`). The shutdown loop's connections() is the same
\* without the CONNECT deadline.
Visited(y) == [y EXCEPT !.wm = y.wm \/ (y.sched /\ y.wire /= "none")]

ConnsBody(q) ==
    LET a == Pump(q)
        d(x) == IF f.p2At = "conns" \/ (Mode = "released" /\ f.p2At = "step0")
                THEN Drain(x, TRUE) ELSE x
        v(x) == Visited(IF Mode = "released" /\ ~Shutdown /\ Overdue(x) THEN Expire(x) ELSE x)
    IN IF f.p2First THEN v(d(a)) ELSE d(v(a))

\* settle_peer_deadlines: the peers listed in pending_peers armed (their
\* close-flush fallback).
SettleBody(q) == [q EXCEPT !.fb = q.fb \/ q.sched]

\* Pass 1 for one overdue CONNECT (expire_taken_connect): no close, no
\* drain. Busy: withdrawn, offered and listed (expire_busy; busy_unscheduled:
\* not listed); when the output does not take it its close facts latched
\* and the close deferred. Otherwise expire_silently: connect_deadline
\* latched (the hold released), the close deferred. Each latch abandons.
Latch(q) ==
    IF ~Overdue(q) THEN q
    ELSE IF BusyClass(q)
    THEN IF f.offer = "full"
         THEN Hit(Abandon([Withdraw(q) EXCEPT !.closeCode = "server_busy", !.needClose = TRUE,
                                              !.offered = q.offered \cup {"busy"}]), "offer_full")
         ELSE Busy(q, IF Mutation = "busy_unscheduled" THEN "lost" ELSE "listed")
    ELSE Abandon([OutOfHeld(q) EXCEPT !.closeCode = "connect_deadline", !.needClose = TRUE])

InCodeOrder(s) ==
    \E k \in 1..Len(Steps) : Steps[k] = s /\ done = {Steps[j] : j \in 1..(k - 1)}

Ready(s) ==
    /\ s \in StepSet
    /\ s \notin done
    /\ IF Mode = "released" \/ (Shutdown /\ Mutation = "shutdown_unbatched")
       THEN InCodeOrder(s)
       ELSE /\ s0 = "done"
            /\ Shutdown => (s = "sdclose" \/ "sdclose" \in done)
            /\ s = "settle" => done = StepSet \ {"settle"}

\* Pass 1 (take_due_connects, then expire_taken_connect for each). Mutation
\* one_pass: P2, also due, is closed (its drain nested) before P1 is
\* latched; miss_latch: the index misses P1. At the pass's exit an overdue
\* P1 is recorded (`unlatched`).
ShutdownMark(a) ==
    IF ~a.needClose /\ (a.pending \/ ~a.connected) /\ ~Closing(a)
    THEN Abandon([a EXCEPT !.closeCode = "shutdown"])
    ELSE a
DeferredClose(b) == IF b.needClose THEN Close(b, b.closeCode) ELSE b

Pass1Exit(r) == [r EXCEPT !.inStep0 = FALSE, !.unlatched = Overdue(r)]

Step0Pass1 ==
    /\ ~Shutdown
    /\ s0 = "todo"
    /\ p' = LET q == [p EXCEPT !.inStep0 = TRUE]
                l(x) == IF Mutation = "miss_latch" THEN x ELSE Latch(x)
                r == IF Mutation = "one_pass" /\ f.p2At = "step0" THEN l(Drain(q, TRUE)) ELSE l(q)
            IN Pass1Exit(r)
    /\ s0' = "pass1"
    /\ UNCHANGED <<f, done>>

\* Pass 2 (after_connect_expiry): the deferred closes, P2's before or after
\* P1's.
Step0Pass2 ==
    /\ s0 = "pass1"
    /\ p' = LET d(x) == IF f.p2At = "step0" /\ Mutation /= "one_pass" THEN Drain(x, TRUE) ELSE x
                c(x) == DeferredClose(x)
            IN IF f.p2First THEN c(d(p)) ELSE d(c(p))
    /\ s0' = "done"
    /\ UNCHANGED <<f, done>>

\* shutdown_sessions, repaired, before its first close: every taken,
\* unanswered (pending or not connected), non-terminal CONNECT latched
\* closing (shutdown) and abandoned, overdue or not; nothing offered.
\* Mutation shutdown_expiry (the path as first built): an overdue CONNECT
\* decided as at a turn's start first (a withdrawable one's busy offered),
\* its close deferred (after_connect_expiry).
ShutdownLatch ==
    /\ Shutdown
    /\ s0 = "todo"
    /\ p' = IF Mutation = "shutdown_expiry" THEN DeferredClose(ShutdownMark(Latch(p)))
            ELSE ShutdownMark(p)
    /\ s0' = "done"
    /\ UNCHANGED <<f, done>>

\* shutdown_sessions: close_decided on every peer in generation order (a
\* queued closing reply is cancelled by its close too).
SdP1(q) == Close(q, "shutdown")
SdP2(q) == IF f.p2At /= "none" THEN Drain(q, TRUE) ELSE q

Writer ==
    /\ Ready("writer")
    /\ p' = WriterBody(p)
    /\ done' = done \cup {"writer"}
    /\ UNCHANGED <<f, s0>>
Auth ==
    /\ Ready("auth")
    /\ p' = AuthBody(p)
    /\ done' = done \cup {"auth"}
    /\ UNCHANGED <<f, s0>>
ReloadAsk ==
    /\ Ready("reloadAsk")
    /\ p' = ReloadAskBody(p)
    /\ done' = done \cup {"reloadAsk"}
    /\ UNCHANGED <<f, s0>>
DispatchFirst ==
    /\ Ready("dispatch")
    /\ p' = Dispatch(p)
    /\ done' = done \cup {"dispatch"}
    /\ UNCHANGED <<f, s0>>
ReloadProgress ==
    /\ Ready("reloadProgress")
    /\ p' = ReloadProgressBody(p)
    /\ done' = done \cup {"reloadProgress"}
    /\ UNCHANGED <<f, s0>>
Conns ==
    /\ Ready("conns")
    /\ p' = ConnsBody(p)
    /\ done' = done \cup {"conns"}
    /\ UNCHANGED <<f, s0>>
DrainStep ==
    /\ Ready("drain")
    /\ p' = Drain(p, FALSE)
    /\ done' = done \cup {"drain"}
    /\ UNCHANGED <<f, s0>>
DispatchSecond ==
    /\ Ready("dispatch2")
    /\ p' = Dispatch(p)
    /\ done' = done \cup {"dispatch2"}
    /\ UNCHANGED <<f, s0>>
Settle ==
    /\ Ready("settle")
    /\ p' = SettleBody(p)
    /\ done' = done \cup {"settle"}
    /\ UNCHANGED <<f, s0>>
ShutdownClose ==
    /\ Ready("sdclose")
    /\ p' = IF f.p1Lower THEN SdP2(SdP1(p)) ELSE SdP1(SdP2(p))
    /\ done' = done \cup {"sdclose"}
    /\ UNCHANGED <<f, s0>>

TurnDone == done = StepSet /\ s0 \in {"none", "done"}

\* The turn is over: nothing more happens in it.
TurnEnded == TurnDone /\ UNCHANGED vars

Next ==
    \/ Step0Pass1 \/ Step0Pass2 \/ ShutdownLatch
    \/ Writer \/ Auth \/ ReloadAsk \/ DispatchFirst \/ ReloadProgress
    \/ Conns \/ DrainStep \/ DispatchSecond \/ Settle \/ ShutdownClose
    \/ TurnEnded

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties.                                                             *)

Frames == {"none", "busy", "refusal_auth", "refusal_97", "connack"}
Codes == {"none", "server_busy", "not_authorized", "connect_deadline", "policy_reload",
          "session_refused", "shutdown", "input_ended"}

TypeOK ==
    /\ p.stage \in {"none", "auth", "held", "will", "lcopen", "owner", "result", "change",
                    "connack", "refusal"}
    /\ p.wire \in Frames
    /\ p.offered \subseteq Frames \ {"none"}
    /\ p.closeCode \in Codes
    /\ p.reqOp \in {"none", "unsubmitted", "submitted"}
    /\ done \subseteq StepSet
    /\ s0 \in {"none", "todo", "pass1", "done"}

\* The store committed P1's open.
Committed ==
    \/ f.initStage \in {"opened_outbox", "connack_outbox"}
    \/ f.initStage \in {"open_owner", "result_input"} /\ f.result = "commit"

\* The close obligation of a committed open: before its change is applied,
\* its submitted request kept and, once the peer has left the table, its
\* seal beside it; after, DetachSession / EndSessionWill queued once the
\* peer has left, its installed session while it retires.
Tracked(q) ==
    IF q.changeApplied
    THEN (q.finished => q.reconcileQueued) /\ (~q.finished => q.installed)
    ELSE q.reqOp = "submitted" /\ (q.finished => q.sealed)

Lost == Committed /\ Closing(p) /\ ~Tracked(p)

\* The table's cell of the initial state.
ExpectedServing ==
    LET st == f.initStage IN
    IF st \in AuthStages \/ (st \in LocalStages /\ ~f.takeover)
    THEN <<IF f.offer = "full" THEN "none" ELSE "busy", "server_busy", FALSE>>
    ELSE IF st = "refusal_queued" THEN <<InitP(f).wire, InitP(f).closeCode, FALSE>>
    ELSE IF st = "connack_queued"
    THEN (IF f.freshAffects THEN <<"none", "policy_reload", FALSE>> ELSE <<"connack", "none", FALSE>>)
    ELSE IF st = "retiring" THEN <<"none", InitP(f).closeCode, FALSE>>
    ELSE <<"none", "connect_deadline", FALSE>>

\* At shutdown: no frame left queued; the earlier code, else shutdown.
ExpectedShutdown ==
    <<"none", IF InitP(f).closeCode = "none" THEN "shutdown" ELSE InitP(f).closeCode, FALSE>>

\* 1. Every completed modelled schedule ends in the table's cell (serving:
\* a CONNECT past its budget).
TurnOrderIndependence ==
    (TurnDone /\ (Shutdown \/ f.due)) => <<p.wire, p.closeCode, Lost>> = IF Shutdown THEN ExpectedShutdown ELSE ExpectedServing

\* 2. Serving: a busy or refusal offered before any success CONNACK is not
\* cancelled in the turn. (A queued success CONNACK may be revoked; a
\* shutdown cancels every queued frame: not claimed.)
NoCancelledPreConnackFlush == (~Shutdown /\ p.preQueued /\ ~p.connected) => p.wire /= "none"

\* 3. A committed open whose peer is closing keeps its close obligation.
CloseIntentPreservedOnLateOpened == ~Lost

\* 4. Nothing moves an overdue P1 on: no admission, open, rehold, barrier,
\* takeover, CONNACK or refusal frame, beyond its expiry's own busy.
NoPostBudgetAdvance == ~p.advanced

\* 5. session_changed never re-enters drain_inputs.
NoDrainInsideSessionChanged == ~p.drainedInChange

\* 6. A closing peer is in no waiting structure (only its submitted
\* request row may stay).
NoClosingPeerWaiting ==
    Closing(p) => ~(p.inAuth \/ p.inHeld \/ p.waiter \/ p.willPending \/ p.inLc
                    \/ p.reqOp = "unsubmitted")

\* 7. Serving: at the turn's end a pre-CONNACK frame on the output has its
\* closing flush begun (a visit) and its fallback armed (a listed peer).
FlushArmed ==
    (~Shutdown /\ TurnDone /\ p.wire \in {"busy", "refusal_auth", "refusal_97"})
        => (p.wm /\ p.fb)

\* 8. The top-of-turn latch: no drain runs in pass 1 while P1 is overdue,
\* and P1 is no longer overdue when pass 1 ends.
NoDrainBeforeLatch == ~p.drainBeforeLatch /\ ~p.unlatched

\* 9. During the shutdown path no frame is offered (attempted, whether the
\* output takes it or not).
NoOfferDuringShutdown == Shutdown => p.offered = {}

\* Branch witnesses (reach configurations): each is violated where the
\* branch it names is taken.
NoRefusalDropWitness == "refusal_drop" \notin p.hits
NoConnackFailWitness == "connack_fail" \notin p.hits
NoReloadSkipWitness == "reload_skip" \notin p.hits
NoNestedStepWitness == "nested_step" \notin p.hits
NoAnswerIgnoredWitness == "answer_ignored" \notin p.hits
NoOfferFullWitness == "offer_full" \notin p.hits
NoVerdictDroppedWitness == "verdict_dropped" \notin p.hits
NoReloadFenceWitness == "reload_fence" \notin p.hits
NoPlanDropWitness == "plan_drop" \notin p.hits

=============================================================================
