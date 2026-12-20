---------------------------- MODULE MConnectBudget ----------------------------
(***************************************************************************)
(* MConnectBudget: one coordinator turn (or the shutdown path) at a clock  *)
(* that has passed the budget of a taken CONNECT, peer P1, whose answer    *)
(* has not entered its connection's output queue. Peer P2 is an unrelated  *)
(* TLS connection whose close re-enters drain_inputs (Runtime::close       *)
(* drains for a TLS peer) at a place and in an order fixed for the run.    *)
(*                                                                         *)
(* Mode "released" is the code of the head: the steps in the order of      *)
(* Runtime::turn_from (writer_results, drain_auth_results,                 *)
(* reload_if_asked, dispatch, reload_progress, connections_at,             *)
(* drain_inputs, dispatch, then settle_peer_deadlines), the budget judged  *)
(* by the deadline sweep (peer_deadline_check) and by the scattered checks *)
(* on connect_overdue (expire_overdue in lifecycle_plan, session_changed,  *)
(* the Will barrier answer and reload_begin; check_overdue for a verdict;  *)
(* expire_held in reload_finish; the skip in pump_will_connects). Close    *)
(* forgets only the password check; finish_close removes the rest.         *)
(*                                                                         *)
(* Mode "repaired" is the proposed design: every due taken CONNECT         *)
(* classified and latched at the top of the turn before any close (pass    *)
(* 1), then closed (pass 2), then the same steps in any order, settle      *)
(* last; the scattered checks gone; three terminal guards (reload_begin's  *)
(* live filter, Effect::SessionRefused, classify_other_input); at the      *)
(* first terminal decision on a connection (the latch, any close, any      *)
(* pre-CONNACK refusal) the attempt is removed from every waiting          *)
(* structure, a submitted request row kept for reconciliation; the busy    *)
(* of the latch scheduled for its visit; the shutdown path latching every  *)
(* peer terminal before its first close.                                   *)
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

Mutations == {"none", "early_drop_req", "skip_will", "skip_held", "skip_lifecycle",
              "shutdown_unbatched", "busy_unscheduled", "one_pass"}

ASSUME Mode \in {"released", "repaired"}
ASSUME Mutation \in Mutations
ASSUME Mutation /= "none" => Mode = "repaired"

\* The rows of the design's table, as initial stages. auth_queued,
\* auth_running, auth_verdict, auth_stale: the password check queued,
\* running, its verdict unread, a stale Retry unread; reload_hold: held by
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
AuthStages == {"auth_queued", "auth_running", "auth_verdict", "auth_stale"}
LocalStages == {"reload_hold", "will_wait", "open_queue"}
OwnerStages == {"open_owner", "result_input", "opened_outbox", "connack_outbox", "refusal_outbox"}
AllStages == AuthStages \cup LocalStages \cup OwnerStages
             \cup {"refusal_queued", "connack_queued", "retiring"}
ASSUME Stages \subseteq AllStages
ASSUME P2Sites \subseteq {"none", "step0", "reload", "chain", "conns"}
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
                                                         "open_owner", "retiring"}
               THEN {"accept", "full"} ELSE {"accept"}
BlockedOf(st) == IF st \in OwnerStages THEN BOOLEAN ELSE {FALSE}
ResultOf(st) == IF st = "open_owner" THEN {"none", "commit", "reject"}
                ELSE IF st = "result_input" THEN {"commit", "reject"} ELSE {"none"}
\* The owner applied ConnectionClosed before the commit (a plain peer closed
\* before its answer was stepped): it reconciles the commit itself.
CcFirstOf(st, res, tl) == IF res = "commit" /\ ~tl THEN BOOLEAN ELSE {FALSE}
WillOf(st, held) ==
    IF st = "will_wait" \/ (st = "retiring" /\ held = "will")
    THEN {"none"} \cup WillEvents ELSE {"none"}
ActiveOf(st, we) == IF we = "clear" /\ ~Shutdown THEN BOOLEAN ELSE {FALSE}
EndsOf(st, held) == IF (st = "reload_hold" \/ (st = "retiring" /\ held = "held")) /\ ~Shutdown
                    THEN BOOLEAN ELSE {FALSE}
ChainedOf(ends) == IF ends THEN BOOLEAN ELSE {FALSE}
AffectsOf(st) == IF ~Shutdown /\ st \in {"will_wait", "open_queue", "open_owner", "connack_outbox",
                                         "refusal_queued", "connack_queued"}
                 THEN BOOLEAN ELSE {FALSE}
HeldInOf(st) == IF st = "retiring" THEN {"will", "held", "lifecycle", "auth"} ELSE {"none"}
RetireOf(st, held) == IF st /= "retiring" THEN {"retired"}
                      ELSE IF held = "auth" THEN {"latched"} ELSE {"latched", "retired"}
ClosedByOf(st) == IF st = "retiring" THEN {"budget", "other"} ELSE {"budget"}
KindOf(st) == IF st = "refusal_queued" THEN {"busy", "refusal_auth"} ELSE {"busy"}
DueOf(st) == IF Shutdown /\ st \notin {"retiring", "refusal_queued", "connack_queued"}
             THEN BOOLEAN ELSE {TRUE}
FirstOf(site) == IF site \in {"step0", "reload", "chain", "conns"} THEN BOOLEAN ELSE {TRUE}
LowerOf(site) == IF Shutdown /\ site /= "none" THEN BOOLEAN ELSE {TRUE}

\* The structures a closed attempt is still in at turn entry: every one in
\* the released code (finish_close has not run), none in the repaired
\* design (removed at its first terminal decision) unless a mutation skips
\* that structure.
Kept(r, s) ==
    \/ Mode = "released" /\ ~(s = "auth" /\ r.retire = "retired")
    \/ s = "will" /\ Mutation = "skip_will"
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
               ELSE IF st = "result_input" THEN "result"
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
     willPending |-> FALSE,
     inLc |-> st = "open_queue" \/ member("lifecycle"),
     reqOp |-> IF st \in {"will_wait", "open_queue"} \/ member("will") \/ member("lifecycle")
               THEN "unsubmitted"
               ELSE IF st \in {"open_owner", "result_input", "opened_outbox"} THEN "submitted"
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
     pending |-> st /= "connack_queued" /\ st /= "refusal_queued",
     sealed |-> FALSE,
     installed |-> st = "connack_outbox",
     changeApplied |-> st = "connack_outbox",
     reconcileQueued |-> FALSE,
     blocked |-> r.outboxBlocked,
     sched |-> st = "refusal_queued",
     wm |-> st = "refusal_queued",
     fb |-> st = "refusal_queued",
     needClose |-> FALSE,
     preQueued |-> st = "refusal_queued",
     newFrame |-> FALSE,
     advanced |-> FALSE,
     inChange |-> FALSE,
     drainedInChange |-> FALSE,
     inStep0 |-> FALSE,
     drainBeforeLatch |-> FALSE,
     hits |-> {}]

Init ==
    /\ \E st \in Stages :
       \E tk \in TakeoverOf(st), tl \in TlsOf(st), site \in P2Sites, off \in OfferOf(st),
          ob \in BlockedOf(st), res \in ResultOf(st), held \in HeldInOf(st),
          aff \in AffectsOf(st), by \in ClosedByOf(st), kind \in KindOf(st), due \in DueOf(st) :
       \E first \in FirstOf(site), ccf \in CcFirstOf(st, res, tl), we \in WillOf(st, held),
          ends \in EndsOf(st, held), ret \in RetireOf(st, held), low \in LowerOf(site) :
       \E act \in ActiveOf(st, we), ch \in ChainedOf(ends) :
        f = [initStage |-> st, takeover |-> tk, tls1 |-> tl, p2At |-> site, p2First |-> first,
             offer |-> off, outboxBlocked |-> ob, result |-> res, ccFirst |-> ccf,
             heldIn |-> held, willEvent |-> we, reloadActive |-> act, reloadEnds |-> ends,
             chained |-> ch, freshAffects |-> aff, retire |-> ret, closedBy |-> by,
             queuedKind |-> kind, due |-> due, p1Lower |-> low]
    /\ p = InitP(f)
    /\ done = {}
    /\ s0 = IF Mode = "released" \/ (Shutdown /\ Mutation = "shutdown_unbatched")
            THEN "none" ELSE "todo"

-----------------------------------------------------------------------------
(* The runtime's operations on P1, as functions of its state.              *)

Hit(q, b) == [q EXCEPT !.hits = q.hits \cup {b}]

\* Runtime::connect_overdue: taken, pending or not connected, no closing
\* reply, at or past its budget (`f.due`: every serving run; shutdown runs
\* also have a P1 not yet due).
Overdue(q) == f.due /\ q.closeCode = "none" /\ ~q.retired /\ ~q.finished
              /\ (q.pending \/ ~q.connected)

Closing(q) == q.closeCode /= "none" \/ q.retired \/ q.finished

\* A step that moves P1 on: past its budget an advance, during a shutdown a
\* frame or an operation for a closing system.
Adv(q) == [q EXCEPT !.advanced = q.advanced \/ f.due]

\* Runtime::peer_deadline_check's withdrawals: reload_release with no
\* takeover begun, auth.expire, withdraw_cancellable_attempt
\* (attempt_withdrawable: not connected, pending, no takeover, its request
\* unsubmitted).
Withdrawable(q) ==
    /\ ~q.connected /\ q.pending /\ q.reqOp /= "submitted"
    /\ \/ q.inAuth
       \/ (q.inHeld \/ q.waiter \/ q.inLc) /\ ~f.takeover

\* The attempt out of its stage (reload_release, auth.expire, the Will
\* indexes, forget_open_of), then withdraw_attempt.
Withdraw(q) ==
    [q EXCEPT !.inAuth = FALSE, !.inHeld = FALSE, !.waiter = FALSE,
              !.willPending = FALSE, !.inLc = FALSE,
              !.reqOp = IF q.reqOp = "unsubmitted" THEN "none" ELSE q.reqOp,
              !.pending = FALSE, !.stage = "none"]

\* Repaired, at the first terminal decision (abandon_pending_connect): out
\* of auth waiting, the reload's held set, both Will indexes, the lifecycle
\* queue's opens and parked, and the unsubmitted request rows; a submitted
\* request kept. A skip_* mutation leaves one structure.
Abandon(q) ==
    IF Mode = "released" THEN q
    ELSE LET kw == Mutation = "skip_will" /\ q.waiter
             kh == Mutation = "skip_held" /\ q.inHeld
             kl == Mutation = "skip_lifecycle" /\ q.inLc
         IN [q EXCEPT !.inAuth = FALSE, !.inHeld = kh,
                      !.waiter = kw, !.willPending = q.willPending /\ kw, !.inLc = kl,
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

RECURSIVE Close(_, _), Drain(_), Dispatch(_), Expire(_), Busy(_, _), Reply(_, _, _, _),
          ApplyChange(_), StepResult(_), PlanOpen(_), Refuse(_)

\* Runtime::close: close facts latched (an earlier code wins,
\* latch_close_facts), the password check forgotten (auth.forget), retire
\* code set, the transport closed and a queued frame cancelled. Repaired:
\* abandon_pending_connect. TLS: drain_inputs again, the close unfinished;
\* plain: finish_close.
Close(q, code) ==
    IF q.retired \/ q.finished THEN q
    ELSE LET c == Abandon([q EXCEPT !.closeCode = IF q.closeCode = "none" THEN code ELSE q.closeCode,
                                    !.retired = TRUE, !.wire = "none", !.needClose = FALSE,
                                    !.inAuth = FALSE])
         IN IF f.tls1 THEN Drain(c) ELSE Finish(c)

\* A pre-CONNACK refusal offered to the output: on acceptance the closing
\* reply latched (Peer::set_closing keeps an earlier code) and, for
\* connect_refusal, the peer put in pending_peers (`arm`); a refusal of the
\* sink is visited at once (sink_marked_pending: its flush begins, `wm`).
\* On a full lane or an oversized frame: Runtime::close with the code.
Reply(q, code, frame, arm) ==
    IF f.offer = "full" THEN Close(Hit(q, "offer_full"), code)
    ELSE Abandon([q EXCEPT !.wire = frame,
                           !.closeCode = IF q.closeCode = "none" THEN code ELSE q.closeCode,
                           !.preQueued = TRUE, !.newFrame = TRUE,
                           !.sched = q.sched \/ arm \in {"listed", "visited"},
                           !.wm = q.wm \/ arm = "visited"])

\* Runtime::connect_refusal for busy (reload_busy, check_overdue, the
\* withdrawals of peer_deadline_check).
Busy(q, arm) == Reply(Withdraw(q), "server_busy", "busy", arm)

\* Runtime::peer_deadline_check for an overdue taken CONNECT: busy when
\* withdrawable, else reload_release and close_decided(connect_deadline).
Expire(q) ==
    IF Withdrawable(q) THEN Busy(q, "listed")
    ELSE Close([q EXCEPT !.inHeld = FALSE,
                         !.stage = IF q.stage = "held" THEN "none" ELSE q.stage],
               "connect_deadline")

\* The owner steps the store's answer (step_input). A commit for a
\* connection the owner already knows closed (ConnectionClosed first, R
\* finish_close) is reconciled by the owner; otherwise SessionChanged(Opened)
\* and the CONNACK enter the outbox. A certain rejection emits
\* Effect::SessionRefused. dispatch_returning_accepted runs, then the
\* cleanup of a rejection (lifecycle_result_applied: request removed, seal
\* resolved). Mutation early_drop_req: the same cleanup for a commit.
StepResult(q) ==
    IF f.result = "commit"
    THEN IF q.finished /\ f.ccFirst
         THEN [q EXCEPT !.stage = "none", !.changeApplied = TRUE, !.reconcileQueued = TRUE,
                        !.reqOp = "none", !.sealed = FALSE]
         ELSE LET d == Dispatch([q EXCEPT !.stage = "change"]) IN
              IF Mutation = "early_drop_req" THEN [d EXCEPT !.reqOp = "none", !.sealed = FALSE]
              ELSE d
    ELSE LET d == Dispatch([q EXCEPT !.stage = "refusal"]) IN
         [d EXCEPT !.reqOp = "none", !.sealed = FALSE]

\* lifecycle_plan, then classify_other_input for the planned open.
\* Released: lifecycle_plan expires an overdue unplanned open first; a peer
\* still in the table is planned (classify drops only an absent peer).
\* Repaired: classify drops the open of a closing peer.
PlanOpen(q) ==
    IF ~q.inLc THEN q
    ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF Mode = "repaired" /\ Closing(q)
    THEN Hit([q EXCEPT !.inLc = FALSE, !.stage = "none", !.reqOp = "none"], "plan_drop")
    ELSE Adv([q EXCEPT !.inLc = FALSE, !.stage = "owner", !.reqOp = "submitted"])

\* drain_inputs: P1's input stepped (its store answer, its open), then the
\* outbox dispatched (dispatch_returning_accepted), a dispatch nested in
\* session_changed included.
Drain(q) ==
    LET d == [q EXCEPT !.drainedInChange = q.drainedInChange \/ q.inChange,
                       !.drainBeforeLatch = q.drainBeforeLatch \/ (q.inStep0 /\ Overdue(q))]
    IN IF d.stage = "result" THEN StepResult(Hit(d, IF Closing(d) THEN "nested_step" ELSE "step"))
       ELSE Dispatch(PlanOpen(d))

\* session_changed for SessionChanged(Opened): the change leaves the outbox,
\* the CONNACK stays behind it. Released: an overdue peer is expired first,
\* inside session_changed (its close may drain and dispatch the CONNACK).
\* A closed peer's commit is reconciled from its seal and its kept request;
\* a peer in the table gets its session installed, connected set (closing
\* or not), pending left until the CONNACK enters the output.
ApplyChange(q) ==
    LET c == [q EXCEPT !.stage = "connack"]
        e == IF Mode = "released" /\ Overdue(c)
             THEN [Expire([c EXCEPT !.inChange = TRUE]) EXCEPT !.inChange = FALSE]
             ELSE c
    IN IF e.finished
       THEN [e EXCEPT !.changeApplied = TRUE, !.reconcileQueued = e.sealed /\ e.reqOp = "submitted",
                      !.sealed = FALSE, !.reqOp = "none"]
       ELSE [e EXCEPT !.changeApplied = TRUE, !.installed = TRUE, !.connected = TRUE,
                      !.reqOp = "none"]

\* SendFrame(CONNACK): the sink's filter (in the table, no closing reply,
\* binding current); offered: accepted, pending cleared (sink, CONNACK
\* branch); full: retained, the outbox blocked behind it; filtered: failed.
ApplyConnack(q) ==
    IF q.finished \/ Closing(q) THEN Hit([q EXCEPT !.stage = "none"], "connack_fail")
    ELSE IF f.offer = "full" THEN [q EXCEPT !.blocked = TRUE]
    ELSE Adv([q EXCEPT !.stage = "none", !.wire = "connack", !.pending = FALSE,
                       !.newFrame = TRUE])

\* Effect::SessionRefused: released tests table presence only, then offers
\* 0x97 (accepted even by a TLS peer whose close is requested) or closes;
\* repaired drops it for a closing peer before any offer.
Refuse(q) ==
    LET r == [q EXCEPT !.stage = "none"] IN
    IF q.finished THEN r
    ELSE IF Mode = "repaired" /\ Closing(q) THEN Hit(r, "refusal_drop")
    ELSE Adv(Reply(r, "session_refused", "refusal_97", "visited"))

\* Runtime::dispatch of the outbox, unless blocked.
Dispatch(q) ==
    IF q.blocked THEN q
    ELSE IF q.stage = "change" THEN Dispatch(ApplyChange(q))
    ELSE IF q.stage = "connack" THEN ApplyConnack(q)
    ELSE IF q.stage = "refusal" THEN Refuse(q)
    ELSE q

\* reload_begin's selection of P1 by a file that closes its principal: a
\* CONNECT carried in the event's held set is taken out of it and refused
\* not_authorized (connect_refusal); otherwise the `live` filter (version
\* known, not authenticating, no retire code; repaired: and connected or no
\* closing reply), then expire_overdue (released) or the close with
\* policy_reload.
ReloadCloses(q) ==
    IF q.inHeld
    THEN Adv(Reply([q EXCEPT !.inHeld = FALSE, !.stage = "none"], "not_authorized",
                   "refusal_auth", "listed"))
    ELSE LET live == ~q.retired /\ ~q.finished /\ ~q.inAuth
                     /\ (Mode = "released" \/ q.connected \/ q.closeCode = "none")
         IN IF ~live THEN Hit(q, "reload_skip")
            ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(Hit(q, "reload_fence"))
            ELSE Close(q, "policy_reload")

\* A reload that closes P1 and P2 (TLS): in the order of the run.
Victims(q, site, affects) ==
    LET r(x) == IF affects THEN ReloadCloses(x) ELSE x
        d(x) == IF f.p2At = site THEN Drain(x) ELSE x
    IN IF f.p2First THEN r(d(q)) ELSE d(r(q))

\* The Will barrier's answer (apply_control_response): ignored when the
\* waiter is gone; released expires an overdue waiter; a clear answer
\* begins the open (begin_session_open: reload_rehold into the held set
\* when a reload touches the principal, else the open queued); a positive
\* or blocked answer reschedules the waiter.
WillAnswer(q) ==
    IF ~q.waiter THEN Hit(q, "answer_ignored")
    ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF f.willEvent = "pending"
    THEN [q EXCEPT !.willPending = TRUE]
    ELSE IF f.reloadActive
    THEN Adv([q EXCEPT !.waiter = FALSE, !.inHeld = TRUE, !.stage = "held"])
    ELSE Adv([q EXCEPT !.waiter = FALSE, !.inLc = TRUE, !.stage = "lcopen"])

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
                       !.reqOp = "unsubmitted", !.stage = "will"])

\* reload_if_asked: a reload begins; its file may close P1's principal and
\* P2 (TLS), in either order.
ReloadAskBody(q) == Victims(q, "reload", f.freshAffects)

\* reload_progress: reload_finish. Held CONNECTs: released expire_held
\* (busy, or close_decided directly for a takeover); then a SIGHUP read
\* meanwhile begins the next event (reload_read, reload_begin: the held
\* ones carried); otherwise the second release check (in the table, no
\* retire code, no closing reply; released: expire_held again) and
\* connect_admitted.
FirstRelease(q) ==
    IF ~q.inHeld THEN q
    ELSE IF Mode = "released" /\ Overdue(q)
    THEN IF f.takeover
         THEN Close([q EXCEPT !.inHeld = FALSE, !.stage = "none"], "connect_deadline")
         ELSE Busy(q, "listed")
    ELSE q

SecondRelease(q) ==
    IF ~q.inHeld THEN q
    ELSE IF Closing(q) THEN Hit([q EXCEPT !.inHeld = FALSE, !.stage = "none"], "release_skip")
    ELSE IF Mode = "released" /\ Overdue(q) THEN FirstRelease(q)
    ELSE Adv([q EXCEPT !.inHeld = FALSE, !.waiter = TRUE, !.stage = "will"])

ReloadProgressBody(q) ==
    IF ~f.reloadEnds THEN q
    ELSE LET r == FirstRelease(q) IN
         IF f.chained THEN Victims(r, "chain", TRUE) ELSE SecondRelease(r)

\* connections_at: pump_will_connects first, then the due entries: P2's
\* visit before or after P1's, P1's due CONNECT judged
\* (peer_deadline_check, released), a listed peer visited (its closing
\* flush begun, `wm`). The shutdown loop's connections() is the same
\* without the CONNECT deadline.
ConnsBody(q) ==
    LET a == Pump(q)
        d(x) == IF f.p2At = "conns" \/ (Mode = "released" /\ f.p2At = "step0") THEN Drain(x) ELSE x
        v(x) == LET y == IF Mode = "released" /\ ~Shutdown /\ Overdue(x) THEN Expire(x) ELSE x
                IN [y EXCEPT !.wm = y.wm \/ (y.sched /\ y.wire /= "none")]
    IN IF f.p2First THEN v(d(a)) ELSE d(v(a))

\* settle_peer_deadlines: the peers listed in pending_peers armed (their
\* close-flush fallback).
SettleBody(q) == [q EXCEPT !.fb = q.fb \/ q.sched]

\* The top-of-turn latch, pass 1 (expire_taken_connect): no close, no drain.
\* Withdrawable: withdrawn and busy offered and listed (busy_unscheduled:
\* not listed), its close deferred when the offer fails; otherwise the hold
\* released and connect_deadline latched, the close deferred. Both
\* abandon_pending_connect.
Latch(q) ==
    IF ~Overdue(q) THEN q
    ELSE IF Withdrawable(q)
    THEN IF f.offer = "full"
         THEN Hit(Abandon([Withdraw(q) EXCEPT !.closeCode = "server_busy", !.needClose = TRUE]), "offer_full")
         ELSE Busy(q, IF Mutation = "busy_unscheduled" THEN "lost" ELSE "listed")
    ELSE Abandon([q EXCEPT !.closeCode = "connect_deadline", !.needClose = TRUE,
                           !.inHeld = FALSE,
                           !.stage = IF q.stage = "held" THEN "none" ELSE q.stage])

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

\* Pass 1. Mutation one_pass: P2, also due, is closed (its drain nested)
\* before P1 is latched.
Step0Pass1 ==
    /\ ~Shutdown
    /\ s0 = "todo"
    /\ p' = LET q == [p EXCEPT !.inStep0 = TRUE]
                r == IF Mutation = "one_pass" /\ f.p2At = "step0" THEN Latch(Drain(q)) ELSE Latch(q)
            IN [r EXCEPT !.inStep0 = FALSE]
    /\ s0' = "pass1"
    /\ UNCHANGED <<f, done>>

\* Pass 2: the deferred closes, P2's before or after P1's.
Step0Pass2 ==
    /\ s0 = "pass1"
    /\ p' = LET d(x) == IF f.p2At = "step0" /\ Mutation /= "one_pass" THEN Drain(x) ELSE x
                c(x) == IF x.needClose THEN Close(x, x.closeCode) ELSE x
            IN IF f.p2First THEN c(d(p)) ELSE d(c(p))
    /\ s0' = "done"
    /\ UNCHANGED <<f, done>>

\* shutdown_sessions, repaired: every peer latched terminal (shutdown, or
\* its earlier code) and out of every waiting structure before the first
\* close; no frame is offered for it.
ShutdownLatch ==
    /\ Shutdown
    /\ s0 = "todo"
    /\ p' = Abandon([p EXCEPT !.closeCode = IF p.closeCode = "none" THEN "shutdown" ELSE p.closeCode])
    /\ s0' = "done"
    /\ UNCHANGED <<f, done>>

\* shutdown_sessions: close_decided on every peer in generation order (a
\* queued closing reply is cancelled by its close too).
SdP1(q) == Close(q, "shutdown")
SdP2(q) == IF f.p2At /= "none" THEN Drain(q) ELSE q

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
    /\ p' = Drain(p)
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

\* At shutdown: no frame left queued, the earlier code or shutdown.
ExpectedShutdown ==
    <<"none", IF InitP(f).closeCode = "none" THEN "shutdown" ELSE InitP(f).closeCode, FALSE>>

\* 1. Every completed modelled schedule ends in the table's cell.
TurnOrderIndependence ==
    TurnDone => <<p.wire, p.closeCode, Lost>> = IF Shutdown THEN ExpectedShutdown ELSE ExpectedServing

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

\* 8. No drain runs during the top-of-turn latch before every due peer is
\* latched.
NoDrainBeforeLatch == ~p.drainBeforeLatch

\* 9. No frame is offered during the shutdown path.
NoOfferDuringShutdown == Shutdown => ~p.newFrame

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
