---------------------------- MODULE MConnectBudget ----------------------------
(***************************************************************************)
(* MConnectBudget: one coordinator turn whose clock has passed the budget  *)
(* of a taken CONNECT (peer P1), its answer not yet on the connection's    *)
(* output queue. Peer P2 is an unrelated TLS connection whose close, at    *)
(* a step fixed for the run, re-enters drain_inputs (Runtime::close calls  *)
(* drain_inputs for a TLS peer).                                           *)
(*                                                                         *)
(* Design "released" is the head: the turn's steps in the order of         *)
(* Runtime::turn_from (writer_results, drain_auth_results, reload_if_asked,*)
(* dispatch, reload_progress, connections_at, drain_inputs, dispatch), the *)
(* budget judged by the deadline sweep (Runtime::peer_deadline_check from  *)
(* connections_at) and by the scattered checks on Runtime::connect_overdue *)
(* (Runtime::expire_overdue in lifecycle_plan, session_changed, the Will   *)
(* barrier answer and reload_begin; Runtime::check_overdue for a verdict;  *)
(* expire_held in reload_finish; the skip in pump_will_connects).          *)
(*                                                                         *)
(* Design "repaired" is the budget expired at the top of the turn, before  *)
(* any channel, reload, outbox effect or input is read: pass 1 classifies  *)
(* and latches every due CONNECT without closing anything, pass 2 closes;  *)
(* then the same steps in ANY order. The scattered clock checks are gone;  *)
(* three terminal guards stay: reload_begin does not select a peer whose   *)
(* pre-CONNACK refusal is queued, Effect::SessionRefused is dropped for a  *)
(* closing peer, classify_other_input drops an open of a closing peer.     *)
(* The terminal decision also removes the Will waiter and a local          *)
(* unsubmitted open, the pump skips closing peers, the busy enqueue        *)
(* schedules the peer's flush, and the shutdown path classifies every due  *)
(* peer before its first close.                                            *)
(*                                                                         *)
(* External outcomes are fixed in Init (record f): the store's answer,     *)
(* the Will barrier's answer, whether the outbox is blocked by an earlier  *)
(* effect, whether a busy enqueue fails, where P2 is closed, whether a     *)
(* reload ends or chains. A frame queued on the output is not written in   *)
(* the turn (the output is held), and a TLS close does not finish in the   *)
(* turn: the adversarial cases. Only the order of steps varies.            *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Mode,       \* "released" or "repaired"
    Mutation,   \* "none" or one correction of the repaired design removed
    Shutdown,   \* TRUE: the shutdown path instead of a serving turn
    Stages,     \* initial stages of P1 to explore
    P2Sites,    \* where P2's TLS close re-enters drain_inputs
    HeadOther   \* whether an earlier due deadline of another kind heads the heap

Mutations == {"none", "early_drop_req", "keep_will_waiter", "shutdown_unbatched",
              "busy_unscheduled", "heap_stops_at_head", "one_pass", "answer_unguarded"}

ASSUME Mode \in {"released", "repaired"}
ASSUME Mutation \in Mutations
ASSUME Mutation /= "none" => Mode = "repaired"

\* The rows of the design's table. "open_owner": the open taken by the owner
\* or offered to the writer, its answer not yet read; "opened_outbox":
\* SessionChanged(Opened) and the CONNACK in the owner's outbox;
\* "refusal_outbox": Effect::SessionRefused in the outbox; "refusal_queued":
\* a busy CONNACK on the output; "connack_queued": a success CONNACK on the
\* output; "retiring": a takeover closed silently in an earlier turn, its
\* TLS close unfinished; "result_input": the store's answer read into
\* control_inputs by an earlier turn and not stepped yet; "connack_outbox":
\* the session installed and the CONNACK alone retained in the outbox
\* (QueueFull, transport backpressure). The planned row is empty at the
\* start of a turn.
AllStages == {"auth_wait", "auth_verdict", "reload_hold", "will_wait", "open_queue",
              "open_owner", "result_input", "opened_outbox", "connack_outbox", "refusal_outbox",
              "refusal_queued", "connack_queued", "retiring"}
ASSUME Stages \subseteq AllStages
ASSUME P2Sites \subseteq {"none", "step0", "reload", "conns"}
ASSUME HeadOther \subseteq BOOLEAN

LocalStages == {"reload_hold", "will_wait", "open_queue"}
OwnerStages == {"open_owner", "result_input", "opened_outbox", "connack_outbox", "refusal_outbox"}
\* Where a taken, unanswered CONNECT can be (connect_overdue's
\* `pending || !connected`, with no closing reply).
LiveStages == {"auth_wait", "auth_verdict"} \cup LocalStages \cup OwnerStages

ServingSteps == <<"writer", "auth", "reloadAsk", "dispatch", "reloadProgress",
                  "conns", "drain", "dispatch2">>
ShutdownSteps == <<"sdclose", "writer", "drain", "dispatch">>
Steps == IF Shutdown THEN ShutdownSteps ELSE ServingSteps
StepSet == {Steps[i] : i \in 1..Len(Steps)}

VARIABLES
    f,      \* the run's fixed external facts
    p,      \* P1's state
    done,   \* the steps of the turn taken
    s0      \* the top-of-turn expiry: "none" (released), "todo", "pass1", "done"

vars == <<f, p, done, s0>>

-----------------------------------------------------------------------------
(* Domains of the fixed facts, by initial stage: a fact that cannot change *)
(* the run of a stage is held at one value.                                *)

TakeoverOf(st) == IF st \in LocalStages THEN BOOLEAN
                  ELSE IF st = "retiring" THEN {TRUE} ELSE {FALSE}
TlsOf(st) == IF st = "retiring" THEN {TRUE} ELSE BOOLEAN
EnqFullOf(st) == IF st \in {"auth_wait", "auth_verdict"} \cup LocalStages THEN BOOLEAN ELSE {FALSE}
BlockedOf(st) == IF st \in OwnerStages THEN BOOLEAN ELSE {FALSE}
ResultOf(st) == IF st \in {"open_owner", "result_input"} THEN {"commit", "reject"} ELSE {"none"}
WillOf(st) == IF st \in {"will_wait", "retiring"} THEN {"none", "answer", "retry"} ELSE {"none"}
EndsOf(st) == IF st = "reload_hold" /\ ~Shutdown THEN BOOLEAN ELSE {FALSE}
ChainedOf(ends) == IF ends THEN BOOLEAN ELSE {FALSE}
AffectsOf(st) == IF st \in {"refusal_queued", "connack_queued"} /\ ~Shutdown THEN BOOLEAN ELSE {FALSE}
LowerOf(site) == IF Shutdown /\ site /= "none" THEN BOOLEAN ELSE {TRUE}
\* A retiring peer was closed by its budget's terminal decision, or by
\* another cause first (its input ended, a reload) while its takeover waited.
ClosedByOf(st) == IF st = "retiring" THEN {"budget", "other"} ELSE {"budget"}

\* A retiring peer still has its Will waiter (finish_close, which removes it,
\* has not run) in the released code, in the design without correction 1,
\* and whenever another close than the budget's decided it.
RetiringWaiter(r) == Mode = "released" \/ Mutation = "keep_will_waiter" \/ r.closedBy = "other"

InitP(r) ==
    LET st == r.initStage IN
    [stage |-> IF st \in {"refusal_queued", "connack_queued"} THEN "none"
               ELSE IF st = "retiring" THEN (IF RetiringWaiter(r) THEN "will_wait" ELSE "none")
               ELSE st,
     wire |-> IF st = "refusal_queued" THEN "busy"
              ELSE IF st = "connack_queued" THEN "connack" ELSE "none",
     closeCode |-> IF st = "refusal_queued" THEN "server_busy"
                   ELSE IF st = "retiring"
                   THEN (IF r.closedBy = "other" THEN "input_ended" ELSE "connect_deadline")
                   ELSE "none",
     connected |-> st = "connack_queued",
     retired |-> st = "retiring",
     finished |-> FALSE,
     reqOp |-> IF st \in {"will_wait", "open_queue"} THEN "unsubmitted"
               ELSE IF st \in {"open_owner", "result_input", "opened_outbox"} THEN "submitted"
               ELSE "none",
     sealed |-> FALSE,
     installed |-> st = "connack_outbox",
     reconcileQueued |-> FALSE,
     waiter |-> st = "will_wait" \/ (st = "retiring" /\ RetiringWaiter(r)),
     advanced |-> FALSE,
     inChange |-> FALSE,
     drainedInChange |-> FALSE,
     armed |-> st = "refusal_queued",
     preQueued |-> st = "refusal_queued",
     needClose |-> FALSE]

Init ==
    /\ \E st \in Stages, tk \in BOOLEAN, tl \in BOOLEAN, site \in P2Sites, ef \in BOOLEAN,
          ob \in BOOLEAN, res \in {"none", "commit", "reject"},
          we \in {"none", "answer", "retry"}, ends \in BOOLEAN, ch \in BOOLEAN,
          aff \in BOOLEAN, ho \in HeadOther, low \in BOOLEAN, by \in {"budget", "other"} :
        /\ tk \in TakeoverOf(st) /\ tl \in TlsOf(st) /\ ef \in EnqFullOf(st)
        /\ ob \in BlockedOf(st) /\ res \in ResultOf(st) /\ we \in WillOf(st)
        /\ ends \in EndsOf(st) /\ ch \in ChainedOf(ends) /\ aff \in AffectsOf(st)
        /\ low \in LowerOf(site) /\ by \in ClosedByOf(st)
        /\ f = [initStage |-> st, takeover |-> tk, tls1 |-> tl, p2At |-> site,
                enqFull |-> ef, outboxBlocked |-> ob, result |-> res, willEvent |-> we,
                reloadEnds |-> ends, chained |-> ch, reloadAffects |-> aff,
                headOther |-> ho, p1Lower |-> low, closedBy |-> by]
    /\ p = InitP(f)
    /\ done = {}
    /\ s0 = IF Mode = "released" \/ (Shutdown /\ Mutation = "shutdown_unbatched")
            THEN "none" ELSE "todo"

-----------------------------------------------------------------------------
(* The runtime's operations on P1, as functions of its state.              *)

\* Runtime::connect_overdue: taken, `pending || !connected`, no closing
\* reply, at or past its budget (every initial stage is past it).
Overdue(q) == q.closeCode = "none" /\ ~q.retired /\ ~q.finished /\ q.stage \in LiveStages

\* Runtime::peer_deadline_check's three withdrawals: reload_release with no
\* takeover begun, auth.expire, withdraw_cancellable_attempt (attempt_withdrawable:
\* nothing with the owner or the writer, no takeover begun).
Withdrawable(q) ==
    \/ q.stage \in {"auth_wait", "auth_verdict"}
    \/ q.stage \in LocalStages /\ ~f.takeover

\* Runtime::finish_close: the peer leaves the table; a submitted open is
\* sealed (ClosingGeneration with its close intent, record 0071); an
\* installed session gets DetachSession / EndSessionWill queued; the Will
\* waiter, an unsubmitted request and a queued open are removed.
Finish(q) ==
    [q EXCEPT !.finished = TRUE,
              !.sealed = q.reqOp = "submitted",
              !.reconcileQueued = q.reconcileQueued \/ q.installed,
              !.reqOp = "none",
              !.waiter = FALSE,
              !.stage = IF q.stage \in {"auth_wait", "auth_verdict"} \cup LocalStages
                        THEN "none" ELSE q.stage]

RECURSIVE Close(_, _), Drain(_), Dispatch(_), Expire(_), Busy(_, _)

\* Runtime::close: the close facts latched (an earlier latched code wins,
\* latch_close_facts), retire_code set, the transport closed (a frame still
\* queued is cancelled). A TLS peer re-enters drain_inputs and its close
\* does not finish in the turn; a plain one runs finish_close.
Close(q, code) ==
    IF q.retired \/ q.finished THEN q
    ELSE LET c == [q EXCEPT !.closeCode = IF q.closeCode = "none" THEN code ELSE q.closeCode,
                            !.retired = TRUE, !.wire = "none", !.needClose = FALSE]
         IN IF f.tls1 THEN Drain(c) ELSE Finish(c)

\* Runtime::connect_refusal (reload_busy, check_overdue, the withdrawals of
\* peer_deadline_check): the attempt withdrawn, busy (MQTT 5 0x89, 3.1.1
\* return code 3) offered to the output; on success the closing reply is
\* latched and the peer put in pending_peers (its flush is armed); on a
\* failed or oversized offer, Runtime::close with server_busy.
Busy(q, arm) ==
    LET w == [q EXCEPT !.stage = "none", !.waiter = FALSE, !.reqOp = "none"] IN
    IF f.enqFull THEN Close(w, "server_busy")
    ELSE [w EXCEPT !.wire = "busy", !.closeCode = "server_busy", !.armed = arm,
                   !.preQueued = TRUE]

\* Runtime::peer_deadline_check for an overdue taken CONNECT (the sweep and
\* Runtime::expire_overdue): busy when withdrawable, else reload_release and
\* close_decided with connect_deadline.
Expire(q) ==
    IF Withdrawable(q) THEN Busy(q, TRUE)
    ELSE Close([q EXCEPT !.stage = IF q.stage = "reload_hold" THEN "none" ELSE q.stage],
               "connect_deadline")

\* The owner steps the store's answer (step_input; for a commit,
\* CommitFacts::SessionLifecycle leaves the session request; a certain
\* rejection runs lifecycle_result_applied: request and seal resolved).
\* Mutation early_drop_req: a commit also drops the request and resolves the
\* seal before SessionChanged(Opened) is applied.
StepResult(q) ==
    IF f.result = "commit"
    THEN [q EXCEPT !.stage = "opened_outbox",
                   !.reqOp = IF Mutation = "early_drop_req" THEN "none" ELSE q.reqOp,
                   !.sealed = IF Mutation = "early_drop_req" THEN FALSE ELSE q.sealed]
    ELSE [q EXCEPT !.stage = "refusal_outbox", !.reqOp = "none", !.sealed = FALSE]

\* lifecycle_plan, then classify_other_input for the planned OpenSession*.
\* Released: lifecycle_plan expires an overdue unplanned open first; a
\* closing peer still in the table is planned (classify drops only an absent
\* peer). Repaired: classify drops the open of a closing peer.
PlanOpen(q) ==
    IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF Mode = "repaired" /\ (q.closeCode /= "none" \/ q.retired)
    THEN [q EXCEPT !.stage = "none", !.reqOp = "none"]
    ELSE [q EXCEPT !.stage = "open_owner", !.reqOp = "submitted", !.advanced = TRUE]

\* drain_inputs: P1's input stepped (a store answer in control_inputs, its
\* open in the lifecycle queue), then the outbox dispatched by
\* dispatch_returning_accepted, unless the drain is nested in the
\* dispatch of session_changed itself.
Drain(q) ==
    LET d == [q EXCEPT !.drainedInChange = q.drainedInChange \/ q.inChange]
        s == IF d.stage = "result_input" THEN StepResult(d)
             ELSE IF d.stage = "open_queue" THEN PlanOpen(d)
             ELSE d
    IN IF d.inChange THEN s ELSE Dispatch(s)

\* session_changed for SessionChanged(Opened), then SendFrame(CONNACK).
\* Released: an overdue peer is expired first, inside session_changed, by
\* Runtime::expire_overdue (its close may re-enter drain_inputs). A closed
\* peer's commit is reconciled from its seal; a peer still in the table has
\* its session installed and the CONNACK sent only while it is not closing
\* (sink: SendFrame filters closing peers).
ApplyOpened(q) ==
    LET e == IF Mode = "released" /\ Overdue(q)
             THEN [Expire([q EXCEPT !.inChange = TRUE]) EXCEPT !.inChange = FALSE]
             ELSE q
    IN IF e.finished
       THEN [e EXCEPT !.stage = "none", !.reconcileQueued = e.reconcileQueued \/ e.sealed,
                      !.sealed = FALSE]
       ELSE [e EXCEPT !.stage = "none", !.installed = TRUE, !.reqOp = "none",
                      !.wire = IF e.closeCode = "none" THEN "connack" ELSE e.wire,
                      !.connected = e.connected \/ e.closeCode = "none",
                      !.advanced = e.advanced \/ e.closeCode = "none"]

\* Effect::SessionRefused in the sink. Released: any peer in the table whose
\* transport is open is sent the refusal (0x97) and latched session_refused.
\* Repaired: only a peer with no closing reply and no retire code.
ApplyRefused(q) ==
    LET live == IF Mode = "released" THEN ~q.finished /\ ~q.retired
                ELSE ~q.finished /\ ~q.retired /\ q.closeCode = "none"
    IN IF live
       THEN [q EXCEPT !.stage = "none", !.wire = "refusal_97",
                      !.closeCode = IF q.closeCode = "none" THEN "session_refused" ELSE q.closeCode,
                      !.advanced = TRUE, !.preQueued = TRUE]
       ELSE [q EXCEPT !.stage = "none"]

\* SendFrame(CONNACK) retained after its session was installed: the sink
\* sends it to a peer with no closing reply (and its binding current);
\* otherwise the frame fails. No clock check, in either design.
ApplyConnack(q) ==
    IF ~q.finished /\ ~q.retired /\ q.closeCode = "none"
    THEN [q EXCEPT !.stage = "none", !.wire = "connack", !.connected = TRUE, !.advanced = TRUE]
    ELSE [q EXCEPT !.stage = "none"]

\* Runtime::dispatch of the owner's outbox, unless an earlier effect blocks it.
Dispatch(q) ==
    IF f.outboxBlocked THEN q
    ELSE IF q.stage = "opened_outbox" THEN ApplyOpened(q)
    ELSE IF q.stage = "connack_outbox" THEN ApplyConnack(q)
    ELSE IF q.stage = "refusal_outbox" THEN ApplyRefused(q)
    ELSE q

\* reload_begin for a file that closes P1's principal: the `live` filter
\* (version known, not authenticating, no retire code; repaired: and
\* connected or no closing reply), then expire_overdue (released) or
\* latch_close_facts and close with policy_reload.
ReloadCloses(q) ==
    LET live == ~q.retired /\ ~q.finished /\ q.stage \notin {"auth_wait", "auth_verdict"}
                /\ (Mode = "released" \/ q.connected \/ q.closeCode = "none")
    IN IF ~live THEN q
       ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
       ELSE Close(q, "policy_reload")

\* The Will barrier's answer (apply_control_response): released expires an
\* overdue waiter first; repaired ignores the answer for a closing peer
\* (correction 1, "ignore late answers"; removed by keep_will_waiter, and by
\* answer_unguarded, which keeps only the removal of the waiter at the
\* budget's own decision); a waiter still indexed begins its open
\* (begin_session_open: reload_rehold or the open queued).
WillAnswer(q) ==
    IF ~q.waiter THEN q
    ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF Mode = "repaired" /\ (q.closeCode /= "none" \/ q.retired)
            /\ Mutation \notin {"keep_will_waiter", "answer_unguarded"}
    THEN [q EXCEPT !.waiter = FALSE]
    ELSE [q EXCEPT !.waiter = FALSE, !.stage = "open_queue", !.reqOp = "unsubmitted",
                   !.advanced = TRUE]

\* pump_will_connects for a due retry: released skips an overdue waiter
\* only; repaired skips a closing one too (correction 1), except under
\* keep_will_waiter. A selected waiter sends its barrier, closes an
\* incumbent or is refused as a foreign takeover.
Pump(q) ==
    LET skip == IF Mode = "released" THEN Overdue(q)
                ELSE (q.closeCode /= "none" \/ q.retired) /\ Mutation /= "keep_will_waiter"
    IN IF f.willEvent = "retry" /\ q.waiter /\ ~skip
       THEN [q EXCEPT !.advanced = TRUE]
       ELSE q

-----------------------------------------------------------------------------
(* The steps of the turn.                                                  *)

\* writer_results: a store answer into control_inputs; the Will barrier's
\* answer applied.
WriterBody(q) ==
    IF q.stage = "open_owner" /\ f.result /= "none" THEN [q EXCEPT !.stage = "result_input"]
    ELSE IF f.willEvent = "answer" THEN WillAnswer(q)
    ELSE q

\* drain_auth_results: released answers an overdue verdict busy
\* (check_overdue); a verdict of an expired check is dropped (the gate's
\* waiter is gone); one still live is applied (connect).
AuthBody(q) ==
    IF q.stage /= "auth_verdict" THEN q
    ELSE IF Mode = "released" THEN Busy(q, TRUE)
    ELSE IF q.closeCode /= "none" \/ q.retired THEN q
    ELSE [q EXCEPT !.stage = "open_queue", !.reqOp = "unsubmitted", !.advanced = TRUE]

\* reload_if_asked: a reload begins; it may close P2 (TLS: nested drain)
\* and P1's principal.
ReloadAskBody(q) ==
    LET r == IF f.p2At = "reload" THEN Drain(q) ELSE q IN
    IF f.reloadAffects THEN ReloadCloses(r) ELSE r

\* reload_progress: the event ends (reload_finish): a held CONNECT is
\* expired (expire_held, released), skipped when closing, or admitted
\* (connect_admitted); a SIGHUP
\* read meanwhile begins the next event at once (reload_read, reload_begin),
\* whose file closes P1's principal.
FinishHeld(q) ==
    IF q.stage /= "reload_hold" THEN q
    ELSE IF Mode = "released" /\ Overdue(q) THEN Expire(q)
    ELSE IF q.closeCode /= "none" \/ q.retired THEN q
    ELSE [q EXCEPT !.stage = "open_queue", !.reqOp = "unsubmitted", !.advanced = TRUE]

ReloadProgressBody(q) ==
    IF ~f.reloadEnds THEN q
    ELSE LET r == FinishHeld(q) IN IF f.chained THEN ReloadCloses(r) ELSE r

\* connections_at: P2 closed by the sweep before P1's visit (released: P2's
\* deadline also due at Step 0's place), P1's due entry judged by
\* peer_deadline_check (released; repaired only when Step 0 missed it), and
\* pump_will_connects.
ConnsBody(q) ==
    LET a == IF f.p2At = "conns" \/ (Mode = "released" /\ f.p2At = "step0") THEN Drain(q) ELSE q
        b == IF (Mode = "released" \/ (f.headOther /\ Mutation = "heap_stops_at_head"))
                /\ Overdue(a)
             THEN Expire(a) ELSE a
    IN Pump(b)

\* Pass 1 of the top-of-turn expiry (expire_taken_connect): no close and no
\* drain. Withdrawable: withdrawn and busy offered (its close deferred to
\* pass 2 when the offer fails); otherwise the hold released, the waiter
\* and an unsubmitted local open removed (correction 1), connect_deadline
\* latched and the close deferred. Mutation heap_stops_at_head: the pop of
\* due CONNECT entries stops at an earlier due entry of another kind.
Latch(q) ==
    IF ~Overdue(q) \/ (f.headOther /\ Mutation = "heap_stops_at_head") THEN q
    ELSE IF Withdrawable(q)
    THEN IF f.enqFull
         THEN [q EXCEPT !.stage = "none", !.waiter = FALSE, !.reqOp = "none",
                        !.closeCode = "server_busy", !.needClose = TRUE]
         ELSE Busy(q, Mutation /= "busy_unscheduled")
    ELSE LET keep == Mutation = "keep_will_waiter" /\ q.stage \in {"will_wait", "open_queue"} IN
         [q EXCEPT !.closeCode = "connect_deadline", !.needClose = TRUE,
                   !.stage = IF q.stage \in LocalStages /\ ~keep THEN "none" ELSE q.stage,
                   !.reqOp = IF q.stage \in LocalStages /\ ~keep THEN "none" ELSE q.reqOp,
                   !.waiter = q.waiter /\ keep]

\* Released, and the repaired order before a step is ready.
InCodeOrder(s) ==
    \E k \in 1..Len(Steps) : Steps[k] = s /\ done = {Steps[j] : j \in 1..(k - 1)}

Ready(s) ==
    /\ s \in StepSet
    /\ s \notin done
    /\ IF Mode = "released" \/ (Shutdown /\ Mutation = "shutdown_unbatched")
       THEN InCodeOrder(s)
       ELSE /\ s0 = "done"
            /\ Shutdown => (s = "sdclose" \/ "sdclose" \in done)

\* The top of turn_from, pass 1. Mutation one_pass: P2, also overdue, is
\* closed (its drain nested) before P1 is classified.
Step0Pass1 ==
    /\ ~Shutdown
    /\ s0 = "todo"
    /\ p' = IF Mutation = "one_pass" /\ f.p2At = "step0" THEN Latch(Drain(p)) ELSE Latch(p)
    /\ s0' = "pass1"
    /\ UNCHANGED <<f, done>>

\* Pass 2: the deferred closes, P2's first (its TLS close re-enters drain).
Step0Pass2 ==
    /\ s0 = "pass1"
    /\ p' = LET q == IF f.p2At = "step0" /\ Mutation /= "one_pass" THEN Drain(p) ELSE p IN
            IF q.needClose THEN Close(q, q.closeCode) ELSE q
    /\ s0' = "done"
    /\ UNCHANGED <<f, done>>

\* shutdown_sessions, repaired: every due peer classified before the first
\* close (correction 3).
ShutdownClassify ==
    /\ Shutdown
    /\ s0 = "todo"
    /\ p' = Latch(p)
    /\ s0' = "done"
    /\ UNCHANGED <<f, done>>

\* shutdown_sessions: close_decided(g, "shutdown") on every peer in
\* generation order. Repaired: a peer already decided keeps its decision
\* (a queued busy flushes; a latched close is run with its code).
SdP1(q) ==
    IF q.retired THEN q
    ELSE IF q.needClose THEN Close(q, q.closeCode)
    ELSE IF q.closeCode /= "none" /\ Mode = "repaired" /\ Mutation /= "shutdown_unbatched" THEN q
    ELSE Close(q, "shutdown")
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
ShutdownClose ==
    /\ Ready("sdclose")
    /\ p' = IF f.p1Lower THEN SdP2(SdP1(p)) ELSE SdP1(SdP2(p))
    /\ done' = done \cup {"sdclose"}
    /\ UNCHANGED <<f, s0>>

TurnDone == done = StepSet /\ s0 \in {"none", "done"}

\* The turn has ended: nothing more happens in it.
TurnEnded == TurnDone /\ UNCHANGED vars

Next ==
    \/ Step0Pass1 \/ Step0Pass2 \/ ShutdownClassify
    \/ Writer \/ Auth \/ ReloadAsk \/ DispatchFirst \/ ReloadProgress
    \/ Conns \/ DrainStep \/ DispatchSecond \/ ShutdownClose
    \/ TurnEnded

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties.                                                             *)

TypeOK ==
    /\ p.stage \in (AllStages \ {"refusal_queued", "connack_queued", "retiring"})
                   \cup {"none", "result_input"}
    /\ p.wire \in {"none", "busy", "connack", "refusal_97"}
    /\ p.closeCode \in {"none", "server_busy", "connect_deadline", "policy_reload",
                        "session_refused", "shutdown", "input_ended"}
    /\ p.reqOp \in {"none", "unsubmitted", "submitted"}
    /\ done \subseteq StepSet
    /\ s0 \in {"none", "todo", "pass1", "done"}

\* The store committed P1's open.
Committed ==
    \/ f.initStage \in {"opened_outbox", "connack_outbox"}
    \/ f.initStage \in {"open_owner", "result_input"} /\ f.result = "commit"

\* The runtime still owes, or has queued, the reconciliation of a committed
\* open: a seal or queued DetachSession / EndSessionWill once the peer left
\* the table; its kept request or installed session while it retires.
Tracked(q) ==
    \/ q.finished /\ (q.sealed \/ q.reconcileQueued)
    \/ ~q.finished /\ (q.reqOp = "submitted" \/ q.installed)

Lost == Committed /\ p.retired /\ ~Tracked(p)

\* The table: busy and server_busy (silent server_busy when the offer
\* fails) for a withdrawable attempt with no takeover begun; silence and
\* connect_deadline otherwise; an answer already queued keeps its outcome
\* (a success CONNACK may still be revoked by a reload, and is closed by a
\* shutdown); nothing committed is left unreconciled.
Expected ==
    LET st == f.initStage IN
    IF st \in {"auth_wait", "auth_verdict"} \/ (st \in LocalStages /\ ~f.takeover)
    THEN <<IF f.enqFull THEN "none" ELSE "busy", "server_busy", FALSE>>
    ELSE IF st = "refusal_queued" THEN <<"busy", "server_busy", FALSE>>
    ELSE IF st = "connack_queued"
    THEN (IF f.reloadAffects THEN <<"none", "policy_reload", FALSE>>
          ELSE IF Shutdown THEN <<"none", "shutdown", FALSE>>
          ELSE <<"connack", "none", FALSE>>)
    ELSE IF st = "retiring" THEN <<"none", InitP(f).closeCode, FALSE>>
    ELSE <<"none", "connect_deadline", FALSE>>

\* 1. Whatever the order of the steps, the turn ends in the table's cell.
TurnOrderIndependence == TurnDone => <<p.wire, p.closeCode, Lost>> = Expected

\* 2. A busy or refusal already offered to the output, before any CONNACK
\* of success, is not cancelled in the turn.
NoCancelledPreConnackFlush == (p.preQueued /\ ~p.connected) => p.wire /= "none"

\* 3. A committed open whose peer is closed keeps its close obligation.
CloseIntentPreservedOnLateOpened == ~Lost

\* 4. Past the budget nothing advances P1: no admission, open, barrier,
\* takeover, CONNACK or refusal frame (beyond the expiry's own busy).
NoPostBudgetAdvance == ~p.advanced

\* 5. session_changed never re-enters drain_inputs.
NoDrainInsideSessionChanged == ~p.drainedInChange

\* A busy offered to the output has its peer in pending_peers: its flush,
\* and the close-flush fallback, are armed when the turn settles.
BusyFlushScheduled == p.wire = "busy" => p.armed

\* After Step 0, no CONNECT due at the turn's clock is still unexpired.
Step0Complete == s0 = "done" => ~Overdue(p)

=============================================================================
