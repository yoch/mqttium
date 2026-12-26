--------------------------- MODULE MLifecycleBatch ---------------------------
EXTENDS Integers, FiniteSets

(*
 * Session lifecycle operations of disjoint entities batched into one store
 * group (decision records 0069 and 0030), extending MSessionOpenBatch from
 * opens to every lifecycle operation: opens (fresh, resume, expiry on
 * disconnect), detachments, closes, Will ends and expiries.
 *
 * Design = "released": the owner's global exclusion. A batch-safe open (a
 * fresh open or a non-destructive resume, none with a close follow-up) may
 * join other batch-safe opens; every other operation waits until no flight
 * is live, and blocks every newcomer while it is live.
 *
 * Design = "batched": any operation joins the live flights when its entities
 * are disjoint from theirs (client, hence session and connection; and no
 * fenced end of its client), when a fresh open fits the owner's sessions
 * counting the fresh opens in flight (an uncommitted expiry or close frees
 * nothing), and when the fenced ends plus the live operations that may leave
 * one fit their bound. Live takeovers, destructive clean starts and expired
 * replacements (XOpen) are no exception. The owner merges the route revision
 * of an answer by its maximum and checks an answer's revision against the
 * revision it held when the operation was submitted.
 *
 * Every session here has subscriptions: its end, or its replacement, changes
 * the routes (Changes). Only such an operation excludes a message or a
 * subscription change that goes to the store; an open or a detachment starts
 * beside them (models/lifecycle-gate).
 *
 * The store (the writer's group) takes the submitted operations in lane
 * order, a prefix at a time, and decides each member in order inside one
 * transaction (a member sees the earlier members). With Faults, any members
 * fail alone (rolled back to their savepoint, answered undecided), the whole
 * group may fail (every member), and the answers of committed members may be
 * lost. The owner applies the answers it has in any order. A flight whose
 * answer did not come is resolved by the store after it: from its receipt, or
 * fenced and refused. A fenced end is kept and issued again later.
 *
 * Mutation (each removes one safeguard of the batched design):
 * - "none"
 * - "NoDisjointness"       : entity disjointness dropped
 * - "ExpiryCountsFree"     : the capacity check counts an uncommitted expiry
 *                            or close as a free slot
 * - "OverwriteRevision"    : the route revision overwritten, not merged by max
 * - "NoFencedBound"        : the fenced-ends bound ignores the live ends
 * - "ReplacementNotCounted": it ignores the live opens that replace a session
 * - "CurrentRevisionCheck" : an answer's revision checked against the owner's
 *                            current revision (the released check)
 * - "FollowupNotHeld"      : the close that follows an open goes to the store
 *                            beside a subscription change
 *
 * SpecProgress: the bounded-progress question. Due expiries are queued; each
 * runtime pass offers up to ExpiryPerPass of them first (the static input
 * priority), then the open of an unrelated fresh client. OpenServedWithin:
 * the open's group commit comes within Bound group commits.
 *
 * The rule constants and the code that implements each (record 0069):
 * - BarrierOnRoute       : the drain barrier while a PUBLISH, SUBSCRIBE,
 *                          UNSUBSCRIBE or a Will is deferred: no operation
 *                          that changes the routes joins the live ones
 *                          (Runtime::route_admission_deferred);
 * - OpenReserve          : the places kept for opens
 *                          (LIFECYCLE_OPEN_RESERVE);
 * - ExpiryPerPass        : expiries offered per pass
 *                          (SESSION_EXPIRY_PER_TURN).
 * - WholeGroup           : a group formed with no flight live takes all that
 *                          fits, the barrier raised or not
 *                          (LifecycleQueue::decide);
 * StoreFull: messages wait for a place in the store, not for the lifecycle:
 * when one goes, another waits at once. The barrier never falls.
 * Not shipped, kept as a named alternative: BarrierOnOpen (a waiting open
 * raises the barrier).
 *)

CONSTANTS
    MaxClients,
    Capacity,
    MaxConcurrent,
    MaxFenced,
    MaxOps,
    Faults,
    Design,
    Mutation,
    ExpiryPerPass,
    Bound,
    WithOpen,
    WithPublication,
    PubBound,
    BarrierOnRoute,
    BarrierOnOpen,
    OpenReserve,
    WholeGroup,
    StoreFull

VARIABLES
    sstat, sod, srev,       \* the store: each client's session, expiry on disconnect, route revision
    ostat, ood, orev,       \* the owner's view of the same
    due,                    \* a detached session whose expiry deadline passed
    flights,                \* the owner's live lifecycle flights
    fenced,                 \* fenced ends kept to be issued again
    next_op,
    sub_pending, sub_done,  \* one subscription change (route quiescence)
    queue, open_state, waits, \* SpecProgress only
    pub_state, pub_waits,   \* SpecProgress: one held PUBLISH
    open_waiting,           \* an open refused and waiting
    mixed_group, followup_grouped, revs_out_of_order,
    unexpected_refusal, contradiction, rev_regressed

store_vars == << sstat, sod, srev >>
owner_vars == << ostat, ood, orev, due >>
progress_vars == << queue, open_state, waits, pub_state, pub_waits,
                   open_waiting >>
witnesses == << mixed_group, followup_grouped, revs_out_of_order,
                unexpected_refusal, contradiction, rev_regressed >>
vars == << sstat, sod, srev, ostat, ood, orev, due, flights, fenced, next_op,
           sub_pending, sub_done, queue, open_state, waits,
           pub_state, pub_waits, open_waiting,
           mixed_group, followup_grouped, revs_out_of_order,
           unexpected_refusal, contradiction, rev_regressed >>

Clients == 1..MaxClients
Ops == 1..(3 * MaxOps + 1)
Status == {"none", "attached", "detached"}
Kinds == {"Open", "XOpen", "Detach", "Close", "EndWill", "Expire"}
EndKinds == {"Detach", "Close", "EndWill", "Expire"}
OpenKinds == {"Open", "XOpen"}

\* Whether an operation changes the routes. Released, all of them count.
Changes(kind) == Design = "released" \/ kind \notin {"Open", "Detach"}

Max(a, b) == IF a >= b THEN a ELSE b

FlightRecord == [
    op : Ops,
    client : Clients,
    kind : Kinds,
    creates : BOOLEAN,      \* a fresh open: takes a new session slot
    at_cap : BOOLEAN,       \* a fresh open admitted alone at capacity
    od : BOOLEAN,           \* an open with expiry on disconnect and no Will
    closed : BOOLEAN,       \* its transport closed during the flight
    followup : BOOLEAN,     \* the close follow-up of such an open
    stage : {"Submitted", "Committed", "Refused", "Indeterminate"},
    durable : {"none", "committed", "refused", "fenced"},
    sent : BOOLEAN,         \* taken by the writer in a group
    rolled_back : BOOLEAN,
    result : Status,        \* the client's session once committed
    rev : Nat,              \* the store's route revision its answer carries
    rev_sub : Nat           \* the owner's route revision at submission
]

SessionsOf(stat) == { c \in Clients : stat[c] # "none" }

InitCommon ==
    /\ flights = {}
    /\ fenced = {}
    /\ next_op = 1
    /\ srev = 0
    /\ orev = 0
    /\ sub_pending = FALSE
    /\ sub_done = FALSE
    /\ mixed_group = FALSE
    /\ followup_grouped = FALSE
    /\ revs_out_of_order = FALSE
    /\ unexpected_refusal = FALSE
    /\ contradiction = FALSE
    /\ rev_regressed = FALSE

Init ==
    /\ InitCommon
    /\ sstat = [c \in Clients |-> "none"]
    /\ ostat = [c \in Clients |-> "none"]
    /\ sod = [c \in Clients |-> FALSE]
    /\ ood = [c \in Clients |-> FALSE]
    /\ due = [c \in Clients |-> FALSE]
    /\ queue = {}
    /\ open_state = "served"
    /\ waits = 0
    /\ pub_state = "served"
    /\ pub_waits = 0
    /\ open_waiting = FALSE

\* SpecProgress: every client but the last holds a detached session whose
\* expiry is due and queued; the last is a fresh client whose open waits.
InitProgress ==
    /\ InitCommon
    /\ sstat = [c \in Clients |-> IF c < MaxClients THEN "detached" ELSE "none"]
    /\ ostat = sstat
    /\ sod = [c \in Clients |-> FALSE]
    /\ ood = sod
    /\ due = [c \in Clients |-> c < MaxClients]
    /\ queue = 1..(MaxClients - 1)
    /\ open_state = IF WithOpen THEN "waiting" ELSE "served"
    /\ waits = 0
    /\ pub_state = IF WithPublication THEN "absent" ELSE "served"
    /\ pub_waits = 0
    /\ open_waiting = FALSE

TypeOK ==
    /\ sstat \in [Clients -> Status]
    /\ ostat \in [Clients -> Status]
    /\ sod \in [Clients -> BOOLEAN]
    /\ ood \in [Clients -> BOOLEAN]
    /\ due \in [Clients -> BOOLEAN]
    /\ srev \in Nat /\ orev \in Nat
    /\ flights \subseteq FlightRecord
    /\ fenced \subseteq [client : Clients, kind : EndKinds]
    /\ next_op \in 1..(3 * MaxOps + 1)
    /\ sub_pending \in BOOLEAN /\ sub_done \in BOOLEAN
    /\ queue \subseteq Clients
    /\ open_state \in {"waiting", "admitted", "served"}
    /\ waits \in Nat
    /\ pub_state \in {"absent", "waiting", "served"}
    /\ pub_waits \in Nat
    /\ open_waiting \in BOOLEAN

(* ---------------------------- admission ---------------------------- *)

\* An operation that may leave a fenced end: an end, or an open whose close
\* follow-up may be one (the follow-up joins without a new admission): that of
\* the session it opened, or, refused, that of the session it replaces.
MayFence(kind, od) ==
    \/ kind \in EndKinds
    \/ kind = "XOpen" /\ Mutation # "ReplacementNotCounted"
    \/ kind = "Open" /\ od

\* Released: a batch-safe open is a fresh open or a non-destructive resume
\* that cannot need a close follow-up.
BatchSafe(kind, od) == kind = "Open" /\ ~od

Removes(f) == f.kind \in {"Close", "Expire", "EndWill"}

NoChangeIn(fl) == \A f \in fl : ~Changes(f.kind)

\* The drain barrier is raised (Owner::set_lifecycle_barrier, set by the
\* runtime before each lifecycle step): while a route admission waits for
\* the lifecycle (the held PUBLISH, or a Will, which waits as one does:
\* Runtime::route_admission_deferred).
BarrierRaised == BarrierOnRoute /\ pub_state = "waiting"

\* Whether an operation of client c joins the flights fl, the barrier
\* raised or not.
Joins(fl, c, kind, creates, od, barrier) ==
    LET pending_fresh == Cardinality({ f \in fl : f.creates })
        pending_ends == Cardinality({ f \in fl : MayFence(f.kind, f.od) })
        pending_removals == Cardinality({ f \in fl : Removes(f) })
        owned == Cardinality(SessionsOf(ostat))
        fits == IF Mutation = "ExpiryCountsFree"
                THEN owned - pending_removals + pending_fresh < Capacity
                ELSE owned + pending_fresh < Capacity
        no_fenced_end == \A e \in fenced : e.client # c
        fenced_room ==
            IF MayFence(kind, od) /\ Design = "batched" /\ Mutation # "NoFencedBound"
            THEN Cardinality(fenced) + pending_ends < MaxFenced
            ELSE Cardinality(fenced) < MaxFenced
    IN
    /\ ~(sub_pending /\ Changes(kind))
    /\ no_fenced_end
    /\ fenced_room
    /\ IF Design = "released" THEN
          \/ fl = {}
          \/ /\ BatchSafe(kind, od)
             /\ \A f \in fl : BatchSafe(f.kind, f.od)
             /\ Cardinality(fl) < MaxConcurrent
             /\ \A f \in fl : f.client # c
             /\ (~creates \/ owned + pending_fresh < Capacity)
       ELSE
          \/ fl = {}
          \/ /\ Cardinality(fl) < MaxConcurrent
             /\ (Mutation = "NoDisjointness" \/ \A f \in fl : f.client # c)
             /\ (~creates \/ fits)
             \* The drain barrier (BarrierRaised): nothing that changes the
             \* routes joins. With BarrierOnOpen while an open waits, nothing
             \* but that open joins a live lifecycle: it empties.
             /\ ~(barrier /\ Changes(kind))
             /\ (kind \in OpenKinds \/ ~(BarrierOnOpen /\ open_waiting))
             \* The places reserved for opens: operations other than opens
             \* take at most MaxConcurrent - OpenReserve of them.
             /\ (kind \in OpenKinds
                 \/ Cardinality({ f \in fl : f.kind \notin OpenKinds })
                        < MaxConcurrent - OpenReserve)

CanJoin(fl, c, kind, creates, od) == Joins(fl, c, kind, creates, od, BarrierRaised)

NewFlight(c, kind, creates, at_cap, od, followup, op) == [
    op |-> op, client |-> c, kind |-> kind, creates |-> creates,
    at_cap |-> at_cap, od |-> od, closed |-> FALSE, followup |-> followup,
    stage |-> "Submitted", durable |-> "none", sent |-> FALSE,
    rolled_back |-> FALSE, result |-> "none", rev |-> 0, rev_sub |-> orev
]

\* What the owner may submit for client c, as <<kind, creates, od>>.
Candidates(c) ==
    (IF ostat[c] = "none" THEN {<<"Open", TRUE, FALSE>>, <<"Open", TRUE, TRUE>>} ELSE {})
    \cup (IF ostat[c] = "detached" /\ ~due[c] THEN {<<"Open", FALSE, FALSE>>} ELSE {})
    \cup (IF ostat[c] # "none" THEN {<<"XOpen", FALSE, FALSE>>} ELSE {})
    \cup (IF ostat[c] = "attached" THEN
            {<<"Close", FALSE, FALSE>>, <<"EndWill", FALSE, FALSE>>}
            \cup (IF ~ood[c] THEN {<<"Detach", FALSE, FALSE>>} ELSE {})
          ELSE {})
    \cup (IF ostat[c] = "detached" /\ due[c] THEN {<<"Expire", FALSE, FALSE>>} ELSE {})

SubmitOf(c, cand) ==
    LET kind == cand[1]
        creates == cand[2]
        od == cand[3]
        at_cap == creates /\ Cardinality(SessionsOf(ostat)) >= Capacity
    IN
    /\ next_op <= MaxOps
    /\ CanJoin(flights, c, kind, creates, od)
    /\ flights' = flights \cup {NewFlight(c, kind, creates, at_cap, od, FALSE, next_op)}
    /\ next_op' = next_op + 1
    /\ UNCHANGED << store_vars, owner_vars, fenced, sub_pending, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

Submit == \E c \in Clients : \E cand \in Candidates(c) : SubmitOf(c, cand)

\* The expiry deadline of a detached session passes.
BecomeDueOf(c) ==
    /\ ostat[c] = "detached"
    /\ ~due[c]
    /\ due' = [due EXCEPT ![c] = TRUE]
    /\ UNCHANGED << store_vars, ostat, ood, orev, flights, fenced, next_op,
                    sub_pending, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

BecomeDue == \E c \in Clients : BecomeDueOf(c)

\* The transport of an open with expiry on disconnect closes during its
\* flight (Owner::plan_session_transport_closed).
TransportCloseOf(f) ==
    /\ f \in flights
    /\ f.kind = "Open" /\ f.od /\ ~f.closed
    /\ f.stage \in {"Submitted", "Indeterminate"}
    /\ flights' = (flights \ {f}) \cup {[f EXCEPT !.closed = TRUE]}
    /\ UNCHANGED << store_vars, owner_vars, fenced, next_op, sub_pending, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

TransportClose == \E f \in flights : TransportCloseOf(f)

(* ------------------------------ store ------------------------------ *)

\* One member decided by the store, given the state the earlier members left:
\* <<durable, result, store state after>>.
Decide(f, st) ==
    LET c == f.client
        s == st.stat[c]
        n == Cardinality(SessionsOf(st.stat))
        commit(res, od, bump) ==
            <<"committed", res,
              [stat |-> [st.stat EXCEPT ![c] = res],
               od |-> [st.od EXCEPT ![c] = od],
               rev |-> IF bump THEN st.rev + 1 ELSE st.rev]>>
        refuse == <<"refused", "none", st>>
    IN
    CASE f.kind = "Open" /\ f.creates ->
            IF s = "none" /\ n < Capacity THEN commit("attached", f.od, FALSE) ELSE refuse
      [] f.kind = "Open" ->
            IF s = "detached" THEN commit("attached", FALSE, FALSE) ELSE refuse
      [] f.kind = "XOpen" ->
            IF s # "none" \/ n < Capacity THEN commit("attached", FALSE, TRUE) ELSE refuse
      [] f.kind = "Detach" ->
            IF s = "attached" THEN commit("detached", st.od[c], FALSE) ELSE refuse
      [] f.kind = "EndWill" ->
            IF s = "attached"
            THEN IF st.od[c] THEN commit("none", FALSE, TRUE)
                 ELSE commit("detached", FALSE, FALSE)
            ELSE refuse
      [] f.kind = "Close" ->
            IF s = "attached" THEN commit("none", FALSE, TRUE) ELSE refuse
      [] f.kind = "Expire" ->
            IF s = "detached" THEN commit("none", FALSE, TRUE) ELSE refuse

MinOp(S) == CHOOSE f \in S : \A g \in S : f.op <= g.op

\* The members of a group decided in lane order; a failed member is rolled
\* back to its savepoint and leaves nothing. Returns <<decided flights, st>>.
RECURSIVE Run(_, _, _, _)
Run(S, failed, answered, st) ==
    IF S = {} THEN << {}, st >>
    ELSE
        LET f == MinOp(S)
            d == Decide(f, st)
            g == IF f \in failed
                 THEN [f EXCEPT !.sent = TRUE, !.rolled_back = TRUE]
                 ELSE [f EXCEPT !.sent = TRUE, !.durable = d[1], !.result = d[2],
                                !.rev = d[3].rev,
                                !.stage = IF f \in answered
                                          THEN IF d[1] = "committed" THEN "Committed" ELSE "Refused"
                                          ELSE f.stage]
            next == IF f \in failed THEN st ELSE d[3]
            rest == Run(S \ {f}, failed, answered, next)
        IN << rest[1] \cup {g}, rest[2] >>

\* A close follow-up joins without an admission: its command stays with the
\* owner while a subscription change is with the store (Owner::command_waits).
Held(f) == Mutation # "FollowupNotHeld" /\ sub_pending /\ Changes(f.kind)

Eligible == { f \in flights : ~f.sent /\ f.durable = "none" /\ ~Held(f) }

\* A group commit of the prefix of the lane up to operation k. Without
\* Faults, nothing fails and every answer arrives.
CommitGroup(k, failed, answered) ==
    LET batch == { f \in Eligible : f.op <= k }
        res == Run(batch, failed, answered,
                   [stat |-> sstat, od |-> sod, rev |-> srev])
        decided == res[1]
        st == res[2]
        committed == { f \in decided : f.durable = "committed" }
        unexpected == \E f \in decided :
                         f.kind = "Open" /\ f.creates /\ ~f.at_cap
                         /\ f.durable = "refused" /\ sstat[f.client] = "none"
        ends_kinds == { f.kind : f \in committed }
    IN
    /\ batch # {}
    /\ failed \subseteq batch /\ answered \subseteq batch
    /\ flights' = (flights \ batch) \cup decided
    /\ sstat' = st.stat /\ sod' = st.od /\ srev' = st.rev
    /\ mixed_group' = (mixed_group \/ (Cardinality(ends_kinds) >= 2
                          /\ ends_kinds \cap EndKinds # {}))
    /\ followup_grouped' = (followup_grouped \/
                            ((\E f \in committed : f.followup) /\ Cardinality(committed) >= 2))
    /\ unexpected_refusal' = (unexpected_refusal \/ unexpected)
    /\ open_state' = IF \E f \in batch : f.client = MaxClients /\ f.kind = "Open"
                     THEN "served" ELSE open_state
    /\ waits' = IF open_state # "served" /\ ~(\E f \in batch : f.client = MaxClients)
                THEN waits + 1 ELSE waits
    /\ pub_waits' = IF pub_state = "waiting" THEN pub_waits + 1 ELSE pub_waits
    /\ UNCHANGED << owner_vars, fenced, next_op, sub_pending, sub_done, queue >>
    /\ UNCHANGED << pub_state, open_waiting >>
    /\ UNCHANGED << revs_out_of_order, contradiction, rev_regressed >>

GroupCommit ==
    \E k \in { f.op : f \in Eligible } :
        LET batch == { f \in Eligible : f.op <= k } IN
        \E failed \in (IF Faults THEN SUBSET batch ELSE {{}}) :
            \E answered \in (IF Faults THEN SUBSET batch ELSE {batch}) :
                CommitGroup(k, failed, answered)

(* ---------------------- resolution and answers ---------------------- *)

\* The owner's deadline of a flight no answer reached: it asks the store
\* (ResolveAndFence), behind the operation in the lane.
TimeoutAndResolveOf(f) ==
    /\ f \in flights
    /\ f.stage = "Submitted"
    /\ flights' = (flights \ {f}) \cup {[f EXCEPT !.stage = "Indeterminate"]}
    /\ UNCHANGED << store_vars, owner_vars, fenced, next_op, sub_pending, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

TimeoutAndResolve == \E f \in flights : TimeoutAndResolveOf(f)

\* The store answers from the receipt, or fences an operation it never
\* executed (a rolled-back member): it never executes later.
ResolveOf(f) ==
    /\ f \in flights
    /\ f.stage = "Indeterminate"
    /\ f.sent
    /\ LET d == IF f.durable = "none" THEN "fenced" ELSE f.durable IN
       flights' = (flights \ {f}) \cup
                  {[f EXCEPT !.durable = d,
                             !.stage = IF d = "committed" THEN "Committed" ELSE "Refused"]}
    /\ UNCHANGED << store_vars, owner_vars, fenced, next_op, sub_pending, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

Resolve == \E f \in flights : ResolveOf(f)

\* Whether an answer carries a route revision (an open or a close: Opened,
\* Closed); a detachment's does not.
CarriesRevision(f) == f.result # "detached"

\* The owner applies an answer, in any order (Owner::apply_session).
ApplyCore(f) ==
    /\ f \in flights
    /\ f.stage \in {"Committed", "Refused"}
    /\ LET c == f.client
           ok == f.stage = "Committed"
           carries == ok /\ CarriesRevision(f)
           merged == IF Design = "released" \/ Mutation = "OverwriteRevision"
                     THEN f.rev ELSE Max(orev, f.rev)
           new_rev == IF carries THEN merged ELSE orev
           checked == IF Design = "released" \/ Mutation = "CurrentRevisionCheck"
                      THEN f.rev >= orev ELSE f.rev >= f.rev_sub
           \* The transport of the open closed, or the refused open had closed
           \* that of a session that ends with it
           \* (Owner::followup_for_refused_takeover).
           close_followup ==
               \/ ok /\ f.kind = "Open" /\ f.od /\ f.closed
               \/ ~ok /\ f.kind = "XOpen" /\ ostat[c] = "attached" /\ ood[c]
           fence_end == f.durable = "fenced" /\ f.kind \in EndKinds
           fu == NewFlight(c, "Close", FALSE, FALSE, FALSE, TRUE, next_op)
       IN
       /\ ostat' = IF ok THEN [ostat EXCEPT ![c] = f.result] ELSE ostat
       /\ ood' = CASE ok /\ f.result = "none" -> [ood EXCEPT ![c] = FALSE]
                  [] ok /\ f.kind \in {"Open", "XOpen"} -> [ood EXCEPT ![c] = f.od]
                  [] OTHER -> ood
       /\ due' = IF ok THEN [due EXCEPT ![c] = FALSE] ELSE due
       /\ orev' = new_rev
       /\ contradiction' = (contradiction \/ (carries /\ ~checked))
       /\ rev_regressed' = (rev_regressed \/ new_rev < orev)
       /\ revs_out_of_order' = (revs_out_of_order \/ (carries /\ f.rev < orev))
       /\ IF close_followup
          THEN /\ flights' = (flights \ {f}) \cup {[fu EXCEPT !.rev_sub = new_rev]}
               /\ next_op' = next_op + 1
          ELSE /\ flights' = flights \ {f}
               /\ UNCHANGED next_op
       /\ fenced' = IF fence_end THEN fenced \cup {[client |-> c, kind |-> f.kind]} ELSE fenced
    /\ UNCHANGED << store_vars, sub_pending, sub_done >>
    /\ UNCHANGED << mixed_group, followup_grouped, unexpected_refusal >>

ApplyResultOf(f) == ApplyCore(f) /\ UNCHANGED progress_vars

ApplyResult == \E f \in flights : ApplyResultOf(f)

\* A fenced end leaves its place: issued again under a fresh operation if
\* the session is still as it was, otherwise no longer owed
\* (Owner::plan_session_deadline of a fenced end).
ReissueOf(e) ==
    /\ e \in fenced
    /\ LET c == e.client
           owed == IF e.kind = "Expire" THEN ostat[c] = "detached" /\ due[c]
                   ELSE ostat[c] = "attached"
           others == fenced \ {e}
           joins ==
               /\ ~(sub_pending /\ Changes(e.kind))
               /\ IF Design = "released" THEN flights = {}
                  ELSE /\ Cardinality(flights) < MaxConcurrent
                       /\ \A f \in flights : f.client # c
       IN
       IF owed
       THEN /\ next_op <= 2 * MaxOps
            /\ joins
            /\ fenced' = others
            /\ flights' = flights \cup {NewFlight(c, e.kind, FALSE, FALSE, FALSE, FALSE, next_op)}
            /\ next_op' = next_op + 1
       ELSE /\ fenced' = others
            /\ UNCHANGED << flights, next_op >>
    /\ UNCHANGED << store_vars, owner_vars, sub_pending, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

Reissue == \E e \in fenced : ReissueOf(e)

(* ----------------------- subscription change ----------------------- *)

\* A SUBSCRIBE waits while an operation that changes the routes is live, and
\* such an operation waits while it is pending. It advances the route revision.
SubscribeStart ==
    /\ ~sub_done /\ ~sub_pending /\ NoChangeIn(flights)
    /\ sub_pending' = TRUE
    /\ UNCHANGED << store_vars, owner_vars, flights, fenced, next_op, sub_done >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

SubscribeEnd ==
    /\ sub_pending
    /\ srev' = srev + 1
    /\ orev' = srev + 1
    /\ sub_pending' = FALSE
    /\ sub_done' = TRUE
    /\ UNCHANGED << sstat, sod, ostat, ood, due, flights, fenced, next_op >>
    /\ UNCHANGED progress_vars
    /\ UNCHANGED witnesses

Done ==
    /\ next_op > MaxOps
    /\ flights = {}
    /\ UNCHANGED vars

Next ==
    \/ Submit
    \/ BecomeDue
    \/ TransportClose
    \/ GroupCommit
    \/ TimeoutAndResolve
    \/ Resolve
    \/ ApplyResult
    \/ Reissue
    \/ SubscribeStart
    \/ SubscribeEnd
    \/ Done

Spec == Init /\ [][Next]_vars

(* --------------------------- progress --------------------------- *)

\* One runtime pass: queued expiries first, up to ExpiryPerPass, each while
\* the owner admits it, then the waiting open of the last client. The
\* runtime's selection is now the plan over its lifecycle queue: this order
\* is kept as an adversarial one.
RECURSIVE Offer(_, _, _, _, _)
Offer(k, q, fl, op, barrier) ==
    IF k = 0 \/ q = {} THEN << q, fl, op >>
    ELSE
        LET c == CHOOSE x \in q : \A y \in q : x <= y IN
        IF Joins(fl, c, "Expire", FALSE, FALSE, barrier)
        THEN Offer(k - 1, q \ {c},
                   fl \cup {NewFlight(c, "Expire", FALSE, FALSE, FALSE, FALSE, op)},
                   op + 1, barrier)
        ELSE << q, fl, op >>

Pass ==
    LET barrier == BarrierRaised /\ ~(WholeGroup /\ flights = {})
        r == Offer(ExpiryPerPass, queue, flights, next_op, barrier)
        o == MaxClients
        offered == open_state = "waiting"
        admit == offered /\ Joins(r[2], o, "Open", TRUE, FALSE, barrier)
    IN
    /\ (r[1] # queue \/ offered)
    /\ queue' = r[1]
    /\ flights' = IF admit THEN r[2] \cup {NewFlight(o, "Open", TRUE, FALSE, FALSE, FALSE, r[3])}
                  ELSE r[2]
    /\ next_op' = IF admit THEN r[3] + 1 ELSE r[3]
    /\ open_state' = IF admit THEN "admitted" ELSE open_state
    /\ open_waiting' = (offered /\ ~admit)
    /\ UNCHANGED << store_vars, owner_vars, fenced, sub_pending, sub_done, waits >>
    /\ UNCHANGED << pub_state, pub_waits >>
    /\ UNCHANGED witnesses

\* The held PUBLISH is tried when it arrives and again after each store
\* answer the owner applies (the deferred packets are retried first after a
\* result, Runtime::retry_deferred): it is admitted only with no change of the
\* routes live and no subscription change pending.
\* With StoreFull the next one waits as soon as it goes.
PublicationGoes(fl) == NoChangeIn(fl) /\ ~sub_pending
TryPublication(fl) ==
    pub_state' = IF PublicationGoes(fl) /\ ~StoreFull THEN "served" ELSE "waiting"

PublicationArrives ==
    /\ pub_state = "absent"
    /\ TryPublication(flights)
    /\ UNCHANGED << store_vars, owner_vars, flights, fenced, next_op, sub_pending, sub_done >>
    /\ UNCHANGED << queue, open_state, waits, pub_waits, open_waiting >>
    /\ UNCHANGED witnesses

ProgressApply ==
    \E f \in flights :
        /\ ApplyCore(f)
        /\ IF pub_state = "waiting" THEN TryPublication(flights')
           ELSE UNCHANGED pub_state
        /\ pub_waits' = IF StoreFull /\ pub_state = "waiting" /\ PublicationGoes(flights')
                        THEN 0 ELSE pub_waits
        /\ UNCHANGED << queue, open_state, waits, open_waiting >>

ProgressDone ==
    /\ queue = {} /\ open_state = "served" /\ flights = {}
    /\ (StoreFull \/ pub_state # "waiting")
    /\ UNCHANGED vars

ProgressNext ==
    \/ Pass
    \/ PublicationArrives
    \/ GroupCommit
    \/ ProgressApply
    \/ ProgressDone

SpecProgress == InitProgress /\ [][ProgressNext]_vars

(* --------------------------- invariants --------------------------- *)

CapacityRespected ==
    /\ Cardinality(SessionsOf(sstat)) <= Capacity
    /\ Cardinality(SessionsOf(ostat)) <= Capacity

AtMostOneFlightPerClient ==
    \A f1, f2 \in flights : (f1 # f2) => (f1.client # f2.client)

\* The released design only.
ExclusiveAlone ==
    (\E f \in flights : f.kind = "XOpen") => Cardinality(flights) = 1

\* An end's session is never touched by another operation while its fenced
\* end waits.
NoFlightBesideItsFencedEnd ==
    \A f \in flights : \A e \in fenced : f.client # e.client

OwnerStoreConsistentWhenIdle ==
    (flights = {}) => (ostat = sstat /\ ood = sod /\ orev = srev)

KnowledgeMatchesDecision ==
    \A f \in flights :
        /\ (f.stage = "Committed" => f.durable = "committed")
        /\ (f.stage = "Refused" => f.durable \in {"refused", "fenced"})

NoUnexpectedBatchRefusal == ~unexpected_refusal

RouteRevisionMonotonic == ~rev_regressed /\ orev <= srev

\* The owner's check of an answer's revision never refuses a true answer
\* (it would be CoreFault::ContradictoryOutcome).
NoContradictoryOutcome == ~contradiction

FencedEndsBounded == Cardinality(fenced) <= MaxFenced

\* A close follow-up may be live, but the store does not have it.
RouteQuiescence ==
    sub_pending =>
        \A f \in flights : Changes(f.kind) => f.followup /\ ~f.sent

\* Bounded progress: the open of the unrelated client is in a group commit
\* within Bound group commits.
OpenServedWithin == waits <= Bound

\* Bounded progress: the held publication is admitted within PubBound group
\* commits.
PublicationServedWithin == pub_waits <= PubBound

\* Reachability witnesses (violated where they must be reachable).
NeverMixedLifecycleGroup == ~mixed_group
NeverFollowupGrouped == ~followup_grouped
NeverReplacementBesideAnother ==
    \A f \in flights : f.kind = "XOpen" => Cardinality(flights) = 1
NeverBesideASubscription == sub_pending => flights = {}
NeverRevisionsOutOfOrder == ~revs_out_of_order

=============================================================================
