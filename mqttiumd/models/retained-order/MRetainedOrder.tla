------------------------- MODULE MRetainedOrder -------------------------
(***************************************************************************)
(* MRetainedOrder: the retained QoS 0 messages in flight between the       *)
(* owner and the store, as one ordered list instead of one slot            *)
(* (proposed; `pubsub.retained` of crates/mqttiumd-core/src/owner/         *)
(* pubsub.rs holds one command today, record 0071 section 4).              *)
(*                                                                         *)
(*   Admit      a message enters at the end of the list and its command    *)
(*              goes to the writer's lane; it waits for no other           *)
(*   Serve      the writer commits the front of its lane as one group: it  *)
(*              commits, fails, or commits and says so to nobody           *)
(*   Deliver    the owner takes one answer                                 *)
(*   Timeout    a command without an answer is held for unknown            *)
(*   Resolve    its operation is found committed, or fenced for good       *)
(*   Drop       a fenced command whose topic has a later committed one     *)
(*   Reissue    a fenced command goes to the writer again, in its place    *)
(*                                                                         *)
(* The list is closed, and nothing enters it, while a command in it is     *)
(* unknown or fenced, and from the reading of a retained Will to the       *)
(* answer of its publication. The flow of messages never ends: positions   *)
(* are used again once a command has left.                                 *)
(*                                                                         *)
(* One client reads topic 1. Connected, it gets each message at once, by   *)
(* the lane of its connection. Away, it is stored a copy (a row), written  *)
(* by the message's own command. Back, its lane stays closed until the     *)
(* rows are read and no command may store it another: `owed`, a count kept *)
(* beside the list, answers that without a search. A client that           *)
(* subscribes gets the stored value by its SUBSCRIBE; the commands of its  *)
(* topic then in flight note it, and a second issue goes to it too.        *)
(*                                                                         *)
(* A value read or stored is the position in the list of the command that  *)
(* carries it, 0 for the value stored by a command that has left the list  *)
(* or by the Will, STALE for any older one. Reading several rows, or       *)
(* several messages of the lane, is one step that ends on the last.        *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Room,      \* commands in the list
    Group,     \* commands of one commit
    MaxFaults, \* failures of the store and timeouts, in all
    Client,    \* "subscribes" or "returns"
    Mutation   \* "none" or the name of a model mutation

Mutations == {"none", "IgnoreNewer", "StaysOpen", "WillWaitsOpen", "SubscribeWaitsForAll",
              "ForgetSubscriber", "PassSubscribe", "ReissueAtOnce", "ForgetFenced"}
ASSUME /\ Room \in Nat \ {0} /\ Group \in Nat \ {0} /\ MaxFaults \in Nat
       /\ Client \in {"subscribes", "returns"} /\ Mutation \in Mutations

VARIABLES
    list,    \* the commands: topic, phase, issue, applied, stores a row, noted
    lane,    \* the writer's lane: <<position, issue>>, or <<0, 0>>, the SUBSCRIBE
    answers, \* the writer's answers: <<position, issue, committed>>
    stored,  \* per topic, the value the store holds
    faults,  \* failures so far
    sub,     \* the client
    subDone, \* its SUBSCRIBE is in the store
    owed,    \* commands that may still store it a row
    row,     \* the last row stored for it and not read
    queued,  \* the last message in its lane
    has,     \* the last value it read
    will,    \* the retained Will, on topic 1
    willDone, willRow \* it is in the store; it stores the client a row

flow == <<list, lane, answers, stored>>
client == <<sub, subDone, owed, row, queued, has>>
wills == <<will, willDone, willRow>>
vars == <<flow, faults, client, wills>>

Topics == {1, 2}
STALE == -1
NONE == -2
Pos == 1..Len(list)
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(a, b) == IF a < b THEN a ELSE b
Bit(b) == IF b THEN 1 ELSE 0

Open == {"flight", "unknown"}
Undecided == Open \cup {"fenced"}
OfClient(p) == list[p].t = 1

Init ==
    /\ list = <<>> /\ lane = <<>> /\ answers = <<>>
    /\ stored = [t \in Topics |-> 0]
    /\ faults = 0
    /\ sub = (IF Client = "returns" THEN "away" ELSE "want")
    /\ subDone = FALSE /\ owed = 0 /\ row = NONE /\ queued = NONE
    /\ has = (IF Client = "returns" THEN 0 ELSE STALE)
    /\ will = "none" /\ willDone = FALSE /\ willRow = FALSE

WillPending == will \in {"sent", "unknown"}
           \/ (will = "ready" /\ Mutation # "WillWaitsOpen")
AfterFailure == \E p \in Pos : list[p].ph \in {"unknown", "fenced"}
Closed == WillPending \/ (AfterFailure /\ Mutation # "StaysOpen")
\* A SUBSCRIBE without an answer: no publication is admitted meanwhile.
Subscribing == sub \in {"sent", "unknown"}

---------------------------------------------------------------------------
\* The list.

Admit(t) ==
    /\ Len(list) < Room /\ ~Closed /\ ~Subscribing
    /\ LET p == Len(list) + 1
           away == t = 1 /\ sub = "away"
       IN /\ list' = Append(list, [t |-> t, ph |-> "flight", issue |-> 1, in |-> FALSE,
                                   row |-> away, noted |-> FALSE])
          /\ lane' = Append(lane, <<p, 1>>)
          /\ owed' = owed + Bit(away)
          /\ queued' = IF t = 1 /\ sub = "in" THEN p ELSE queued
    /\ UNCHANGED <<answers, stored, faults, sub, subDone, row, has, wills>>

\* A command the store may still execute: its operation is not fenced.
Live(i) == i[1] = 0 \/ (list[i[1]].issue = i[2] /\ list[i[1]].ph \in Open)

\* The members of a group, in the order of the lane.
RECURSIVE Apply(_, _)
Apply(w, items) ==
    IF items = <<>> THEN w
    ELSE LET i == Head(items)
             p == i[1]
             next == IF p = 0 THEN [w EXCEPT !.subDone = TRUE, !.row = w.stored[1]]
                     ELSE [w EXCEPT !.list[p].in = TRUE, !.stored[list[p].t] = p,
                                    !.row = IF list[p].row THEN p ELSE w.row]
         IN Apply(next, Tail(items))

Serve(k, result) ==
    /\ k <= Len(lane)
    /\ result = "said" \/ faults < MaxFaults
    /\ LET items == SelectSeq(SubSeq(lane, 1, k), Live)
           w == Apply([list |-> list, stored |-> stored, subDone |-> subDone, row |-> row],
                      IF result = "failed" THEN <<>> ELSE items)
       IN /\ result = "said" \/ items # <<>>
          /\ list' = w.list /\ stored' = w.stored /\ subDone' = w.subDone /\ row' = w.row
          /\ answers' = answers \o [n \in 1..Len(items) |-> <<items[n][1], items[n][2],
                                                             result = "said">>]
    /\ lane' = SubSeq(lane, k + 1, Len(lane))
    /\ faults' = faults + Bit(result # "said")
    /\ UNCHANGED <<sub, owed, queued, has, wills>>

Decide(p, ph) ==
    /\ list' = [list EXCEPT ![p].ph = ph]
    /\ owed' = owed - Bit(list[p].row /\ ~(Mutation = "ForgetFenced" /\ list[p].issue > 1))

DeliverPublish ==
    /\ answers # <<>> /\ Head(answers)[1] # 0
    /\ LET p == Head(answers)[1]
           mine == list[p].issue = Head(answers)[2] /\ list[p].ph \in Open
       IN IF ~mine THEN UNCHANGED <<list, owed>>
          ELSE IF Head(answers)[3] THEN Decide(p, "done")
          ELSE list' = [list EXCEPT ![p].ph = "unknown"] /\ UNCHANGED owed
    /\ answers' = Tail(answers)
    /\ UNCHANGED <<lane, stored, faults, sub, subDone, row, queued, has, wills>>

Timeout(p) ==
    /\ list[p].ph = "flight" /\ faults < MaxFaults
    /\ list' = [list EXCEPT ![p].ph = "unknown"]
    /\ faults' = faults + 1
    /\ UNCHANGED <<lane, answers, stored, client, wills>>

\* `ResolveAndFence`: from now on the store never executes the operation it
\* has not found.
Resolve(p) ==
    /\ list[p].ph = "unknown"
    /\ IF list[p].in THEN Decide(p, "done")
       ELSE IF Mutation = "ForgetFenced" /\ list[p].issue = 1 THEN Decide(p, "fenced")
       ELSE list' = [list EXCEPT ![p].ph = "fenced"] /\ UNCHANGED owed
    /\ UNCHANGED <<lane, answers, stored, faults, sub, subDone, row, queued, has, wills>>

Newer(p) == \E q \in Pos : q > p /\ list[q].t = list[p].t /\ list[q].ph = "done"

Drop(p) ==
    /\ list[p].ph = "fenced" /\ Newer(p) /\ Mutation # "IgnoreNewer"
    /\ Decide(p, "dropped")
    /\ UNCHANGED <<lane, answers, stored, faults, sub, subDone, row, queued, has, wills>>

\* Once every command of the list has its answer, the fenced ones go again,
\* the oldest first.
Reissue(p) ==
    /\ list[p].ph = "fenced"
    /\ ~Newer(p) \/ Mutation = "IgnoreNewer"
    /\ \A q \in Pos : q > p => list[q].ph \notin Open \/ Mutation = "ReissueAtOnce"
    /\ \A q \in Pos : q < p => list[q].ph \notin {"unknown", "fenced"}
    /\ ~Subscribing \/ Mutation = "PassSubscribe"
    /\ LET issue == list[p].issue + 1 IN
       /\ list' = [list EXCEPT ![p].ph = "flight", ![p].issue = issue, ![p].noted = FALSE]
       /\ lane' = Append(lane, <<p, issue>>)
    /\ queued' = IF list[p].noted /\ sub # "want" /\ Mutation # "ForgetSubscriber"
                 THEN p ELSE queued
    /\ UNCHANGED <<answers, stored, faults, sub, subDone, owed, row, has, wills>>

\* A decided command leaves the list once nothing before it on its topic is
\* left. It is the oldest of its topic: a value older than it is STALE.
Leave(p) ==
    /\ list[p].ph \notin Undecided
    /\ \A q \in Pos : q < p => list[q].t # list[p].t
    /\ \A i \in 1..Len(lane) : lane[i][1] # p
    /\ \A i \in 1..Len(answers) : answers[i][1] # p
    /\ LET down(x) == IF x > p THEN x - 1 ELSE x
           current == stored[1] = p
           value(x) == IF x = p THEN (IF current THEN 0 ELSE STALE)
                       ELSE IF x = 0 /\ current THEN STALE ELSE down(x)
       IN /\ list' = SubSeq(list, 1, p - 1) \o SubSeq(list, p + 1, Len(list))
          /\ lane' = [i \in 1..Len(lane) |-> <<down(lane[i][1]), lane[i][2]>>]
          /\ answers' = [i \in 1..Len(answers) |-> <<down(answers[i][1]), answers[i][2],
                                                    answers[i][3]>>]
          /\ stored' = [t \in Topics |-> IF stored[t] = p THEN 0 ELSE down(stored[t])]
          /\ row' = value(row) /\ queued' = value(queued) /\ has' = value(has)
    /\ UNCHANGED <<faults, sub, subDone, owed, wills>>

---------------------------------------------------------------------------
\* The client.

Subscribe ==
    /\ sub = "want" /\ ~Closed
    /\ list = <<>> \/ Mutation # "SubscribeWaitsForAll"
    /\ sub' = "sent" /\ lane' = Append(lane, <<0, 0>>)
    /\ list' = [p \in Pos |-> [list[p] EXCEPT !.noted = OfClient(p)]]
    /\ UNCHANGED <<answers, stored, faults, subDone, owed, row, queued, has, wills>>

DeliverSubscribe ==
    /\ answers # <<>> /\ Head(answers)[1] = 0
    /\ sub' = IF Head(answers)[3] THEN "in" ELSE "unknown"
    /\ answers' = Tail(answers)
    /\ UNCHANGED <<list, lane, stored, faults, subDone, owed, row, queued, has, wills>>

\* A fenced SUBSCRIBE is refused to its client, which sends it again.
ResolveSubscribe ==
    /\ sub = "unknown"
    /\ sub' = IF subDone THEN "in" ELSE "want"
    /\ UNCHANGED <<flow, faults, subDone, owed, row, queued, has, wills>>

Return ==
    /\ sub = "away" /\ sub' = "in"
    /\ UNCHANGED <<flow, faults, subDone, owed, row, queued, has, wills>>

ReadRows ==
    /\ sub = "in" /\ row # NONE
    /\ has' = row /\ row' = NONE
    /\ UNCHANGED <<flow, faults, sub, subDone, owed, queued, wills>>

ReadLane ==
    /\ sub = "in" /\ queued # NONE /\ row = NONE /\ owed = 0
    /\ has' = queued /\ queued' = NONE
    /\ UNCHANGED <<flow, faults, sub, subDone, owed, row, wills>>

---------------------------------------------------------------------------
\* The retained Will of another client, at QoS 0.

WillReady ==
    /\ will = "none" /\ will' = "ready"
    /\ UNCHANGED <<flow, faults, client, willDone, willRow>>

WillSend ==
    /\ will = "ready" /\ list = <<>> /\ ~Subscribing
    /\ will' = "sent" /\ willRow' = (sub = "away") /\ owed' = owed + Bit(sub = "away")
    /\ UNCHANGED <<flow, faults, sub, subDone, row, queued, has, willDone>>

\* Its value replaces the one of topic 1; those who are connected get it
\* once its answer is known.
Older(x) == IF x = 0 THEN STALE ELSE x
WillServe(result) ==
    /\ will = "sent" /\ (result = "said" \/ faults < MaxFaults)
    /\ IF result = "failed" THEN UNCHANGED <<row, queued, has, willDone>>
       ELSE /\ willDone' = TRUE
            /\ row' = IF willRow THEN 0 ELSE Older(row)
            /\ queued' = IF result = "said" /\ sub = "in" /\ ~willRow THEN 0 ELSE Older(queued)
            /\ has' = Older(has)
    /\ will' = IF result = "said" THEN "done" ELSE "unknown"
    /\ owed' = owed - Bit(result = "said" /\ willRow)
    /\ faults' = faults + Bit(result # "said")
    /\ UNCHANGED <<flow, sub, subDone, willRow>>

ResolveWill ==
    /\ will = "unknown"
    /\ will' = IF willDone THEN "done" ELSE "later"
    /\ queued' = IF willDone /\ sub = "in" /\ ~willRow THEN 0 ELSE queued
    /\ owed' = owed - Bit(willRow)
    /\ UNCHANGED <<flow, faults, sub, subDone, row, has, willDone, willRow>>

\* Its retry deadline.
WillAgain ==
    /\ will = "later" /\ will' = "ready"
    /\ UNCHANGED <<flow, faults, client, willDone, willRow>>

---------------------------------------------------------------------------
AdmitAny == \E t \in Topics : Admit(t)
ServeAny == \E k \in 1..Group : \E r \in {"said", "failed", "unsaid"} : Serve(k, r)
TimeoutAny == \E p \in Pos : Timeout(p)
ResolveAny == \E p \in Pos : Resolve(p)
DropAny == \E p \in Pos : Drop(p)
ReissueAny == \E p \in Pos : Reissue(p)
LeaveAny == \E p \in Pos : Leave(p)
WillServeAny == \E r \in {"said", "failed", "unsaid"} : WillServe(r)

Next == \/ ServeAny \/ DeliverPublish \/ DeliverSubscribe \/ ResolveAny \/ DropAny
        \/ ReissueAny \/ LeaveAny \/ Subscribe \/ ResolveSubscribe \/ ReadRows \/ ReadLane
        \/ WillSend \/ WillServeAny \/ ResolveWill \/ WillAgain
        \/ AdmitAny \/ TimeoutAny \/ Return \/ WillReady

Spec == Init /\ [][Next]_vars
\* What the broker does by itself is fair. The messages, the Will, the return
\* of the client and the faults come when they want, or never.
FairSpec == /\ Spec
            /\ WF_vars(ServeAny) /\ WF_vars(DeliverPublish) /\ WF_vars(DeliverSubscribe)
            /\ WF_vars(ResolveAny) /\ WF_vars(DropAny) /\ WF_vars(ReissueAny)
            /\ WF_vars(LeaveAny) /\ WF_vars(Subscribe) /\ WF_vars(ResolveSubscribe)
            /\ WF_vars(ReadRows) /\ WF_vars(ReadLane) /\ WF_vars(WillSend)
            /\ WF_vars(WillServeAny) /\ WF_vars(ResolveWill) /\ WF_vars(WillAgain)

---------------------------------------------------------------------------
Value == -2..Room
TypeOK ==
    /\ Len(list) <= Room
    /\ \A p \in Pos : list[p] \in [t : Topics, ph : Undecided \cup {"done", "dropped"},
                                   issue : 1..(MaxFaults + 1), in : BOOLEAN, row : BOOLEAN,
                                   noted : BOOLEAN]
    /\ stored \in [Topics -> 0..Room] /\ faults \in 0..MaxFaults
    /\ sub \in {"want", "sent", "unknown", "in", "away"} /\ subDone \in BOOLEAN
    /\ owed \in 0..(Room + 1) /\ row \in Value /\ queued \in Value /\ has \in Value
    /\ will \in {"none", "ready", "sent", "unknown", "later", "done"}
    /\ willDone \in BOOLEAN /\ willRow \in BOOLEAN

\* Once the commands of a topic are decided, the store holds the last value
\* admitted on it.
LastValueStored ==
    \A t \in Topics : LET P == {p \in Pos : list[p].t = t} IN
        (P # {} /\ \A p \in P : list[p].ph \notin Undecided) => stored[t] = Max(P)

\* Once nothing is left on its way, the client has read the stored value
\* last.
ClientHasStoredValue ==
    (/\ sub = "in" /\ row = NONE /\ queued = NONE /\ will \notin {"sent", "unknown"}
     /\ \A p \in Pos : OfClient(p) => list[p].ph \notin Undecided)
    => has = stored[1]

\* The count answers the question of the search.
CountExact ==
    owed = Cardinality({p \in Pos : list[p].row /\ list[p].ph \in Undecided})
           + Bit(willRow /\ will \in {"sent", "unknown"})

WillIsPublished == (will = "ready") ~> (will = "done")
SubscribeIsAnswered == (sub = "want") ~> (sub = "in")
FailureIsDecided == AfterFailure ~> ~AfterFailure
LaneOpens == (sub = "in" /\ owed > 0) ~> (owed = 0)

---------------------------------------------------------------------------
\* Reached states.
NoWillBehindFlowWitness == ~(will = "ready" /\ Len(list) = Room)
NoSubscribeAfterFailureWitness == ~(sub = "want" /\ AfterFailure)
NoSubscribeInFlowWitness == ~(sub = "sent" /\ \E p \in Pos : list[p].ph = "flight" /\ OfClient(p))
NoDroppedWitness == ~(\E p \in Pos : list[p].ph = "dropped")
NoTwoSecondIssuesWitness ==
    ~(\E p, q \in Pos : /\ p < q /\ list[p].t = list[q].t /\ list[p].issue = 2
                        /\ list[q].issue = 2 /\ list[p].ph = "done" /\ list[q].ph = "done")
NoSecondIssueToSubscriberWitness ==
    ~(\E p \in Pos : queued = p /\ list[p].issue = 2 /\ sub = "in")
NoReturnBeforeSecondIssueWitness ==
    ~(sub = "in" /\ queued # NONE /\ \E p \in Pos : list[p].row /\ list[p].ph = "fenced")
=============================================================================
