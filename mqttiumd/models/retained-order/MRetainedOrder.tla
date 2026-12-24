------------------------- MODULE MRetainedOrder -------------------------
(***************************************************************************)
(* MRetainedOrder: the retained QoS 0 messages in flight between the       *)
(* owner and the store, one ordered list (`pubsub.retained` of             *)
(* crates/mqttiumd-core/src/owner/pubsub.rs, record 0071 section 4).       *)
(*                                                                         *)
(*   Admit      a message enters at the end of the list and its command    *)
(*              goes to the writer's lane; it waits for no other           *)
(*   Serve      the writer commits the front of its lane as one group: it  *)
(*              commits, fails, or commits and says so to nobody           *)
(*   Deliver    the owner takes one answer                                 *)
(*   Timeout    a command without an answer is held for unknown            *)
(*   Resolve    its operation is found committed, or fenced for good       *)
(*   Drop       a fenced command whose topic has a later committed one     *)
(*   Reissue    a fenced command goes to the writer again, before the      *)
(*              later ones of its topic                                    *)
(*   Wait       its delay ended while the routes may change: it goes as    *)
(*              soon as they may not, before any further change            *)
(*                                                                         *)
(* The list never closes: a command that is unknown or fenced holds        *)
(* nobody, not even a message of its own topic. The flow of messages never *)
(* ends: positions are used again once a command has left.                 *)
(*                                                                         *)
(* A retained Will takes its place in the list as well. The broker never   *)
(* issues it again itself: fenced, it leaves, and is read again later. Its *)
(* receivers get it once it is stored, a message at once: so the copies of *)
(* the messages of its topic, and no others, wait for its answer in the    *)
(* memory of the owner (`models/qos0-queue`). Their commands do not wait.  *)
(*                                                                         *)
(* One client reads topic 1. Connected, it gets each message at once, by   *)
(* the lane of its connection. Away, it is stored a copy (a row), written  *)
(* by the message's own command. Back, its lane stays closed until the     *)
(* rows are read and no command may store it another: `owed`, a count kept *)
(* beside the list, answers that without a search. A client that           *)
(* subscribes gets the stored value by its SUBSCRIBE; the commands of its  *)
(* topic then in the list note it, and their second issue goes to it too,  *)
(* by its lane, or as a row if it is away or owed one, which its lane      *)
(* would come after. A later message of the topic that it has at once ends *)
(* that: the second issue would come after it. So does the second issue of *)
(* a later one, which may go while the older is unknown, and a message     *)
(* that is not retained (Plain), for its publisher is that of the list. It *)
(* has no place in the list: PLAIN stands for it.                          *)
(*                                                                         *)
(* A client that subscribes again gets the stored value again, before the  *)
(* messages that still wait in its lane: a known limit. They are not known *)
(* where the second issues are decided, so these come once more after them *)
(* and the client gets a message after a later one. It ends on the stored  *)
(* value.                                                                  *)
(*                                                                         *)
(* A command names the revision of the routes that the owner knows, and    *)
(* the store refuses it for good if the routes have changed since. They    *)
(* change with a SUBSCRIBE, and with what the other clients do without a   *)
(* pause: an UNSUBSCRIBE, which goes behind the commands in the lane, or   *)
(* the end of a session, which goes past them and is sent once none is     *)
(* left there. A command that the store will refuse is marked `old`.       *)
(*                                                                         *)
(* A value read or stored is the position in the list of the command that  *)
(* carries it, 0 for the value stored by a command that has left the list, *)
(* STALE for any older one. Reading several rows, or several messages of   *)
(* the lane, is one step that ends on the last. BACK stands for a value    *)
(* read after a later one.                                                 *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Room,      \* messages in the list; the Will has a place of its own
    Group,     \* commands of one commit
    MaxFaults, \* failures of the store and timeouts, in all
    Client,    \* "subscribes", "returns", "stays" while the routes change,
               \* "wanders": it subscribes, then goes and comes back, "repeats"
               \* its SUBSCRIBE at any time, or "rests": it repeats it once
               \* nothing waits in its lane
    Mutation   \* "none" or the name of a model mutation

Mutations == {"none", "IgnoreNewer", "IgnoreWill", "Closes", "WillWaits", "PassWill",
              "WaitsForWill", "SubscribeWaitsForAll", "ForgetSubscriber", "PassNewer", "PassAgain",
              "PassCopy", "PassSubscribe", "ReissueAtOnce", "ForgetFenced", "PassSession",
              "ChangesFirst", "PassPlain"}
ASSUME /\ Room \in Nat \ {0} /\ Group \in Nat \ {0} /\ MaxFaults \in Nat
       /\ Client \in {"subscribes", "returns", "stays", "wanders", "repeats", "rests"}
       /\ Mutation \in Mutations

VARIABLES
    list,    \* the commands: topic, phase, issue, applied, stores a row, noted,
             \* the Will; the client of a Will that is noted was connected;
             \* "late": noted, but it had a later message of the publisher
    lane,    \* the writer's lane: <<position, issue, old>>; position 0 is the
             \* SUBSCRIBE, -1 the UNSUBSCRIBE of another client
    answers, \* the writer's answers: <<position, issue, "yes", "unknown" or "refused">>
    stored,  \* per topic, the value the store holds
    faults,  \* failures so far
    sub,     \* the client
    subDone, \* its SUBSCRIBE is in the store
    owed,    \* commands that may still store it a row
    row,     \* the last row stored for it and not read
    queued,  \* the last message in its lane
    behind,  \* the last message that waits behind the open Will, to go there
    has,     \* the last value it read
    will,    \* the retained Will, on topic 1
    change,  \* what another client does to the routes
    due      \* the oldest fenced command waits for its turn

flow == <<list, lane, answers, stored>>
client == <<sub, subDone, owed, row, queued, behind, has>>
routes == <<change, due>>
vars == <<flow, faults, client, will, routes>>

Repeats == Client \in {"repeats", "rests"}
\* The client that wanders or repeats reads topic 1, and the rules look at one
\* topic only: the other one would add states and no case.
Topics == IF Client = "wanders" \/ Repeats THEN {1} ELSE {1, 2}
STALE == -1
NONE == -2
BACK == -3
PLAIN == -4
Pos == 1..Len(list)
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(a, b) == IF a < b THEN a ELSE b
Bit(b) == IF b THEN 1 ELSE 0

Open == {"flight", "unknown"}
Undecided == Open \cup {"fenced"}
OfClient(p) == list[p].t = 1
NoChange == [kind |-> "none", ph |-> "none", done |-> FALSE]

Init ==
    /\ list = <<>> /\ lane = <<>> /\ answers = <<>>
    /\ stored = [t \in Topics |-> 0]
    /\ faults = 0
    /\ sub = (CASE Client = "returns" -> "away" [] Client = "stays" \/ Repeats -> "in"
                [] OTHER -> "want")
    /\ subDone = FALSE /\ owed = 0 /\ row = NONE /\ queued = NONE
    /\ behind = NONE
    /\ has = (IF Client \in {"subscribes", "wanders"} THEN STALE ELSE 0)
    /\ will = "none"
    /\ change = NoChange /\ due = FALSE

WillOpen == \E p \in Pos : list[p].will /\ list[p].ph \in Open
AfterFailure == \E p \in Pos : list[p].ph \in {"unknown", "fenced"}
\* A SUBSCRIBE without an answer: no publication is admitted meanwhile.
Subscribing == sub \in {"sent", "unknown"}
Changing == change.kind # "none"
\* The store has changed the routes, and the owner does not know it yet.
Behind == (Subscribing /\ subDone) \/ change.done

---------------------------------------------------------------------------
\* The list.

HasRoom == Cardinality({p \in Pos : ~list[p].will}) < Room
Noted(p) == ~list[p].will /\ list[p].noted = "yes"
Waits == WillOpen /\ Mutation # "PassWill"

Admit(t) ==
    /\ HasRoom /\ ~Subscribing /\ ~Changing
    /\ Mutation = "WaitsForWill" => t # 1 \/ ~WillOpen
    /\ Mutation = "Closes" => ~AfterFailure
    /\ LET p == Len(list) + 1
           away == t = 1 /\ sub = "away"
           had == t = 1 /\ sub = "in" /\ Mutation # "PassNewer"
           older == [q \in Pos |-> IF had /\ Noted(q) THEN [list[q] EXCEPT !.noted = "no"]
                                   ELSE list[q]]
       IN /\ list' = Append(older, [t |-> t, ph |-> "flight", issue |-> 1, in |-> FALSE,
                                    row |-> away, noted |-> "no", will |-> FALSE])
          /\ lane' = Append(lane, <<p, 1, Behind>>)
          /\ owed' = owed + Bit(away)
          /\ queued' = IF t = 1 /\ sub = "in" /\ ~Waits THEN p ELSE queued
          /\ behind' = IF t = 1 /\ sub = "in" /\ Waits THEN p ELSE behind
    /\ UNCHANGED <<answers, stored, faults, sub, subDone, row, has, will, routes>>

\* A command the store may still execute: its operation is not fenced.
Live(i) == i[1] <= 0 \/ (list[i[1]].issue = i[2] /\ list[i[1]].ph \in Open)

\* What is behind a change of the routes names the revision before it.
Aged(items) == [n \in 1..Len(items) |-> <<items[n][1], items[n][2], items[n][1] > 0>>]

\* The members of a group, in the order of the lane, without those refused.
RECURSIVE Apply(_, _)
Apply(w, items) ==
    IF items = <<>> THEN w
    ELSE LET i == Head(items)
             p == i[1]
             next == CASE p = 0 -> [w EXCEPT !.subDone = TRUE, !.row = w.stored[1]]
                       [] p < 0 -> [w EXCEPT !.moved = TRUE]
                       [] i[3] -> w
                       [] OTHER -> [w EXCEPT !.list[p].in = TRUE, !.stored[list[p].t] = p,
                                             !.row = IF list[p].row THEN p ELSE w.row]
         IN Apply(next, IF p > 0 THEN Tail(items) ELSE Aged(Tail(items)))

Serve(k, result) ==
    /\ k <= Len(lane)
    /\ result = "said" \/ faults < MaxFaults
    /\ LET items == SelectSeq(SubSeq(lane, 1, k), Live)
           rest == SubSeq(lane, k + 1, Len(lane))
           moved(n) == result # "failed" /\ \E m \in 1..(n - 1) : items[m][1] <= 0
           old(n) == items[n][1] > 0 /\ (items[n][3] \/ moved(n))
           w == Apply([list |-> list, stored |-> stored, subDone |-> subDone, row |-> row,
                       moved |-> FALSE], IF result = "failed" THEN <<>> ELSE items)
       IN /\ result = "said" \/ items # <<>>
          /\ list' = w.list /\ stored' = w.stored /\ subDone' = w.subDone /\ row' = w.row
          /\ change' = [change EXCEPT !.done = @ \/ w.moved]
          /\ lane' = IF moved(Len(items) + 1) THEN Aged(rest) ELSE rest
          /\ answers' = answers \o [n \in 1..Len(items) |->
                 <<items[n][1], items[n][2], IF result # "said" THEN "unknown"
                                             ELSE IF old(n) THEN "refused" ELSE "yes">>]
    /\ faults' = faults + Bit(result # "said")
    /\ UNCHANGED <<sub, owed, queued, behind, has, will, due>>

\* A Will that is stored goes to the client that was connected when it was
\* submitted; one that is not is read again after its retry deadline. In both
\* cases what waits behind it follows.
Decide(p, ph) ==
    /\ list' = [list EXCEPT ![p].ph = ph]
    /\ owed' = owed - Bit(list[p].row /\ ~(Mutation = "ForgetFenced" /\ list[p].issue > 1))
    /\ queued' = IF list[p].will /\ behind # NONE THEN behind
                 ELSE IF list[p].will /\ list[p].noted = "yes" /\ ph = "done" THEN p ELSE queued
    /\ behind' = IF list[p].will THEN NONE ELSE behind
    /\ will' = IF ~list[p].will THEN will ELSE IF ph = "done" THEN "done" ELSE "later"
Undecide(p, ph) ==
    list' = [list EXCEPT ![p].ph = ph] /\ UNCHANGED <<owed, queued, behind, will>>

DeliverPublish ==
    /\ answers # <<>> /\ Head(answers)[1] > 0
    /\ LET p == Head(answers)[1]
           mine == list[p].issue = Head(answers)[2] /\ list[p].ph \in Open
       IN IF ~mine THEN UNCHANGED <<list, owed, queued, behind, will>>
          ELSE IF Head(answers)[3] = "yes" THEN Decide(p, "done")
          ELSE IF Head(answers)[3] = "refused" THEN Decide(p, "dropped")
          ELSE Undecide(p, "unknown")
    /\ answers' = Tail(answers)
    /\ UNCHANGED <<lane, stored, faults, sub, subDone, row, has, routes>>

Timeout(p) ==
    /\ list[p].ph = "flight" /\ faults < MaxFaults
    /\ list' = [list EXCEPT ![p].ph = "unknown"]
    /\ faults' = faults + 1
    /\ UNCHANGED <<lane, answers, stored, client, will, routes>>

\* `ResolveAndFence`: from now on the store never executes the operation it
\* has not found.
Resolve(p) ==
    /\ list[p].ph = "unknown"
    /\ IF list[p].in THEN Decide(p, "done")
       ELSE IF list[p].will THEN Decide(p, "dropped")
       ELSE IF Mutation = "ForgetFenced" /\ list[p].issue = 1 THEN Decide(p, "fenced")
       ELSE Undecide(p, "fenced")
    /\ UNCHANGED <<lane, answers, stored, faults, sub, subDone, row, has, routes>>

Newer(p) == \E q \in Pos : /\ q > p /\ list[q].t = list[p].t /\ list[q].ph = "done"
                          /\ (~list[q].will \/ Mutation # "IgnoreWill")

Drop(p) ==
    /\ list[p].ph = "fenced" /\ Newer(p) /\ Mutation # "IgnoreNewer"
    /\ Decide(p, "dropped")
    /\ UNCHANGED <<lane, answers, stored, faults, sub, subDone, row, has, routes>>

\* Only the commands of its topic matter: the later ones have their answer, and
\* the fenced ones go again the oldest first. An older one without an answer
\* goes to the store before it in any case.
GoesNext(p) ==
    LET Same == {q \in Pos : list[q].t = list[p].t} IN
    /\ list[p].ph = "fenced"
    /\ ~Newer(p) \/ Mutation = "IgnoreNewer"
    /\ \A q \in Same : q > p => list[q].ph \notin Open \/ Mutation = "ReissueAtOnce"
    /\ \A q \in Same : q < p => list[q].ph # "fenced"
\* Nothing is open that may change the routes.
RoutesStay ==
    /\ (~Subscribing /\ change.kind # "unsubscribe") \/ Mutation = "PassSubscribe"
    /\ change.kind # "end" \/ Mutation = "PassSession"

Reissue(p) ==
    /\ GoesNext(p) /\ RoutesStay
    /\ LET issue == list[p].issue + 1
           late == list[p].noted = "late"
           to == /\ list[p].noted = "yes" \/ (late /\ Mutation = "PassPlain")
                 /\ sub # "want" /\ Mutation # "ForgetSubscriber"
           copy == /\ to /\ ~list[p].row
                   /\ sub = "away" \/ (owed > 0 /\ Mutation # "PassCopy")
           live == to /\ sub = "in" /\ ~copy
           had(q) == live /\ q < p /\ OfClient(p) /\ OfClient(q) /\ Noted(q)
                     /\ Mutation # "PassAgain"
           older == [q \in Pos |-> IF had(q) THEN [list[q] EXCEPT !.noted = "no"]
                                   ELSE list[q]]
       IN /\ list' = [older EXCEPT ![p].ph = "flight", ![p].issue = issue,
                                   ![p].noted = "no", ![p].row = @ \/ copy]
          /\ lane' = Append(lane, <<p, issue, Behind>>)
          /\ owed' = owed + Bit(copy)
          /\ queued' = IF live THEN p ELSE queued
          /\ has' = IF to /\ late THEN BACK ELSE has
    /\ due' = FALSE
    /\ UNCHANGED <<answers, stored, faults, sub, subDone, row, behind, will, change>>

Wait(p) ==
    /\ Client = "stays" /\ GoesNext(p) /\ ~RoutesStay /\ ~due
    /\ due' = TRUE
    /\ UNCHANGED <<flow, faults, client, will, change>>

\* A decided command leaves the list once nothing before it on its topic is
\* left. It is the oldest of its topic: a value older than it is STALE, and so
\* is 0 once it is not the stored one any more.
Over(p) ==
    /\ list[p].ph \notin Undecided
    /\ \A q \in Pos : q < p => list[q].t # list[p].t
    /\ \A i \in 1..Len(lane) : lane[i][1] # p
    /\ \A i \in 1..Len(answers) : answers[i][1] # p
\* What the value x is called once p has left.
Renamed(p, x) == IF x = p THEN (IF stored[1] = p THEN 0 ELSE STALE)
                 ELSE IF x = 0 /\ stored[1] # 0 THEN STALE
                 ELSE IF x > p THEN x - 1 ELSE x

Leave(p) ==
    /\ Over(p)
    /\ LET down(x) == IF x > p THEN x - 1 ELSE x
           value(x) == Renamed(p, x)
       IN /\ list' = SubSeq(list, 1, p - 1) \o SubSeq(list, p + 1, Len(list))
          /\ lane' = [i \in 1..Len(lane) |-> <<down(lane[i][1]), lane[i][2], lane[i][3]>>]
          /\ answers' = [i \in 1..Len(answers) |-> <<down(answers[i][1]), answers[i][2],
                                                    answers[i][3]>>]
          /\ stored' = [t \in Topics |-> IF stored[t] = p THEN 0 ELSE down(stored[t])]
          /\ row' = value(row) /\ queued' = value(queued) /\ has' = value(has)
          /\ behind' = value(behind)
    /\ UNCHANGED <<faults, sub, subDone, owed, will, routes>>

---------------------------------------------------------------------------
\* The client.

Resting == row = NONE /\ queued = NONE /\ behind = NONE /\ owed = 0

Subscribe ==
    /\ sub = "want" \/ (Repeats /\ sub = "in" /\ (Client = "repeats" \/ Resting))
    /\ list = <<>> \/ Mutation # "SubscribeWaitsForAll"
    /\ sub' = "sent" /\ subDone' = FALSE /\ lane' = Append(lane, <<0, 0, FALSE>>)
    /\ UNCHANGED <<list, answers, stored, faults, owed, row, queued, behind, has, will, routes>>

\* The SUBSCRIBE is known to be stored: what its client reads begins again.
Subscribed(yes) ==
    /\ list' = [p \in Pos |->
                 IF yes /\ OfClient(p) /\ ~list[p].will /\ list[p].ph \in Undecided
                 THEN [list[p] EXCEPT !.noted = "yes"] ELSE list[p]]
    /\ has' = IF yes THEN STALE ELSE has

DeliverSubscribe ==
    /\ answers # <<>> /\ Head(answers)[1] = 0
    /\ sub' = IF Head(answers)[3] = "yes" THEN "in" ELSE "unknown"
    /\ Subscribed(Head(answers)[3] = "yes")
    /\ answers' = Tail(answers)
    /\ UNCHANGED <<lane, stored, faults, subDone, owed, row, queued, behind, will,
                   routes>>

\* A fenced SUBSCRIBE is refused to its client, which sends it again. It keeps
\* the subscription it had.
ResolveSubscribe ==
    /\ sub = "unknown"
    /\ sub' = IF subDone \/ Repeats THEN "in" ELSE "want"
    /\ Subscribed(subDone)
    /\ UNCHANGED <<lane, answers, stored, faults, subDone, owed, row, queued, behind, will,
                   routes>>

\* What a connection that ends takes with it is lost: it had read everything.
GoAway ==
    /\ Client = "wanders" /\ sub = "in" /\ row = NONE /\ queued = NONE /\ behind = NONE
    /\ ~(\E p \in Pos : list[p].will /\ list[p].noted = "yes" /\ list[p].ph \in Open)
    /\ sub' = "away"
    /\ UNCHANGED <<flow, faults, subDone, owed, row, queued, behind, has, will, routes>>

Return ==
    /\ sub = "away" /\ sub' = "in"
    /\ UNCHANGED <<flow, faults, subDone, owed, row, queued, behind, has, will, routes>>

\* A message that is not retained goes at once to the client, or behind the
\* messages of its publisher that wait. Without a noted command it changes
\* nothing here.
Plain ==
    /\ sub = "in" /\ ~Changing /\ \E p \in Pos : Noted(p)
    /\ list' = [p \in Pos |-> IF Noted(p) THEN [list[p] EXCEPT !.noted = "late"] ELSE list[p]]
    /\ IF behind = NONE THEN queued' = PLAIN /\ UNCHANGED behind
       ELSE behind' = PLAIN /\ UNCHANGED queued
    /\ UNCHANGED <<lane, answers, stored, faults, sub, subDone, owed, row, has, will, routes>>

Read(value) == has' = IF value < has /\ value # PLAIN THEN BACK ELSE value

ReadRows ==
    /\ sub = "in" /\ row # NONE
    /\ Read(row) /\ row' = NONE
    /\ UNCHANGED <<flow, faults, sub, subDone, owed, queued, behind, will, routes>>

ReadLane ==
    /\ sub = "in" /\ queued # NONE /\ row = NONE /\ owed = 0
    /\ Read(queued) /\ queued' = NONE
    /\ UNCHANGED <<flow, faults, sub, subDone, owed, row, behind, will, routes>>

---------------------------------------------------------------------------
\* The retained Will of another client, at QoS 0.

WillReady ==
    /\ will = "none" /\ Client # "stays" /\ will' = "ready"
    /\ UNCHANGED <<flow, faults, client, routes>>

\* It takes another lane than the messages, but goes behind those submitted
\* before it and before those submitted after: its place is one of the lane.
WillSend ==
    /\ will = "ready" /\ ~Subscribing
    /\ list = <<>> \/ Mutation # "WillWaits"
    /\ will' = "sent"
    /\ list' = Append(list, [t |-> 1, ph |-> "flight", issue |-> 1, in |-> FALSE,
                             row |-> sub = "away", will |-> TRUE,
                             noted |-> IF sub = "in" THEN "yes" ELSE "no"])
    /\ lane' = Append(lane, <<Len(list) + 1, 1, Behind>>)
    /\ owed' = owed + Bit(sub = "away")
    /\ UNCHANGED <<answers, stored, faults, sub, subDone, row, queued, behind, has, routes>>

\* Its retry deadline.
WillAgain ==
    /\ will = "later" /\ will' = "ready"
    /\ UNCHANGED <<flow, faults, client, routes>>

---------------------------------------------------------------------------
\* What the other clients do to the routes, one change at a time and without
\* a pause, but after a fenced command whose turn has come.
MayChange == Client = "stays" /\ ~Changing /\ (~due \/ Mutation = "ChangesFirst")

Unsubscribe ==
    /\ MayChange
    /\ change' = [kind |-> "unsubscribe", ph |-> "sent", done |-> FALSE]
    /\ lane' = Append(lane, <<-1, 0, FALSE>>)
    /\ UNCHANGED <<list, answers, stored, faults, client, will, due>>

\* The end of a session is held while a command of the list is in the lane.
EndSession ==
    /\ MayChange
    /\ change' = [kind |-> "end", ph |-> "held", done |-> FALSE]
    /\ UNCHANGED <<flow, faults, client, will, due>>

SendEnd ==
    /\ change.ph = "held"
    /\ \A p \in Pos : list[p].ph # "flight"
    /\ \A i \in 1..Len(lane) : ~Live(lane[i])
    /\ change' = [change EXCEPT !.ph = "sent"]
    /\ UNCHANGED <<flow, faults, client, will, due>>

ServeEnd(result) ==
    /\ change.kind = "end" /\ change.ph = "sent"
    /\ result = "said" \/ faults < MaxFaults
    /\ change' = [change EXCEPT !.ph = "served", !.done = result # "failed"]
    /\ lane' = IF result = "failed" THEN lane ELSE Aged(lane)
    /\ answers' = Append(answers, <<-1, 0, IF result = "said" THEN "yes" ELSE "unknown">>)
    /\ faults' = faults + Bit(result # "said")
    /\ UNCHANGED <<list, stored, client, will, due>>

DeliverChange ==
    /\ answers # <<>> /\ Head(answers)[1] = -1
    /\ change' = IF Head(answers)[3] = "yes" THEN NoChange
                 ELSE [change EXCEPT !.ph = "unknown"]
    /\ answers' = Tail(answers)
    /\ UNCHANGED <<list, lane, stored, faults, client, will, due>>

\* Its operation is found, or fenced for good.
ResolveChange ==
    /\ change.ph = "unknown" /\ change' = NoChange
    /\ UNCHANGED <<flow, faults, client, will, due>>

---------------------------------------------------------------------------
AdmitAny == \E t \in Topics : Admit(t)
ServeAny == \E k \in 1..Group : \E r \in {"said", "failed", "unsaid"} : Serve(k, r)
TimeoutAny == \E p \in Pos : Timeout(p)
ResolveAny == \E p \in Pos : Resolve(p)
DropAny == \E p \in Pos : Drop(p)
ReissueAny == \E p \in Pos : Reissue(p)
WaitAny == \E p \in Pos : Wait(p)
LeaveAny == \E p \in Pos : Leave(p)
ServeEndAny == \E r \in {"said", "failed", "unsaid"} : ServeEnd(r)

Next == \/ ServeAny \/ DeliverPublish \/ DeliverSubscribe \/ ResolveAny \/ DropAny
        \/ ReissueAny \/ LeaveAny \/ Subscribe \/ ResolveSubscribe \/ ReadRows \/ ReadLane
        \/ WillSend \/ WillAgain
        \/ AdmitAny \/ Plain \/ TimeoutAny \/ GoAway \/ Return \/ WillReady
        \/ WaitAny \/ Unsubscribe \/ EndSession \/ SendEnd
        \/ (\E r \in {"said", "failed", "unsaid"} : ServeEnd(r))
        \/ DeliverChange \/ ResolveChange

Spec == Init /\ [][Next]_vars

\* The same with fewer states, as an action constraint: a decided command
\* leaves at once. Only the client's values name it by then, and it stays as
\* long as its new name would hide which of them is the older. Its place, free
\* sooner, only lets more in.
MayLeave(p) ==
    /\ Over(p)
    /\ \A x, y \in {row, queued, has} :
          x < y /\ x >= STALE => Renamed(p, x) < Renamed(p, y)
LeavesFirst ==
    (\E p \in Pos : MayLeave(p)) => Leave(CHOOSE p \in Pos : MayLeave(p))
\* What the broker does by itself is fair. The messages, the Will, the return
\* of the client, the changes of the routes and the faults come when they
\* want, or never. The delay of a fenced command ends, whatever is open then.
FairSpec == /\ Spec
            /\ WF_vars(ServeAny) /\ WF_vars(DeliverPublish) /\ WF_vars(DeliverSubscribe)
            /\ WF_vars(ResolveAny) /\ WF_vars(DropAny) /\ WF_vars(ReissueAny \/ WaitAny)
            /\ WF_vars(LeaveAny) /\ WF_vars(Subscribe) /\ WF_vars(ResolveSubscribe)
            /\ WF_vars(ReadRows) /\ WF_vars(ReadLane)
            /\ WF_vars(WillSend) /\ WF_vars(WillAgain)
            /\ WF_vars(SendEnd) /\ WF_vars(ServeEndAny) /\ WF_vars(DeliverChange)
            /\ WF_vars(ResolveChange)

---------------------------------------------------------------------------
\* A Will takes a place each time it goes.
Places == Room + 1 + MaxFaults
Value == -2..Places
TypeOK ==
    /\ Len(list) <= Places
    /\ \A p \in Pos : list[p] \in [t : Topics, ph : Undecided \cup {"done", "dropped"},
                                   issue : 1..(MaxFaults + 1), in : BOOLEAN, row : BOOLEAN,
                                   noted : {"no", "yes", "late"}, will : BOOLEAN]
    /\ stored \in [Topics -> 0..Places] /\ faults \in 0..MaxFaults
    /\ sub \in {"want", "sent", "unknown", "in", "away"} /\ subDone \in BOOLEAN
    /\ owed \in 0..Places /\ row \in Value
    /\ {queued, behind} \subseteq Value \cup {PLAIN} /\ (behind # NONE => WillOpen)
    /\ has \in Value \cup {BACK, PLAIN}
    /\ will \in {"none", "ready", "sent", "later", "done"}
    /\ change \in [kind : {"none", "unsubscribe", "end"}, done : BOOLEAN,
                   ph : {"none", "held", "sent", "served", "unknown"}]
    /\ due \in BOOLEAN

\* With room in the list only a change of the routes makes a message wait for
\* its place. Nothing else does, whatever is unknown or fenced, nor a Will.
NobodyWaits ==
    /\ HasRoom /\ ~Subscribing /\ ~Changing =>
           ENABLED Admit(1) /\ ENABLED Admit(2)
    /\ sub = "want" => ENABLED Subscribe
    /\ will = "ready" /\ ~Subscribing => ENABLED WillSend

\* Nothing the store takes names a revision of the routes that is past.
NoneRefused == \A i \in 1..Len(answers) : answers[i][3] # "refused"

\* Once the commands of a topic are decided, the store holds the last value
\* admitted on it. A Will that was not stored is still to come.
LastValueStored ==
    \A t \in Topics :
        LET P == {p \in Pos : list[p].t = t /\ ~(list[p].will /\ list[p].ph = "dropped")} IN
        (P # {} /\ \A p \in P : list[p].ph \notin Undecided) => stored[t] = Max(P)

\* Once nothing is left on its way, the client has read the stored value
\* last, or a message that is not retained after it.
ClientHasStoredValue ==
    (/\ sub = "in" /\ row = NONE /\ queued = NONE
     /\ \A p \in Pos : OfClient(p) => list[p].ph \notin Undecided)
    => has \in {stored[1], PLAIN}

\* Since its SUBSCRIBE, the client never gets a message of the topic after a
\* later one.
NeverBack == has # BACK

\* The count answers the question of the search.
CountExact == owed = Cardinality({p \in Pos : list[p].row /\ list[p].ph \in Undecided})

WillIsPublished == (will = "ready") ~> (will = "done")
SubscribeIsAnswered == (sub = "want") ~> (sub = "in")
FailureIsDecided == AfterFailure ~> ~AfterFailure
LaneOpens == (sub = "in" /\ owed > 0) ~> (owed = 0)

---------------------------------------------------------------------------
\* Reached states.
NoWillPassesFencedWitness ==
    ~(\E p, q \in Pos : /\ p < q /\ list[p].t = 1 /\ list[p].ph = "fenced"
                        /\ list[q].will /\ list[q].ph = "flight")
NoMessagePassesFencedWitness ==
    ~(\E p, q \in Pos : p < q /\ list[p].ph = "fenced" /\ list[q].t # list[p].t
                        /\ list[q].ph = "done")
NoSubscribeAfterFailureWitness == ~(sub = "sent" /\ AfterFailure)
NoSubscribeInFlowWitness == ~(sub = "sent" /\ \E p \in Pos : list[p].ph = "flight" /\ OfClient(p))
NoDroppedWitness == ~(\E p \in Pos : list[p].ph = "dropped")
NoTwoSecondIssuesWitness ==
    ~(\E p, q \in Pos : /\ p < q /\ list[p].t = list[q].t /\ list[p].issue = 2
                        /\ list[q].issue = 2 /\ list[p].ph = "done" /\ list[q].ph = "done")
NoSecondIssueToSubscriberWitness ==
    ~(\E p \in Pos : queued = p /\ list[p].issue = 2 /\ sub = "in")
NoTurnAwaitedWitness == ~(due /\ Behind)
NoReturnBeforeSecondIssueWitness ==
    ~(sub = "in" /\ queued # NONE /\ \E p \in Pos : list[p].row /\ list[p].ph = "fenced")
=============================================================================
