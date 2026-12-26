---------------------------- MODULE MLifecycleGate ----------------------------
EXTENDS Integers, Sequences, FiniteSets

(*
 * Which session command starts next, when only some of them change routes.
 *
 * An opening, a detachment and the end of a session without subscriptions
 * change no route: they wait for no other client. The end of a session that
 * holds subscriptions does. It waits until the messages already with the store
 * have an answer, and no message goes to the store beside it.
 *
 * Clients come again and again, and a packet always waits for a place in the
 * store. Nobody may wait without end. MLifecycleBatch plays finite runs, which
 * cannot show such a wait.
 *
 * One command for each client. The interactive class is the queue `front`,
 * the background class (the expiries) the queue `back`.
 *)

CONSTANTS
    Openers,        \* clients that connect
    Plain,          \* clients that leave a session without subscriptions
    Leavers,        \* clients that leave a session with subscriptions
    Expiring,       \* detached sessions with subscriptions, at their expiry
    Places,         \* commands live at once
    EndPlaces,      \* those that are not openings
    Packets,        \* what always waits for the store: "publish", as many as
                    \* there are places, or "subscribe", one at a time, beside
                    \* which no command that changes routes starts
    Gate,           \* what a command that changes routes asks before it starts,
                    \* while a packet waits: "change": no other such command is
                    \* live. "empty": no command is live
    RetryAsks,      \* what the packet that waits asks before it is tried
                    \* again: the same two answers
    HeldIsReady,    \* a command that its gate holds closes the other class
    KeepsAPlace,    \* the class that leads leaves one of the places for ends
                    \* to those of the other, and takes it only if they do not
    TriesFirst,     \* nothing starts before what waits was tried: "always", or
                    \* only "on-an-empty-lifecycle"
    FencedEnd,      \* where a fenced end that is refused again waits: "first",
                    \* or "last", behind the packet that came meanwhile
    GivesWay,       \* a SUBSCRIBE lets the commands that wait go first:
                    \* "until-they-go": until one that changes routes went.
                    \* "one-choice": it is tried after one choice
    AfterFailure,   \* the session commands of a group that was not committed:
                    \* "at-once": the writer presents them again, alone, in the
                    \* same turn. "next-alone": they are fenced, and the next
                    \* ones go alone until a commit succeeds. "together":
                    \* they are fenced, and nothing else changes
    Behind,         \* the most commits before the one that holds the packet:
                    \* other messages are ahead of it
    BigMessages,    \* a message may be too big for the disk
    Outages,        \* how many times the store writes nothing of a group,
                    \* whatever is in it
    Watched,        \* the client whose wait is counted, or "packet"
    Bound           \* the most commits that it may wait for

VARIABLES
    front, back,    \* the clients whose command waits, the oldest first
    live,           \* "no", "held" (admitted, not yet with the writer),
                    \* "sent", or "taken" in the writer's group
    again,          \* fenced ends, to be issued again
    cohortBack,     \* the class of the live set is the background
    backNext,       \* the background leads the next set
    msg, big,       \* the store's one place for a packet
    ahead,          \* the commits before the one that holds it
    retry,          \* the packet that waits is to be tried
    gaveWay,        \* the SUBSCRIBE that waits let the others go
    alone,          \* the writer groups no message with session commands
    outages,        \* those still to come
    waited          \* commits since Watched began to wait

vars == << front, back, live, again, cohortBack, backNext, msg, big, ahead,
           retry, gaveWay, alone, outages, waited >>

Changing == Leavers \cup Expiring
Ends == Plain \cup Changing
Clients == Openers \cup Ends

Min(a, b) == IF a < b THEN a ELSE b

InQueue(q) == { q[i] : i \in 1..Len(q) }
Queued == InQueue(front) \cup InQueue(back)
Live == { c \in Clients : live[c] # "no" }
ChangeLive == Live \cap Changing # {}
Waiting(c) == c \in Queued \cup Live \cup again

Init ==
    /\ front = << >> /\ back = << >>
    /\ live = [c \in Clients |-> "no"]
    /\ again = {}
    /\ cohortBack = FALSE /\ backNext = FALSE
    /\ msg = "none" /\ big = FALSE /\ ahead = 0
    /\ retry = TRUE /\ gaveWay = FALSE
    /\ alone = FALSE /\ outages = Outages
    /\ waited = 0

TypeOK ==
    /\ InQueue(front) \subseteq Clients \ Expiring
    /\ InQueue(back) \subseteq Expiring
    /\ live \in [Clients -> {"no", "held", "sent", "taken"}]
    /\ again \subseteq Ends
    /\ cohortBack \in BOOLEAN /\ backNext \in BOOLEAN
    /\ msg \in {"none", "sent", "taken"} /\ big \in BOOLEAN
    /\ ahead \in 0..Behind
    /\ retry \in BOOLEAN /\ gaveWay \in BOOLEAN /\ alone \in BOOLEAN
    /\ outages \in 0..Outages /\ waited \in 0..(Bound + 1)

(* --------------------------- the choice --------------------------- *)

\* What a command that changes routes asks: of the live ones, and of the
\* subscription change with the store.
Open(gate) ==
    /\ IF gate = "change" THEN ~ChangeLive ELSE Live = {}
    /\ Packets = "publish" \/ msg = "none"

\* What waits is tried before anything is chosen: a fenced end that goes again,
\* or the packet, unless it lets the commands that wait go first.
TriedFirst ==
    /\ retry /\ (again # {} \/ Packets = "publish" \/ gaveWay)
    /\ TriesFirst = "always" \/ Live = {}

Starts(c) == c \notin Changing \/ (~TriedFirst /\ Open(Gate))

\* A ready command of the other class lets nothing join the live set.
Ready(c) == Starts(c) \/ HeldIsReady
Closed == \E c \in InQueue(IF cohortBack THEN front ELSE back) : Ready(c)

\* The oldest first. One that waits for others is passed over; the ends behind
\* as many of them as there are places are not looked at.
RECURSIVE Pick(_, _, _, _)
Pick(q, room, ends, passed) ==
    IF q = << >> \/ room = 0 THEN << >>
    ELSE LET c == Head(q)
             end == IF c \in Ends THEN 1 ELSE 0
         IN IF /\ Starts(c) /\ ends + end <= EndPlaces
               /\ c \in Ends => passed < Places
            THEN << c >> \o Pick(Tail(q), room - 1, ends + end, passed)
            ELSE Pick(Tail(q), room, ends,
                      IF Starts(c) THEN passed ELSE passed + 1)

\* A set for an empty lifecycle: the class that leads, the other, then what is
\* left for the first one. Otherwise the class of the live set.
Queue(class) == IF class THEN back ELSE front
Leads == IF Live = {} THEN backNext /\ back # << >> ELSE cohortBack
KeptPlaces ==
    IF KeepsAPlace /\ Live = {} /\ InQueue(Queue(~Leads)) \cap Ends # {}
    THEN 1 ELSE 0
First ==
    Pick(Queue(Leads), Places - Cardinality(Live),
         Cardinality(Live \cap Ends) + KeptPlaces, 0)
Second ==
    IF Live = {}
    THEN Pick(Queue(~Leads), Places - Len(First),
              Cardinality(InQueue(First) \cap Ends), 0)
    ELSE << >>
Third ==
    LET Left(c) == c \notin InQueue(First) IN
    IF Live = {}
    THEN Pick(SelectSeq(Queue(Leads), Left), Places - Len(First) - Len(Second),
              Cardinality(InQueue(First \o Second) \cap Ends), 0)
    ELSE << >>
Set ==
    IF TriedFirst \/ (Live # {} /\ Closed)
    THEN {}
    ELSE InQueue(First) \cup InQueue(Second) \cup InQueue(Third)

Without(q) == LET Stays(c) == c \notin Set IN SelectSeq(q, Stays)

\* A command that changes routes leaves once every message with the store has
\* its answer. The others leave at once.
Admitted(c) == IF c \in Changing THEN "held" ELSE "sent"

\* A SUBSCRIBE that waits gave way once such a command starts.
GivesWayTo(set) ==
    gaveWay' = (gaveWay \/ (Packets = "subscribe" /\ set \cap Changing # {}))

Plan ==
    /\ Set # {}
    /\ live' = [c \in Clients |-> IF c \in Set THEN Admitted(c) ELSE live[c]]
    /\ front' = Without(front)
    /\ back' = Without(back)
    /\ cohortBack' = IF Live # {} THEN cohortBack
                     ELSE IF First \o Third # << >> THEN Leads ELSE ~Leads
    /\ GivesWayTo(Set)
    /\ UNCHANGED << again, backNext, msg, big, ahead, retry, alone, outages,
                    waited >>

Arrive(c) ==
    /\ ~Waiting(c)
    /\ front' = IF c \in Expiring THEN front ELSE Append(front, c)
    /\ back' = IF c \in Expiring THEN Append(back, c) ELSE back
    /\ UNCHANGED << live, again, cohortBack, backNext, msg, big, ahead, retry,
                    gaveWay, alone, outages, waited >>

(* ---------------------- the packets that wait ---------------------- *)

\* What waits is tried from the head of its line: a fenced end issued again,
\* which joins without a choice, then the packet. The next packet waits at once.
Joins(c) ==
    /\ c \in Changing => Open(Gate)
    /\ Cardinality(Live) < Places
    /\ Cardinality(Live \cap Ends) < EndPlaces
    /\ Live = {} \/ ~Closed

\* A SUBSCRIBE lets the commands that change routes and may start go first, if
\* one is among the first of its line, which are as many as the places.
FirstOf(q) ==
    LET End(c) == c \in Ends
        line == SelectSeq(q, End)
    IN { line[i] : i \in 1..Min(Len(line), Places) }
LetsGo ==
    /\ Packets = "subscribe" /\ ~gaveWay
    /\ \E c \in (FirstOf(front) \cup FirstOf(back)) \cap Changing : Starts(c)
    /\ GivesWay = "until-they-go" \/ Set # {}

PacketGoes == msg = "none" /\ ~ChangeLive /\ ~LetsGo

\* An end that is refused stops the try.
TryAnEnd(c) ==
    /\ retry
    /\ c \in again
    /\ FencedEnd = "first" \/ ~PacketGoes
    /\ IF Joins(c)
       THEN /\ live' = [live EXCEPT ![c] = Admitted(c)]
            /\ again' = again \ {c}
            /\ cohortBack' = IF Live = {} THEN ~(backNext /\ back # << >>)
                             ELSE cohortBack
            /\ GivesWayTo({c})
            /\ UNCHANGED retry
       ELSE /\ retry' = FALSE
            /\ UNCHANGED << live, again, cohortBack, gaveWay >>
    /\ UNCHANGED << front, back, backNext, msg, big, ahead, alone, outages,
                    waited >>

TryThePacket ==
    /\ retry
    /\ again = {} \/ (FencedEnd = "last" /\ PacketGoes)
    /\ retry' = (again # {})
    /\ IF PacketGoes
       THEN /\ msg' = "sent"
            /\ big' \in (IF BigMessages THEN BOOLEAN ELSE {FALSE})
            /\ ahead' \in 0..Behind
            /\ gaveWay' = FALSE
       ELSE UNCHANGED << msg, big, ahead, gaveWay >>
    /\ UNCHANGED << front, back, live, again, cohortBack, backNext, alone,
                    outages, waited >>

(* ---------------------------- the writer ---------------------------- *)

\* The owner hands over what it kept.
Kept(c) == live[c] = "held" /\ msg = "none"
Send(c) ==
    /\ Kept(c)
    /\ live' = [live EXCEPT ![c] = "sent"]
    /\ UNCHANGED << front, back, again, cohortBack, backNext, msg, big, ahead,
                    retry, gaveWay, alone, outages, waited >>

Taken == { c \in Clients : live[c] = "taken" }
Idle == Taken = {} /\ msg # "taken"

Take ==
    LET sent == { c \in Clients : live[c] = "sent" }
        packet == msg = "sent" /\ ~(alone /\ sent # {})
    IN
    /\ Idle
    /\ sent # {} \/ packet
    /\ live' = [c \in Clients |-> IF c \in sent THEN "taken" ELSE live[c]]
    /\ msg' = IF packet THEN "taken" ELSE msg
    /\ UNCHANGED << front, back, again, cohortBack, backNext, big, ahead, retry,
                    gaveWay, alone, outages, waited >>

\* The commit of the group and its answers. One that holds a message too big
\* for the disk fails whole, and so does any in an outage; the ends are then
\* fenced, and issued again. The coordinator does all that it can before it
\* reads the next answers.
Commit == \E outage \in BOOLEAN :
    LET answered == msg = "taken" /\ ahead = 0
        fails == outage \/ (answered /\ big)
        done == ~fails \/ (~outage /\ AfterFailure = "at-once")
        left == Live \ Taken
    IN
    /\ ~Idle
    /\ outage => outages > 0
    /\ outages' = IF outage THEN outages - 1 ELSE outages
    /\ ~retry /\ Set = {} /\ \A c \in Ends : ~Kept(c)
    /\ live' = [c \in Clients |-> IF c \in Taken THEN "no" ELSE live[c]]
    /\ again' = IF done THEN again ELSE again \cup (Taken \cap Ends)
    /\ msg' = IF answered THEN "none" ELSE IF msg = "taken" THEN "sent" ELSE msg
    /\ big' = (big /\ ~answered)
    /\ ahead' = IF msg = "taken" /\ ahead > 0 THEN ahead - 1 ELSE ahead
    /\ alone' = (fails /\ AfterFailure = "next-alone")
    /\ retry' = \/ again' # {}
                 \/ IF RetryAsks = "change" THEN left \cap Changing = {}
                    ELSE left = {}
    /\ backNext' = IF Live # {} /\ left = {} THEN ~cohortBack /\ back # << >>
                   ELSE backNext
    /\ waited' = IF Watched = "packet" THEN IF msg # "none" THEN 0
                                           ELSE Min(waited + 1, Bound + 1)
                 ELSE IF ~Waiting(Watched) \/ (Watched \in Taken /\ done) THEN 0
                 ELSE Min(waited + 1, Bound + 1)
    /\ UNCHANGED << front, back, cohortBack, gaveWay >>

Next ==
    \/ \E c \in Clients : Arrive(c)
    \/ Plan
    \/ \E c \in Ends : TryAnEnd(c)
    \/ TryThePacket
    \/ \E c \in Ends : Send(c)
    \/ Take
    \/ Commit

Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Plan) /\ WF_vars(TryThePacket) /\ WF_vars(Take)
    /\ WF_vars(Commit)
    /\ \A c \in Ends : WF_vars(Send(c)) /\ WF_vars(TryAnEnd(c))

(* ---------------------------- properties ---------------------------- *)

\* No packet is with the store beside a command that changes routes.
NoPacketBesideAChange ==
    (\E c \in Changing : live[c] \in {"sent", "taken"}) => msg = "none"

WithinThePlaces ==
    /\ Cardinality(Live) <= Places
    /\ Cardinality(Live \cap Ends) <= EndPlaces

\* Once what waits was tried, an opening that finds a place starts beside the
\* live commands, whatever they wait for, unless the turn of the background has
\* come or an expiry is live.
AnOpeningPassesAnEnd ==
    (/\ ~retry /\ Live # {} /\ ~cohortBack /\ Cardinality(Live) < Places
     /\ InQueue(front) \cap Openers # {}
     /\ \A c \in InQueue(back) : ~Starts(c))
    => Set # {}

\* The command of Watched is done within Bound commits, its own not counted. The
\* packet that waits is with the store within as many.
WaitsWithinTheBound == waited <= Bound

\* Nobody waits without end.
EveryCommandIsDone == \A c \in Clients : Waiting(c) ~> ~Waiting(c)
PacketsGoOn == []<>(msg = "sent")

(* ----------------------------- witnesses ----------------------------- *)

NoEndWaitsForAPacketWitness ==
    ~(\E c \in Changing : live[c] = "held" /\ msg = "taken")
NoOpeningBesideAPacketWitness ==
    ~(msg = "taken" /\ \E c \in Openers : live[c] = "taken")
NoOpeningBesideAChangeWitness ==
    ~(\E o \in Openers, c \in Changing : live[o] = "taken" /\ live[c] = "taken")
NoGroupFailsWitness == ~(msg = "taken" /\ big /\ ahead = 0 /\ Taken # {})
NoSubscribeGivesWayWitness == ~gaveWay
NoEndGoesAgainWitness == ~(again # {} /\ \E c \in Openers : live[c] = "taken")
NoCommandWaitsWitness == ~(\E c \in Queued : waited > 0 /\ c = Watched)
=============================================================================
