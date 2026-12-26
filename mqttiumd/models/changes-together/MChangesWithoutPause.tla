----------------------- MODULE MChangesWithoutPause -----------------------
(***************************************************************************)
(* MChangesWithoutPause: clients that subscribe and clients that publish,  *)
(* none of which ever pauses, the line of what cannot go at once, and what *)
(* waits outside the line: the read of the Wills, the end of a session     *)
(* with subscriptions. That may wait for something else too, a place or a  *)
(* receipt, and for as long as it likes: it is ready or not.               *)
(*                                                                         *)
(* The rules of the line are those of MChangesTogether. The store is only  *)
(* the answers of the changes, in any order.                               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Subs,      \* the clients that subscribe
    Pubs,      \* the clients that publish
    Outs,      \* what waits outside the line for a moment without a change
    Together,  \* the most changes with the store at the same time
    Mutation   \* "none" or the name of a planted defect

ASSUME Subs \cap Pubs = {} /\ Outs \cap (Subs \cup Pubs) = {} /\ Together \in Nat \ {0}
ASSUME Mutation \in {"none", "AlwaysGivesWay", "NeverCloses", "NewBeforeTheLine",
                     "OnlyNewOnesStop", "OnlyTheLineCounts", "TheHeadDoesNotGiveWay",
                     "WaitsForWhatIsNotReady"}

VARIABLES
    line,      \* the clients that have a packet in the line, in order
    flights,   \* the clients that have a change with the store
    awaited,   \* something was told to wait for the end of the changes in flight
    out,       \* what waits outside the line
    ready,     \* those of Outs that only a change in flight can hold
    gave       \* the change at the head of the line has let the others go before it

vars == <<line, flights, awaited, out, ready, gave>>

Waits(c) == \E i \in 1..Len(line) : line[i] = c
\* Those that would go at once without a change in flight.
Held == IF Mutation = "WaitsForWhatIsNotReady" THEN out ELSE out \cap ready
\* They go before the first change of the next group, which waits for them once.
GivesWay == flights = {} /\ Held # {} /\ ~gave /\ Mutation # "TheHeadDoesNotGiveWay"
\* Something waits for the end of the changes in flight: no other joins them.
Closed == awaited /\ Mutation \notin {"NeverCloses", "OnlyNewOnesStop"}
MayGo(c) == IF c \in Pubs THEN flights = {}
            ELSE c \notin flights /\ Cardinality(flights) < Together /\ ~GivesWay /\ ~Closed
\* A change that waits for its own client, or for a place, does not count.
Told(c) == c \in Pubs /\ flights # {}
Goes(c) == flights' = IF c \in Pubs THEN flights ELSE flights \cup {c}
\* The line is tried before what is new.
Settled == IF line = <<>> \/ Mutation = "NewBeforeTheLine" THEN TRUE
           ELSE ~MayGo(Head(line)) /\ (Told(Head(line)) => awaited)
StopsWhenNew(c) == Mutation = "OnlyNewOnesStop" /\ c \in Subs /\ awaited

Init == /\ line = <<>> /\ flights = {} /\ awaited = FALSE /\ out = {} /\ ready = Outs
        /\ gave = FALSE

\* A packet that comes is tried at once. The packets of a client that has one
\* in the line are not read.
Comes(c) ==
    /\ ~Waits(c) /\ Settled
    /\ IF MayGo(c) /\ ~StopsWhenNew(c) THEN Goes(c) /\ UNCHANGED <<line, awaited>>
       ELSE /\ line' = Append(line, c) /\ awaited' = (awaited \/ Told(c))
            /\ UNCHANGED flights
    /\ UNCHANGED <<out, ready, gave>>
HeadGoes ==
    /\ line # <<>> /\ MayGo(Head(line))
    /\ Goes(Head(line)) /\ line' = Tail(line) /\ gave' = FALSE
    /\ UNCHANGED <<awaited, out, ready>>
HeadIsTold ==
    /\ line # <<>> /\ ~awaited /\ ~MayGo(Head(line)) /\ Told(Head(line))
    /\ awaited' = TRUE /\ UNCHANGED <<line, flights, out, ready, gave>>
\* One turn of the core: it asks who is ready, and they go together. If nobody
\* is, the head goes in the same turn.
HeadGivesWay ==
    /\ line # <<>> /\ Head(line) \in Subs /\ GivesWay
    /\ out' = out \ ready /\ gave' = (Mutation \notin {"AlwaysGivesWay", "WaitsForWhatIsNotReady"})
    /\ UNCHANGED <<line, flights, awaited, ready>>
ComesOutside(o) ==
    /\ o \notin out /\ out' = out \cup {o} /\ UNCHANGED <<line, flights, awaited, ready, gave>>
OutsiderIsTold ==
    /\ flights # {} /\ Held # {} /\ ~awaited /\ Mutation # "OnlyTheLineCounts"
    /\ awaited' = TRUE /\ UNCHANGED <<line, flights, out, ready, gave>>
GoesOutside(o) ==
    /\ o \in out \cap ready /\ flights = {} /\ out' = out \ {o}
    /\ UNCHANGED <<line, flights, awaited, ready, gave>>
\* A place is taken or left, a receipt is lent or given back: at any time.
ReadinessTurns(o) ==
    /\ ready' = IF o \in ready THEN ready \ {o} ELSE ready \cup {o}
    /\ UNCHANGED <<line, flights, awaited, out, gave>>
Answered(c) ==
    /\ c \in flights /\ flights' = flights \ {c}
    /\ awaited' = (awaited /\ flights' # {}) /\ UNCHANGED <<line, out, ready, gave>>

Next ==
    \/ \E c \in Subs \cup Pubs : Comes(c)
    \/ HeadGoes \/ HeadIsTold \/ HeadGivesWay \/ OutsiderIsTold
    \/ \E o \in Outs : ComesOutside(o)
    \/ \E o \in Outs : GoesOutside(o)
    \/ \E o \in Outs : ReadinessTurns(o)
    \/ \E c \in Subs : Answered(c)
\* The store answers each change, and what waits is served. Nobody has to send,
\* nor to become ready.
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(HeadGivesWay \/ HeadGoes) /\ WF_vars(HeadIsTold) /\ WF_vars(OutsiderIsTold)
        /\ \A o \in Outs : WF_vars(GoesOutside(o))
        /\ \A c \in Subs : WF_vars(Answered(c))

---------------------------------------------------------------------------
TypeOK ==
    /\ \A i, j \in 1..Len(line) : i # j => line[i] # line[j]
    /\ \A i \in 1..Len(line) : line[i] \in Subs \cup Pubs
    /\ (awaited => flights # {}) /\ out \subseteq Outs /\ ready \subseteq Outs
    /\ (gave => line # <<>> /\ Head(line) \in Subs)
    /\ flights \subseteq Subs /\ Cardinality(flights) <= Together
EveryPublicationGoes == \A p \in Pubs : Waits(p) ~> ~Waits(p)
\* Sooner or later, if it is ready from some moment on.
EveryOutsiderGoes == \A o \in Outs : (o \in out /\ [](o \in ready)) ~> (o \notin out)
EveryChangeGoes == \A c \in Subs : Waits(c) ~> ~Waits(c)

\* Situations that must be reached.
NoPublicationBehindAChangeWitness ==
    ~(Len(line) >= 2 /\ line[1] \in Subs /\ line[2] \in Pubs /\ Cardinality(flights) >= 2)
NoChangeBetweenPublicationsWitness ==
    ~(Len(line) >= 3 /\ line[1] \in Pubs /\ line[2] \in Subs /\ line[3] \in Pubs)
NoneWaitsOutsideWitness == ~(out \cap ready # {} /\ line # <<>> /\ line[1] \in Subs /\ flights = {})
NoChangePassesWhatIsNotReadyWitness == ~(out # {} /\ out \cap ready = {} /\ Cardinality(flights) >= 2)
=============================================================================
