----------------------- MODULE MChangesWithoutPause -----------------------
(***************************************************************************)
(* MChangesWithoutPause: clients that subscribe and clients that publish,  *)
(* none of which ever pauses, the line of what cannot go at once, and what *)
(* waits outside the line: the read of the Wills, a session command.       *)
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
ASSUME Mutation \in {"none", "NeverCloses", "NewBeforeTheLine", "OnlyNewOnesStop",
                     "OnlyTheLineCounts", "TheHeadDoesNotGiveWay"}

VARIABLES
    line,      \* the clients that have a packet in the line, in order
    flights,   \* the clients that have a change with the store
    awaited,   \* something was told to wait for the end of the changes in flight
    out        \* what waits outside the line

vars == <<line, flights, awaited, out>>

Waits(c) == \E i \in 1..Len(line) : line[i] = c
\* What waits outside the line goes before the first change of the next group.
GivesWay == flights = {} /\ out # {} /\ Mutation # "TheHeadDoesNotGiveWay"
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

Init == line = <<>> /\ flights = {} /\ awaited = FALSE /\ out = {}

\* A packet that comes is tried at once. The packets of a client that has one
\* in the line are not read.
Comes(c) ==
    /\ ~Waits(c) /\ Settled
    /\ IF MayGo(c) /\ ~StopsWhenNew(c) THEN Goes(c) /\ UNCHANGED <<line, awaited>>
       ELSE /\ line' = Append(line, c) /\ awaited' = (awaited \/ Told(c))
            /\ UNCHANGED flights
    /\ UNCHANGED out
HeadGoes ==
    /\ line # <<>> /\ MayGo(Head(line))
    /\ Goes(Head(line)) /\ line' = Tail(line) /\ UNCHANGED <<awaited, out>>
HeadIsTold ==
    /\ line # <<>> /\ ~awaited /\ ~MayGo(Head(line)) /\ Told(Head(line))
    /\ awaited' = TRUE /\ UNCHANGED <<line, flights, out>>
\* Without a change in flight, it goes at once.
ComesOutside(o) ==
    /\ o \notin out /\ flights # {} /\ out' = out \cup {o}
    /\ awaited' = (awaited \/ Mutation # "OnlyTheLineCounts")
    /\ UNCHANGED <<line, flights>>
GoesOutside(o) ==
    /\ o \in out /\ flights = {} /\ out' = out \ {o} /\ UNCHANGED <<line, flights, awaited>>
Answered(c) ==
    /\ c \in flights /\ flights' = flights \ {c}
    /\ awaited' = (awaited /\ flights' # {}) /\ UNCHANGED <<line, out>>

Next ==
    \/ \E c \in Subs \cup Pubs : Comes(c)
    \/ HeadGoes \/ HeadIsTold
    \/ \E o \in Outs : ComesOutside(o)
    \/ \E o \in Outs : GoesOutside(o)
    \/ \E c \in Subs : Answered(c)
\* The store answers each change, and the line is served. Nobody has to send.
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(HeadGoes) /\ WF_vars(HeadIsTold)
        /\ \A o \in Outs : WF_vars(GoesOutside(o))
        /\ \A c \in Subs : WF_vars(Answered(c))

---------------------------------------------------------------------------
TypeOK ==
    /\ \A i, j \in 1..Len(line) : i # j => line[i] # line[j]
    /\ \A i \in 1..Len(line) : line[i] \in Subs \cup Pubs
    /\ (awaited => flights # {}) /\ out \subseteq Outs
    /\ flights \subseteq Subs /\ Cardinality(flights) <= Together
EveryPublicationGoes == \A p \in Pubs : Waits(p) ~> ~Waits(p)
EveryOutsiderGoes == \A o \in Outs : (o \in out) ~> (o \notin out)
EveryChangeGoes == \A c \in Subs : Waits(c) ~> ~Waits(c)

\* Situations that must be reached.
NoPublicationBehindAChangeWitness ==
    ~(Len(line) >= 2 /\ line[1] \in Subs /\ line[2] \in Pubs /\ Cardinality(flights) >= 2)
NoChangeBetweenPublicationsWitness ==
    ~(Len(line) >= 3 /\ line[1] \in Pubs /\ line[2] \in Subs /\ line[3] \in Pubs)
NoneWaitsOutsideWitness == ~(out # {} /\ line # <<>> /\ line[1] \in Subs /\ flights = {})
=============================================================================
