----------------------- MODULE MChangesWithoutPause -----------------------
(***************************************************************************)
(* MChangesWithoutPause: clients that subscribe and clients that publish,  *)
(* none of which ever pauses, and the line of what cannot go at once.      *)
(*                                                                         *)
(* The rules of the line are those of MChangesTogether. The store is only  *)
(* the answers of the changes, in any order.                               *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Subs,      \* the clients that subscribe
    Pubs,      \* the clients that publish
    Together,  \* the most changes with the store at the same time
    Mutation   \* "none" or the name of a planted defect

ASSUME Subs \cap Pubs = {} /\ Together \in Nat \ {0}
ASSUME Mutation \in {"none", "ChangePassesAPublication", "NewBeforeTheLine"}

VARIABLES
    line,      \* the clients that have a packet in the line, in order
    flights    \* the clients that have a change with the store

vars == <<line, flights>>

Waits(c) == \E i \in 1..Len(line) : line[i] = c
MayGo(c) == IF c \in Pubs THEN flights = {}
            ELSE c \notin flights /\ Cardinality(flights) < Together
Goes(c) == flights' = IF c \in Pubs THEN flights ELSE flights \cup {c}
\* The line is tried before what is new.
Settled == IF line = <<>> \/ Mutation = "NewBeforeTheLine" THEN TRUE ELSE ~MayGo(Head(line))
\* A new change does not pass a publication that waits.
Passes(c) == \/ c \in Pubs
             \/ ~\E p \in Pubs : Waits(p)
             \/ Mutation = "ChangePassesAPublication"

Init == line = <<>> /\ flights = {}

\* A packet that comes is tried at once. The packets of a client that has one
\* in the line are not read.
Comes(c) ==
    /\ ~Waits(c) /\ Settled
    /\ IF MayGo(c) /\ Passes(c) THEN Goes(c) /\ UNCHANGED line
       ELSE line' = Append(line, c) /\ UNCHANGED flights
HeadGoes ==
    /\ line # <<>> /\ MayGo(Head(line))
    /\ Goes(Head(line)) /\ line' = Tail(line)
Answered(c) == c \in flights /\ flights' = flights \ {c} /\ UNCHANGED line

Next ==
    \/ \E c \in Subs \cup Pubs : Comes(c)
    \/ HeadGoes
    \/ \E c \in Subs : Answered(c)
\* The store answers each change, and the line is served. Nobody has to send.
Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(HeadGoes) /\ \A c \in Subs : WF_vars(Answered(c))

---------------------------------------------------------------------------
TypeOK ==
    /\ \A i, j \in 1..Len(line) : i # j => line[i] # line[j]
    /\ \A i \in 1..Len(line) : line[i] \in Subs \cup Pubs
    /\ flights \subseteq Subs /\ Cardinality(flights) <= Together
EveryPublicationGoes == \A p \in Pubs : Waits(p) ~> ~Waits(p)
EveryChangeGoes == \A c \in Subs : Waits(c) ~> ~Waits(c)

\* Situations that must be reached.
NoPublicationBehindAChangeWitness ==
    ~(Len(line) >= 2 /\ line[1] \in Subs /\ line[2] \in Pubs /\ Cardinality(flights) >= 2)
NoChangeBetweenPublicationsWitness ==
    ~(Len(line) >= 3 /\ line[1] \in Pubs /\ line[2] \in Subs /\ line[3] \in Pubs)
=============================================================================
