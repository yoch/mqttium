--------------------------- MODULE MWidePasses ---------------------------
(***************************************************************************)
(* MWidePasses: who has the core after a wide message, with the store in   *)
(* memory.                                                                 *)
(*                                                                         *)
(* That store commits on the thread of the core: nothing is read from the  *)
(* network meanwhile. What came is read by the passes that follow, each of *)
(* which reads a bounded part of it. A client publishes wide messages      *)
(* without a pause: one always waits.                                      *)
(*                                                                         *)
(* The next one goes when a whole pass has found nothing to do for the     *)
(* others, or once they have had the core for as long as the last one held *)
(* it. The others may never leave a pass without work: that limit is what  *)
(* lets the wide message go then.                                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Others,    \* the clients that send something else, and again once it is read
    Batch,     \* the most that one pass reads
    Held,      \* how long a wide message holds the core, counted in passes
    Mutation   \* "none" or the name of a planted defect

ASSUME Batch \in Nat \ {0} /\ Held \in Nat \ {0}
ASSUME Mutation \in {"none", "NoLimit"}

VARIABLES
    net,       \* the clients whose packet came and is not read, the oldest first
    left,      \* the passes that the others still have before the next wide message
    since,     \* the passes since the last wide message
    waited     \* the wide messages that went since each client sent its packet

vars == <<net, left, since, waited>>

Range(s) == {s[k] : k \in 1..Len(s)}
Least(a, b) == IF a < b THEN a ELSE b

Init == net = <<>> /\ left = 0 /\ since = 0 /\ waited = [c \in Others |-> 0]

Sends(c) == /\ c \notin Range(net)
            /\ net' = Append(net, c) /\ waited' = [waited EXCEPT ![c] = 0]
            /\ UNCHANGED <<left, since>>

\* Whether the wide message that waits goes in this pass, behind what it read.
WideGoes == net = <<>> \/ (left = 0 /\ Mutation # "NoLimit")
Pass ==
    /\ net' = SubSeq(net, Least(Batch, Len(net)) + 1, Len(net))
    /\ IF WideGoes
       THEN /\ left' = Held /\ since' = 0
            /\ waited' = [c \in Others |-> IF c \in Range(net') THEN Least(waited[c] + 1, 3) ELSE waited[c]]
       ELSE /\ left' = IF left > 0 THEN left - 1 ELSE 0
            /\ since' = Least(since + 1, Held + 1)
            /\ UNCHANGED waited

Next == Pass \/ \E c \in Others : Sends(c)
Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
TypeOK == /\ Range(net) \subseteq Others /\ left \in 0..Held /\ since \in 0..Held + 1
          /\ waited \in [Others -> 0..3]
\* This holds while what the others may send is read in the time they have.
OthersWaitForOneWide == \A c \in Others : waited[c] <= 1
\* However much the others send, the wide message goes.
WideWaitsForItsTimeOnly == since <= Held
=============================================================================
