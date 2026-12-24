----------------------------- MODULE MQos0Room -----------------------------
(***************************************************************************)
(* The room of the messages at QoS 1 and 2 that MQos0Queue has in its     *)
(* queues. MQos0Queue leaves it out.                                      *)
(*                                                                         *)
(* Such a message has a place from the step that gives it to the store    *)
(* until the step that takes it out of its queue, which comes after that  *)
(* of its answer. Without a place it is refused: its client is not read   *)
(* any further, and the message is tried again only when a step says that *)
(* it gave something back. Each such step has the refused messages tried  *)
(* again once, from the oldest to the first that finds no place.          *)
(*                                                                         *)
(* The places stand for the bytes. A message at QoS 0 that waits has none *)
(* here: it gives way to one at QoS 1 or 2, and so keeps none from it.    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    N,          \* messages at QoS 1 or 2, received in order 1..N
    Clients,    \* the publishers: one queue for each
    Room,       \* the places
    Mutation    \* "none", or the one rule left out

Mutations == {"none", "leave-wakes-nobody"}

Items == 1..N
MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    state,      \* [Items -> "new", "refused", "open" (in the store), "answered" or "left"]
    from,       \* [Items -> its publisher]
    woken       \* the refused messages are to be tried again
vars == <<state, from, woken>>

Init ==
    /\ Mutation \in Mutations
    /\ state = [i \in Items |-> "new"] /\ from = [i \in Items |-> CHOOSE c \in Clients : TRUE]
    /\ woken = FALSE

In(s) == {i \in Items : state[i] \in s}
Waiting == In({"open", "answered"})
HasPlace == Cardinality(Waiting) < Room
Try(i) == IF HasPlace THEN "open" ELSE "refused"

\* The next message, of a client that has none refused.
Receive ==
    /\ In({"new"}) # {}
    /\ LET i == MinOf(In({"new"}))
       IN \E c \in Clients :
            /\ \A j \in In({"refused"}) : from[j] # c
            /\ from' = [from EXCEPT ![i] = c]
            /\ state' = [state EXCEPT ![i] = Try(i)]
    /\ UNCHANGED woken

TryAgain ==
    /\ woken
    /\ IF In({"refused"}) = {} THEN woken' = FALSE /\ UNCHANGED state
       ELSE LET i == MinOf(In({"refused"}))
            IN state' = [state EXCEPT ![i] = Try(i)] /\ woken' = HasPlace
    /\ UNCHANGED from

\* The store answers in order. The message keeps its place, for its queue.
AnswerIsApplied ==
    /\ In({"open"}) # {}
    /\ state' = [state EXCEPT ![MinOf(In({"open"}))] = "answered"]
    /\ woken' = TRUE
    /\ UNCHANGED from

\* The first message of a queue leaves it, in a later step.
LeaveQueue ==
    /\ \E i \in In({"answered"}) :
        /\ \A j \in Waiting : from[j] = from[i] => i <= j
        /\ state' = [state EXCEPT ![i] = "left"]
    /\ woken' = (woken \/ Mutation # "leave-wakes-nobody")
    /\ UNCHANGED from

Done == In({"left"}) = Items /\ ~woken /\ UNCHANGED vars

Next == Receive \/ TryAgain \/ AnswerIsApplied \/ LeaveQueue \/ Done

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(TryAgain) /\ WF_vars(AnswerIsApplied) /\ WF_vars(LeaveQueue)

-----------------------------------------------------------------------------
TypeOK ==
    /\ state \in [Items -> {"new", "refused", "open", "answered", "left"}]
    /\ from \in [Items -> Clients] /\ woken \in BOOLEAN

RoomIsKept == Cardinality(Waiting) <= Room

EveryMessageIsAccepted ==
    \A i \in Items : (state[i] = "refused") ~> (state[i] \in {"open", "answered", "left"})

\* A message is refused, the store has nothing to answer and nothing is to be tried again:
\* only a message that leaves its queue can help.
NoWaitForAQueueWitness ==
    ~(In({"refused"}) # {} /\ In({"open"}) = {} /\ ~woken)

=============================================================================
