----------------------------- MODULE MQos0Room -----------------------------
(***************************************************************************)
(* The room of the messages at QoS 1 and 2 that MQos0Queue has in its     *)
(* queues. MQos0Queue leaves it out.                                      *)
(*                                                                         *)
(* Such a message has a place from the step that gives it to the store    *)
(* until the step that takes it out of its queue, which comes after that  *)
(* of its answer. Once it has its answer and still waits for another one, *)
(* it gives way to one that comes. The first of a queue does not: it is   *)
(* leaving. Without a place a message is refused: its client is not read  *)
(* any further, and the message is tried again only when a step says that *)
(* it gave something back. Each such step has the refused messages tried  *)
(* again once, from the oldest to the first that finds no place.          *)
(*                                                                         *)
(* The places stand for the bytes. A message at QoS 0 that waits has none *)
(* here: it gives way as well, and so keeps none from one at QoS 1 or 2.  *)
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
    state,      \* [Items -> "new", "refused", "open" (in the store), "answered", "left" or
                \* "lost": it gave way]
    from,       \* [Items -> its publisher]
    woken       \* the refused messages are to be tried again
vars == <<state, from, woken>>

Init ==
    /\ Mutation \in Mutations
    /\ state = [i \in Items |-> "new"] /\ from = [i \in Items |-> CHOOSE c \in Clients : TRUE]
    /\ woken = FALSE

In(s) == {i \in Items : state[i] \in s}
Waiting == In({"open", "answered"})
\* The first message of its queue, with its answer: it leaves it in a later step.
IsLeaving(i) == state[i] = "answered" /\ \A j \in Waiting : from[j] = from[i] => i <= j
Soft == {i \in In({"answered"}) : ~IsLeaving(i)}
HasPlace == Cardinality(Waiting \ Soft) < Room
Oldest(S) == {i \in S : \A j \in S : from[j] = from[i] => i <= j}
Try(i) ==
    IF ~HasPlace THEN state' = [state EXCEPT ![i] = "refused"]
    ELSE IF Cardinality(Waiting) < Room THEN state' = [state EXCEPT ![i] = "open"]
    ELSE \E j \in Oldest(Soft) : state' = [state EXCEPT ![i] = "open", ![j] = "lost"]

\* The next message, of a client that has none refused.
Receive ==
    /\ In({"new"}) # {}
    /\ LET i == MinOf(In({"new"}))
       IN /\ \E c \in Clients :
               /\ \A j \in In({"refused"}) : from[j] # c
               /\ from' = [from EXCEPT ![i] = c]
          /\ Try(i)
    /\ UNCHANGED woken

TryAgain ==
    /\ woken
    /\ IF In({"refused"}) = {} THEN woken' = FALSE /\ UNCHANGED state
       ELSE LET i == MinOf(In({"refused"}))
            IN Try(i) /\ woken' = HasPlace
    /\ UNCHANGED from

\* The store answers in order. The message keeps its place, for its queue.
AnswerIsApplied ==
    /\ In({"open"}) # {}
    /\ state' = [state EXCEPT ![MinOf(In({"open"}))] = "answered"]
    /\ woken' = TRUE
    /\ UNCHANGED from

LeaveQueue ==
    /\ \E i \in Items : IsLeaving(i) /\ state' = [state EXCEPT ![i] = "left"]
    /\ woken' = (woken \/ Mutation # "leave-wakes-nobody")
    /\ UNCHANGED from

Done == In({"left", "lost"}) = Items /\ ~woken /\ UNCHANGED vars

Next == Receive \/ TryAgain \/ AnswerIsApplied \/ LeaveQueue \/ Done

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(TryAgain) /\ WF_vars(AnswerIsApplied) /\ WF_vars(LeaveQueue)

-----------------------------------------------------------------------------
TypeOK ==
    /\ state \in [Items -> {"new", "refused", "open", "answered", "left", "lost"}]
    /\ from \in [Items -> Clients] /\ woken \in BOOLEAN

RoomIsKept == Cardinality(Waiting) <= Room

EveryMessageIsAccepted ==
    \A i \in Items : (state[i] = "refused") ~> (state[i] \in {"open", "answered", "left", "lost"})

\* A message is refused, the store has nothing to answer and nothing is to be tried again:
\* only a message that leaves its queue can help.
NoWaitForAQueueWitness ==
    ~(In({"refused"}) # {} /\ In({"open"}) = {} /\ ~woken)

=============================================================================
