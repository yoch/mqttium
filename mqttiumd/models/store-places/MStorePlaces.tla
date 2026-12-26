---------------------------- MODULE MStorePlaces ----------------------------
(***************************************************************************)
(* The places at the store, while the publishers have more messages for it *)
(* than it takes. The messages wait in a line that is never empty. A       *)
(* client that fell behind gets one stored message after the other, and    *)
(* each needs one more command, for its acknowledgement. Once in the run   *)
(* many clients are lost together, and their Wills go to the store.        *)
(*                                                                         *)
(* The owner takes an input in one step: its command enters the box, and   *)
(* leaves it for the store in its order. A commit takes all that the store *)
(* has when it begins, at any time after the one before, and is answered   *)
(* whole.                                                                  *)
(* The owner is fast: between two answers it does all that it can. So a    *)
(* wait is counted in commits.                                             *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
    Store,          \* the commands that the store has at once
    Box,            \* the places of the box
    Answers,        \* the commands in the box and at the store together
    Limit,          \* the messages among them
    Window,         \* the acknowledgements that the client has under way at most
    Behind,         \* the stored messages of the client: at most, and at the start
    Wills,          \* the Wills of the clients that are lost together
    Together,       \* the Wills in the box and at the store
    AckWait,        \* the bounds of the two waits, in commits
    LineWait,
    AllowUnknown,   \* the outcome of a message may be unknown: it is asked for later
    AllowFenced,    \* once, two messages are refused for the routes, and go again later
    Mutation

ASSUME Mutation \in {"none", "NoLimit", "FencedGoesPastTheLimit", "LimitForAll",
                     "PlaceIsLost"}

Acks == 1..Window
Message == 0        \* in the box, beside the number of an acknowledgement
Question == -1      \* a message whose outcome is asked for
Will == -2

VARIABLES
    box,        \* commands in their order
    queue,      \* at the store, for the next commit
    run,        \* at the store, in the commit that runs
    parked,     \* acknowledgements that were read and have no command yet
    age,        \* for each acknowledgement under way, the commits since; NONE without
    behind,     \* messages stored for the client and not finished
    unknown,    \* messages of unknown outcome, not asked for yet
    kept,       \* messages that were fenced and go again
    fenced,     \* some were
    wills,      \* Wills that have no command yet
    came,       \* the clients were lost
    retry,      \* the head of the line may be tried
    lost,       \* messages that count for ever: a planted defect
    headAge     \* the commits since the line gave a message

vars == <<box, queue, run, parked, age, behind, unknown, kept, fenced, wills, came,
          retry, lost, headAge>>

NONE == -1
Min(a, b) == IF a <= b THEN a ELSE b
Nothing == [m |-> 0, q |-> 0, w |-> 0, a |-> {}]
Size(part) == part.m + part.q + part.w + Cardinality(part.a)
InStore == Size(queue) + Size(run)
InBox(what) == Cardinality({i \in DOMAIN box : box[i] = what})

\* Messages in the box and at the store.
Given == InBox(Message) + InBox(Question) + queue.m + queue.q + run.m + run.q

WillsGiven == InBox(Will) + queue.w + run.w

\* What the limit counts: a message until the store has said what became of it.
Counted ==
    CASE Mutation = "FencedGoesPastTheLimit" -> Given + unknown
      [] Mutation = "LimitForAll" -> Len(box) + InStore + unknown + kept
      [] OTHER -> Given + unknown + kept + lost

Room == Len(box) < Box /\ Len(box) + InStore < Answers
WillGoes == Room /\ came /\ wills > 0 /\ WillsGiven < Together
MessageGoes == Room /\ (Mutation = "NoLimit" \/ Counted < Limit)
AckGoes == parked # <<>> /\ Room /\ (Mutation = "LimitForAll" => Counted < Limit)

ToStoreGoes == box # <<>> /\ InStore < Store
AtRest == ~ToStoreGoes /\ ~retry /\ ~AckGoes

----------------------------------------------------------------------------
\* What the box holds leaves it first, after each step. A full box gives a place back.
ToStore ==
    /\ ToStoreGoes
    /\ LET c == Head(box) IN
       queue' = CASE c = Message -> [queue EXCEPT !.m = @ + 1]
                  [] c = Question -> [queue EXCEPT !.q = @ + 1]
                  [] c = Will -> [queue EXCEPT !.w = @ + 1]
                  [] OTHER -> [queue EXCEPT !.a = @ \cup {c}]
    /\ box' = Tail(box) /\ retry' = (retry \/ Len(box) = Box)
    /\ UNCHANGED <<run, parked, age, behind, unknown, kept, fenced, wills, came, lost,
                   headAge>>

\* The head of the line, the Wills before the messages. If it cannot go, it keeps its place
\* until the next answer, and the acknowledgements have their turn.
TryLine ==
    /\ ~ToStoreGoes /\ retry
    /\ IF WillGoes
       THEN box' = Append(box, Will) /\ wills' = wills - 1 /\ UNCHANGED <<retry, headAge>>
       ELSE IF MessageGoes
       THEN box' = Append(box, Message) /\ headAge' = 0 /\ UNCHANGED <<retry, wills>>
       ELSE retry' = FALSE /\ UNCHANGED <<box, wills, headAge>>
    /\ UNCHANGED <<queue, run, parked, age, behind, unknown, kept, fenced, came, lost>>

TakeAck ==
    /\ ~ToStoreGoes /\ ~retry /\ AckGoes
    /\ box' = Append(box, Head(parked)) /\ parked' = Tail(parked)
    /\ UNCHANGED <<queue, run, age, behind, unknown, kept, fenced, wills, came, retry, lost,
                   headAge>>

\* Their connections end at once.
ClientsAreLost ==
    /\ AtRest /\ ~came /\ wills > 0
    /\ came' = TRUE /\ retry' = TRUE
    /\ UNCHANGED <<box, queue, run, parked, age, behind, unknown, kept, fenced, wills, lost,
                   headAge>>

Commit ==
    /\ Size(run) = 0 /\ Size(queue) > 0
    /\ run' = queue /\ queue' = Nothing
    /\ UNCHANGED <<box, parked, age, behind, unknown, kept, fenced, wills, came, retry, lost,
                   headAge>>

\* The answer of the commit that runs. The client gets its messages, and acknowledges each
\* at once. Of the messages of the commit, `u` have an unknown outcome and `f` were fenced.
Answer(u, f) ==
    /\ AtRest /\ Size(run) > 0
    /\ u + f <= run.m
    /\ LET stored == run.m + run.q - u - f
           left == Min(Behind, behind + stored - Cardinality(run.a))
           under == {a \in Acks : age[a] # NONE} \ run.a
           new == Min(Window, left) - Cardinality(under)
           free == Acks \ under
           \* The first ones that are free, in their order.
           first == {a \in free : Cardinality({b \in free : b < a}) < new}
           order == SelectSeq([i \in 1..Window |-> i], LAMBDA i : i \in first)
       IN /\ behind' = left
          /\ age' = [a \in Acks |-> IF a \in first THEN 0
                                    ELSE IF a \in under THEN Min(age[a] + 1, AckWait + 1)
                                    ELSE NONE]
          /\ parked' = parked \o order
    /\ unknown' = unknown + u /\ kept' = kept + f /\ fenced' = (fenced \/ f > 0)
    /\ run' = Nothing
    /\ retry' = TRUE
    /\ headAge' = Min(headAge + 1, LineWait + 1)
    /\ UNCHANGED <<box, queue, wills, came, lost>>

AnyAnswer ==
    \E u \in 0..(IF AllowUnknown /\ unknown + InBox(Question) + queue.q + run.q = 0
                THEN 1 ELSE 0),
       f \in 0..(IF AllowFenced /\ ~fenced THEN 2 ELSE 0) : Answer(u, f)

\* The deadline of a message of unknown outcome: the store is asked. Not limited.
Ask ==
    /\ AtRest /\ unknown > 0 /\ Room
    /\ box' = Append(box, Question) /\ unknown' = unknown - 1
    /\ UNCHANGED <<queue, run, parked, age, behind, kept, fenced, wills, came, retry, lost,
                   headAge>>

\* The deadline of a fenced message: it goes again, before the line. It kept its place.
\* PlaceIsLost: it takes a second one.
GoAgain ==
    /\ AtRest /\ kept > 0 /\ Room
    /\ box' = Append(box, Message) /\ kept' = kept - 1
    /\ lost' = IF Mutation = "PlaceIsLost" THEN lost + 1 ELSE lost
    /\ UNCHANGED <<queue, run, parked, age, behind, unknown, fenced, wills, came, retry, headAge>>

Init ==
    /\ box = <<>> /\ queue = Nothing /\ run = Nothing
    /\ behind = Behind
    /\ parked = [i \in 1..Min(Window, Behind) |-> i]
    /\ age = [a \in Acks |-> IF a <= Behind THEN 0 ELSE NONE]
    /\ unknown = 0 /\ kept = 0 /\ fenced = FALSE /\ wills = Wills /\ came = FALSE
    /\ retry = TRUE /\ lost = 0 /\ headAge = 0

Next == ToStore \/ TryLine \/ TakeAck \/ Commit \/ AnyAnswer \/ Ask \/ GoAgain \/ ClientsAreLost
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(ToStore \/ TryLine \/ TakeAck \/ AnyAnswer) /\ WF_vars(Commit)
                 /\ SF_vars(Ask) /\ SF_vars(GoAgain)

----------------------------------------------------------------------------
Part == [m : 0..Store, q : 0..1, w : 0..Together, a : SUBSET Acks]
TypeOK ==
    /\ Len(box) <= Box /\ \A i \in DOMAIN box : box[i] \in Acks \cup {Message, Question, Will}
    /\ queue \in Part /\ run \in Part /\ InStore <= Store
    /\ Len(box) + InStore <= Answers
    /\ age \in [Acks -> -1..(AckWait + 1)]
    /\ fenced \in BOOLEAN /\ wills \in 0..Wills /\ came \in BOOLEAN /\ WillsGiven <= Together
    /\ behind \in 0..Behind /\ unknown \in 0..1 /\ kept \in 0..2
    /\ retry \in BOOLEAN /\ lost \in 0..Limit /\ headAge \in 0..(LineWait + 1)

\* The messages leave the rest of the places to what ends work.
MessagesLeaveRoom == Given <= Limit

\* An acknowledgement has its answer within these commits.
AcksDoNotWait == \A a \in Acks : age[a] <= AckWait

\* The line gives a message within these commits.
TheLineMoves == headAge <= LineWait

\* The same without a number: messages that wait for a deadline may hold every place.
TheLineGoesOn == []<>(headAge = 0)

\* What the rule does not promise: a client that is behind, and answers at once, catches up.
TheClientComesBack == []<>(behind <= Window)

NoLimitReachedWitness == ~(AtRest /\ Room /\ Counted >= Limit)
NoAckWithoutPlaceWitness == ~(AtRest /\ parked # <<>>)
NoAckBesideTheWillsWitness == ~(AtRest /\ WillsGiven = Together /\ wills > 0 /\ parked # <<>>)
NoQueueInTheBoxWitness == ~(AtRest /\ \E i \in DOMAIN box : box[i] > 0)
NoQuestionAtTheLimitWitness == ~(InBox(Question) > 0 /\ Counted >= Limit)
=============================================================================
