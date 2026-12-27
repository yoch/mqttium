---------------------------- MODULE MMemoryOrder ----------------------------
(***************************************************************************)
(* The order of the messages of one publisher when some of them need a     *)
(* command at the store and others do not, for receivers whose messages    *)
(* are kept in memory.                                                     *)
(*                                                                         *)
(* A message needs a command if something of it must outlive the process:  *)
(* a receiver whose session does, or the value that it leaves in its       *)
(* topic. Its copies in memory leave after the commit. A message without a *)
(* command waits for nothing, but for the earlier ones of its publisher    *)
(* and topic that are with the store. The answers leave in the order of    *)
(* the messages.                                                           *)
(*                                                                         *)
(* The room is taken when a message is accepted, before its command is     *)
(* given, and it comes back when the last of the receivers in memory has   *)
(* been written to, or has gone.                                           *)
(*                                                                         *)
(* Who waits for room, and for how long, is MMemoryRoom's.                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Topics,         \* a sequence: the topic of each message
    Stored,         \* the messages that need a command
    Receivers,      \* the sessions in memory, all subscribed to every topic
    Limit,          \* the most messages that have room
    Refusals,       \* how many commands the store may refuse
    PublisherEnds,  \* BOOLEAN: the connection of the publisher may end
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "a-message-passes-one-with-a-command",
    "an-answer-passes-an-earlier-one",
    "copies-leave-before-the-commit",
    "an-answer-leaves-before-the-commit",
    "every-topic-waits-for-a-command",
    "a-refusal-holds-what-follows",
    "a-refusal-keeps-the-room",
    "an-end-gives-room-back-twice",
    "an-end-keeps-the-room-of-what-is-with-the-store",
    "the-end-of-the-publisher-drops-what-was-accepted"
}

VARIABLES
    state,          \* [Messages -> "new", with the "store", "behind" one that is, "sent" to its
                    \* receivers, or "refused"]
    needs,          \* [Messages -> its receivers that have not been written to]
    queue,          \* [Receivers -> the messages that wait for it]
    got,            \* [Receivers -> the messages written to it]
    answers,        \* the messages answered, in that order
    room,           \* the messages that have room, as the broker counts them
    alive,          \* the receivers that are connected
    ended,          \* BOOLEAN: the connection of the publisher is over
    refused         \* how many commands were refused

vars == <<state, needs, queue, got, answers, room, alive, ended, refused>>
Messages == 1..Len(Topics)

\* What `Topics' may be: a configuration names one.
FirstWaitsThenAnother == <<1, 1, 2, 1>>
AllOfOneTopic == <<1, 1, 1, 1>>

Init ==
    /\ Mutation \in Mutations /\ Stored \subseteq Messages
    /\ state = [m \in Messages |-> "new"] /\ needs = [m \in Messages |-> {}]
    /\ queue = [r \in Receivers |-> <<>>] /\ got = [r \in Receivers |-> <<>>]
    /\ answers = <<>> /\ room = 0 /\ alive = Receivers /\ ended = FALSE /\ refused = 0

\* What `m' waits for, once it is accepted.
Before(m) == {n \in 1..(m - 1) : Topics[n] = Topics[m] \/ Mutation = "every-topic-waits-for-a-command"}
MustWait(m, st) ==
    /\ Mutation # "a-message-passes-one-with-a-command"
    /\ \E n \in Before(m) :
        \/ st[n] = "store"
        \/ Mutation = "a-refusal-holds-what-follows" /\ st[n] = "refused"

\* The messages of `S', in their order, go to those that need them.
RECURSIVE InOrder(_)
InOrder(S) ==
    IF S = {} THEN <<>>
    ELSE LET m == CHOOSE x \in S : \A y \in S : x <= y IN <<m>> \o InOrder(S \ {m})
Send(S) ==
    queue' = [r \in Receivers |->
                 queue[r] \o SelectSeq(InOrder(S), LAMBDA m : r \in needs'[m])]

\* The next message is accepted: it has room, or needs none.
Accept(m) ==
    /\ ~ended /\ state[m] = "new" /\ \A n \in 1..(m - 1) : state[n] # "new"
    /\ alive # {} => room < Limit
    /\ needs' = [needs EXCEPT ![m] = alive]
    /\ room' = IF alive = {} THEN room ELSE room + 1
    /\ LET now == IF m \in Stored THEN "store"
                  ELSE IF MustWait(m, state) THEN "behind" ELSE "sent"
       IN /\ state' = [state EXCEPT ![m] = now]
          /\ IF now = "sent" \/ Mutation = "copies-leave-before-the-commit" THEN Send({m})
             ELSE UNCHANGED queue
    /\ UNCHANGED <<got, answers, alive, ended, refused>>

\* The store has answered the first of the commands. What waited behind it goes with it.
Freed(st) == {m \in Messages : st[m] = "behind" /\ ~MustWait(m, st)}
Commits(m) ==
    /\ state[m] = "store" /\ \A n \in 1..(m - 1) : state[n] # "store"
    /\ LET st == [state EXCEPT ![m] = "sent"] IN
        /\ state' = [n \in Messages |-> IF n \in Freed(st) THEN "sent" ELSE st[n]]
        /\ UNCHANGED needs
        /\ Send(Freed(st) \cup IF Mutation = "copies-leave-before-the-commit" THEN {} ELSE {m})
    /\ room' = IF Mutation = "an-end-gives-room-back-twice" /\ needs[m] = {} /\ alive # Receivers
               THEN room - 1 ELSE room
    /\ UNCHANGED <<got, answers, alive, ended, refused>>

Refuses(m) ==
    /\ state[m] = "store" /\ \A n \in 1..(m - 1) : state[n] # "store" /\ refused < Refusals
    /\ LET st == [state EXCEPT ![m] = "refused"] IN
        /\ state' = [n \in Messages |-> IF n \in Freed(st) THEN "sent" ELSE st[n]]
        /\ needs' = [needs EXCEPT ![m] = {}]
        /\ Send(Freed(st))
    /\ room' = IF needs[m] = {} \/ Mutation = "a-refusal-keeps-the-room" THEN room ELSE room - 1
    /\ refused' = refused + 1
    /\ UNCHANGED <<got, answers, alive, ended>>

\* The answer of a message: positive once it is accepted, if it needs no command.
MayBeAnswered(m) ==
    \/ state[m] \in {"behind", "sent", "refused"}
    \/ state[m] = "store" /\ Mutation = "an-answer-leaves-before-the-commit"
Answered == {answers[i] : i \in 1..Len(answers)}
Answers(m) ==
    /\ ~ended /\ m \notin Answered /\ MayBeAnswered(m)
    /\ \/ \A n \in 1..(m - 1) : n \in Answered
       \/ Mutation = "an-answer-passes-an-earlier-one"
    /\ answers' = Append(answers, m)
    /\ UNCHANGED <<state, needs, queue, got, room, alive, ended, refused>>

Writes(r) ==
    /\ r \in alive /\ queue[r] # <<>>
    /\ LET m == Head(queue[r]) IN
        /\ got' = [got EXCEPT ![r] = Append(@, m)]
        /\ needs' = [needs EXCEPT ![m] = @ \ {r}]
        /\ room' = IF needs[m] = {r} THEN room - 1 ELSE room
    /\ queue' = [queue EXCEPT ![r] = Tail(@)]
    /\ UNCHANGED <<state, answers, alive, ended, refused>>

\* A receiver goes, with its session: nothing is kept for it, though the message is with the store.
Leaves(r) ==
    /\ r \in alive /\ alive' = alive \ {r}
    /\ LET last == {m \in Messages : needs[m] = {r}
                        /\ (state[m] = "sent"
                            \/ Mutation # "an-end-keeps-the-room-of-what-is-with-the-store")}
       IN room' = room - Cardinality(last)
    /\ needs' = [m \in Messages |-> needs[m] \ {r}]
    /\ queue' = [queue EXCEPT ![r] = <<>>]
    /\ UNCHANGED <<state, got, answers, ended, refused>>

\* The publisher goes. What was accepted goes on.
PublisherLeaves ==
    /\ PublisherEnds /\ ~ended /\ ended' = TRUE
    /\ IF Mutation = "the-end-of-the-publisher-drops-what-was-accepted"
       THEN /\ state' = [m \in Messages |-> IF state[m] = "behind" THEN "refused" ELSE state[m]]
            /\ room' = room - Cardinality({m \in Messages : state[m] = "behind" /\ needs[m] # {}})
            /\ needs' = [m \in Messages |-> IF state[m] = "behind" THEN {} ELSE needs[m]]
       ELSE UNCHANGED <<state, room, needs>>
    /\ UNCHANGED <<queue, got, answers, alive, refused>>

\* Nothing is left to do.
Rests ==
    /\ \A m \in Messages : state[m] \in {"sent", "refused"} \/ (ended /\ state[m] = "new")
    /\ \A r \in Receivers : queue[r] = <<>>
    /\ ended \/ Len(answers) = Len(Topics)
    /\ UNCHANGED vars

Next ==
    \/ \E m \in Messages : Accept(m) \/ Commits(m) \/ Refuses(m) \/ Answers(m)
    \/ \E r \in Receivers : Writes(r) \/ Leaves(r)
    \/ PublisherLeaves \/ Rests

Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A m \in Messages : WF_vars(Accept(m)) /\ WF_vars(Commits(m) \/ Refuses(m)) /\ WF_vars(Answers(m))
    /\ \A r \in Receivers : WF_vars(Writes(r))

----------------------------------------------------------------------------
TypeOK ==
    /\ state \in [Messages -> {"new", "store", "behind", "sent", "refused"}]
    /\ needs \in [Messages -> SUBSET Receivers] /\ alive \subseteq Receivers
    /\ room \in 0..Limit /\ refused \in 0..Refusals /\ ended \in BOOLEAN

\* Each receiver gets the messages of a topic in their order.
EachTopicInOrder ==
    \A r \in Receivers : \A i, j \in 1..Len(got[r]) :
        i < j /\ Topics[got[r][i]] = Topics[got[r][j]] => got[r][i] < got[r][j]
AnswersInOrder == \A i, j \in 1..Len(answers) : i < j => answers[i] < answers[j]

\* The room is what the messages that somebody in memory still needs take, no more and no less.
RoomIsExact == room = Cardinality({m \in Messages : needs[m] # {}})

\* Nothing that needs a command is given or answered before the commit.
AfterTheCommit ==
    /\ \A r \in Receivers : \A i \in 1..Len(got[r]) : state[got[r][i]] = "sent"
    /\ \A m \in Answered : state[m] # "store"

\* A message waits for a command only behind one of its own topic.
NobodyWaitsForAnotherTopic ==
    \A m \in Messages : state[m] = "behind" =>
        \E n \in 1..(m - 1) : Topics[n] = Topics[m] /\ state[n] = "store"

\* Whoever stays gets every message that was answered and not refused.
Got(r, m) == \E i \in 1..Len(got[r]) : got[r][i] = m
EveryAnsweredMessageArrives ==
    \A m \in Messages : \A r \in Receivers :
        (state[m] \in {"behind", "sent"} /\ r \in needs[m]) ~> (Got(r, m) \/ r \notin alive)

NoWaitBehindACommandWitness == \A m \in Messages : state[m] # "behind"
NoReceiverGoneBeforeTheCommitWitness ==
    \A m \in Messages : ~(state[m] = "store" /\ needs[m] = {} /\ alive # Receivers /\ m = 1 /\ got = [r \in Receivers |-> <<>>])
NoTwoFreedAtOnceWitness == \A r \in Receivers : Len(queue[r]) < 3
NoRefusalBeforeOneThatWaitsWitness ==
    ~(\E m \in Messages : state[m] = "refused" /\ \E n \in Messages : n > m /\ state[n] = "sent" /\ n \notin Stored)
=============================================================================
