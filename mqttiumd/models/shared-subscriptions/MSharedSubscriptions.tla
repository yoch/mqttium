-------------------------- MODULE MSharedSubscriptions --------------------------
(***************************************************************************)
(* The member of a group that gets a message. The clients that subscribe to *)
(* one shared subscription are a group, and it gets one copy of each        *)
(* message. The broker chooses the member in one pass, which begins after   *)
(* the last one chosen: the first that is connected with room in its        *)
(* window, else the first that is connected with room in its queue, else    *)
(* the first that is away with room in its queue. Members connect, leave,   *)
(* end and refuse between two messages, and a client may be in both groups  *)
(* and have a subscription of its own.                                      *)
(*                                                                         *)
(* The rule is written twice: as the pass of the broker (Chosen), and by    *)
(* what the queues show once the message is given (ChosenWell).             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Clients,       \* numbers
    First, Second, \* the members of the two groups at the start
    Own,           \* the clients that have a subscription of their own too
    Denied,        \* those that may not read the topic
    Short,         \* those whose session ends with their connection
    Messages,      \* how many are published, 1 to Messages
    Zero,          \* those among them that are at QoS 0
    Window,        \* the messages that a client may have unanswered
    Cap,           \* the messages that the broker holds for a client
    Changes,       \* the joins, the leaves and the plans that are refused
    Mutation       \* "none", or the name of a planted defect

Groups == {1, 2}
ASSUME /\ Clients \subseteq 1..3
       /\ First \cup Second \cup Own \cup Denied \cup Short \subseteq Clients
       /\ Zero \subseteq 1..Messages
       /\ Window \in 1..Cap

VARIABLES
    conn,     \* each client: "up", "away", "ending" (its session is about to end), "gone"
    queue,    \* the copies held for it, from the oldest: a message, and a group or 0
    members,  \* of each group, in the order of the pass
    turn,     \* where the next pass begins, after this member
    next,     \* the next message
    given,    \* to how many clients the copy of each group was given
    passed,   \* how often each member was as well placed as the one chosen, since
              \* its last copy
    changes,  \* how many joins, leaves and refused plans there were
    right     \* each choice was the right one

vars == <<conn, queue, members, turn, next, given, passed, changes, right>>

Is(name) == Mutation = name
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Range(s) == {s[i] : i \in 1..Len(s)}
InOrder(S) == [i \in 1..Cardinality(S) |->
                  CHOOSE c \in S : Cardinality({d \in S : d < c}) = i - 1]
Nobody == [c \in Clients |-> 0]

Init ==
    /\ conn = [c \in Clients |-> "up"] /\ queue = [c \in Clients |-> <<>>]
    /\ members = <<InOrder(First), InOrder(Second)>> /\ turn = <<0, 0>>
    /\ next = 1 /\ given = [n \in 1..Messages |-> <<0, 0>>]
    /\ passed = <<Nobody, Nobody>> /\ changes = 0 /\ right = TRUE

---------------------------------------------------------------------------
\* What a member can do with message n when `held` are held for it: 1 to its
\* client at once, 2 behind its window, 3 to the store, 4 its queue is full,
\* 5 never.
Place(c, n, held) ==
    LET ends == conn[c] = "gone" \/ (conn[c] = "ending" /\ ~Is("a-session-that-ends-is-chosen"))
        up == conn[c] = "up"
    IN CASE ends \/ c \in Denied -> 5
         [] ~up /\ n \in Zero /\ ~Is("one-that-is-away-is-chosen-at-qos-0") -> 5
         [] n \notin Zero /\ held >= Cap -> 4
         [] ~up -> IF Is("one-that-is-away-is-as-good") THEN 1 ELSE 3
         [] n \in Zero \/ held < Window \/ Is("a-queue-is-as-good-as-a-window") -> 1
         [] OTHER -> 2

\* The pass over group g, when the message has `more` copies for each client
\* already.
Chosen(g, n, more) ==
    LET size == Len(members[g])
        from == IF turn[g] < size THEN turn[g] ELSE 0
        at(i) == ((from + i) % size) + 1
        member(i) == members[g][at(i)]
        counted(c) == IF Is("copies-of-one-message-do-not-count") THEN 0 ELSE more[c]
        place == [i \in 0..(size - 1) |->
                     Place(member(i), n, Len(queue[member(i)]) + counted(member(i)))]
        may == {i \in DOMAIN place :
                   /\ place[i] <= 3
                   /\ Is("a-full-member-ends-the-pass") => \A j \in 0..i : place[j] # 4}
        best == Min({place[i] : i \in may})
        first == Min({i \in may : place[i] = best})
    IN IF size = 0 \/ may = {}
       THEN [who |-> 0, turn |-> turn[g], as_good |-> {}]
       ELSE [who |-> member(first), turn |-> at(first),
             as_good |-> {member(i) : i \in {j \in may : place[j] = best}}]

\* A message whose copies are held: those at QoS 0 are not.
Copies(c, n, g, who) == IF who = c /\ n \notin Zero THEN <<<<n, g>>>> ELSE <<>>
\* Those of the clients that subscribe for themselves come first.
OwnCopies(n) ==
    [c \in Clients |-> IF c \in Own /\ n \notin Zero /\ Place(c, n, Len(queue[c])) <= 3
                       THEN <<<<n, 0>>>> ELSE <<>>]
Lengths(copies) == [c \in Clients |-> Len(copies[c])]

\* What must be so once message n is given: `who` has it for group g, or nobody.
ChosenWell(g, n, who, after) ==
    LET able == {c \in Range(members[g]) \ Denied :
                    conn[c] = "up" \/ (conn[c] = "away" /\ n \notin Zero)}
        connected == {c \in able : conn[c] = "up"}
        hold(S, number) == n \notin Zero /\ \A c \in S : Len(after[c]) >= number
        waits == \E i \in (Window + 1)..Len(after[who]) : after[who][i] = <<n, g>>
    IN IF who = 0 THEN able = {} \/ hold(able, Cap)
       ELSE /\ who \in able
            /\ (who \notin connected /\ connected # {}) => hold(connected, Cap)
            /\ (who \in connected /\ waits) => hold(connected, Window)

Publishes ==
    /\ next <= Messages
    /\ LET n == next
           own == OwnCopies(n)
           one == Chosen(1, n, Lengths(own))
           two == Chosen(2, n, Lengths([c \in Clients |-> own[c] \o Copies(c, n, 1, one.who)]))
           plan == <<one, two>>
           after == [c \in Clients |-> queue[c] \o own[c] \o Copies(c, n, 1, one.who)
                                                         \o Copies(c, n, 2, two.who)]
       IN /\ queue' = after
          /\ turn' = (IF Is("the-turn-does-not-pass") THEN turn ELSE [g \in Groups |-> plan[g].turn])
          /\ given' = [given EXCEPT ![n] = [g \in Groups |-> IF plan[g].who = 0 THEN 0 ELSE 1]]
          /\ passed' = [g \in Groups |-> [c \in Clients |->
                           IF c \in plan[g].as_good /\ c # plan[g].who THEN passed[g][c] + 1 ELSE 0]]
          /\ right' = (right /\ \A g \in Groups : ChosenWell(g, n, plan[g].who, after))
    /\ next' = next + 1 /\ UNCHANGED <<conn, members, changes>>

\* The message has one receiver too many, or the store has no room for it: the
\* plan is given up, and the message with it.
Refused ==
    /\ next <= Messages /\ changes < Changes /\ changes' = changes + 1
    /\ turn' = (IF Is("a-refused-plan-passes-the-turn")
                THEN [g \in Groups |-> Chosen(g, next, Nobody).turn] ELSE turn)
    /\ UNCHANGED <<conn, queue, members, next, given, passed, right>>

---------------------------------------------------------------------------
\* The oldest copy of c leaves its queue, for another member under a mutation.
Leaves(c, moves) ==
    LET copy == Head(queue[c])
        others == IF copy[2] = 0 THEN {} ELSE Range(members[copy[2]]) \ {c}
    IN IF moves /\ others # {}
       THEN /\ given' = [given EXCEPT ![copy[1]][copy[2]] = @ + 1]
            /\ queue' = [queue EXCEPT ![c] = Tail(@), ![Min(others)] = Append(@, copy)]
       ELSE queue' = [queue EXCEPT ![c] = Tail(@)] /\ UNCHANGED given
Rest == UNCHANGED <<next, changes, right>>

Answers(c) ==
    /\ conn[c] = "up" /\ queue[c] # <<>> /\ Leaves(c, FALSE)
    /\ Rest /\ UNCHANGED <<conn, members, turn, passed>>
\* With a reason code of 0x80 or more.
Refuses(c) ==
    /\ conn[c] = "up" /\ queue[c] # <<>> /\ Leaves(c, Is("a-refused-copy-goes-to-another"))
    /\ Rest /\ UNCHANGED <<conn, members, turn, passed>>

Closes(c) ==
    /\ conn[c] = "up"
    /\ conn' = [conn EXCEPT ![c] = IF c \in Short THEN "ending" ELSE "away"]
    /\ IF queue[c] # <<>> /\ Is("a-copy-moves-when-its-client-leaves")
       THEN Leaves(c, TRUE) ELSE UNCHANGED <<queue, given>>
    /\ Rest /\ UNCHANGED <<members, turn, passed>>
ComesBack(c) ==
    /\ conn[c] = "away" /\ conn' = [conn EXCEPT ![c] = "up"]
    /\ Rest /\ UNCHANGED <<queue, given, members, turn, passed>>
\* The session ends, and its messages with it.
Without(c, g) == SelectSeq(members[g], LAMBDA d : d # c)
Ends(c) ==
    /\ conn[c] \in {"away", "ending"} /\ conn' = [conn EXCEPT ![c] = "gone"]
    /\ members' = [g \in Groups |-> Without(c, g)] /\ passed' = <<Nobody, Nobody>>
    /\ IF queue[c] # <<>> /\ Is("a-copy-moves-when-its-session-ends")
       THEN Leaves(c, TRUE)
       ELSE queue' = [queue EXCEPT ![c] = <<>>] /\ UNCHANGED given
    /\ Rest /\ UNCHANGED turn

Subscribes(c, g) ==
    /\ conn[c] = "up" /\ c \notin Range(members[g])
    /\ members' = [members EXCEPT ![g] = Append(@, c)]
\* What was given to it stays its own.
Unsubscribes(c, g) ==
    /\ conn[c] = "up" /\ c \in Range(members[g])
    /\ members' = [members EXCEPT ![g] = Without(c, g)]
Changed(c, g) ==
    /\ changes < Changes /\ changes' = changes + 1
    /\ Subscribes(c, g) \/ Unsubscribes(c, g)
    /\ passed' = [passed EXCEPT ![g] = Nobody]
    /\ UNCHANGED <<conn, queue, turn, next, given, right>>

Done == next > Messages /\ UNCHANGED vars

Next == \/ Publishes \/ Refused \/ Done
        \/ \E c \in Clients : Answers(c)
        \/ \E c \in Clients : Refuses(c)
        \/ \E c \in Clients : Closes(c)
        \/ \E c \in Clients : ComesBack(c)
        \/ \E c \in Clients : Ends(c)
        \/ \E c \in Clients, g \in Groups : Changed(c, g)
Spec == Init /\ [][Next]_vars

---------------------------------------------------------------------------
TypeOK ==
    /\ conn \in [Clients -> {"up", "away", "ending", "gone"}]
    /\ \A c \in Clients : Range(queue[c]) \subseteq (1..Messages) \X (0..2)
    /\ \A g \in Groups : /\ Range(members[g]) \subseteq Clients
                         /\ Cardinality(Range(members[g])) = Len(members[g])
                         /\ turn[g] \in 0..Cardinality(Clients)
    /\ next \in 1..(Messages + 1) /\ changes \in 0..Changes /\ right \in BOOLEAN

\* A group gets one copy of a message at most, whoever leaves or refuses it.
OneCopy == \A n \in 1..Messages, g \in Groups : given[n][g] <= 1

\* The member chosen is one of those that do best, and the message is lost for
\* the group only if nobody can take it.
TheBestIsChosen == right

\* A member that does as well as those chosen waits for each other one once.
EachInTurn == \A g \in Groups, c \in Clients : passed[g][c] = 0 \/ passed[g][c] < Len(members[g])

\* The copies of one message for one client count one by one.
WithinTheBound == \A c \in Clients : Len(queue[c]) <= Cap

---------------------------------------------------------------------------
NoThreeCopiesWitness ==
    ~\E c \in Clients, n \in 1..Messages : {<<n, 0>>, <<n, 1>>, <<n, 2>>} \subseteq Range(queue[c])
NoFullGroupWitness ==
    ~(/\ next > 1 /\ given[next - 1][1] = 0 /\ members[1] # <<>>
      /\ \A c \in Range(members[1]) : conn[c] = "up" /\ Len(queue[c]) = Cap)
NoTurnPastTheLastWitness == \A g \in Groups : members[g] = <<>> \/ turn[g] <= Len(members[g])
NoCopyWithoutSubscriptionWitness ==
    ~\E c \in Clients : \E copy \in Range(queue[c]) :
        copy[2] # 0 /\ c \notin Range(members[copy[2]])
=============================================================================
