--------------------------- MODULE MRetainedValue ---------------------------
(***************************************************************************)
(* The retained messages of a topic, and the readers that get them from    *)
(* memory: they must end on the value that the store holds, whoever        *)
(* published it and at whatever QoS.                                       *)
(*                                                                         *)
(* Every message with RETAIN goes to the store at once, by one lane, and   *)
(* so does every one at QoS 1: the store takes them in the order of their  *)
(* reception, several in one commit. The copies of a message for the       *)
(* connected readers wait in memory, in two orders at the same time:       *)
(* - behind the older messages of its client on its topic (`MQos0Queue');  *)
(* - if it has RETAIN, behind the older retained messages of its topic that*)
(*   are open, whoever published them. One is open until its last answer is*)
(*   known, if it is a command, and until its copies have left. A command  *)
(*   is a message at QoS 1 or 2, or a Will.                                *)
(* Both are the order of reception, so they never block each other. A      *)
(* command leaves once its commit is known, and one that is refused goes to*)
(* nobody. Without room the oldest message of a queue gives way, a command *)
(* once it has its answer only.                                            *)
(*                                                                         *)
(* The answer of a command may be lost. The coordinator asks later what    *)
(* became of it: it was stored, or it is fenced and will never be. A       *)
(* command that is fenced is refused to its client. A retained message at  *)
(* QoS 0 is given to the store again, once the later ones of its topic have*)
(* their answer, and never over a newer value (`MRetainedOrder'). Its      *)
(* second issue goes to the readers that subscribed meanwhile, and takes   *)
(* its place in both orders as a message received then.                    *)
(*                                                                         *)
(* The step that lets a message leave is asked for by the events that may  *)
(* allow it, and `look' says so: a wake that is lost shows. It comes before*)
(* the next answer of the store.                                           *)
(*                                                                         *)
(* Three readers: "early" is subscribed at QoS 0 from the start, to both   *)
(* topics; "acks" at QoS 1, to topic 1; "late" subscribes to topic 1, at   *)
(* QoS 0, at any time. "acks" gets the messages at QoS 1 from its session, *)
(* in their order, and only the others from memory.                        *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* the messages received
    Case,           \* what they may be (`Kinds')
    Group,          \* the commands of one commit
    MaxFaults,      \* the failures of the store and the answers that are lost
    Refuses,        \* BOOLEAN: the store may refuse a command
    Readers,        \* those of the three that are there
    Again,          \* BOOLEAN: "late" had the subscription from the start, and repeats it
    WaitMax,        \* the messages that may wait, but for the commands without their answer
    Ends,           \* the clients whose connection may end. They come back with another one
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "only-its-client-counts",
    "only-the-answers-count",
    "a-command-without-copies-does-not-count",
    "one-order-for-all-topics",
    "a-message-without-retain-waits-too",
    "a-refused-message-stays-open",
    "a-message-given-up-stays-open",
    "a-refusal-asks-for-no-look",
    "a-loss-asks-for-no-look",
    "a-message-that-leaves-asks-for-its-queue",
    "a-command-gives-way",
    "a-stored-message-keeps-its-place",
    "an-answer-that-drops-asks-for-no-look",
    "an-end-takes-its-messages",
    "an-order-for-each-connection",
    "a-late-reader-gets-what-waits",
    "a-second-issue-goes-to-nobody",
    "a-second-issue-passes-what-waits",
    "a-refused-message-is-sent",
    "a-note-ends-before-the-answer",
    "an-answer-ends-every-note",
    "an-answer-does-not-wait"
}

VARIABLES
    msgs,           \* the messages, in the order of reception
    known,          \* [1..N -> what the coordinator knows of its command: "none", "given",
                    \* "unknown", "fenced", or the last answer: "stored", "refused", "outdated"]
    lane,           \* the commands on their way to the store. 0 is the SUBSCRIBE of "late"
    answers,        \* <<command, "stored", "refused" or "unknown">>
    done,           \* the commands that the store has executed
    value,          \* [Topics -> the message that the store holds, 0 for the value of before]
    queue,          \* the messages whose copies wait
    second,         \* [1..N -> how many messages there were when its second issue began to wait, 0
                    \* if it does not]
    look,           \* BOOLEAN: the step that lets them leave is asked for
    sub,            \* the subscription of "late": "no", "sent", "in"
    found,          \* the value that its SUBSCRIBE found in the store
    asked,          \* BOOLEAN: it has sent it
    forLate,        \* the messages received since it is subscribed
    noted,          \* those whose second issue is for "late"
    had,            \* [1..N -> the first later retained message of another client that "late" is a
                    \* receiver of, 0 without one]
    conn,           \* [Clients -> the number of its connection]
    last,           \* [Readers -> [Topics -> the last retained message that it got]]
    seen,           \* [Readers -> the messages that it got]
    wrong,          \* history: the readers that got a message of a client after a later one
    back,           \* history: the readers that got a retained message after a newer one, and
                    \* "passed" for "acks", if the newer one came from its session
    again,          \* history: the messages that "late" got a second issue of
    dropped,        \* the messages that gave way
    faults

store == <<lane, answers, done, value>>
memory == <<queue, second, look>>
late == <<sub, found, asked, forLate, noted, had>>
seenBy == <<last, seen, wrong, back, again>>
vars == <<msgs, known, store, memory, late, conn, seenBy, dropped, faults>>

\* A message of the client p on the topic t, "qos0", "qos1" or "will", with RETAIN or not.
All(P, T, K, R) == [p : P, t : T, k : K, r : R]
Kinds ==
    CASE Case = "one-topic" -> All({1, 2}, {1}, {"qos0", "qos1"}, BOOLEAN)
      [] Case = "one-client" -> All({1}, {1}, {"qos0", "qos1"}, BOOLEAN)
      [] Case = "retained" -> All({1, 2}, {1}, {"qos0", "qos1"}, {TRUE})
      [] Case = "three-clients" -> All({1, 2, 3}, {1}, {"qos0", "qos1"}, {TRUE})
      [] Case = "two-topics" -> All({1, 2}, {1, 2}, {"qos0", "qos1"}, {TRUE})
      [] Case = "a-will" -> All({1, 2}, {1}, {"qos0", "qos1", "will"}, {TRUE})

Items == 1..N
Topics == {x.t : x \in Kinds}
Clients == {x.p : x \in Kinds}
Got == 1..Len(msgs)
MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x

Init ==
    /\ Mutation \in Mutations /\ Readers \subseteq {"early", "acks", "late"}
    /\ msgs = <<>> /\ known = [i \in Items |-> "none"]
    /\ lane = <<>> /\ answers = <<>> /\ done = {} /\ value = [t \in Topics |-> 0]
    /\ queue = {} /\ second = [i \in Items |-> 0] /\ look = FALSE
    /\ sub = (IF Again THEN "in" ELSE "no") /\ found = 0 /\ asked = FALSE
    /\ forLate = {} /\ noted = {} /\ had = [i \in Items |-> 0]
    /\ conn = [p \in Clients |-> 1]
    /\ last = [r \in Readers |-> [t \in Topics |-> 0]] /\ seen = [r \in Readers |-> {}]
    /\ wrong = {} /\ back = {} /\ again = {} /\ dropped = {} /\ faults = 0

-----------------------------------------------------------------------------
\* The two orders. They are asked of a list of messages `q', since a message that has just come is
\* not in `msgs' yet.

Command(x) == x.k # "qos0"
ToStore(x) == x.r \/ Command(x)
Undecided == {"given", "unknown"}

\* The readers that get the message i from memory.
FromMemory(q, i, l) ==
    {r \in Readers :
        CASE r = "early" -> TRUE
          [] r = "acks" -> q[i].t = 1 /\ q[i].k # "qos1"
          [] r = "late" -> i \in l}

\* The same client and topic: MQTT asks for this order.
SameClient(x, y) ==
    /\ x.p = y.p /\ x.t = y.t
    /\ Mutation = "an-order-for-each-connection" => x.c = y.c
SameTopic(x, y) ==
    /\ x.r /\ (y.r \/ Mutation = "a-message-without-retain-waits-too")
    /\ x.t = y.t \/ Mutation = "one-order-for-all-topics"

\* A retained message whose copies have not left, or whose last answer is not known.
Open(q, i, w, k, d) ==
    \/ i \in w /\ Mutation # "only-the-answers-count"
    \/ /\ Command(q[i]) /\ k[i] \in Undecided
       /\ Mutation = "a-command-without-copies-does-not-count" => i \in w
    \/ Mutation = "a-refused-message-stays-open" /\ k[i] = "refused"
    \/ Mutation = "a-message-given-up-stays-open" /\ i \in d

\* Nothing before i holds it back: `w' waits, `k' is known, `d' was given up.
IsFree(q, i, w, k, d) ==
    /\ \A j \in w : j < i => ~SameClient(q[j], q[i])
    /\ \A j \in Items : second[j] # 0 /\ second[j] < i => ~SameClient(q[j], q[i])
                                                         /\ ~SameTopic(q[j], q[i])
    /\ Mutation # "only-its-client-counts" =>
           \A j \in 1..(i - 1) : SameTopic(q[j], q[i]) => ~Open(q, j, w, k, d)
Answered(what) ==
    what = "stored" \/ (what = "refused" /\ Mutation = "a-refused-message-is-sent")
MayLeave(q, i, w, k, d) == (Command(q[i]) => Answered(k[i])) /\ IsFree(q, i, w, k, d)
\* Nothing holds back the second issue of i, which came once there were `at' messages.
SecondIsFree(i, at) ==
    /\ \A j \in 1..at : /\ j \in queue => ~SameClient(msgs[j], msgs[i])
                        /\ SameTopic(msgs[j], msgs[i]) => ~Open(msgs, j, queue, known, dropped)
    /\ \A j \in Items \ {i} : second[j] \in 1..at /\ j < i => /\ ~SameClient(msgs[j], msgs[i])
                                                             /\ ~SameTopic(msgs[j], msgs[i])
SomeMayLeave ==
    \/ \E i \in queue : MayLeave(msgs, i, queue, known, dropped)
    \/ \E i \in Items : second[i] # 0 /\ SecondIsFree(i, second[i])

\* The step is asked for, unless there is nothing to do.
Looks(asks) == look' = ((look \/ asks) /\ SomeMayLeave')

\* What counts, for want of room: a command once it has its answer only.
Counted(q, w, k) == {j \in w : Command(q[j]) => Answered(k[j])}
\* What may give way: what is leaving does not.
Soft(q, w, k, d) ==
    {j \in (IF Mutation = "a-command-gives-way" THEN w ELSE Counted(q, w, k)) :
        /\ ~MayLeave(q, j, w, k, d)
        /\ Command(q[j]) => Mutation # "a-stored-message-keeps-its-place"}
\* The message i waits, and the others have no room for it.
Full(q, i, w, k, d) ==
    i \in Soft(q, w, k, d) /\ Cardinality(Counted(q, w, k)) > WaitMax
\* What gives way for it: the oldest of a queue. The queue that holds the most is chosen by its
\* bytes: any of them here. One that is too long for the room goes alone.
GivesWay(q, i, w, k, d) ==
    LET soft == Soft(q, w, k, d)
    IN {i} \cup {j \in soft : \A l \in soft : l < j => ~(q[l].p = q[j].p /\ q[l].t = q[j].t)}

-----------------------------------------------------------------------------
\* What the readers get

Older(q, i, S) == \E j \in S : j > i /\ q[j].p = q[i].p /\ q[j].t = q[i].t
\* "acks" gets a message from memory after a newer one, which it had from its session.
Back(q, i, r, newer) ==
    IF r = "acks" /\ q[i].k # "qos1" /\ q[newer].k = "qos1" THEN "passed" ELSE r
\* The readers of `to[r]' get these messages, the oldest first. A value found by a SUBSCRIBE, or a
\* second issue, is not in the order of its client.
RECURSIVE Gets(_, _, _, _)
Gets(w, q, r, S) ==
    IF S = {} THEN w
    ELSE LET i == MinOf(S)
             t == q[i].t
         IN Gets([last |-> IF q[i].r THEN [w.last EXCEPT ![r][t] = i] ELSE w.last,
                  seen |-> [w.seen EXCEPT ![r] = @ \cup {i}],
                  wrong |-> IF Older(q, i, w.seen[r]) THEN w.wrong \cup {r} ELSE w.wrong,
                  back |-> IF ~q[i].r \/ i > w.last[r][t] THEN w.back
                           ELSE w.back \cup {Back(q, i, r, w.last[r][t])}],
                 q, r, S \ {i})
RECURSIVE Sends(_, _, _, _)
Sends(w, q, to, R) ==
    IF R = {} THEN w
    ELSE LET r == CHOOSE x \in R : TRUE IN Sends(Gets(w, q, r, to[r]), q, to, R \ {r})
Now == [last |-> last, seen |-> seen, wrong |-> wrong, back |-> back]
Send(q, to) ==
    LET w == Sends(Now, q, to, Readers)
    IN /\ last' = w.last /\ seen' = w.seen /\ wrong' = w.wrong /\ back' = w.back
       /\ UNCHANGED again
\* "late" gets the value i, whatever it had from the client of i.
SendValue(i) ==
    /\ last' = [last EXCEPT !["late"][1] = i]
    /\ back' = IF i < last["late"][1] THEN back \cup {"late"} ELSE back
    /\ UNCHANGED <<seen, wrong>>

-----------------------------------------------------------------------------
\* The coordinator receives

\* A later message for "late" ends the second issue of the older ones: for good, if it is of the
\* same client. If it is retained and of another one, it may have to go again itself.
Notes(q, i, yes) ==
    LET older == {j \in noted : q[j].t = q[i].t}
    IN /\ noted' = noted \ {j \in older : yes /\ q[j].p = q[i].p}
       /\ had' = [j \in Items |-> IF yes /\ q[i].r /\ j \in older /\ q[j].p # q[i].p /\ had[j] = 0
                                  THEN i ELSE had[j]]

Receive(x) ==
    LET i == Len(msgs) + 1
        q == Append(msgs, [p |-> x.p, t |-> x.t, k |-> x.k, r |-> x.r, c |-> conn[x.p]])
        l == IF (sub = "in" \/ Again) /\ x.t = 1 THEN forLate \cup {i} ELSE forLate
        k == IF ToStore(x) THEN [known EXCEPT ![i] = "given"] ELSE known
        to == FromMemory(q, i, l)
        copies == to # {}
        now == ~Command(x) /\ IsFree(q, i, queue, k, dropped)
        w == IF copies /\ ~now THEN queue \cup {i} ELSE queue
        full == Full(q, i, w, k, dropped)
    IN
    \* The clients are alike: the first message is of the first one.
    /\ i <= N /\ (i = 1 => x.p = 1)
    \* A message that needs the routes waits at the door while they may change.
    /\ ToStore(x) => sub # "sent"
    /\ x.k = "will" => conn[x.p] = 2 /\ \A j \in Got : ~(msgs[j].k = "will" /\ msgs[j].p = x.p)
    /\ msgs' = q /\ known' = k /\ forLate' = l
    /\ lane' = IF ToStore(x) THEN Append(lane, i) ELSE lane
    /\ IF copies /\ now THEN Send(q, [r \in Readers |-> IF r \in to THEN {i} ELSE {}])
       ELSE UNCHANGED seenBy
    /\ IF full
       THEN \E out \in GivesWay(q, i, w, k, dropped) :
                queue' = w \ {out} /\ dropped' = dropped \cup {out}
       ELSE queue' = w /\ UNCHANGED dropped
    \* A command ends them once it is stored (`Knows').
    /\ Notes(q, i, /\ i \in l
                   /\ ~Command(x) \/ (Mutation = "a-note-ends-before-the-answer" /\ ~x.r))
    /\ UNCHANGED second
    /\ Looks(full /\ Mutation # "a-loss-asks-for-no-look")
    /\ UNCHANGED <<answers, done, value, sub, found, asked, conn, faults>>

\* The first message that nothing holds back leaves.
Leave(i) ==
    /\ look /\ i \in queue /\ MayLeave(msgs, i, queue, known, dropped)
    /\ queue' = queue \ {i}
    /\ UNCHANGED <<msgs, known, store, second, late, conn, dropped, faults>>
    /\ LET to == FromMemory(msgs, i, IF Mutation = "a-late-reader-gets-what-waits" /\ sub = "in"
                                        /\ msgs[i].t = 1
                                     THEN forLate \cup {i} ELSE forLate)
       IN Send(msgs, [r \in Readers |-> IF r \in to THEN {i} ELSE {}])
    /\ LET its == \E j \in queue' : /\ SameClient(msgs[j], msgs[i])
                                    /\ MayLeave(msgs, j, queue', known, dropped)
       IN look' = (SomeMayLeave' /\ (Mutation = "a-message-that-leaves-asks-for-its-queue" => its))

\* So does a second issue.
LeaveSecond(i) ==
    /\ look /\ second[i] # 0 /\ SecondIsFree(i, second[i])
    /\ second' = [second EXCEPT ![i] = 0]
    /\ UNCHANGED <<msgs, known, store, queue, late, conn, dropped, faults>>
    /\ SendValue(i) /\ again' = again \cup {i} /\ look' = SomeMayLeave'

\* The connection of a client ends, and it has another one. What it published stays.
EndsNow(p) ==
    /\ p \in Ends /\ conn[p] = 1 /\ conn' = [conn EXCEPT ![p] = 2]
    /\ queue' = IF Mutation = "an-end-takes-its-messages"
                THEN {i \in queue : msgs[i].p # p \/ Command(msgs[i])} ELSE queue
    /\ UNCHANGED <<msgs, known, store, second, late, seenBy, dropped, faults>>
    /\ Looks(queue' # queue)

-----------------------------------------------------------------------------
\* The store

\* A group, in order. `no' are those that it refuses.
RECURSIVE Executes(_, _, _)
Executes(w, items, no) ==
    IF items = <<>> THEN w
    ELSE LET i == Head(items)
         IN Executes(CASE i = 0 -> [w EXCEPT !.found = w.value[1]]
                       [] i \in no -> w
                       [] OTHER -> [w EXCEPT !.done = @ \cup {i},
                                             !.value[msgs[i].t] = IF msgs[i].r THEN i ELSE @],
                     Tail(items), no)

Serve(k, fails) ==
    /\ k <= Len(lane)
    /\ LET items == SubSeq(lane, 1, k)
           mine == {items[x] : x \in 1..k} \ {0}
       IN \E no \in SUBSET {i \in mine : Refuses /\ ~fails /\ Command(msgs[i])} :
           LET w == Executes([done |-> done, value |-> value, found |-> found],
                             IF fails THEN <<>> ELSE items, no)
           IN /\ fails => faults < MaxFaults /\ \A x \in 1..k : items[x] # 0
              /\ done' = w.done /\ value' = w.value /\ found' = w.found
              /\ answers' = answers \o [x \in 1..k |->
                     <<items[x], IF fails THEN "unknown"
                                 ELSE IF items[x] \in no THEN "refused" ELSE "stored">>]
    /\ lane' = SubSeq(lane, k + 1, Len(lane))
    /\ faults' = faults + (IF fails THEN 1 ELSE 0)
    /\ UNCHANGED <<msgs, known, memory, sub, asked, forLate, noted, had, conn, seenBy, dropped>>

-----------------------------------------------------------------------------
\* The answers

\* The messages at QoS 1 that "acks" gets once `k' is known: all those that are stored, up to the
\* first one without its last answer (`MDeliveryOrder').
FromItsSession(k) ==
    LET its == {i \in Got : msgs[i].k = "qos1" /\ msgs[i].t = 1}
    IN {i \in its : /\ k[i] = "stored" /\ i \notin seen["acks"]
                    /\ \A j \in its : j < i => k[j] \notin Undecided}

\* What an answer lets leave goes before the next answer.
Turn == look => Mutation = "an-answer-does-not-wait"
\* "acks" gets these from its session, although an older message could leave.
TooSoon(its) ==
    \E i \in queue, j \in its :
        /\ i < j /\ msgs[i].r /\ msgs[j].r /\ "acks" \in FromMemory(msgs, i, {})
        /\ MayLeave(msgs, i, queue, known, dropped)

\* The last answer of i, or that it has none yet.
Knows(i, what) ==
    LET k == [known EXCEPT ![i] = what]
        none == Command(msgs[i]) /\ what = "refused"
        its == IF "acks" \in Readers THEN FromItsSession(k) ELSE {}
        w == Sends(Now, msgs, [r \in Readers |-> IF r = "acks" THEN its ELSE {}], Readers)
        rest == IF none /\ Mutation # "a-refused-message-is-sent" THEN queue \ {i} ELSE queue
        full == Command(msgs[i]) /\ Full(msgs, i, rest, k, dropped)
    IN /\ known' = k /\ UNCHANGED <<msgs, second>>
       /\ IF full
          THEN \E out \in GivesWay(msgs, i, rest, k, dropped) :
                   queue' = rest \ {out} /\ dropped' = dropped \cup {out}
          ELSE queue' = rest /\ UNCHANGED dropped
       /\ last' = w.last /\ seen' = w.seen /\ wrong' = w.wrong /\ UNCHANGED again
       /\ back' = IF TooSoon(its) THEN w.back \cup {"acks"} ELSE w.back
       /\ IF Command(msgs[i]) /\ ~msgs[i].r /\ what = "stored"
          THEN Notes(msgs, i, i \in forLate \/ Mutation = "an-answer-ends-every-note")
          ELSE UNCHANGED <<noted, had>>
       /\ UNCHANGED <<sub, found, asked, forLate>>
       /\ Looks(Mutation # (IF none THEN "a-refusal-asks-for-no-look"
                            ELSE IF full THEN "an-answer-that-drops-asks-for-no-look" ELSE ""))

Answer ==
    /\ Turn /\ answers # <<>> /\ Head(answers)[1] # 0 /\ answers' = Tail(answers)
    /\ LET i == Head(answers)[1]
       IN IF known[i] \in Undecided THEN Knows(i, Head(answers)[2])
          ELSE UNCHANGED <<msgs, dropped, known, memory, seenBy, late>>
    /\ UNCHANGED <<lane, done, value, conn, faults>>

\* An answer that does not come in time: it comes later, or was lost.
Late(i) ==
    /\ i \in Got /\ known[i] = "given" /\ faults < MaxFaults /\ faults' = faults + 1
    /\ known' = [known EXCEPT ![i] = "unknown"]
    /\ UNCHANGED answers \/ answers' = SelectSeq(answers, LAMBDA y : y[1] # i)
    /\ UNCHANGED <<msgs, lane, done, value, memory, late, conn, seenBy, dropped>>

\* The store says what became of it. If it has not executed it, it never will.
Resolve(i) ==
    /\ Turn /\ i \in Got /\ known[i] = "unknown"
    /\ Knows(i, IF i \in done THEN "stored" ELSE IF Command(msgs[i]) THEN "refused" ELSE "fenced")
    /\ lane' = IF i \in done THEN lane ELSE SelectSeq(lane, LAMBDA y : y # i)
    /\ answers' = SelectSeq(answers, LAMBDA y : y[1] # i)
    /\ UNCHANGED <<done, value, conn, faults>>

-----------------------------------------------------------------------------
\* The second issue of a retained message at QoS 0 (`MRetainedOrder').

SameValue(i) == {j \in Got : msgs[j].r /\ msgs[j].t = msgs[i].t}
Newer(i) == \E j \in SameValue(i) : j > i /\ known[j] = "stored"

Outdated(i) ==
    /\ i \in Got /\ known[i] = "fenced" /\ Newer(i)
    /\ known' = [known EXCEPT ![i] = "outdated"]
    /\ UNCHANGED <<msgs, store, memory, late, conn, seenBy, dropped, faults>>

Reissue(i) ==
    /\ i \in Got /\ known[i] = "fenced" /\ ~Newer(i) /\ sub # "sent"
    /\ \A j \in SameValue(i) : /\ j > i => known[j] \notin Undecided
                               /\ j < i => known[j] # "fenced"
    /\ known' = [known EXCEPT ![i] = "given"] /\ lane' = Append(lane, i)
    /\ LET newest == MaxOf({j \in SameValue(i) : known[j] = "fenced"})
           yes == /\ i \in noted /\ ~(had[i] # 0 /\ newest >= had[i])
                  /\ Mutation # "a-second-issue-goes-to-nobody"
           older == {j \in noted : yes /\ j < i /\ msgs[j].t = msgs[i].t}
           waits == /\ yes /\ ~SecondIsFree(i, Len(msgs))
                    /\ Mutation # "a-second-issue-passes-what-waits"
       IN /\ IF yes /\ ~waits THEN SendValue(i) /\ again' = again \cup {i} ELSE UNCHANGED seenBy
          /\ second' = IF waits THEN [second EXCEPT ![i] = Len(msgs)] ELSE second
          /\ noted' = noted \ ({i} \cup {j \in older : msgs[j].p = msgs[i].p})
          /\ had' = [j \in Items |-> IF j \in older /\ msgs[j].p # msgs[i].p /\ had[j] = 0
                                     THEN i ELSE had[j]]
    /\ UNCHANGED <<msgs, answers, done, value, queue, look, sub, found, asked, forLate, conn,
                   dropped, faults>>

-----------------------------------------------------------------------------
\* The reader that subscribes meanwhile

Subscribe ==
    /\ "late" \in Readers /\ ~asked /\ asked' = TRUE /\ sub' = "sent"
    /\ lane' = Append(lane, 0)
    /\ UNCHANGED <<msgs, known, answers, done, value, memory, found, forLate, noted, had, conn,
                   seenBy, dropped, faults>>

\* It gets the value that the store held. Those given to the store before it and still undecided
\* were not in the store, if they turn out to be fenced.
Subscribed ==
    /\ Turn /\ answers # <<>> /\ Head(answers)[1] = 0 /\ answers' = Tail(answers)
    /\ sub' = "in"
    /\ noted' = {i \in Got : /\ msgs[i].r /\ msgs[i].t = 1 /\ ~Command(msgs[i])
                             /\ known[i] \in Undecided \cup {"fenced"}}
    /\ had' = [i \in Items |-> 0]
    /\ IF found = 0 THEN UNCHANGED seenBy ELSE SendValue(found) /\ UNCHANGED again
    /\ UNCHANGED <<msgs, known, lane, done, value, memory, found, asked, forLate, conn, dropped,
                   faults>>

-----------------------------------------------------------------------------
\* Nothing is on its way any more. A message whose second issue is still to come is.
Quiet ==
    /\ lane = <<>> /\ answers = <<>> /\ queue = {} /\ sub # "sent"
    /\ \A i \in Items : second[i] = 0
    /\ \A i \in Got : known[i] \notin Undecided \cup {"fenced"}
Done == Quiet /\ Len(msgs) = N /\ UNCHANGED vars

Next ==
    \/ \E x \in Kinds : Receive(x)
    \/ \E i \in Items : Leave(i) \/ LeaveSecond(i) \/ Late(i) \/ Resolve(i) \/ Outdated(i)
                         \/ Reissue(i)
    \/ \E p \in Clients : EndsNow(p)
    \/ \E k \in 1..Group, fails \in BOOLEAN : Serve(k, fails)
    \/ Answer \/ Subscribe \/ Subscribed \/ Done
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties. Every behaviour is finite: that everything which waits leaves in the end is the
\* absence of a deadlock.

TypeOK ==
    /\ Len(msgs) <= N /\ queue \cup dropped \cup forLate \cup noted \subseteq Got
    /\ known \in [Items -> {"none", "given", "unknown", "fenced", "stored", "refused",
                            "outdated"}]
    /\ value \in [Topics -> 0..N] /\ found \in 0..N /\ look \in BOOLEAN
    /\ second \in [Items -> 0..N] /\ faults \in 0..MaxFaults /\ sub \in {"no", "sent", "in"}

\* The store holds the last retained message of each topic that it did not refuse.
TheLastIsStored ==
    Quiet => \A t \in Topics :
        value[t] = MaxOf({i \in Got : msgs[i].r /\ msgs[i].t = t /\ known[i] # "refused"})

\* Every reader ends on the value of the store, unless its only copy of it gave way, or
\* "acks" had it from its session before an older one from memory. "late" does not get a second
\* issue after a later message of the same client, retained or not.
EveryReaderEndsOnTheValue ==
    Quiet => \A r \in Readers, t \in Topics :
        \/ last[r][t] = value[t]
        \/ /\ value[t] \in dropped /\ r \in FromMemory(msgs, value[t], forLate)
           /\ r = "late" => value[t] \notin again
        \/ r # "early" /\ t # 1
        \/ r = "late" /\ sub = "no"
        \/ r = "acks" /\ "passed" \in back
        \/ r = "late" /\ value[t] # 0 /\ Older(msgs, value[t], seen[r])

\* A reader never gets a retained message after a newer one of its topic, but one that repeats its
\* SUBSCRIBE while copies wait for it, and "acks" as above, if the older one had to wait then.
NeverBack == back \subseteq {"passed"} \cup (IF Again THEN {"late"} ELSE {})
\* What "acks" has from its session never passes what waits in memory. This does not hold.
NothingPassesFromASession == "passed" \notin back

\* What one client publishes on one topic comes in its order.
\* "acks" gets some of them from its session: MQTT asks for no order between two QoS.
OneClientInOrder == wrong \subseteq {"acks"}

\* Each message comes to its readers, unless it was refused or gave way.
EachIsSent ==
    Quiet => \A i \in Got, r \in Readers :
        r \in FromMemory(msgs, i, forLate) => (i \in seen[r]) = (known[i] # "refused"
                                                                 /\ i \notin dropped)
NoCommandGivesWay == \A i \in dropped : Command(msgs[i]) => known[i] \notin Undecided
WhatWaitsHasRoom ==
    Cardinality({i \in Counted(msgs, queue, known) :
                     ~MayLeave(msgs, i, queue, known, dropped)}) <= WaitMax

\* What waits, waits for the answer of a command: its own, or that of an older message of its topic
\* that is linked to it, of the same client or with RETAIN as itself, or by others that wait.
\* `at' is the number of the messages before it: more than i - 1 for a second issue.
RECURSIVE WaitsForAnAnswer(_, _)
WaitsForAnAnswer(i, at) ==
    LET linked(j) == msgs[j].t = msgs[i].t /\ ((msgs[j].r /\ msgs[i].r) \/ msgs[j].p = msgs[i].p)
    IN \/ at < i /\ Command(msgs[i]) /\ known[i] \in Undecided
       \/ \E j \in 1..at :
              /\ linked(j) /\ WaitsForAnAnswer(j, j - 1)
              /\ j \in queue \/ (msgs[j].r /\ Command(msgs[j]) /\ known[j] \in Undecided)
       \/ \E j \in Items :
              /\ second[j] \in 1..at /\ (second[j] < at \/ j < i)
              /\ linked(j) /\ WaitsForAnAnswer(j, second[j])
NobodyWaitsForNothing ==
    \/ look
    \/ /\ \A i \in queue : WaitsForAnAnswer(i, i - 1)
       /\ \A i \in Items : second[i] # 0 => WaitsForAnAnswer(i, second[i])

-----------------------------------------------------------------------------
\* Situations that must be reached

Holds(j, i) == j < i /\ SameTopic(msgs[j], msgs[i]) /\ msgs[j].p # msgs[i].p
\* A message waits for one of another client that waits itself, and has its answer or needs none.
NoWaitForOneThatWaitsWitness ==
    ~(\E i, j \in queue : Holds(j, i) /\ (Command(msgs[j]) => known[j] = "stored"))
\* The store has it, its answer was lost, and that of a later one has come.
NoStoredOneIsUnknownWitness ==
    ~(\E j \in done, i \in queue : Holds(j, i) /\ known[j] = "unknown" /\ known[i] = "stored")
NoRefusalInTheMiddleWitness ==
    ~(\E j \in Got, i, l \in queue : l < j /\ Holds(j, i) /\ known[j] = "refused")
\* The one that gives way was the first of its queue, and held another client's.
NoFirstGivesWayWitness ==
    ~(\E j \in dropped, i \in queue :
          Holds(j, i) /\ \A l \in 1..(j - 1) : msgs[l].p # msgs[j].p)
NoStoredCommandGivesWayWitness == \A i \in dropped : ~Command(msgs[i])
NoSubscribeWhileCopiesWaitWitness == ~(sub = "in" /\ asked /\ queue \ forLate # {})
NoSecondIssueToTheLateReaderWitness ==
    ~(\E i \in Got : i \notin forLate \cup {found} /\ last["late"][1] = i)
NoSecondIssueWaitsWitness == \A i \in Items : second[i] = 0
NoValueTwiceWitness == "late" \notin back
=============================================================================
