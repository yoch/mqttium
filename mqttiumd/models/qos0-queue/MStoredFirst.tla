---------------------------- MODULE MStoredFirst ----------------------------
(***************************************************************************)
(* The messages of one topic, for a reader whose subscription is granted   *)
(* QoS 1. One published at QoS 1 or 2, a command, comes from the session   *)
(* of the reader. One published at QoS 0 comes from memory (MQos0Queue).   *)
(* The two ways are kept in the order of reception by four rules:          *)
(*                                                                         *)
(* - the step that gives a command to the store claims its copy for the    *)
(*   reader, with RETAIN, an expiry or not. The copy is then ready with    *)
(*   the answer, without another trip to the store;                        *)
(* - a message at QoS 0 waits for the commands of its client before it     *)
(*   that have no answer, or with RETAIN for those of all the clients;     *)
(* - it leaves before the next answer is handled;                          *)
(* - what is ready for the reader is sent before it. The step of an answer *)
(*   sends a few copies only, and the others are ready.                    *)
(*                                                                         *)
(* Three things excuse a message that comes late, and nothing else. The    *)
(* window of the reader is full. The reader was not claimed for, because   *)
(* its window is full twice or the broker still reads for it: its copy is  *)
(* a row, which is read after the answer, or before the coordinator knows  *)
(* it. An answer comes after a later one, and what waits for it does too.  *)
(*                                                                         *)
(* What the coordinator tells the shard goes by one queue, in order. The   *)
(* shard gives it to its core in that order, and a copy goes to the reader *)
(* once the messages at QoS 0 before it have left. Without shards the      *)
(* queue is empty between two steps: these are behaviours of the same      *)
(* model. The connection of the reader takes what it is given: one that    *)
(* takes no more is as a full window.                                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* messages received, in order 1..N
    Clients,        \* the publishers, 1 or 2
    Retained,       \* BOOLEAN: they have RETAIN
    Window,         \* what the reader may leave without an acknowledgement
    AllowRefusal,   \* BOOLEAN: the store may refuse a command
    AllowUnknown,   \* BOOLEAN: the answer of one command may come after later ones
    AllowRow,       \* BOOLEAN: the broker may still be reading for the reader
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "a-command-is-not-claimed",
    "a-message-does-not-look-for-commands",
    "the-next-answer-comes-first",
    "what-is-ready-comes-later",
    "a-list-for-each-way",
    "a-copy-passes-the-lane"
}

Items == 1..N
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
Range(s) == {s[x] : x \in 1..Len(s)}
Without(s, i) == SelectSeq(s, LAMBDA y : y # i)

VARIABLES
    \* The coordinator
    next,           \* the next message to receive
    kind,           \* [Items -> "none", "live" (at QoS 0) or "command"]
    from,           \* [Items -> its client]
    way,            \* [Items -> "none", "live", "claim" or "row"]
    queue,          \* the commands without an answer, and what waits behind them
    known,          \* the commands whose answer is handled
    unknown,        \* the command whose answer came after a later one, if any
    \* The store
    store,          \* [Items -> "none", "open", "stored" or "refused"]
    rows,           \* the rows that nobody has read, in the order of their commits
    \* From the coordinator to the shard, and the shard
    chan,
    owed,           \* a read is owed
    ready,          \* the copies to send, in their order
    lane,           \* the messages at QoS 0 to send, in their order
    unacked,        \* what the reader has and has not acknowledged
    \* What was sent
    out,
    excused         \* the messages that may come late

vars == <<next, kind, from, way, queue, known, unknown, store, rows, chan, owed, ready, lane,
          unacked, out, excused>>

Init ==
    /\ Mutation \in Mutations
    /\ next = 1 /\ kind = [i \in Items |-> "none"] /\ from = [i \in Items |-> 0]
    /\ way = [i \in Items |-> "none"] /\ queue = <<>> /\ known = {} /\ unknown = {}
    /\ store = [i \in Items |-> "none"] /\ rows = <<>>
    /\ chan = <<>> /\ owed = FALSE /\ ready = <<>> /\ lane = <<>> /\ unacked = {}
    /\ out = <<>> /\ excused = {}

\* The messages `i` and `j` have one order.
Together(i, j) == Retained \/ from[i] = from[j]

-----------------------------------------------------------------------------
\* The coordinator receives

Receive(k, c) ==
    /\ next <= N /\ next' = next + 1
    /\ kind' = [kind EXCEPT ![next] = k] /\ from' = [from EXCEPT ![next] = c]

\* The copies that count in the window of the reader, or will.
Claims == {i \in Items : way[i] = "claim" /\ store[i] # "refused" /\ i \notin Range(out)}
\* Nothing that the store has for the reader is still to be read.
CaughtUp ==
    /\ rows = <<>> /\ ~owed /\ \A x \in 1..Len(chan) : chan[x].type # "read"
    /\ \A i \in Items : way[i] = "row" => i \in known

\* A command is given to the store, and its copy is claimed if it can be.
ReceiveCommand ==
    \E c \in 1..Clients, late \in {FALSE, AllowRow} :
        /\ Receive("command", c)
        /\ LET can == /\ Cardinality(Claims \cup unacked) < 2 * Window
                      /\ CaughtUp /\ ~late
               claim == can /\ Mutation # "a-command-is-not-claimed"
           IN /\ way' = [way EXCEPT ![next] = IF claim THEN "claim" ELSE "row"]
              /\ excused' = IF can THEN excused ELSE excused \cup {next}
        /\ store' = [store EXCEPT ![next] = "open"]
        /\ queue' = Append(queue, next)
    /\ UNCHANGED <<known, unknown, rows, chan, owed, ready, lane, unacked, out>>

Tell(m) == chan' = Append(chan, m)
Message(type, item) == [type |-> type, item |-> item]

\* A message at QoS 0 leaves at once, or waits behind those of its order.
ReceiveLive ==
    \E c \in 1..Clients :
        /\ Receive("live", c)
        /\ way' = [way EXCEPT ![next] = "live"]
        /\ LET behind == \E i \in Range(queue) :
                            /\ Retained \/ from[i] = c
                            /\ \/ kind[i] = "live"
                               \/ Mutation # "a-message-does-not-look-for-commands"
           IN IF behind THEN queue' = Append(queue, next) /\ UNCHANGED chan
              ELSE Tell(Message("live", next)) /\ UNCHANGED queue
    /\ UNCHANGED <<known, unknown, store, rows, owed, ready, lane, unacked, out, excused>>

\* The places of the queue whose message can leave.
CanLeave ==
    {x \in 1..Len(queue) : /\ kind[queue[x]] = "live"
                           /\ \A y \in 1..(x - 1) : ~Together(queue[x], queue[y])}

Leave ==
    /\ CanLeave # {}
    /\ LET i == queue[CHOOSE x \in CanLeave : \A y \in CanLeave : x <= y]
       IN Tell(Message("live", i)) /\ queue' = Without(queue, i)
    /\ UNCHANGED <<next, kind, from, way, known, unknown, store, rows, owed, ready, lane, unacked,
                   out, excused>>

-----------------------------------------------------------------------------
\* The store takes the commands in their order.
Commit ==
    \E i \in Items :
        /\ store[i] = "open" /\ \A j \in 1..(i - 1) : store[j] # "open"
        /\ \/ /\ store' = [store EXCEPT ![i] = "stored"]
              /\ rows' = IF way[i] = "row" THEN Append(rows, i) ELSE rows
           \/ AllowRefusal /\ store' = [store EXCEPT ![i] = "refused"] /\ UNCHANGED rows
    /\ UNCHANGED <<next, kind, from, way, queue, known, unknown, chan, owed, ready, lane, unacked,
                   out, excused>>

\* The coordinator handles an answer: in their order, but for one that stays unknown. What may
\* leave has left. A message at QoS 0 that waits for the unknown one comes late.
Answer ==
    \E i \in Items \ known :
        /\ store[i] \in {"stored", "refused"}
        /\ CanLeave = {} \/ Mutation = "the-next-answer-comes-first"
        /\ LET passed == {j \in 1..(i - 1) : kind[j] = "command" /\ j \notin known}
           IN /\ unknown' = unknown \cup passed
              /\ passed # {} => AllowUnknown /\ Cardinality(unknown') = 1
              /\ excused' = excused \cup passed
                            \cup IF passed = {} THEN {}
                                 ELSE {j \in Range(queue) : j < i /\ kind[j] = "live"}
        /\ known' = known \cup {i} /\ queue' = Without(queue, i)
        /\ IF store[i] = "refused" THEN UNCHANGED chan
           ELSE Tell(Message(IF way[i] = "row" THEN "read" ELSE "copy", i))
    /\ UNCHANGED <<next, kind, from, way, store, rows, owed, ready, lane, unacked, out>>

-----------------------------------------------------------------------------
\* The shard

\* The first of what it was told, or by a planted defect the first of each way.
Heads ==
    IF chan = <<>> THEN {}
    ELSE IF Mutation # "a-list-for-each-way" THEN {1}
    ELSE {x \in 1..Len(chan) : \A y \in 1..(x - 1) : (chan[y].type = "live") # (chan[x].type = "live")}

Take ==
    \E x \in Heads :
        LET m == chan[x] IN
        /\ chan' = SubSeq(chan, 1, x - 1) \o SubSeq(chan, x + 1, Len(chan))
        /\ CASE m.type = "live" -> lane' = Append(lane, m.item) /\ UNCHANGED <<owed, ready>>
             [] m.type = "read" -> owed' = TRUE /\ UNCHANGED <<lane, ready>>
             [] m.type = "copy" ->
                  /\ lane = <<>> \/ Mutation = "a-copy-passes-the-lane"
                  /\ ready' = Append(ready, m.item) /\ UNCHANGED <<owed, lane>>
    /\ UNCHANGED <<next, kind, from, way, queue, known, unknown, store, rows, unacked, out,
                   excused>>

\* The rows are read, behind what is ready.
ReadRows ==
    /\ owed /\ owed' = FALSE
    /\ ready' = ready \o rows /\ rows' = <<>>
    /\ UNCHANGED <<next, kind, from, way, queue, known, unknown, store, chan, lane, unacked, out,
                   excused>>

HasRoom == Cardinality(unacked) < Window

\* A copy that is ready is sent, in the step of its answer or later.
SendCopy ==
    /\ ready # <<>> /\ HasRoom
    /\ out' = Append(out, Head(ready)) /\ unacked' = unacked \cup {Head(ready)}
    /\ ready' = Tail(ready)
    /\ UNCHANGED <<next, kind, from, way, queue, known, unknown, store, rows, chan, owed, lane,
                   excused>>

\* A message at QoS 0 is sent once nothing is ready before it, or the window is full.
SendLive ==
    /\ lane # <<>>
    /\ ready = <<>> \/ ~HasRoom \/ Mutation = "what-is-ready-comes-later"
    /\ out' = Append(out, Head(lane)) /\ lane' = Tail(lane)
    /\ excused' = IF HasRoom THEN excused ELSE excused \cup Range(ready)
    /\ UNCHANGED <<next, kind, from, way, queue, known, unknown, store, rows, chan, owed, ready,
                   unacked>>

Acknowledge ==
    \E i \in unacked :
        /\ unacked' = unacked \ {i}
        /\ UNCHANGED <<next, kind, from, way, queue, known, unknown, store, rows, chan, owed, ready,
                       lane, out, excused>>

-----------------------------------------------------------------------------
Terminal ==
    /\ next > N /\ queue = <<>> /\ chan = <<>> /\ rows = <<>> /\ ~owed
    /\ \A i \in Items : kind[i] = "command" => i \in known
    /\ ready = <<>> /\ lane = <<>> /\ unacked = {}

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ ReceiveCommand \/ ReceiveLive \/ Leave \/ Commit \/ Answer
    \/ Take \/ ReadRows \/ SendCopy \/ SendLive \/ Acknowledge \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties. Every behaviour is finite: that nothing waits for ever is the absence of a
\* deadlock.

TypeOK ==
    /\ next \in 1..(N + 1) /\ kind \in [Items -> {"none", "live", "command"}]
    /\ from \in [Items -> 0..Clients] /\ way \in [Items -> {"none", "live", "claim", "row"}]
    /\ store \in [Items -> {"none", "open", "stored", "refused"}] /\ owed \in BOOLEAN
    /\ Range(queue) \cup Range(rows) \cup Range(ready) \cup Range(lane) \subseteq Items
    /\ Range(out) \cup unacked \cup known \cup unknown \cup excused \subseteq Items
    /\ Cardinality(unacked) <= Window

\* The message `out[x]` comes after `out[y]`, a later one of its order.
Late(x, y) == y < x /\ out[y] > out[x] /\ Together(out[y], out[x])

\* The messages of one order are sent in the order of reception, but for those excused, and those
\* that a row passes.
InOrder ==
    \A x, y \in 1..Len(out) : Late(x, y) => out[x] \in excused \/ way[out[y]] = "row"

\* The same without an excuse: what the known limits break.
AlwaysInOrder == \A x, y \in 1..Len(out) : ~Late(x, y)

\* Each is sent once, and a refused one is not.
EachOnce ==
    /\ \A x, y \in 1..Len(out) : out[x] = out[y] => x = y
    /\ \A i \in Range(out) : store[i] # "refused"
    /\ Terminal => \A i \in Items : store[i] # "refused" => i \in Range(out)

\* The reader ends on what the store holds.
EndsOnTheStoredValue ==
    Terminal /\ Retained /\ excused = {} =>
        LET held == {i \in Items : store[i] # "refused"}
        IN held # {} => out[Len(out)] = MaxOf(held)

-----------------------------------------------------------------------------
\* Reach witnesses

\* A message at QoS 0 is there, and a copy that is ready has to go before it.
NoCopyIsReadyBeforeWitness == ~(lane # <<>> /\ ready # <<>> /\ HasRoom)

\* The shard is told of a copy while an older message at QoS 0 has not left.
NoCopyWaitsForTheLaneWitness == ~(chan # <<>> /\ Head(chan).type = "copy" /\ lane # <<>>)

\* Two answers are there, and a message at QoS 0 leaves between them.
NoMessageBetweenTwoAnswersWitness ==
    ~(CanLeave # {} /\ \E i \in Items \ known : store[i] = "stored")
=============================================================================
