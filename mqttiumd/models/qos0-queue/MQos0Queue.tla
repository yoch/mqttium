----------------------------- MODULE MQos0Queue -----------------------------
(***************************************************************************)
(* The messages that one client publishes on one topic, for a reader whose *)
(* subscription is granted QoS 0. One published at QoS 1 or 2 waits for its*)
(* commit; one published at QoS 0 does not go to the store, and has to     *)
(* leave after it all the same.                                            *)
(*                                                                         *)
(* The coordinator has one queue for each client and topic:                *)
(* - a command, that is a PUBLISH at QoS 1 or 2 or the Will of the client, *)
(*   enters when it is given to the store, if the reader is connected, and *)
(*   leaves once it is first and its commit is known;                      *)
(* - a message at QoS 0 enters only behind another one, and leaves once it *)
(*   is first. Without a queue it leaves at once.                          *)
(*                                                                         *)
(* In the step that gives a command to the store, a connected reader is    *)
(* given a copy in memory, and an absent one a row. The copy is for the   *)
(* connection of that moment, and ends with it. So each row is older than *)
(* every message received since the reader is back, and the lane stays     *)
(* closed until the rows were sent. A full lane drops its oldest message, *)
(* and so does a full queue. A command counts there, and may be dropped,  *)
(* from its answer on.                                                     *)
(*                                                                         *)
(* A connection ends in two steps. The coordinator sees first that its    *)
(* client no longer reads, and marks it: from then on the reader counts as *)
(* absent. The connection ends once the shard and the coordinator have let *)
(* it go. Until then the shard still knows it, and may read a row that the *)
(* reader is to get when it is back: it sends no row to a marked           *)
(* connection.                                                             *)
(*                                                                         *)
(* The shard has the lane, and reads the rows itself: it can find one whose*)
(* answer the coordinator has not handled. What the coordinator tells it   *)
(* goes by one queue, in order. Without shards that queue is empty between *)
(* two steps: these are behaviours of the same model.                      *)
(*                                                                         *)
(* What MQos0Hold and MShardQos0Hold prove is taken here in one step: the  *)
(* lane is closed for the rows that the shard was told of, or that a       *)
(* command open at the attach may bring, and opens when they were sent. For*)
(* one that was sent before, a read finds nothing.                         *)
(*                                                                         *)
(* One reader, one topic, one publisher. The commands of all the publishers*)
(* go to the store in their order, and so do the answers. A command of     *)
(* another lane, the Will of another client or a SUBSCRIBE of the reader,  *)
(* may give the reader a row at any time: here, one of another publisher.  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* messages received, in order 1..N
    Lives,          \* the most at QoS 0 among them
    Others,         \* the most of another publisher, by another lane
    LaneMax,        \* the places of the lane of the reader
    WaitMax,        \* the messages that may wait in the queue, but for the open commands
    AllowRefusal,   \* BOOLEAN: the store may refuse a command
    AllowUnknown,   \* BOOLEAN: the answer of one command may come after later ones
    AllowReturn,    \* BOOLEAN: the publisher has a second connection
    Leaves,         \* how many times the reader leaves, and comes back
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "wait-tied-to-the-connection",
    "second-command-before-the-first",
    "copy-follows-the-session",
    "return-asks-for-no-command",
    "absent-reader-gets-a-copy",
    "newest-is-dropped",
    "answer-drops-a-later-message",
    "late-reader-gets-a-row",
    "marked-connection-takes-a-row",
    "mark-seen-with-the-rows-only"
}

Items == 1..N
Commands == {"command", "other"}
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    \* The coordinator
    next,           \* the next message to receive
    kind,           \* [Items -> "none", "live" (at QoS 0), "command", "other"]
    from,           \* [Items -> the connection of the publisher]
    target,         \* [Items -> what the reader gets: "none", "live", "copy" or "row"]
    for,            \* [Items -> its connection, for a live message or a copy]
    queue,          \* the queues, as one sequence
    known,          \* the commands whose answer the coordinator has handled
    unknown,        \* the command whose answer came after a later one, if any
    pconn,          \* the connection of the publisher
    rconn,          \* that of the reader
    marked,         \* the coordinator has seen that its client no longer reads
    gone,           \* it has ended
    \* The store
    store,          \* [Items -> "none", "open", "stored" or "refused"]
    rows,           \* the rows of the reader, in the order of their commits
    \* From the coordinator to the shard, and the shard
    chan,
    here,           \* the connection the shard knows, or 0
    hold,           \* the rows that the lane waits for
    lane,           \* the lane, first to leave first
    owed,           \* a read is owed
    table,          \* the rows read and not sent
    \* What was sent
    sent,
    wrong,          \* one was sent twice, or after a later one of its publisher
    dropped,        \* what a full lane or a full queue dropped
    missed          \* the messages received once the connection was marked

coordVars == <<next, kind, from, target, for, queue, known, unknown, pconn, rconn, marked,
               gone, missed>>
storeVars == <<store, rows>>
shardVars == <<here, hold, lane, owed, table>>
outVars == <<sent, wrong, dropped>>
vars == <<coordVars, storeVars, chan, shardVars, outVars>>

Init ==
    /\ Mutation \in Mutations
    /\ next = 1 /\ kind = [i \in Items |-> "none"] /\ from = [i \in Items |-> 0]
    /\ target = [i \in Items |-> "none"] /\ for = [i \in Items |-> 0]
    /\ queue = <<>> /\ known = {} /\ unknown = {}
    /\ pconn = 1 /\ rconn = 1 /\ marked = FALSE /\ gone = FALSE
    /\ store = [i \in Items |-> "none"] /\ rows = <<>>
    /\ chan = <<>> /\ here = 1 /\ hold = {} /\ lane = <<>>
    /\ owed = FALSE /\ table = <<>>
    /\ sent = {} /\ wrong = FALSE /\ dropped = {} /\ missed = {}

-----------------------------------------------------------------------------
\* The queues

Range(s) == {s[x] : x \in 1..Len(s)}
Without(s, i) == SelectSeq(s, LAMBDA y : y # i)

Client(k) == IF k = "other" THEN 2 ELSE 1
\* The messages `i` and `j` are in the same queue.
Same(i, j) ==
    /\ Client(kind[i]) = Client(kind[j])
    /\ Mutation = "wait-tied-to-the-connection" => from[i] = from[j]
First(q, x) == \A y \in 1..(x - 1) : ~Same(q[y], q[x])

\* What leaves `q` once the answers `k` are known, in order.
MayLeave(q, x, k) ==
    /\ kind[q[x]] = "live" \/ q[x] \in k
    /\ \/ First(q, x)
       \/ Mutation = "second-command-before-the-first" /\ kind[q[x]] # "live"
RECURSIVE Leaving(_, _)
Leaving(q, k) ==
    LET may == {x \in 1..Len(q) : MayLeave(q, x, k)}
    IN IF may = {} THEN <<>>
       ELSE LET i == q[MinOf(may)] IN <<i>> \o Leaving(Without(q, i), k)
After(q, k) == SelectSeq(q, LAMBDA i : i \notin Range(Leaving(q, k)))

-----------------------------------------------------------------------------
\* What the shard is told

Message(type, item, conn, awaits) ==
    [type |-> type, item |-> item, for |-> conn, awaits |-> awaits]
Live(i, c) == Message("live", i, c, {})
Hold(i) == Message("hold", i, 0, {})
Refused(i) == Message("refused", i, 0, {})
Read == Message("read", 0, 0, {})
Attach(c, awaits) == Message("attach", 0, c, awaits)
Detach == Message("detach", 0, 0, {})

Tell(m) == chan' = chan \o m

\* What leaves the queue, a row only by a planted defect: it closes the lane.
RECURSIVE Give(_)
Give(s) ==
    IF s = <<>> THEN <<>>
    ELSE LET i == Head(s)
         IN <<IF target[i] = "row" THEN Hold(i) ELSE Live(i, for[i])>> \o Give(Tail(s))

-----------------------------------------------------------------------------
\* The coordinator receives

Count(k) == Cardinality({i \in Items : kind[i] = k})
Connected == ~marked \/ Mutation = "absent-reader-gets-a-copy"

\* The command `i` is given to the store: a copy for a connected reader, a row for an absent
\* one.
Submit(i) ==
    LET late == lane # <<>> \/ hold # {} \/ chan # <<>>
        copy == Connected /\ ~(Mutation = "late-reader-gets-a-row" /\ late)
    IN /\ target' = [target EXCEPT ![i] = IF copy THEN "copy" ELSE "row"]
       /\ for' = [for EXCEPT ![i] = IF copy THEN rconn ELSE 0]
       /\ store' = [store EXCEPT ![i] = "open"]
       /\ missed' = IF marked THEN missed \cup {i} ELSE missed

Receive(k) ==
    /\ next <= N /\ next' = next + 1
    /\ kind' = [kind EXCEPT ![next] = k] /\ from' = [from EXCEPT ![next] = pconn]

ReceiveCommand ==
    /\ \/ Receive("command")
       \/ Count("other") < Others /\ Receive("other")
    /\ Submit(next)
    /\ queue' = IF Connected THEN Append(queue, next) ELSE queue
    /\ UNCHANGED <<known, unknown, pconn, rconn, marked, gone, rows, chan, shardVars, outVars>>

\* What waits and may give its place: an open command does not.
MayGive(q, k) == {i \in Range(q) : kind[i] = "live" \/ i \in k}

\* A message at QoS 0. The oldest one that waits gives its place.
ReceiveLive ==
    /\ Count("live") < Lives /\ Receive("live")
    /\ target' = [target EXCEPT ![next] = IF Connected THEN "live" ELSE "none"]
    /\ for' = [for EXCEPT ![next] = IF Connected THEN rconn ELSE 0]
    /\ missed' = IF marked THEN missed \cup {next} ELSE missed
    /\ LET ahead == \E i \in Range(queue) : /\ Client(kind[i]) = 1
                                            /\ Mutation = "wait-tied-to-the-connection"
                                               => from[i] = pconn
           wait == MayGive(queue, known)
           full == Connected /\ ahead /\ Cardinality(wait) >= WaitMax
           out == IF Mutation = "newest-is-dropped" THEN next ELSE MinOf(wait)
       IN /\ dropped' = IF full THEN dropped \cup {out} ELSE dropped
          /\ IF ~Connected THEN UNCHANGED <<queue, chan>>
             ELSE IF ~ahead THEN Tell(<<Live(next, rconn)>>) /\ UNCHANGED queue
             ELSE /\ queue' = IF full THEN Without(Append(queue, next), out)
                              ELSE Append(queue, next)
                  /\ UNCHANGED chan
    /\ UNCHANGED <<known, unknown, pconn, rconn, marked, gone, storeVars, shardVars, sent,
                   wrong>>

\* The publisher has a new connection.
Reconnect ==
    /\ AllowReturn /\ pconn = 1 /\ pconn' = 2
    /\ UNCHANGED <<next, kind, from, target, for, queue, known, unknown, rconn,
                   marked, gone, missed, storeVars, chan, shardVars, outVars>>

-----------------------------------------------------------------------------
\* The store

\* It takes the commands in their order, and the other one at any time.
Commit ==
    \E i \in Items :
        /\ store[i] = "open"
        /\ kind[i] = "other" \/ \A j \in 1..(i - 1) : store[j] = "open" => kind[j] = "other"
        /\ \/ /\ store' = [store EXCEPT ![i] = "stored"]
              /\ rows' = IF target[i] = "row" THEN Append(rows, i) ELSE rows
           \/ AllowRefusal /\ store' = [store EXCEPT ![i] = "refused"] /\ UNCHANGED rows
    /\ UNCHANGED <<coordVars, chan, shardVars, outVars>>

\* The coordinator handles an answer. It handles those of one lane in their order, but for
\* one that stays unknown. The shard is told in this order: what leaves the queue, the row of a
\* command that had no place in it, and that the rows may be read. A command that still waits
\* counts from now on: the oldest one that waits gives its place, this one too.
Answer ==
    \E i \in Items \ known :
        /\ store[i] \in {"stored", "refused"}
        /\ LET passed == {j \in 1..(i - 1) :
                            kind[i] = "command" /\ kind[j] = "command" /\ j \notin known}
               k == known \cup {i}
               stored == store[i] = "stored"
               row == target[i] = "row"
               q == IF stored THEN queue ELSE Without(queue, i)
               rest == After(q, k)
               told == Give(Leaving(q, k))
                       \o (IF row /\ ~stored THEN <<Refused(i)>>
                           ELSE IF row /\ i \notin Range(queue) THEN <<Hold(i)>> ELSE <<>>)
               wait == MayGive(rest, k)
               full == i \in wait /\ Cardinality(wait) > WaitMax
               later == IF Mutation = "answer-drops-a-later-message" THEN wait \ {i} ELSE {}
               out == MinOf(IF later # {} THEN later ELSE wait)
           IN /\ unknown' = unknown \cup passed
              /\ passed # {} => AllowUnknown /\ Cardinality(unknown') = 1
              /\ known' = k /\ queue' = IF full THEN Without(rest, out) ELSE rest
              /\ dropped' = IF full THEN dropped \cup {out} ELSE dropped
              /\ Tell(told \o (IF row /\ stored THEN <<Read>> ELSE <<>>))
    /\ UNCHANGED <<next, kind, from, target, for, pconn, rconn, marked, gone, missed, storeVars,
                   shardVars, sent, wrong>>

-----------------------------------------------------------------------------
\* The reader

\* The coordinator sees that the client no longer reads. The mark is one flag that the shard
\* sees too, without its queue.
Mark ==
    /\ rconn <= Leaves /\ ~marked
    /\ marked' = TRUE
    /\ UNCHANGED <<next, kind, from, target, for, queue, known, unknown, pconn, rconn, gone,
                   missed, storeVars, chan, shardVars, outVars>>

\* Its connection ends, for the shard and for the coordinator.
Leave ==
    /\ marked /\ ~gone
    /\ gone' = TRUE
    /\ Tell(<<Detach>>)
    /\ UNCHANGED <<next, kind, from, target, for, queue, known, unknown, pconn, rconn, marked,
                   missed, storeVars, shardVars, outVars>>

\* It comes back, the shard having let the connection before go. The shard is told of the
\* rows that a command without its answer may still bring.
Return ==
    /\ gone /\ here = 0 /\ \A m \in Range(chan) : m.type \notin {"attach", "detach"}
    /\ rconn' = rconn + 1 /\ marked' = FALSE /\ gone' = FALSE
    /\ LET open == {i \in Items : target[i] = "row" /\ i \notin known}
       IN Tell(<<Attach(rconn + 1, IF Mutation = "return-asks-for-no-command" THEN {} ELSE open)>>)
    /\ UNCHANGED <<next, kind, from, target, for, queue, known, unknown, pconn, missed,
                   storeVars, shardVars, outVars>>

-----------------------------------------------------------------------------
\* The shard

\* What is written to a marked connection may still be received, or not.
Send(i) ==
    \/ /\ sent' = sent \cup {i}
       /\ wrong' = (wrong \/ i \in sent
                          \/ \E j \in sent : j > i /\ Client(kind[i]) = Client(kind[j]))
    \/ marked /\ UNCHANGED <<sent, wrong>>

\* A full lane drops its oldest message.
InLane(i) ==
    IF Len(lane) < LaneMax THEN lane' = Append(lane, i) /\ UNCHANGED dropped
    ELSE lane' = Append(Tail(lane), i) /\ dropped' = dropped \cup {Head(lane)}

TakeLive(m) ==
    /\ IF IF Mutation = "copy-follows-the-session" /\ target[m.item] = "copy"
          THEN here = 0 ELSE m.for # here
       THEN UNCHANGED <<lane, dropped>>
       ELSE InLane(m.item)
    /\ UNCHANGED <<here, hold, owed, table, sent, wrong>>

Take ==
    /\ chan # <<>> /\ chan' = Tail(chan)
    /\ LET m == Head(chan)
       IN CASE m.type = "live" -> TakeLive(m)
            [] m.type = "hold" ->
                 /\ hold' = hold \cup ({m.item} \ sent)
                 /\ UNCHANGED <<here, lane, owed, table, outVars>>
            [] m.type = "refused" ->
                 /\ hold' = hold \ {m.item}
                 /\ UNCHANGED <<here, lane, owed, table, outVars>>
            [] m.type = "read" ->
                 /\ owed' = (here # 0)
                 /\ UNCHANGED <<here, hold, lane, table, outVars>>
            [] m.type = "attach" ->
                 /\ here' = m.for /\ hold' = hold \cup (m.awaits \ sent)
                 /\ owed' = TRUE
                 /\ UNCHANGED <<lane, table, outVars>>
            [] m.type = "detach" ->
                 /\ here' = 0 /\ lane' = <<>> /\ table' = <<>> /\ owed' = FALSE
                 /\ UNCHANGED <<hold, outVars>>
    /\ UNCHANGED <<coordVars, storeVars>>

\* The transport takes the first message, whenever it can.
Drain ==
    /\ lane # <<>> /\ hold = {}
    /\ lane' = Tail(lane) /\ Send(Head(lane)) /\ UNCHANGED dropped
    /\ UNCHANGED <<coordVars, storeVars, chan, here, hold, owed, table>>

\* It finds every row that is committed, whether the coordinator knows it or not.
ReadRows ==
    /\ owed /\ table = <<>>
    /\ owed' = FALSE
    /\ table' = IF marked /\ Mutation = "mark-seen-with-the-rows-only" THEN <<>> ELSE rows
    /\ UNCHANGED <<coordVars, storeVars, chan, here, hold, lane, outVars>>

\* It looks at the mark for each row.
SendRow ==
    /\ table # <<>>
    /\ ~marked \/ Mutation \in {"marked-connection-takes-a-row", "mark-seen-with-the-rows-only"}
    /\ LET i == Head(table)
       IN Send(i) /\ rows' = Without(rows, i) /\ hold' = hold \ {i}
    /\ table' = Tail(table)
    /\ UNCHANGED <<coordVars, store, chan, here, lane, owed, dropped>>

-----------------------------------------------------------------------------
Terminal ==
    /\ next > N /\ ~marked /\ queue = <<>> /\ chan = <<>> /\ rows = <<>>
    /\ \A i \in Items : store[i] # "none" => i \in known
    /\ hold = {} /\ lane = <<>> /\ ~owed /\ table = <<>>

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ ReceiveCommand \/ ReceiveLive \/ Reconnect \/ Commit \/ Answer
    \/ Mark \/ Leave \/ Return \/ Take \/ Drain \/ ReadRows \/ SendRow \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties. Every behaviour is finite: that nothing waits for ever is the absence of a
\* deadlock.

TypeOK ==
    /\ next \in 1..(N + 1) /\ kind \in [Items -> {"none", "live"} \cup Commands]
    /\ from \in [Items -> 0..2] /\ for \in [Items -> 0..(Leaves + 1)]
    /\ target \in [Items -> {"none", "live", "copy", "row"}]
    /\ store \in [Items -> {"none", "open", "stored", "refused"}]
    /\ pconn \in 1..2 /\ rconn \in 1..(Leaves + 1) /\ here \in 0..(Leaves + 1)
    /\ marked \in BOOLEAN /\ gone \in BOOLEAN /\ (gone => marked)
    /\ owed \in BOOLEAN /\ wrong \in BOOLEAN
    /\ Range(queue) \cup Range(rows) \cup Range(lane) \cup Range(table) \subseteq Items
    /\ known \cup unknown \cup hold \cup sent \cup missed \cup dropped \subseteq Items
    /\ Len(lane) <= LaneMax

\* What one client publishes is sent in the order of its reception, each once.
InOrder == ~wrong

\* A command that the store committed reaches the reader, unless its lane or its queue was full, or
\* it was given to the store before the connection that the reader then had was marked.
NoCommandIsLost ==
    Terminal => \A i \in Items :
        kind[i] \in Commands /\ store[i] = "stored" /\ i \notin sent
            => target[i] = "copy" /\ (i \in dropped \/ (for[i] # rconn /\ i \notin missed))

\* Only a full lane or a full queue drops.
NothingIsDroppedWithRoom == N <= LaneMax /\ N - 1 <= WaitMax => dropped = {}

\* The last message of the publisher is the last value of a reader that stays.
TheNewestIsSent ==
    Terminal => LET mine == {i \in Items : /\ Client(kind[i]) = 1 /\ store[i] # "refused"}
                    last == MaxOf(mine)
                IN last # 0 => last \in sent \/ (target[last] # "row" /\ for[last] # rconn)

-----------------------------------------------------------------------------
\* Reach witnesses

\* The reader is back, and a command given to the store while it was absent is still open.
NoRowIsOpenAtTheReturnWitness ==
    ~(rconn = 2 /\ here = 2 /\ \E i \in Items : target[i] = "row" /\ store[i] = "open")

\* A message of the second connection waits for one of the first.
NoWaitAcrossConnectionsWitness ==
    ~\E i, j \in Range(queue) : kind[i] = "live" /\ from[i] = 2 /\ from[j] = 1

\* The answer of a command is known, and it waits behind an earlier one.
NoKnownCommandWaitsWitness == ~\E i \in Range(queue) : i \in known

\* A row was read and sent before the coordinator handled its answer.
NoRowSentBeforeItsAnswerWitness == ~\E i \in sent : target[i] = "row" /\ i \notin known

\* A full lane, or a full queue, dropped the copy of a command.
NoCopyIsDroppedWitness == ~\E i \in dropped : target[i] = "copy"

\* A copy reaches the shard when its connection is no more.
NoCopyWithoutItsConnectionWitness ==
    ~(here = 2 /\ chan # <<>> /\ Head(chan).type = "live" /\ Head(chan).for = 1
      /\ target[Head(chan).item] = "copy")

\* The shard has read a row for a marked connection, and leaves it for the next one.
NoRowIsKeptWitness == ~(marked /\ here # 0 /\ table # <<>>)

=============================================================================
