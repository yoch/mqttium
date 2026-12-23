--------------------------- MODULE MShardQos0Hold ---------------------------
(***************************************************************************)
(* The rule of MQos0Hold when the deliveries of a session belong to a      *)
(* shard: the coordinator takes the messages, gives the commands to the    *)
(* store and learns their answers; the shard has the lane, reads the rows  *)
(* and sends.                                                              *)
(*                                                                         *)
(* The coordinator tells the shard, in one queue and in this order, what   *)
(* it knows:                                                               *)
(* - `hold`, in the step that applies the answer of a command: the key of  *)
(*   the row it stored, or none if it was refused, and whether a command   *)
(*   that may store a row for this session is still open. It is sent for   *)
(*   an absent session too, names no connection, and does not wait for the *)
(*   SUBACK;                                                               *)
(* - `dirty`, which asks for a read of the rows: with the answer, or for a *)
(*   SUBSCRIBE once its SUBACK is queued;                                  *)
(* - `attach`, which says whether such a command is open, and not the key: *)
(*   the shard keeps that by session;                                      *)
(* - each live message, with the connection it is for; `detach`.           *)
(*                                                                         *)
(* The shard ends the hold, from what it has read and sent: each key told  *)
(* must be passed by a whole read begun after it, whatever the reads have  *)
(* passed. A read takes several pages, and has the key of its first one to *)
(* pass. The shard keeps the live messages it received apart until it steps*)
(* them, so a `hold` can catch a message that was received before it and   *)
(* has not left.                                                           *)
(*                                                                         *)
(* One session, one topic. The key of a row is given to its command, and is*)
(* not the order of the commits: a Will takes another way to the store than*)
(* a message with RETAIN, and may commit after one that has a higher key. A*)
(* fenced command is issued again under a new key. The reads do not wait   *)
(* for an open command. A page has one row, consumed and sent in one step. *)
(*                                                                         *)
(* Without shards the owner does all this itself, and the raise of a key   *)
(* asks for the read in its own step.                                      *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* messages and SUBSCRIBEs received, in order 1..N
    LaneMax,        \* places of the lane
    Subscribes,     \* the most SUBSCRIBEs among them
    AllowRow,       \* BOOLEAN: the session is absent first, and messages with RETAIN
                    \* are stored for it
    AllowWill,      \* BOOLEAN: and Wills with RETAIN
    AllowRefusal,   \* BOOLEAN: a command may be refused, or make no row
    AllowFence,     \* BOOLEAN: a command may be fenced and issued again, once
    Leave,          \* "never", "cut": a connection ends once and another comes;
                    \* "restart": the process does
    Shards,         \* BOOLEAN: `dirty` asks for a read; if not, `hold` does
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "close-with-the-suback",
    "coordinator-ends-the-hold",
    "close-needs-a-connection",
    "detach-forgets-the-hold",
    "attach-says-nothing",
    "refusal-is-not-told",
    "recovery-tells-no-shard",
    "read-in-flight-counts",
    "raise-keeps-the-read",
    "raise-asks-for-no-read",
    "asked-at-every-page",
    "live-beside-its-subscribe"
}

Items == 1..N
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
MinOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    \* The coordinator
    next,           \* the next item to receive
    kind,           \* [Items -> "none", "live", "row", "will" or "copy"]
    value,          \* [Items -> the message it carries: itself, or for a SUBSCRIBE
                    \* the retained one, 0 being older than the first item]
    retained,       \* the last message with RETAIN that is committed
    conn,           \* the connection of the session, or 0
    given,          \* the last connection given out
    attached,       \* the shard was told of it
    closing,        \* it ended, and the shard has not let it go yet
    owed,           \* a SUBACK is not queued yet
    left,           \* a connection, or the process, ended once
    \* The store
    store,          \* [Items -> "none", "open", "stored", "refused" or "gone"]
    answered,       \* the commands whose answer the coordinator has
    id,             \* [Items -> the key given to its command, or 0]
    \* The queue, and the shard
    queue,          \* from the coordinator to the shard, in order
    live,           \* the live messages received and not stepped yet
    lane,           \* the lane, first to leave first
    here,           \* the connection the shard knows, or 0
    hold,           \* the hold of the session: [on, last, asked, read, awaits]
    held,           \* the lane is closed
    dirty,          \* a read is owed
    page,           \* the row of the page in flight, if any
    more,           \* rows are left after it
    reading,        \* a page is in flight
    cursor,         \* the next page starts after this key; 0: at the first row
    table,          \* the rows read and not sent
    \* What was sent
    sent,           \* the items
    caught,         \* [i, j]: the live message i had not left when the SUBSCRIBE j
                    \* committed
    disorder        \* one left after a later one that carries a newer message: "no",
                    \* "yes", or "gap": a caught one, after the copy

coordVars == <<next, kind, value, retained, conn, given, attached, closing, owed,
               left>>
storeVars == <<store, answered, id>>
readVars == <<dirty, page, more, reading, cursor, table>>
shardVars == <<live, lane, here, hold, held, readVars>>
outVars == <<sent, caught, disorder>>
vars == <<coordVars, storeVars, queue, shardVars, outVars>>

NoHold == [on |-> FALSE, last |-> 0, asked |-> 0, read |-> 0, awaits |-> FALSE]

Init ==
    /\ Mutation \in Mutations
    /\ next = 1 /\ kind = [i \in Items |-> "none"]
    /\ value = [i \in Items |-> 0] /\ retained = 0
    /\ conn = (IF AllowRow THEN 0 ELSE 1) /\ given = conn /\ attached = (conn = 1)
    /\ closing = FALSE /\ owed = FALSE /\ left = FALSE
    /\ store = [i \in Items |-> "none"] /\ answered = {} /\ id = [i \in Items |-> 0]
    /\ queue = <<>> /\ live = <<>> /\ lane = <<>> /\ here = conn
    /\ hold = NoHold /\ held = FALSE
    /\ dirty = FALSE /\ page = {} /\ more = FALSE /\ reading = FALSE /\ cursor = 0
    /\ table = {}
    /\ sent = {} /\ caught = {} /\ disorder = "no"

-----------------------------------------------------------------------------
\* The messages of the queue

Close(last, awaits) == [type |-> "hold", last |-> last, awaits |-> awaits]
Dirty == IF Shards THEN <<[type |-> "dirty"]>> ELSE <<>>
Message(i, c) == [type |-> "live", item |-> i, for |-> c]
AttachTo(c, awaits) == [type |-> "attach", for |-> c, awaits |-> awaits]
Detach == [type |-> "detach"]

Tell(m) == queue' = queue \o m

-----------------------------------------------------------------------------
\* The coordinator receives

Waiting(k) == {i \in Items : kind[i] = k /\ store[i] # "none" /\ i \notin answered}

Stored == {"row", "will"}
NewId == 1 + MaxOf({id[i] : i \in Items})

\* A command that may store a row for the session has not its last answer.
RowOpen(ans) == \E i \in Items : kind[i] \in Stored /\ store[i] # "none" /\ i \notin ans

\* A message published at QoS 0 while the session is connected. While a SUBSCRIBE
\* waits for its answer, none is taken; one with RETAIN waits for the one before.
ReceiveLive ==
    /\ next <= N /\ conn # 0
    /\ Waiting("copy") = {} \/ Mutation = "live-beside-its-subscribe"
    /\ next' = next + 1
    /\ kind' = [kind EXCEPT ![next] = "live"]
    /\ value' = [value EXCEPT ![next] = next]
    /\ \/ UNCHANGED retained
       \/ Waiting("row") = {} /\ retained' = next
    /\ Tell(<<Message(next, conn)>>)
    /\ UNCHANGED <<conn, given, attached, closing, owed, left, storeVars, shardVars, outVars>>

\* One with RETAIN while it is absent, or a SUBSCRIBE of a connected session.
ReceiveCommand ==
    /\ next <= N /\ Waiting("copy") = {}
    /\ \/ AllowRow /\ conn = 0 /\ Waiting("row") = {} /\ kind' = [kind EXCEPT ![next] = "row"]
       \/ AllowWill /\ conn = 0 /\ Waiting("row") = {} /\ kind' = [kind EXCEPT ![next] = "will"]
       \/ /\ attached /\ ~owed
          /\ Cardinality({i \in Items : kind[i] = "copy"}) < Subscribes
          /\ kind' = [kind EXCEPT ![next] = "copy"]
    /\ next' = next + 1
    /\ value' = [value EXCEPT ![next] = next]
    /\ store' = [store EXCEPT ![next] = "open"] /\ id' = [id EXCEPT ![next] = NewId]
    /\ UNCHANGED <<retained, conn, given, attached, closing, owed, left, answered, queue,
                   shardVars, outVars>>

-----------------------------------------------------------------------------
\* The store

Open == {i \in Items : store[i] = "open"}
Unsent == {live[x].item : x \in 1..Len(live)} \cup {lane[x] : x \in 1..Len(lane)}
          \cup {queue[x].item : x \in {y \in 1..Len(queue) : queue[y].type = "live"}}

\* It commits the commands in their order, but a Will at any time.
Commit ==
    \E i \in Open :
        /\ kind[i] = "will" \/ \A j \in Open : kind[j] = "will" \/ id[i] <= id[j]
        /\ store' = [store EXCEPT ![i] = "stored"]
        /\ IF kind[i] = "copy"
           THEN /\ value' = [value EXCEPT ![i] = retained]
                /\ caught' = caught \cup (Unsent \X {i})
                /\ UNCHANGED retained
           ELSE retained' = i /\ UNCHANGED <<value, caught>>
        /\ UNCHANGED <<next, kind, conn, given, attached, closing, owed, left, answered, id, queue,
                       shardVars, sent, disorder>>

\* A command stays without an answer: it is fenced, and issued again behind what was
\* given to the store since, under a new key.
Fence ==
    /\ AllowFence /\ NewId <= Cardinality({i \in Items : id[i] # 0}) + 1
    /\ \E i \in Open : id' = [id EXCEPT ![i] = NewId]
    /\ UNCHANGED <<coordVars, store, answered, queue, shardVars, outVars>>

Refuse ==
    /\ AllowRefusal
    /\ \E i \in Open : store' = [store EXCEPT ![i] = "refused"]
    /\ UNCHANGED <<coordVars, answered, id, queue, shardVars, outVars>>

-----------------------------------------------------------------------------
\* The coordinator learns the answers

\* The hold leaves in the step that applies the answer, before anything after it.
Answer ==
    \E i \in Items \ answered :
        /\ store[i] \notin {"none", "open"}
        /\ answered' = answered \cup {i}
        /\ LET awaits == conn # 0 /\ RowOpen(answered')
               row == kind[i] \in Stored
               close == IF store[i] = "refused"
                        THEN (IF row /\ Mutation # "refusal-is-not-told"
                              THEN <<Close(0, awaits)>> ELSE <<>>)
                        ELSE IF ~row /\ Mutation = "close-with-the-suback" THEN <<>>
                        ELSE <<Close(id[i], awaits)>>
           IN Tell(close \o IF row /\ store[i] # "refused" THEN Dirty ELSE <<>>)
        /\ owed' = (owed \/ (kind[i] = "copy" /\ conn # 0 /\ ~closing))
        /\ UNCHANGED <<next, kind, value, retained, conn, given, attached, closing, left, store,
                       id, shardVars, outVars>>

\* The SUBACK finds a place in the output of the connection.
Suback ==
    /\ owed
    /\ owed' = FALSE
    /\ LET last == MaxOf({id[i] : i \in {j \in answered : kind[j] = "copy"}})
       IN Tell(IF Mutation = "close-with-the-suback" /\ last # 0
               THEN <<Close(last, RowOpen(answered))>> \o Dirty ELSE Dirty)
    /\ UNCHANGED <<next, kind, value, retained, conn, given, attached, closing, left, storeVars,
                   shardVars, outVars>>

-----------------------------------------------------------------------------
\* The connections, and the process

\* The session is connected: from now on it gets the messages by the lane.
Connect ==
    /\ conn = 0 /\ Waiting("copy") = {}
    /\ conn' = given + 1 /\ given' = given + 1 /\ attached' = FALSE
    /\ UNCHANGED <<next, kind, value, retained, closing, owed, left, storeVars, queue,
                   shardVars, outVars>>

\* Its CONNACK is queued: the shard learns it.
Attach ==
    /\ conn # 0 /\ ~attached /\ ~closing
    /\ attached' = TRUE
    /\ Tell(<<AttachTo(conn, RowOpen(answered) /\ Mutation # "attach-says-nothing")>>)
    /\ UNCHANGED <<next, kind, value, retained, conn, given, closing, owed, left, storeVars,
                   shardVars, outVars>>

\* Its transport has ended. The session is absent only when the shard has let the
\* connection go: until then it gets live messages, and they are lost.
Disconnect ==
    /\ Leave = "cut" /\ attached /\ ~left
    /\ attached' = FALSE /\ closing' = TRUE /\ owed' = FALSE /\ left' = TRUE
    /\ Tell(<<Detach>>)
    /\ UNCHANGED <<next, kind, value, retained, conn, given, storeVars, shardVars, outVars>>

Closed ==
    /\ closing /\ \A x \in 1..Len(queue) : queue[x].type # "detach"
    /\ closing' = FALSE /\ conn' = 0
    /\ UNCHANGED <<next, kind, value, retained, given, attached, owed, left, storeVars,
                   queue, shardVars, outVars>>

NoReads ==
    /\ dirty' = FALSE /\ page' = {} /\ more' = FALSE /\ reading' = FALSE
    /\ cursor' = 0 /\ table' = {}

\* Recovery gives the last row of the session. A command without an answer is lost,
\* or was committed just before.
Restart ==
    /\ Leave = "restart" /\ ~left
    /\ left' = TRUE /\ conn' = 0 /\ attached' = FALSE /\ closing' = FALSE /\ owed' = FALSE
    /\ store' = [i \in Items |-> IF store[i] = "open" THEN "refused" ELSE store[i]]
    /\ answered' = {i \in Items : store[i] # "none"}
    /\ LET last == MaxOf({id[i] : i \in {j \in Items : store[j] = "stored"}})
       IN queue' = IF last = 0 \/ Mutation = "recovery-tells-no-shard" THEN <<>>
                   ELSE <<Close(last, FALSE)>>
    /\ live' = <<>> /\ lane' = <<>> /\ here' = 0 /\ hold' = NoHold /\ held' = FALSE
    /\ NoReads
    /\ UNCHANGED <<next, kind, value, retained, given, id, outVars>>

-----------------------------------------------------------------------------
\* The shard takes the messages of the queue

\* What the reads have passed does not count for a key told after they began.
\* Without shards the hold asks for a read from the first row; the mutant asks for
\* one only if the page in flight has not the row.
TakeHold(m) ==
    LET on == hold.on \/ m.last # 0
        lost == Mutation = "close-needs-a-connection" /\ here = 0
        again == m.last # 0 /\ Mutation # "raise-keeps-the-read"
        asks == /\ ~Shards /\ here # 0 /\ m.last # 0
                /\ Mutation = "raise-asks-for-no-read" => ~\E i \in page : id[i] = m.last
    IN /\ IF lost \/ ~on THEN UNCHANGED <<hold, held>>
          ELSE /\ hold' = [on |-> TRUE, awaits |-> m.awaits,
                           last |-> MaxOf({hold.last, m.last}),
                           asked |-> IF again THEN 0 ELSE hold.asked,
                           read |-> IF again THEN 0 ELSE hold.read]
               /\ held' = (here # 0)
       /\ dirty' = (dirty \/ asks)
       /\ cursor' = IF asks THEN 0 ELSE cursor
       /\ UNCHANGED <<live, lane, here, page, more, reading, table>>

TakeDirty ==
    /\ dirty' = (here # 0) /\ cursor' = 0
    /\ IF Mutation = "coordinator-ends-the-hold"
       THEN hold' = NoHold /\ held' = FALSE ELSE UNCHANGED <<hold, held>>
    /\ UNCHANGED <<live, lane, here, page, more, reading, table>>

\* The reads start again from the first row, and so does what the hold knows of
\* them.
TakeAttach(m) ==
    LET on == hold.on \/ m.awaits
    IN /\ here' = m.for
       /\ hold' = [hold EXCEPT !.on = on, !.asked = 0, !.read = 0, !.awaits = m.awaits]
       /\ held' = on
       /\ dirty' = TRUE
       /\ UNCHANGED <<live, lane, page, more, reading, cursor, table>>

\* The lane is lost, and the rows that were not sent stay stored.
TakeDetach ==
    /\ here' = 0 /\ lane' = <<>> /\ held' = FALSE
    /\ hold' = IF Mutation = "detach-forgets-the-hold" THEN NoHold ELSE hold
    /\ NoReads
    /\ UNCHANGED live

Take ==
    /\ queue # <<>>
    /\ queue' = Tail(queue)
    /\ LET m == Head(queue)
       IN CASE m.type = "hold" -> TakeHold(m)
            [] m.type = "dirty" -> TakeDirty
            [] m.type = "attach" -> TakeAttach(m)
            [] m.type = "detach" -> TakeDetach
            [] m.type = "live" -> /\ live' = Append(live, m)
                                  /\ UNCHANGED <<lane, here, hold, held, readVars>>
    /\ UNCHANGED <<coordVars, storeVars, outVars>>

-----------------------------------------------------------------------------
\* The shard sends

\* A Will is published when it commits: between it and another row, nothing says
\* which came first.
Unordered(i, j) == "will" \in {kind[i], kind[j]} /\ "live" \notin {kind[i], kind[j]}

Send(i) ==
    /\ sent' = sent \cup {i}
    /\ LET late == {j \in sent : i < j /\ value[i] < value[j] /\ ~Unordered(i, j)}
       IN disorder' = IF \E j \in late : <<i, j>> \notin caught THEN "yes"
                      ELSE IF late # {} /\ disorder = "no" THEN "gap" ELSE disorder
    /\ UNCHANGED caught

\* A live message is sent, put in the lane, or dropped: the lane is full, or its
\* connection is no longer the one of the session.
StepLive ==
    /\ live # <<>>
    /\ live' = Tail(live)
    /\ LET m == Head(live)
       IN IF m.for # here THEN UNCHANGED <<lane, outVars>>
          ELSE IF ~held /\ lane = <<>> THEN Send(m.item) /\ UNCHANGED lane
          ELSE /\ lane' = IF Len(lane) < LaneMax THEN Append(lane, m.item) ELSE lane
               /\ UNCHANGED outVars
    /\ UNCHANGED <<coordVars, storeVars, queue, here, hold, held, readVars>>

Drain ==
    /\ lane # <<>> /\ ~held
    /\ lane' = Tail(lane)
    /\ Send(Head(lane))
    /\ UNCHANGED <<coordVars, storeVars, queue, live, here, hold, held, readVars>>

\* What the shard has is sent before it reads again. A read has to pass the
\* key that the hold has at its first page.
BeginRead ==
    /\ here # 0 /\ (dirty \/ cursor # 0) /\ ~reading /\ table = {}
    /\ dirty' = FALSE /\ reading' = TRUE
    /\ LET rows == {i \in Items : store[i] = "stored" /\ id[i] > cursor}
           first == {i \in rows : \A j \in rows : id[i] <= id[j]}
       IN page' = first /\ more' = (rows # first)
    /\ hold' = IF cursor = 0 \/ Mutation = "asked-at-every-page"
               THEN [hold EXCEPT !.asked = hold.last] ELSE hold
    /\ UNCHANGED <<coordVars, storeVars, queue, live, lane, here, held, cursor, table, outVars>>

\* A page passes the key of its read if it reaches it. If another read was asked for
\* meanwhile, that one starts at the first row.
EndRead ==
    /\ reading
    /\ reading' = FALSE /\ page' = {} /\ more' = FALSE /\ table' = page
    /\ cursor' = IF more /\ ~dirty THEN MaxOf({id[i] : i \in page}) ELSE 0
    /\ hold' = IF Mutation = "read-in-flight-counts" THEN [hold EXCEPT !.read = hold.last]
               ELSE IF ~more \/ \E i \in page : id[i] >= hold.asked
               THEN [hold EXCEPT !.read = MaxOf({@, hold.asked})] ELSE hold
    /\ UNCHANGED <<coordVars, storeVars, queue, live, lane, here, held, dirty, outVars>>

SendRow ==
    /\ table # {}
    /\ \E r \in table :
          /\ table' = {}
          /\ store' = [store EXCEPT ![r] = "gone"]
          /\ Send(r)
    /\ UNCHANGED <<coordVars, answered, id, queue, live, lane, here, hold, held, dirty,
                   page, more, reading, cursor>>

\* The end of the hold is work of the shard.
EndHold ==
    /\ held /\ ~hold.awaits /\ hold.read >= hold.last /\ table = {}
    /\ hold' = NoHold /\ held' = FALSE
    /\ UNCHANGED <<coordVars, storeVars, queue, live, lane, here, readVars, outVars>>

-----------------------------------------------------------------------------
Terminal ==
    /\ next > N /\ attached /\ ~owed /\ queue = <<>>
    /\ \A i \in Items : store[i] \in {"none", "refused", "gone"}
    /\ \A i \in Items : store[i] # "none" => i \in answered
    /\ live = <<>> /\ lane = <<>> /\ ~held /\ ~dirty /\ ~reading /\ cursor = 0

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ ReceiveLive \/ ReceiveCommand \/ Commit \/ Fence \/ Refuse \/ Answer \/ Suback
    \/ Connect \/ Attach \/ Disconnect \/ Closed \/ Restart
    \/ Take \/ StepLive \/ Drain \/ BeginRead \/ EndRead \/ SendRow \/ EndHold \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties. Every behaviour is finite: that the hold ends is the absence of a
\* deadlock.

TypeOK ==
    /\ next \in 1..(N + 1) /\ conn \in 0..given /\ here \in 0..given
    /\ kind \in [Items -> {"none", "live", "row", "will", "copy"}]
    /\ value \in [Items -> 0..N] /\ retained \in 0..N /\ id \in [Items -> 0..(N + 1)]
    /\ store \in [Items -> {"none", "open", "stored", "refused", "gone"}]
    /\ attached \in BOOLEAN /\ closing \in BOOLEAN /\ owed \in BOOLEAN /\ left \in BOOLEAN
    /\ held \in BOOLEAN /\ dirty \in BOOLEAN /\ reading \in BOOLEAN
    /\ hold \in [on : BOOLEAN, last : 0..(N + 1), asked : 0..(N + 1), read : 0..(N + 1),
                awaits : BOOLEAN]
    /\ Len(lane) <= LaneMax /\ page \subseteq Items /\ table \subseteq Items
    /\ more \in BOOLEAN /\ cursor \in 0..(N + 1)
    /\ sent \subseteq Items /\ disorder \in {"no", "gap", "yes"}

\* What is sent leaves in the order of reception, but for one case: a copy passes a
\* live message that had not left when its SUBSCRIBE committed.
InOrder == disorder # "yes"

\* A row of an attached session, whose answer the coordinator has, is in memory, or
\* the read in progress will come to it, or another read is owed.
Asks(m) == m.type \in {"dirty", "attach"} \/ (~Shards /\ m.type = "hold" /\ m.last # 0)
Comes(i) ==
    IF reading THEN more /\ \A j \in page : id[i] > id[j] ELSE cursor # 0 /\ id[i] > cursor
EveryRowIsRead ==
    attached => \A i \in answered : store[i] = "stored" =>
        \/ i \in table \cup page \/ Comes(i) \/ dirty \/ owed
        \/ \E x \in 1..Len(queue) : Asks(queue[x])

\* The lane is closed only by a hold, and only for a connection.
HeldByAHold == held => hold.on /\ here # 0

-----------------------------------------------------------------------------
\* Reach witnesses

\* A copy leaves before the hold of its SUBSCRIBE has reached the shard.
NoCopyBeforeItsHoldWitness ==
    ~\E x \in 1..Len(queue) : queue[x].type = "hold" /\ queue[x].last # 0
        /\ \E i \in sent : kind[i] = "copy" /\ id[i] = queue[x].last

\* A hold arrives while the session has no connection.
NoHoldForAnAbsentSessionWitness ==
    ~(here = 0 /\ left /\ queue # <<>> /\ Head(queue).type = "hold" /\ Head(queue).last # 0)

\* The lane waits for the answer of a command only.
NoHeldByACommandWitness ==
    ~(lane # <<>> /\ held /\ hold.awaits /\ hold.read >= hold.last /\ table = {})

\* A live message of a connection that ended is still with the shard when the next
\* one is attached.
NoOldMessageWitness == ~(here # 0 /\ live # <<>> /\ Head(live).for # here)

\* The known gap, though nothing held the lane before the SUBSCRIBE.
NoGapWithoutAnEarlierHoldWitness ==
    ~(disorder = "gap" /\ Cardinality({i \in Items : kind[i] \in Stored \cup {"copy"}}) = 1)

\* A row is committed though the reads have passed a higher key.
NoRowBehindTheReadsWitness ==
    ~\E i \in Items : store[i] = "stored" /\ i \notin answered /\ id[i] < hold.read

\* The page in flight has the row of a key that was told after the read began.
NoPageWithTheRowWitness ==
    ~(reading /\ hold.last > hold.asked /\ \E i \in page : id[i] = hold.last)

\* A key is told between two pages of a read, lower than what the read has passed.
NoKeyBelowTheCursorWitness ==
    ~(cursor # 0 /\ ~reading /\ queue # <<>> /\ Head(queue).type = "hold"
      /\ Head(queue).last \in 1..cursor)

=============================================================================
