--------------------------- MODULE MShardQos0Hold ---------------------------
(***************************************************************************)
(* The rule of MQos0Hold when the deliveries of a session belong to a      *)
(* shard: the coordinator takes the messages, gives the commands to the    *)
(* store and learns their answers; the shard has the lane, reads the rows  *)
(* and sends.                                                              *)
(*                                                                         *)
(* The coordinator tells the shard, in one queue and in this order, what   *)
(* it knows:                                                               *)
(* - `hold`, in the step that applies the answer of a command: whether it  *)
(*   stored a row, and whether a command that may store one for this       *)
(*   session is still open. It is sent for an absent session too, names no *)
(*   connection, and does not wait for the SUBACK;                         *)
(* - `dirty`, which asks for a read of the rows: with the answer, or for a *)
(*   SUBSCRIBE once its SUBACK is queued;                                  *)
(* - `attach`, which says whether such a command is open, and not whether  *)
(*   there is a row: the shard keeps that by session;                      *)
(* - each live message, with the connection it is for; `detach`.           *)
(* For the choice between the lane and the store, the session is connected *)
(* from the step that sends `attach`: a message with RETAIN accepted while *)
(* its connection is open and the shard does not know it yet is stored, as *)
(* while the session is absent. It is connected until the shard has let the*)
(* connection go.                                                          *)
(*                                                                         *)
(* The shard ends the hold, from what it has read and sent. The rows are   *)
(* read in the order of their commits, and nobody tells the shard the      *)
(* revision of a row: it has to pass the revision of the store at the first*)
(* page of a read begun after it was told, which is not before the row. A  *)
(* read takes several pages, and keeps that bound. The shard keeps the live*)
(* messages it received apart until it steps them, so a `hold` can catch a *)
(* message that was received before it and has not left.                    *)
(*                                                                         *)
(* One session, one topic. A Will takes another way to the store than a    *)
(* message with RETAIN, and may commit after one that was given later. A   *)
(* fenced command is issued again behind what was given since. The reads do*)
(* not wait for an open command. A page has one row, consumed and sent in  *)
(* one step.                                                               *)
(*                                                                         *)
(* A SUBSCRIBE commits its copy, or opens a replay stream: the copy is a   *)
(* row at a later commit, and takes the place of the stream. Until then the*)
(* reads stop before what is behind the stream, and such a read has passed *)
(* nothing. The shard is told of the opening and of the end.               *)
(*                                                                         *)
(* Without shards the owner does all this itself, and what it is told asks *)
(* for the read in its own step.                                           *)
(*                                                                         *)
(* The bounds: four items, or three with Wills, fenced commands, a stream, *)
(* a lost connection or a restart. Each rule left out fails with three     *)
(* items, one SUBSCRIBE and a lane of one.                                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* messages and SUBSCRIBEs received, in order 1..N
    LaneMax,        \* places of the lane
    Subscribes,     \* the most SUBSCRIBEs among them
    AllowRow,       \* BOOLEAN: the session is absent first, and messages with RETAIN
                    \* are stored for it
    AllowWill,      \* BOOLEAN: and Wills with RETAIN
    AllowStream,    \* BOOLEAN: a SUBSCRIBE may open a replay stream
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
    "live-before-the-attach",
    "refusal-is-not-told",
    "recovery-tells-no-shard",
    "read-in-flight-counts",
    "raise-keeps-the-read",
    "raise-asks-for-no-read",
    "stopped-read-passes",
    "end-of-stream-is-not-told",
    "end-of-stream-asks-for-no-read",
    "live-beside-its-subscribe"
}

Items == 1..N
MaxOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x
MinOf(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    \* The coordinator
    next,           \* the next item to receive
    kind,           \* [Items -> "none", "live", "row", "will", "copy", or "page": the
                    \* end of the stream that a SUBSCRIBE opened]
    value,          \* [Items -> the message it carries: itself, or for a SUBSCRIBE
                    \* the retained one, 0 being older than the first item]
    retained,       \* the last message with RETAIN that is committed
    conn,           \* the connection of the session, or 0
    given,          \* the last connection given out
    attached,       \* the shard was told of it, and has not let it go
    closing,        \* it ended, and the shard has not let it go yet
    owed,           \* a SUBACK is not queued yet
    left,           \* a connection, or the process, ended once
    \* The store
    store,          \* [Items -> "none", "open", "stream", "stored", "refused" or "gone"]
    answered,       \* the commands whose answer the coordinator has
    turn,           \* [Items -> the order in which its command was given, or 0]
    rev,            \* [Items -> the revision of its commit, or 0]
    \* The queue, and the shard
    queue,          \* from the coordinator to the shard, in order
    live,           \* the live messages received and not stepped yet
    lane,           \* the lane, first to leave first
    here,           \* the connection the shard knows, or 0
    hold,           \* the hold of the session: [on; stored: there may be a row;
                    \* asked: a read has begun since; upTo: its bound, or 0;
                    \* passed: the reads have passed it; awaits]
    held,           \* the lane is closed
    dirty,          \* a read is owed
    page,           \* the row of the page in flight, if any
    seen,           \* the revision of the store when it was read
    more,           \* rows are left after it
    stopped,        \* none is, but it was stopped by a stream
    reading,        \* a page is in flight
    cursor,         \* the next page starts after this revision; 0: at the first row
    table,          \* the rows read and not sent
    \* What was sent
    sent,           \* the items
    caught,         \* [i, j]: the live message i had not left when the SUBSCRIBE j
                    \* committed
    disorder        \* one left after a later one that carries a newer message: "no",
                    \* "yes", or "gap": a caught one, after the copy

coordVars == <<next, kind, value, retained, conn, given, attached, closing, owed,
               left>>
storeVars == <<store, answered, turn, rev>>
readVars == <<dirty, page, seen, more, stopped, reading, cursor, table>>
shardVars == <<live, lane, here, hold, held, readVars>>
outVars == <<sent, caught, disorder>>
vars == <<coordVars, storeVars, queue, shardVars, outVars>>

NoHold == [on |-> FALSE, stored |-> FALSE, asked |-> FALSE, upTo |-> 0, passed |-> FALSE,
           awaits |-> FALSE]

Init ==
    /\ Mutation \in Mutations
    /\ next = 1 /\ kind = [i \in Items |-> "none"]
    /\ value = [i \in Items |-> 0] /\ retained = 0
    /\ conn = (IF AllowRow THEN 0 ELSE 1) /\ given = conn /\ attached = (conn = 1)
    /\ closing = FALSE /\ owed = FALSE /\ left = FALSE
    /\ store = [i \in Items |-> "none"] /\ answered = {}
    /\ turn = [i \in Items |-> 0] /\ rev = [i \in Items |-> 0]
    /\ queue = <<>> /\ live = <<>> /\ lane = <<>> /\ here = conn
    /\ hold = NoHold /\ held = FALSE
    /\ dirty = FALSE /\ page = {} /\ seen = 0 /\ more = FALSE /\ stopped = FALSE
    /\ reading = FALSE /\ cursor = 0 /\ table = {}
    /\ sent = {} /\ caught = {} /\ disorder = "no"

-----------------------------------------------------------------------------
\* The messages of the queue

\* The shard is told that there is a row, or none; which one is for the witnesses.
Close(row, awaits) == [type |-> "hold", stored |-> row # 0, row |-> row, awaits |-> awaits]
Dirty == IF Shards THEN <<[type |-> "dirty"]>> ELSE <<>>
Message(i, c) == [type |-> "live", item |-> i, for |-> c]
AttachTo(c, awaits) == [type |-> "attach", for |-> c, awaits |-> awaits]
Detach == [type |-> "detach"]

Tell(m) == queue' = queue \o m

-----------------------------------------------------------------------------
\* The coordinator receives

Waiting(k) == {i \in Items : kind[i] = k /\ store[i] # "none" /\ i \notin answered}

Stored == {"row", "will"}
NewTurn == 1 + MaxOf({turn[i] : i \in Items})
Revision == MaxOf({rev[i] : i \in Items})

\* A command that may store a row for the session has not its last answer.
RowOpen(ans) == \E i \in Items : kind[i] \in Stored /\ store[i] # "none" /\ i \notin ans

\* Whether a message goes to the lane of the session, and not to the store.
ByTheLane == IF Mutation = "live-before-the-attach" THEN conn # 0 ELSE attached

\* A message published at QoS 0 while the session is connected. While a SUBSCRIBE
\* waits for its answer, none is taken; one with RETAIN waits for the one before.
ReceiveLive ==
    /\ next <= N /\ ByTheLane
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
    /\ \/ AllowRow /\ ~ByTheLane /\ Waiting("row") = {} /\ kind' = [kind EXCEPT ![next] = "row"]
       \/ AllowWill /\ ~ByTheLane /\ Waiting("row") = {} /\ kind' = [kind EXCEPT ![next] = "will"]
       \/ /\ attached /\ ~closing /\ ~owed
          /\ Cardinality({i \in Items : kind[i] \in {"copy", "page"}}) < Subscribes
          /\ kind' = [kind EXCEPT ![next] = "copy"]
    /\ next' = next + 1
    /\ value' = [value EXCEPT ![next] = next]
    /\ store' = [store EXCEPT ![next] = "open"] /\ turn' = [turn EXCEPT ![next] = NewTurn]
    /\ UNCHANGED <<rev, retained, conn, given, attached, closing, owed, left, answered, queue,
                   shardVars, outVars>>

-----------------------------------------------------------------------------
\* The store

Open == {i \in Items : store[i] = "open"}
Unsent == {live[x].item : x \in 1..Len(live)} \cup {lane[x] : x \in 1..Len(lane)}
          \cup {queue[x].item : x \in {y \in 1..Len(queue) : queue[y].type = "live"}}

\* It commits the commands in their order, but a Will at any time.
Commit ==
    \E i \in Open :
        /\ kind[i] = "will" \/ \A j \in Open : kind[j] = "will" \/ turn[i] <= turn[j]
        /\ rev' = [rev EXCEPT ![i] = Revision + 1]
        /\ \/ store' = [store EXCEPT ![i] = "stored"]
           \/ AllowStream /\ kind[i] = "copy" /\ store' = [store EXCEPT ![i] = "stream"]
        /\ IF kind[i] = "copy"
           THEN /\ value' = [value EXCEPT ![i] = retained]
                /\ caught' = caught \cup (Unsent \X {i})
                /\ UNCHANGED retained
           ELSE retained' = i /\ UNCHANGED <<value, caught>>
        /\ UNCHANGED <<next, kind, conn, given, attached, closing, owed, left, answered, turn, queue,
                       shardVars, sent, disorder>>

\* The page that ends a stream commits its copy, or finds nothing to copy.
Page ==
    \E i \in answered :
        /\ store[i] = "stream"
        /\ \E s \in {"stored", "gone"} : store' = [store EXCEPT ![i] = s]
        /\ kind' = [kind EXCEPT ![i] = "page"] /\ answered' = answered \ {i}
        /\ UNCHANGED <<next, value, retained, conn, given, attached, closing, owed, left, turn,
                       rev, queue, shardVars, outVars>>

\* A command stays without an answer: it is fenced, and issued again behind what was
\* given to the store since.
Fence ==
    /\ AllowFence /\ NewTurn <= Cardinality({i \in Items : turn[i] # 0}) + 1
    /\ \E i \in Open : turn' = [turn EXCEPT ![i] = NewTurn]
    /\ UNCHANGED <<coordVars, store, answered, rev, queue, shardVars, outVars>>

Refuse ==
    /\ AllowRefusal
    /\ \E i \in Open : store' = [store EXCEPT ![i] = "refused"]
    /\ UNCHANGED <<coordVars, answered, turn, rev, queue, shardVars, outVars>>

-----------------------------------------------------------------------------
\* The coordinator learns the answers

\* The hold leaves in the step that applies the answer, before anything after it.
Answer ==
    \E i \in Items \ answered :
        /\ store[i] \notin {"none", "open"}
        /\ answered' = answered \cup {i}
        /\ LET awaits == ByTheLane /\ RowOpen(answered')
               row == kind[i] # "copy"
               close == IF store[i] = "refused"
                        THEN (IF row /\ Mutation # "refusal-is-not-told"
                              THEN <<Close(0, awaits)>> ELSE <<>>)
                        ELSE IF ~row /\ Mutation = "close-with-the-suback" THEN <<>>
                        ELSE IF kind[i] = "page" /\ Mutation = "end-of-stream-is-not-told" THEN <<>>
                        ELSE <<Close(i, awaits)>>
               read == /\ row /\ close # <<>> /\ store[i] # "refused"
                       /\ kind[i] = "page" => Mutation # "end-of-stream-asks-for-no-read"
           IN Tell(close \o IF read THEN Dirty ELSE <<>>)
        /\ owed' = (owed \/ (kind[i] = "copy" /\ conn # 0 /\ ~closing))
        /\ UNCHANGED <<next, kind, value, retained, conn, given, attached, closing, left, store,
                       turn, rev, shardVars, outVars>>

\* The SUBACK finds a place in the output of the connection.
Suback ==
    /\ owed
    /\ owed' = FALSE
    /\ LET last == MaxOf({i \in answered : kind[i] = "copy" /\ store[i] # "refused"})
       IN Tell(IF Mutation = "close-with-the-suback" /\ last # 0
               THEN <<Close(last, RowOpen(answered))>> \o Dirty ELSE Dirty)
    /\ UNCHANGED <<next, kind, value, retained, conn, given, attached, closing, left, storeVars,
                   shardVars, outVars>>

-----------------------------------------------------------------------------
\* The connections, and the process

\* The session is open on a connection. It gets the messages by the lane once the
\* shard is told.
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

\* Its transport has ended, perhaps before the shard knew it. If it did, the session
\* is absent only when the shard has let the connection go: until then it gets live
\* messages, and they are lost.
Disconnect ==
    /\ Leave = "cut" /\ conn # 0 /\ ~closing /\ ~left
    /\ closing' = TRUE /\ owed' = FALSE /\ left' = TRUE
    /\ Tell(<<Detach>>)
    /\ UNCHANGED <<next, kind, value, retained, conn, given, attached, storeVars, shardVars,
                   outVars>>

Closed ==
    /\ closing /\ \A x \in 1..Len(queue) : queue[x].type # "detach"
    /\ closing' = FALSE /\ attached' = FALSE /\ conn' = 0
    /\ UNCHANGED <<next, kind, value, retained, given, owed, left, storeVars, queue,
                   shardVars, outVars>>

NoReads ==
    /\ dirty' = FALSE /\ page' = {} /\ seen' = 0 /\ more' = FALSE /\ stopped' = FALSE
    /\ reading' = FALSE /\ cursor' = 0 /\ table' = {}

\* Recovery says whether the session has a row. A command without an answer is lost,
\* or was committed just before.
Restart ==
    /\ Leave = "restart" /\ ~left
    /\ left' = TRUE /\ conn' = 0 /\ attached' = FALSE /\ closing' = FALSE /\ owed' = FALSE
    /\ store' = [i \in Items |-> IF store[i] = "open" THEN "refused" ELSE store[i]]
    /\ answered' = {i \in Items : store[i] # "none"}
    /\ LET last == MaxOf({i \in Items : store[i] \in {"stored", "stream"}})
       IN queue' = IF last = 0 \/ Mutation = "recovery-tells-no-shard" THEN <<>>
                   ELSE <<Close(last, FALSE)>>
    /\ live' = <<>> /\ lane' = <<>> /\ here' = 0 /\ hold' = NoHold /\ held' = FALSE
    /\ NoReads
    /\ UNCHANGED <<next, kind, value, retained, given, turn, rev, outVars>>

-----------------------------------------------------------------------------
\* The shard takes the messages of the queue

\* What the reads have passed does not count for a row told after they began.
\* Without shards the hold asks for a read from the first row; the mutant asks for
\* none while a page is in flight.
TakeHold(m) ==
    LET on == hold.on \/ m.stored
        lost == Mutation = "close-needs-a-connection" /\ here = 0
        again == m.stored /\ Mutation # "raise-keeps-the-read"
        asks == /\ ~Shards /\ here # 0 /\ m.stored
                /\ Mutation = "raise-asks-for-no-read" => ~reading
    IN /\ IF lost \/ ~on THEN UNCHANGED <<hold, held>>
          ELSE /\ hold' = [on |-> TRUE, awaits |-> m.awaits,
                           stored |-> hold.stored \/ m.stored,
                           asked |-> hold.asked /\ ~again,
                           upTo |-> IF again THEN 0 ELSE hold.upTo,
                           passed |-> hold.passed /\ ~again]
               /\ held' = (here # 0)
       /\ dirty' = (dirty \/ asks)
       /\ cursor' = IF asks THEN 0 ELSE cursor
       /\ UNCHANGED <<live, lane, here, page, seen, more, stopped, reading, table>>

TakeDirty ==
    /\ dirty' = (here # 0) /\ cursor' = 0
    /\ IF Mutation = "coordinator-ends-the-hold"
       THEN hold' = NoHold /\ held' = FALSE ELSE UNCHANGED <<hold, held>>
    /\ UNCHANGED <<live, lane, here, page, seen, more, stopped, reading, table>>

\* The reads start again from the first row, and so does what the hold knows of
\* them.
TakeAttach(m) ==
    LET on == hold.on \/ m.awaits
    IN /\ here' = m.for
       /\ hold' = [hold EXCEPT !.on = on, !.asked = FALSE, !.upTo = 0, !.passed = FALSE,
                              !.awaits = m.awaits]
       /\ held' = on
       /\ dirty' = TRUE
       /\ UNCHANGED <<live, lane, page, seen, more, stopped, reading, cursor, table>>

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

\* A live message is sent, put in the lane, which drops its oldest one if it is
\* full, or lost: its connection is no longer the one of the session.
StepLive ==
    /\ live # <<>>
    /\ live' = Tail(live)
    /\ LET m == Head(live)
       IN IF m.for # here THEN UNCHANGED <<lane, outVars>>
          ELSE IF ~held /\ lane = <<>> THEN Send(m.item) /\ UNCHANGED lane
          ELSE /\ lane' = Append(IF Len(lane) < LaneMax THEN lane ELSE Tail(lane), m.item)
               /\ UNCHANGED outVars
    /\ UNCHANGED <<coordVars, storeVars, queue, here, hold, held, readVars>>

Drain ==
    /\ lane # <<>> /\ ~held
    /\ lane' = Tail(lane)
    /\ Send(Head(lane))
    /\ UNCHANGED <<coordVars, storeVars, queue, live, here, hold, held, readVars>>

\* What the shard has is sent before it reads again.
BeginRead ==
    /\ here # 0 /\ (dirty \/ cursor # 0) /\ ~reading /\ table = {}
    /\ dirty' = FALSE /\ reading' = TRUE /\ seen' = Revision
    /\ LET streams == {s \in Items : store[s] = "stream"}
           rows == {i \in Items : /\ store[i] = "stored" /\ rev[i] > cursor
                                  /\ \A s \in streams : rev[i] < rev[s]}
           first == {i \in rows : \A j \in rows : rev[i] <= rev[j]}
       IN /\ page' = first /\ more' = (rows # first)
          /\ stopped' = (rows = first /\ streams # {} /\ Mutation # "stopped-read-passes")
    /\ hold' = [hold EXCEPT !.asked = @ \/ (hold.on /\ cursor = 0)]
    /\ UNCHANGED <<coordVars, storeVars, queue, live, lane, here, held, cursor, table, outVars>>

\* The first page of a read begun since the last row was told gives the bound. If
\* another read was asked for meanwhile, that one starts at the first row.
EndRead ==
    /\ reading
    /\ reading' = FALSE /\ page' = {} /\ seen' = 0 /\ more' = FALSE /\ stopped' = FALSE
    /\ table' = page
    /\ LET last == MaxOf({rev[i] : i \in page})
           upTo == IF hold.upTo = 0 THEN seen ELSE hold.upTo
       IN /\ cursor' = IF more /\ ~dirty THEN last ELSE 0
          /\ hold' = IF ~hold.passed /\ (hold.asked \/ Mutation = "read-in-flight-counts")
                     THEN [hold EXCEPT !.upTo = upTo, !.passed = ~stopped /\ (more => last > upTo)]
                     ELSE hold
    /\ UNCHANGED <<coordVars, storeVars, queue, live, lane, here, held, dirty, outVars>>

SendRow ==
    /\ table # {}
    /\ \E r \in table :
          /\ table' = {}
          /\ store' = [store EXCEPT ![r] = "gone"]
          /\ Send(r)
    /\ UNCHANGED <<coordVars, answered, turn, rev, queue, live, lane, here, hold, held, dirty,
                   page, seen, more, stopped, reading, cursor>>

\* The end of the hold is work of the shard.
EndHold ==
    /\ held /\ ~hold.awaits /\ (hold.stored => hold.passed /\ table = {})
    /\ hold' = NoHold /\ held' = FALSE
    /\ UNCHANGED <<coordVars, storeVars, queue, live, lane, here, readVars, outVars>>

-----------------------------------------------------------------------------
Terminal ==
    /\ next > N /\ attached /\ ~closing /\ ~owed /\ queue = <<>>
    /\ \A i \in Items : store[i] \in {"none", "refused", "gone"}
    /\ \A i \in Items : store[i] # "none" => i \in answered
    /\ live = <<>> /\ lane = <<>> /\ ~held /\ ~dirty /\ ~reading /\ cursor = 0

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ ReceiveLive \/ ReceiveCommand \/ Commit \/ Page \/ Fence \/ Refuse \/ Answer \/ Suback
    \/ Connect \/ Attach \/ Disconnect \/ Closed \/ Restart
    \/ Take \/ StepLive \/ Drain \/ BeginRead \/ EndRead \/ SendRow \/ EndHold \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties. Every behaviour is finite: that the hold ends is the absence of a
\* deadlock.

TypeOK ==
    /\ next \in 1..(N + 1) /\ conn \in 0..given /\ here \in 0..given
    /\ kind \in [Items -> {"none", "live", "row", "will", "copy", "page"}]
    /\ value \in [Items -> 0..N] /\ retained \in 0..N
    /\ turn \in [Items -> 0..(N + 1)] /\ rev \in [Items -> 0..N] /\ seen \in 0..N
    /\ store \in [Items -> {"none", "open", "stream", "stored", "refused", "gone"}]
    /\ attached \in BOOLEAN /\ closing \in BOOLEAN /\ owed \in BOOLEAN /\ left \in BOOLEAN
    /\ held \in BOOLEAN /\ dirty \in BOOLEAN /\ reading \in BOOLEAN
    /\ hold \in [on : BOOLEAN, stored : BOOLEAN, asked : BOOLEAN, upTo : 0..N,
                passed : BOOLEAN, awaits : BOOLEAN]
    /\ Len(lane) <= LaneMax /\ page \subseteq Items /\ table \subseteq Items
    /\ more \in BOOLEAN /\ stopped \in BOOLEAN /\ cursor \in 0..N
    /\ sent \subseteq Items /\ disorder \in {"no", "gap", "yes"}

\* What is sent leaves in the order of reception, but for one case: a copy passes a
\* live message that had not left when its SUBSCRIBE committed.
InOrder == disorder # "yes"

\* A row of an attached session, whose answer the coordinator has, is in memory, or
\* the read in progress will come to it, or another read is owed. One behind a stream
\* waits until the shard is told of its end.
Asks(m) == m.type \in {"dirty", "attach"} \/ (~Shards /\ m.type = "hold" /\ m.stored)
Comes(i) ==
    IF reading THEN more /\ \A j \in page : rev[i] > rev[j] ELSE cursor # 0 /\ rev[i] > cursor
EveryRowIsRead ==
    attached /\ ~closing => \A i \in answered : store[i] = "stored" =>
        \/ i \in table \cup page \/ Comes(i) \/ dirty \/ owed
        \/ \E s \in Items : /\ rev[s] < rev[i]
                            /\ store[s] = "stream" \/ (kind[s] = "page" /\ s \notin answered)
        \/ \E x \in 1..Len(queue) : Asks(queue[x])

\* The lane is closed only by a hold, and only for a connection.
HeldByAHold == held => hold.on /\ here # 0

\* A bound that the reads have to pass is not before a row the shard was told of.
\* (The rows the coordinator has not told yet close the lane when they are.)
Told(i) == i \in answered /\ \A x \in 1..Len(queue) : queue[x].type = "hold" => queue[x].row # i
BoundIsAfterTheRows ==
    hold.upTo # 0 => \A i \in Items : Told(i) /\ store[i] = "stored" => rev[i] <= hold.upTo

\* No live message goes before the attach of its connection, which the shard would
\* not know: it is lost only with a connection that ends.
AttachGoesFirst ==
    \A x \in 1..Len(queue) : queue[x].type = "live" =>
        /\ queue[x].for = conn => attached
        /\ \A y \in (x + 1)..Len(queue) :
               queue[y].type = "attach" => queue[y].for # queue[x].for

-----------------------------------------------------------------------------
\* Reach witnesses

\* A copy leaves before the hold of its SUBSCRIBE has reached the shard.
NoCopyBeforeItsHoldWitness ==
    ~\E x \in 1..Len(queue) : queue[x].type = "hold" /\ queue[x].row \in sent
        /\ kind[queue[x].row] = "copy"

\* A hold arrives while the session has no connection.
NoHoldForAnAbsentSessionWitness ==
    ~(here = 0 /\ left /\ queue # <<>> /\ Head(queue).type = "hold" /\ Head(queue).stored)

\* The lane waits for the answer of a command only.
NoHeldByACommandWitness ==
    ~(lane # <<>> /\ held /\ hold.awaits /\ (hold.stored => hold.passed /\ table = {}))

\* A live message of a connection that ended is still with the shard when the next
\* one is attached.
NoOldMessageWitness == ~(here # 0 /\ live # <<>> /\ Head(live).for # here)

\* The known gap, though nothing held the lane before the SUBSCRIBE.
NoGapWithoutAnEarlierHoldWitness ==
    ~(disorder = "gap" /\ Cardinality({i \in Items : kind[i] \in Stored \cup {"copy"}}) = 1)

\* The lane waits for a stream only: every row before it was sent.
NoHeldByAStreamWitness ==
    ~(lane # <<>> /\ held /\ ~hold.awaits /\ hold.upTo # 0 /\ ~reading /\ ~dirty /\ table = {}
      /\ \E i \in Items : store[i] = "stream")

\* A row is committed while a read is in flight that does not have it.
NoRowBehindAReadWitness ==
    ~\E i \in Items : store[i] = "stored" /\ reading /\ rev[i] > seen

\* The page in flight has the row that was told after the read began.
NoPageWithTheRowWitness ==
    ~(reading /\ hold.stored /\ ~hold.asked /\ page # {} /\ \A i \in page : Told(i))

\* A row is told between two pages of a read that has passed it.
NoRowBelowTheCursorWitness ==
    ~(cursor # 0 /\ ~reading /\ queue # <<>> /\ Head(queue).type = "hold"
      /\ Head(queue).stored /\ rev[Head(queue).row] <= cursor)

=============================================================================
