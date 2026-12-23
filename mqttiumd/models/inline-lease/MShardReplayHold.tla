------------------------- MODULE MShardReplayHold -------------------------
(***************************************************************************)
(* One subscriber session on a delivery shard, with one order for its      *)
(* deliveries (records 0032, 0063, 0066 and 0079), beside a SUBSCRIBE that *)
(* replays its retained values.                                            *)
(*                                                                         *)
(* Every delivery is ordered by (order_rev, pub), with no flag, no mark on *)
(* a row and no revision carried by the coordinator:                       *)
(* - an inline claim that enters the shard's memory, its commit answered   *)
(*   or resolved from a receipt, takes the key (greatest order_rev the     *)
(*   session holds in memory, its own publication), keeps it, and is sent  *)
(*   from memory;                                                          *)
(* - a finish spares a read in flight only if its key and its publication  *)
(*   both come before the cursor of the read;                              *)
(* - the store computes the frontier F of the active replay stream in the  *)
(*   read itself, hides the rows above it, and returns it with the page.   *)
(*                                                                         *)
(* The worker around the core of the shard has a counter (`scanned`), moved*)
(* when a page is received, before the core applies it or sets it aside: it*)
(* serves the lease.                                                       *)
(*                                                                         *)
(* The commit of a SUBSCRIBE takes the lease back in the same step, not    *)
(* with the notification: until the SUBACK is queued the shard may not know*)
(* of the copies.                                                          *)
(*                                                                         *)
(* The messages published at QoS 0 that a session gets are the subject of  *)
(* MQos0Hold and MShardQos0Hold.                                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* live publications admitted in order 1..N
    Ids,            \* packet identifiers
    Cap,            \* inline-claim lease preclaim cap
    RM,             \* Receive Maximum window bound (1 tests full-window resolution)
    Replay,         \* "none"; "with-subscribe": the copy is committed with the
                    \* SUBSCRIBE; "paged": by a page of a replay stream
    Unknown,        \* BOOLEAN: store answers for live publications may be unknown
    PageRows,       \* most rows of one work page
    SplitRead,      \* BOOLEAN: the store answers a read some time after it is asked,
                    \* and the core applies a page some time after it is received
    Mutation        \* "none", or the one rule left out

Mutations == {
    "none",
    "read-ignores-store-frontier",
    "publish-under-frontier",
    "claims-while-subscribe-open",
    "mark-behind-suback",
    "finish-by-key"
}

Pubs == 1..N
ReplayRow == N + 1
Rows == 1..(N + 1)

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max2(a, b) == IF a > b THEN a ELSE b
MaxSet(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x

NoneCursor == [rev |-> 0, pub |-> 0]
IsNone(c) == c.rev = 0 /\ c.pub = 0
CursorLt(a, b) == (a.rev < b.rev) \/ (a.rev = b.rev /\ a.pub < b.pub)
CursorLe(a, b) == (a = b) \/ CursorLt(a, b)
CursorGt(a, b) == CursorLt(b, a)

RowLtByRev(r1, r2, revMap, pMap) ==
    (revMap[r1] < revMap[r2]) \/ (revMap[r1] = revMap[r2] /\ pMap[r1] < pMap[r2])

MinRow(S, revMap, pMap) ==
    CHOOSE x \in S : \A y \in S : x = y \/ RowLtByRev(x, y, revMap, pMap)

Msg(t, s, p) == [t |-> t, s |-> s, p |-> p]
MsgDirty(s) == Msg("NotifyDirty", s, 0)
MsgBarrier(s) == Msg("DirtyBarrier", s, 0)
MsgInline(p) == Msg("InlineCommitted", 0, p)

VARIABLES
    \* Store and writer lane
    rev,                \* monotonic store commit revision
    storeQueue,         \* FIFO live publication queue 1..N
    store,              \* [Rows -> {"none", "committed", "rejected", "finished"}]
    commitRev,          \* [Rows -> Nat] durable order_rev assigned in store
    streamActive,       \* replay_streams row currently active in store
    streamCutoff,       \* durable cutoff_rev of active stream (0 when inactive)

    \* Coordinator (Owner, ShardPool, InlineClaimLease)
    next,               \* next live publication index 1..(N+1)
    nextPub,            \* monotonic PublicationSeq allocator
    pubId,              \* [Rows -> Nat] allocated PublicationId
    kind,               \* [Pubs -> {"none", "inline", "stored"}]
    pid,                \* [Pubs -> Nat] inline-reserved packet identifier
    adm,                \* [Pubs -> {"none", "submitted", "unknown", "committed", "rejected"}]
    replies,            \* FIFO store replies for live publications
    sub,                \* SUBSCRIBE: "none", "committed" (answer on its way), "applied"
    page,               \* its replay page: the same
    suback,             \* the SUBACK is in the output of the connection
    dirty, acked, elig, inflight, used,
    count, nonInline, barrier, held, chan,

    \* Delivery shard (DeliveryShardWorker, its Owner)
    seen, scanned, published, fenced, coreDirty, pendingInl,
    shardAfter,         \* WorkCursor of the next page of a scan
    shardFrontier,      \* frontier of the last work page applied (0 = none)
    read,               \* "none", "asked", "answered" by the store, "received" by
                        \* the worker and not applied by the core yet
    readSeen, readAfter, readItems, readNext, readFrontier, readInvalidated,
    rows, rowPi, rowRev, sent,
    lastEmittedCur,     \* highest durable (commitRev, pubId) emitted so far
    orderViolated,      \* safety latch: out-of-commit-order wire emission
    dupViolated         \* safety latch: duplicate emission or finished-row resurrection

storeVars == << rev, storeQueue, store, commitRev, streamActive, streamCutoff >>
coordVars == <<
    next, nextPub, pubId, kind, pid, adm, replies, sub, page, suback,
    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan
>>
readVars == <<
    read, readSeen, readAfter, readItems, readNext, readFrontier, readInvalidated
>>
wireVars == << sent, lastEmittedCur, orderViolated, dupViolated >>
rowVars == << rows, rowPi, rowRev >>
shardVars == <<
    seen, scanned, published, fenced, coreDirty, pendingInl,
    shardAfter, shardFrontier, readVars, rowVars, wireVars
>>
vars == << storeVars, coordVars, shardVars >>

Init ==
    /\ Mutation \in Mutations
    /\ Replay \in {"none", "with-subscribe", "paged"}
    /\ rev = 0
    /\ storeQueue = << >>
    /\ store = [r \in Rows |-> "none"]
    /\ commitRev = [r \in Rows |-> 0]
    /\ streamActive = FALSE
    /\ streamCutoff = 0
    /\ next = 1
    /\ nextPub = 1
    /\ pubId = [r \in Rows |-> 0]
    /\ kind = [p \in Pubs |-> "none"]
    /\ pid = [p \in Pubs |-> 0]
    /\ adm = [p \in Pubs |-> "none"]
    /\ replies = << >>
    /\ sub = "none"
    /\ page = "none"
    /\ suback = FALSE
    \* Start right after initial Attach(1) was received by the shard: coreDirty = TRUE, seen = 1.
    /\ dirty = 1 /\ acked = 0 /\ elig = FALSE /\ inflight = 0 /\ used = {}
    /\ count = 0 /\ nonInline = 0 /\ barrier = 0 /\ held = << >>
    /\ chan = << >>
    /\ seen = 1 /\ scanned = 0 /\ published = FALSE /\ fenced = FALSE
    /\ coreDirty = TRUE /\ pendingInl = << >>
    /\ shardAfter = NoneCursor
    /\ shardFrontier = 0
    /\ read = "none" /\ readSeen = 0
    /\ readAfter = NoneCursor /\ readItems = {} /\ readNext = NoneCursor
    /\ readFrontier = 0 /\ readInvalidated = FALSE
    /\ rows = {} /\ rowPi = [r \in Rows |-> 0] /\ rowRev = [r \in Rows |-> 0]
    /\ sent = {} /\ lastEmittedCur = NoneCursor
    /\ orderViolated = FALSE /\ dupViolated = FALSE

-----------------------------------------------------------------------------
\* Coordinator record helpers.
C == [dirty |-> dirty, elig |-> elig, barrier |-> barrier, chan |-> chan,
      count |-> count, nonInline |-> nonInline, held |-> held,
      used |-> used, inflight |-> inflight, adm |-> adm]

SetC(c) ==
    /\ dirty' = c.dirty /\ elig' = c.elig /\ barrier' = c.barrier /\ chan' = c.chan
    /\ count' = c.count /\ nonInline' = c.nonInline /\ held' = c.held
    /\ used' = c.used /\ inflight' = c.inflight /\ adm' = c.adm

Mark(c) == [c EXCEPT !.dirty = c.dirty + 1, !.elig = FALSE]

\* The work of the session changed.
Notify(c) ==
    LET m == Mark(c)
    IN IF m.count = 0
       THEN [m EXCEPT !.barrier = 0, !.chan = Append(m.chan, MsgDirty(m.dirty))]
       ELSE [m EXCEPT !.barrier = m.dirty, !.chan = Append(m.chan, MsgDirty(0))]

MarkIneligible(c) == LET m == Mark(c) IN [m EXCEPT !.barrier = m.dirty]

FlushIfIdle(c) ==
    IF c.count = 0 /\ c.barrier # 0
    THEN [c EXCEPT !.chan = Append(c.chan, MsgBarrier(c.barrier)), !.barrier = 0]
    ELSE c

SendInline(c, p) == [c EXCEPT !.chan = Append(c.chan, MsgInline(p))]

Unresolved(c) == \E q \in Pubs : kind[q] = "inline" /\ c.adm[q] = "unknown"

InsertSorted(s, p) ==
    LET k == Cardinality({i \in 1..Len(s) : s[i] < p}) IN
    SubSeq(s, 1, k) \o << p >> \o SubSeq(s, k + 1, Len(s))

RECURSIVE SendAll(_, _)
SendAll(c, s) == IF s = << >> THEN c ELSE SendAll(SendInline(c, Head(s)), Tail(s))

ReleaseHeld(c) ==
    IF ~Unresolved(c) THEN [SendAll(c, c.held) EXCEPT !.held = << >>] ELSE c

LearnPub(c, p, out) ==
    IF kind[p] = "inline" THEN
        IF out = "committed" THEN
            LET c1 == [c EXCEPT !.adm[p] = "committed", !.count = c.count - 1]
                c2 == IF Unresolved(c1) \/ c1.held # << >>
                      THEN [c1 EXCEPT !.held = InsertSorted(c1.held, p)]
                      ELSE SendInline(c1, p)
                c3 == ReleaseHeld(c2)
            IN FlushIfIdle(c3)
        ELSE
            LET c1 == [c EXCEPT !.adm[p] = "rejected", !.count = c.count - 1,
                                !.used = c.used \ {pid[p]},
                                !.inflight = IF pid[p] \in c.used THEN c.inflight - 1
                                             ELSE c.inflight]
                c2 == ReleaseHeld(c1)
            IN FlushIfIdle(c2)
    ELSE
        IF out = "committed" THEN
            Notify(MarkIneligible([c EXCEPT !.adm[p] = "committed",
                                            !.nonInline = c.nonInline - 1]))
        ELSE
            FlushIfIdle([c EXCEPT !.adm[p] = "rejected", !.nonInline = c.nonInline - 1])

Reservable ==
    dirty # 0 /\ acked = dirty /\ elig /\ inflight < Cap /\ Ids \ used # {}

\* The coordinator claims nothing inline while the SUBSCRIBE is open (its commit
\* not known), while its replay is, nor while a stored publication or a claim of
\* unknown outcome is open for the session.
StreamKnown == Replay = "paged" /\ sub = "applied" /\ page # "applied"
CoordAllowsInline ==
    /\ sub # "committed" \/ Mutation = "claims-while-subscribe-open"
    /\ ~StreamKnown
    /\ nonInline = 0 /\ ~Unresolved(C) /\ Reservable

\* A copy in the shard's memory waits to be sent.
UnsentCopy == ReplayRow \in (rows \ sent)

ComputePage(afterCur) ==
    LET F == IF Mutation = "read-ignores-store-frontier"
             THEN shardFrontier
             ELSE (IF streamActive THEN streamCutoff ELSE 0)
        avail == {r \in Rows :
                     /\ store[r] = "committed"
                     /\ (F = 0 \/ commitRev[r] <= F)
                     /\ CursorGt([rev |-> commitRev[r], pub |-> pubId[r]], afterCur)}
        items == {r \in avail :
                     Cardinality({q \in avail : RowLtByRev(q, r, commitRev, pubId)}) < PageRows}
        nxt == IF items = avail THEN NoneCursor
               ELSE LET m == CHOOSE x \in items :
                                \A y \in items : y = x \/ RowLtByRev(y, x, commitRev, pubId)
                    IN [rev |-> commitRev[m], pub |-> pubId[m]]
    IN [items |-> items, next |-> nxt, frontier |-> F]

RECURSIVE LoadRows(_, _)
LoadRows(st, rem) ==
    IF rem = {} THEN st
    ELSE LET r == MinRow(rem, commitRev, pubId)
             rest == rem \ {r}
         IN IF r \in st.rows THEN
                LoadRows(st, rest)
            ELSE IF r \in Pubs /\ kind[r] = "inline" THEN
                LoadRows([st EXCEPT !.rows = st.rows \cup {r},
                                    !.pi[r] = pid[r],
                                    !.rev[r] = commitRev[r]], rest)
            ELSE LET free == Ids \ {st.pi[x] : x \in st.rows}
                 IN IF free = {} THEN [st EXCEPT !.caught = FALSE]
                    ELSE LoadRows([st EXCEPT !.rows = st.rows \cup {r},
                                             !.pi[r] = Min(free),
                                             !.rev[r] = commitRev[r]], rest)

-----------------------------------------------------------------------------
\* The coordinator and the store

\* Coordinator admits live publication next (1..N) onto FIFO store lane.
Admit ==
    /\ next <= N
    /\ LET p == next IN
       /\ pubId' = [pubId EXCEPT ![p] = nextPub]
       /\ nextPub' = nextPub + 1
       /\ storeQueue' = Append(storeQueue, p)
       /\ IF CoordAllowsInline THEN
              LET id == Min(Ids \ used) IN
              /\ kind' = [kind EXCEPT ![p] = "inline"]
              /\ pid' = [pid EXCEPT ![p] = id]
              /\ used' = used \cup {id}
              /\ inflight' = inflight + 1
              /\ count' = count + 1
              /\ UNCHANGED << dirty, elig, nonInline, barrier >>
          ELSE
              /\ kind' = [kind EXCEPT ![p] = "stored"]
              /\ dirty' = dirty + 1 /\ elig' = FALSE /\ barrier' = dirty + 1
              /\ nonInline' = nonInline + 1
              /\ UNCHANGED << pid, used, inflight, count >>
       /\ adm' = [adm EXCEPT ![p] = "submitted"]
       /\ next' = next + 1
    /\ UNCHANGED << rev, store, commitRev, streamActive, streamCutoff,
                    replies, sub, page, suback,
                    acked, held, chan, shardVars >>

\* Store commits next queued live publication in FIFO lane order.
StoreApplyPub ==
    /\ storeQueue # << >>
    /\ LET p == Head(storeQueue) IN
       /\ storeQueue' = Tail(storeQueue)
       /\ \E out \in (IF Unknown THEN {"committed", "rejected"} ELSE {"committed"}),
             known \in (IF Unknown THEN BOOLEAN ELSE {TRUE}) :
              /\ store' = [store EXCEPT ![p] = out]
              /\ IF out = "committed" THEN
                     /\ rev' = rev + 1
                     /\ commitRev' = [commitRev EXCEPT ![p] = rev + 1]
                 ELSE UNCHANGED << rev, commitRev >>
              /\ replies' = Append(replies, [p |-> p, known |-> known])
    /\ UNCHANGED << streamActive, streamCutoff,
                    next, nextPub, pubId, kind, pid, adm, sub, page, suback,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
                    shardVars >>

\* The SUBSCRIBE commits, after any earlier admission of the FIFO lane: with the
\* copy of its retained value, or with a replay stream for the pages to come.
SubscribeCommit ==
    /\ Replay # "none" /\ sub = "none" /\ storeQueue = << >>
    /\ rev' = rev + 1
    /\ sub' = "committed"
    /\ IF Replay = "paged"
       THEN /\ streamActive' = TRUE
            /\ streamCutoff' = rev + 1
            /\ UNCHANGED << store, commitRev, pubId, nextPub >>
       ELSE /\ store' = [store EXCEPT ![ReplayRow] = "committed"]
            /\ commitRev' = [commitRev EXCEPT ![ReplayRow] = rev + 1]
            /\ pubId' = [pubId EXCEPT ![ReplayRow] = nextPub]
            /\ nextPub' = nextPub + 1
            /\ UNCHANGED << streamActive, streamCutoff >>
    /\ UNCHANGED << storeQueue, next, kind, pid, adm, replies, page, suback,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
                    shardVars >>

\* The replay page commits, at the cutoff of the stream, and exhausts it. It
\* waits for the commit of the SUBSCRIBE to be known, not for its SUBACK.
ReplayCommit ==
    /\ StreamKnown /\ page = "none" /\ storeQueue = << >>
    /\ rev' = rev + 1
    /\ pubId' = [pubId EXCEPT ![ReplayRow] = nextPub]
    /\ nextPub' = nextPub + 1
    /\ store' = [store EXCEPT ![ReplayRow] = "committed"]
    /\ commitRev' = [commitRev EXCEPT ![ReplayRow] = streamCutoff]
    /\ streamActive' = FALSE
    /\ streamCutoff' = 0
    /\ page' = "committed"
    /\ UNCHANGED << storeQueue, next, kind, pid, adm, replies, sub, suback,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
                    shardVars >>

\* Coordinator steps a live publication store reply.
ReplyPub ==
    /\ replies # << >>
    /\ LET r == Head(replies)
           c1 == IF r.known THEN LearnPub(C, r.p, store[r.p])
                 ELSE [C EXCEPT !.adm[r.p] = "unknown"]
       IN SetC(c1)
    /\ replies' = Tail(replies)
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, sub, page, suback,
                    acked, shardVars >>

\* Coordinator resolves an unknown live publication from its receipt.
ResolvePub ==
    /\ \E p \in Pubs :
        /\ adm[p] = "unknown"
        /\ SetC(LearnPub(C, p, store[p]))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies, sub, page, suback,
                    acked, shardVars >>

\* Coordinator learns the commit of the SUBSCRIBE, and takes the lease back in this
\* step. Nothing else: the shard is told to read once the SUBACK is queued.
CoordApplySub ==
    /\ sub = "committed"
    /\ sub' = "applied"
    /\ SetC(IF Mutation = "mark-behind-suback" THEN C ELSE MarkIneligible(C))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies, page, suback,
                    acked, shardVars >>

\* The SUBACK finds a place in the output of the connection: the notification
\* that waited for it leaves.
QueueSuback ==
    /\ sub = "applied" /\ ~suback
    /\ suback' = TRUE
    /\ SetC(Notify(C))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies, sub, page,
                    acked, shardVars >>

\* Coordinator learns that the page was served and that the stream is exhausted: it
\* tells the shard now, or with the SUBACK if it is not queued.
CoordApplyReplay ==
    /\ page = "committed"
    /\ page' = "applied"
    /\ SetC(IF suback THEN Notify(C) ELSE C)
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies, sub, suback,
                    acked, shardVars >>

\* A barrier with no claim pending leaves at any refusal by the store, of
\* whichever operation: the shard may be told to read before the SUBACK.
FlushBarrier ==
    /\ barrier # 0 /\ count = 0
    /\ SetC(FlushIfIdle(C))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies, sub, page, suback,
                    acked, shardVars >>

-----------------------------------------------------------------------------
\* The delivery shard: its worker, and the core that holds the rows

\* The worker takes the next message of the coordinator's lane.
Recv ==
    /\ chan # << >>
    /\ LET m == Head(chan) IN
       /\ chan' = Tail(chan)
       /\ CASE m.t = "NotifyDirty" ->
                /\ published' = FALSE
                /\ seen' = IF m.s > 0 THEN Max2(seen, m.s) ELSE 0
                /\ fenced' = (m.s = 0)
                /\ coreDirty' = TRUE
                /\ shardAfter' = NoneCursor
                /\ UNCHANGED pendingInl
            [] m.t = "DirtyBarrier" ->
                /\ published' = FALSE
                /\ seen' = Max2(seen, m.s)
                /\ fenced' = FALSE
                /\ coreDirty' = TRUE
                /\ UNCHANGED << shardAfter, pendingInl >>
            [] m.t = "InlineCommitted" ->
                /\ pendingInl' = Append(pendingInl, m.p)
                /\ UNCHANGED << published, seen, fenced, coreDirty, shardAfter >>
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, adm, replies, sub, page, suback,
                    dirty, acked, elig, inflight, used, count, nonInline,
                    barrier, held, scanned, shardFrontier,
                    read, readSeen, readAfter, readItems, readNext, readFrontier,
                    readInvalidated, rowVars, wireVars >>

\* A committed inline claim enters the core's memory, with the key
\* (greatest order_rev held, its publication), and keeps it.
ApplyInline ==
    /\ pendingInl # << >>
    /\ LET p == Head(pendingInl)
           maxRev == MaxSet({rowRev[x] : x \in rows})
       IN /\ pendingInl' = Tail(pendingInl)
          /\ IF p \in rows
             THEN UNCHANGED << rows, rowPi, rowRev, sent >>
             ELSE /\ rows' = rows \cup {p}
                  /\ rowPi' = [rowPi EXCEPT ![p] = pid[p]]
                  /\ rowRev' = [rowRev EXCEPT ![p] = maxRev]
                  /\ sent' = sent \ {p}
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, coreDirty,
                    shardAfter, shardFrontier, readVars,
                    lastEmittedCur, orderViolated, dupViolated >>

Answer(after) ==
    LET pg == ComputePage(after) IN
    /\ readItems' = pg.items
    /\ readNext' = pg.next
    /\ readFrontier' = pg.frontier

\* The core asks for a work page: the first of a scan that is owed, or the next.
BeginRead ==
    /\ read = "none" /\ (coreDirty \/ ~IsNone(shardAfter)) /\ ~fenced /\ pendingInl = << >>
    /\ IF SplitRead
       THEN /\ read' = "asked"
            /\ UNCHANGED << readItems, readNext, readFrontier >>
       ELSE /\ read' = "answered"
            /\ Answer(shardAfter)
    /\ readSeen' = seen
    /\ readAfter' = shardAfter
    /\ coreDirty' = FALSE
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, pendingInl,
                    shardAfter, shardFrontier,
                    readInvalidated, rowVars, wireVars >>

StoreRead ==
    /\ read = "asked"
    /\ read' = "answered"
    /\ Answer(readAfter)
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier,
                    readSeen, readAfter, readInvalidated, rowVars, wireVars >>

\* The worker receives the page and moves its counter if it is the last of the
\* scan. The core has not seen it: it may wait there behind other inputs, and be
\* set aside.
Counted == IF IsNone(readNext) THEN Max2(scanned, readSeen) ELSE scanned
ReceivePage ==
    /\ SplitRead /\ read = "answered"
    /\ read' = "received"
    /\ scanned' = Counted
    /\ UNCHANGED << storeVars, coordVars, seen, published, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier,
                    readSeen, readAfter, readItems, readNext, readFrontier,
                    readInvalidated, rowVars, wireVars >>

\* The core applies the page, or sets it aside if a delivery finished meanwhile
\* that the page may hold. A notification received since the read began sends the
\* scan back to its start.
ApplyPage ==
    /\ read = (IF SplitRead THEN "received" ELSE "answered")
    /\ read' = "none"
    /\ scanned' = (IF SplitRead THEN scanned ELSE Counted)
    /\ readSeen' = 0 /\ readAfter' = NoneCursor /\ readItems' = {}
    /\ readNext' = NoneCursor /\ readFrontier' = 0
    /\ readInvalidated' = FALSE
    /\ IF readInvalidated THEN
           /\ shardAfter' = NoneCursor
           /\ coreDirty' = TRUE
           /\ UNCHANGED << shardFrontier, rowVars >>
       ELSE
           LET st == LoadRows([rows |-> rows, pi |-> rowPi, rev |-> rowRev,
                               caught |-> TRUE], readItems)
           IN /\ shardAfter' = IF st.caught /\ ~coreDirty THEN readNext ELSE NoneCursor
              /\ shardFrontier' = readFrontier
              /\ rows' = st.rows
              /\ rowPi' = st.pi
              /\ rowRev' = st.rev
              /\ coreDirty' = (coreDirty \/ ~st.caught)
    /\ UNCHANGED << storeVars, coordVars, seen, published, fenced, pendingInl,
                    wireVars >>

\* The core emits its next unsent delivery, always in (rowRev, pubId) order,
\* within Receive Maximum.
Emit ==
    /\ rows \ sent # {}
    /\ Cardinality(rows \cap sent) < RM
    /\ LET r == MinRow(rows \ sent, rowRev, pubId)
           cur == [rev |-> commitRev[r], pub |-> pubId[r]]
           badOrd == ~IsNone(lastEmittedCur) /\ ~CursorGt(cur, lastEmittedCur)
           badDup == (r \in sent) \/ (store[r] = "finished")
       IN /\ sent' = sent \cup {r}
          /\ lastEmittedCur' = IF CursorGt(cur, lastEmittedCur) THEN cur ELSE lastEmittedCur
          /\ orderViolated' = (orderViolated \/ badOrd)
          /\ dupViolated' = (dupViolated \/ badDup)
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier, readVars, rowVars >>

\* Subscriber acknowledges delivery: finishes row and invalidates any in-flight read
\* under the uniform rule (no per-row mark): a finish spares the read ONLY if both
\* its key and its DeliveryId strictly precede readAfter.
\* Mutant "finish-by-key" checks only the key and misses a synthetic-key finish.
Ack ==
    /\ \E r \in rows \cap sent :
        /\ rows' = rows \ {r}
        /\ rowPi' = [rowPi EXCEPT ![r] = 0]
        /\ rowRev' = [rowRev EXCEPT ![r] = 0]
        /\ sent' = IF r = ReplayRow THEN sent ELSE sent \ {r}
        /\ store' = [store EXCEPT ![r] = IF @ = "committed" THEN "finished" ELSE @]
        /\ LET spare == /\ ~IsNone(readAfter)
                        /\ CursorLt([rev |-> rowRev[r], pub |-> pubId[r]], readAfter)
                        /\ (Mutation = "finish-by-key" \/ pubId[r] < readAfter.pub)
           IN IF read # "none" /\ ~spare THEN
                  /\ readInvalidated' = TRUE
                  /\ shardAfter' = NoneCursor
              ELSE UNCHANGED << readInvalidated, shardAfter >>
        /\ IF published /\ rowPi[r] \in used
           THEN /\ used' = used \ {rowPi[r]}
                /\ inflight' = inflight - 1
           ELSE UNCHANGED << used, inflight >>
    /\ UNCHANGED << rev, storeQueue, commitRev, streamActive, streamCutoff,
                    next, nextPub, pubId, kind, pid, adm, replies, sub, page, suback,
                    dirty, acked, elig, count, nonInline, barrier, held, chan,
                    seen, scanned, published, fenced, coreDirty, pendingInl,
                    shardFrontier,
                    read, readSeen, readAfter, readItems, readNext, readFrontier,
                    lastEmittedCur, orderViolated, dupViolated >>

\* The worker publishes the lease: caught up, unfenced, no claim waiting, no read
\* in flight or owed, the last page read under no frontier, and no copy to send.
TryPublish ==
    /\ ~published /\ seen # 0 /\ scanned >= seen /\ ~coreDirty /\ ~fenced
    /\ read = "none" /\ IsNone(shardAfter) /\ pendingInl = << >>
    /\ shardFrontier = 0 \/ Mutation = "publish-under-frontier"
    /\ ~UnsentCopy
    /\ used' = {rowPi[r] : r \in rows}
    /\ inflight' = Cardinality(rows)
    /\ elig' = TRUE
    /\ acked' = seen
    /\ published' = TRUE
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, adm, replies, sub, page, suback,
                    dirty, count, nonInline, barrier, held, chan,
                    seen, scanned, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier, readVars, rowVars, wireVars >>

Terminal ==
    /\ next > N
    /\ storeQueue = << >>
    /\ replies = << >>
    /\ ~\E p \in Pubs : adm[p] = "unknown"
    /\ Replay = "none" \/ (sub = "applied" /\ suback)
    /\ Replay = "paged" => page = "applied"
    /\ chan = << >>
    /\ pendingInl = << >>
    /\ read = "none"
    /\ ~coreDirty
    /\ IsNone(shardAfter)
    /\ ~fenced
    /\ rows = {}
    /\ published /\ scanned >= seen

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Admit \/ StoreApplyPub \/ SubscribeCommit \/ ReplayCommit
    \/ ReplyPub \/ ResolvePub \/ CoordApplySub \/ QueueSuback \/ CoordApplyReplay
    \/ FlushBarrier
    \/ Recv \/ ApplyInline \/ BeginRead \/ StoreRead \/ ReceivePage \/ ApplyPage
    \/ Emit \/ Ack \/ TryPublish \/ Done

Spec == Init /\ [][Next]_vars

\* An action constraint of the largest configurations: the publications are
\* admitted in a row. An admission is always possible, so it hides no deadlock.
AdmittedInARow == next \in 2..N => next' # next

-----------------------------------------------------------------------------
\* Safety invariants
-----------------------------------------------------------------------------

TypeOK ==
    /\ next \in 1..(N + 1)
    /\ nextPub \in 1..(N + 2)
    /\ rev \in 0..(N + 3)
    /\ pubId \in [Rows -> 0..(N + 1)]
    /\ kind \in [Pubs -> {"none", "inline", "stored"}]
    /\ adm \in [Pubs -> {"none", "submitted", "unknown", "committed", "rejected"}]
    /\ store \in [Rows -> {"none", "committed", "rejected", "finished"}]
    /\ sub \in {"none", "committed", "applied"} /\ page \in {"none", "committed", "applied"}
    /\ used \subseteq Ids /\ rows \subseteq Rows /\ sent \subseteq Rows
    /\ count \in Nat /\ nonInline \in Nat /\ inflight \in Nat
    /\ read \in {"none", "asked", "answered", "received"}
    /\ orderViolated \in BOOLEAN /\ dupViolated \in BOOLEAN

UniqueIds ==
    \A r1, r2 \in rows : r1 # r2 => rowPi[r1] # rowPi[r2]

InOrder == ~orderViolated

NoDuplicate ==
    /\ ~dupViolated
    /\ \A r \in rows : store[r] # "finished"

TerminalDelivered ==
    Terminal => \A r \in Rows : store[r] # "committed"

TerminalEligible ==
    Terminal => (acked = dirty /\ elig /\ shardFrontier = 0)

-----------------------------------------------------------------------------
\* Reach witnesses
-----------------------------------------------------------------------------

\* The worker received the last page of a scan, and counted it; the core will set it
\* aside, and the copy needs another scan.
NoPageSetAsideWitness ==
    ~(/\ read = "received" /\ IsNone(readNext) /\ ReplayRow \in readItems
      /\ scanned >= seen /\ readInvalidated)

\* The replay is over, its page known, and the SUBACK is not queued: nothing told the
\* shard yet.
NoReplayOverBeforeSubackWitness == ~(page = "applied" /\ ~suback)

\* The copy is sent before the SUBACK is queued: a barrier or the notification of
\* another publication made the shard read. MQTT permits it, no rule here
\* prevents it, and the order of the deliveries holds.
NoCopyBeforeSubackWitness ==
    ~(ReplayRow \in sent /\ ~suback)

=============================================================================
