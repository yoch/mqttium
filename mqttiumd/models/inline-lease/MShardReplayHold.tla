------------------------- MODULE MShardReplayHold -------------------------
(***************************************************************************)
(* Specification model of single-order sharded delivery, shard-side        *)
(* synthetic inline keys, uniform finish read-invalidation, and the replay *)
(* hold (records 0032, 0063, 0066, and 0079).                              *)
(*                                                                         *)
(* Every session uses one order always: (order_rev, pub), with no ordering *)
(* flag, no per-row exactness mark, and no commit revision carried from    *)
(* the coordinator on DelegatedClaim:                                      *)
(* - when an inline claim enters the delivery shard's memory (whether      *)
(*   answered freshly or from a receipt via ResolveAndFence), it takes the *)
(*   synthetic key (greatest order_rev the session currently holds in      *)
(*   memory, its own publication), keeps it while in memory, and sends     *)
(*   from memory (avoiding Receive Maximum 1 full-window deadlock);        *)
(* - a finish spares an in-flight paginated read only if BOTH its key and  *)
(*   its DeliveryId strictly precede the read cursor (no per-row mark);    *)
(* - store read_work computes active replay frontier F in the same read,   *)
(*   filters commitRev <= F, and returns F directly in WorkPage;           *)
(* - replay hold (not an order) prevents inline claims and live QoS 0 from *)
(*   overtaking an active stream or its unsent replay copies.              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    N,              \* live publications admitted in order 1..N
    Ids,            \* packet identifiers
    Cap,            \* inline-claim lease preclaim cap
    RM,             \* Receive Maximum window bound (1 tests full-window resolution)
    AllowSub,       \* BOOLEAN: exercise paged SUBSCRIBE + ReplayPage
    Unknown,        \* BOOLEAN: store answers for live publications may be unknown
    AllowQos0,      \* BOOLEAN: admit one post-subscribe live QoS 0 message
    Paged,          \* BOOLEAN: 1-row paginated read_work with split StoreRead step
    TrackWitness,   \* BOOLEAN: update reachability witnesses (FALSE on repaired configs)
    Mutation        \* "none", "read-ignores-store-frontier", "inline-without-hold",
                    \* "qos0-without-hold", "finish-by-key"

Mutations == {
    "none",
    "read-ignores-store-frontier",
    "inline-without-hold",
    "qos0-without-hold",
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

Msg(t, s, p, h, hs) == [t |-> t, s |-> s, p |-> p, h |-> h, hs |-> hs]
MsgDirty(t, s, h, hs) == Msg(t, s, 0, h, hs)
MsgInline(p) == Msg("InlineCommitted", 0, p, "keep", 0)
MsgQos0 == Msg("Qos0Deliver", 0, 0, "keep", 0)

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
    subCommitted,       \* paged SUBSCRIBE committed in store
    subReplyPending,    \* SUBSCRIBE committed reply waiting for coordinator
    subReplyDone,       \* SUBSCRIBE commit applied on coordinator
    replayCommitted,    \* ReplayPage committed and exhausted stream in store
    replayReplyPending, \* ReplayPage committed reply waiting for coordinator
    coordStreamsActive, \* coordinator active_streams > 0
    qos0Admitted,       \* post-subscribe live QoS 0 admitted
    dirty, acked, elig, inflight, used,
    count, nonInline, barrier, held, chan,

    \* Delivery shard (DeliveryShardWorker, its Owner)
    seen, scanned, published, fenced, coreDirty, pendingInl,
    shardAfter,         \* WorkCursor pagination cursor (when Paged = TRUE)
    shardFrontier,      \* last WorkPage.frontier observed by shard (0 = none)
    shardReplayHold,    \* SetReplayHold active on shard
    holdClearSeq,       \* dirty_seq that must be scanned before QoS 0 hold can clear
    shardSawHold,       \* ghost: shard has received hold="set" (only when TrackWitness)
    qos0State,          \* "none", "parked", "delivered"
    qos0Violated,       \* safety latch: post-subscribe live QoS 0 emitted before ReplayRow
    reading, readReady, readSeen, readAfter, readItems, readNext, readFrontier, readInvalidated,
    rows, rowPi, rowRev, sent,
    lastEmittedCur,     \* highest durable (commitRev, pubId) emitted so far
    orderViolated,      \* safety latch: out-of-commit-order wire emission
    dupViolated,        \* safety latch: duplicate emission or finished-row resurrection

    \* Reachability witnesses (updated only when TrackWitness = TRUE)
    witnessReadBeforeHold,
    witnessPendingInlineAcrossHold

storeVars == << rev, storeQueue, store, commitRev, streamActive, streamCutoff >>
coordVars == <<
    next, nextPub, pubId, kind, pid, adm, replies,
    subCommitted, subReplyPending, subReplyDone,
    replayCommitted, replayReplyPending,
    coordStreamsActive, qos0Admitted,
    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan
>>
shardVars == <<
    seen, scanned, published, fenced, coreDirty, pendingInl,
    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
    qos0State, qos0Violated,
    reading, readReady, readSeen, readAfter, readItems, readNext, readFrontier, readInvalidated,
    rows, rowPi, rowRev, sent, lastEmittedCur, orderViolated, dupViolated
>>
witnessVars == << witnessReadBeforeHold, witnessPendingInlineAcrossHold >>
vars == << storeVars, coordVars, shardVars, witnessVars >>

Init ==
    /\ Mutation \in Mutations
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
    /\ subCommitted = FALSE
    /\ subReplyPending = FALSE
    /\ subReplyDone = FALSE
    /\ replayCommitted = FALSE
    /\ replayReplyPending = FALSE
    /\ coordStreamsActive = FALSE
    /\ qos0Admitted = FALSE
    \* Start right after initial Attach(1) was received by the shard: coreDirty = TRUE, seen = 1.
    /\ dirty = 1 /\ acked = 0 /\ elig = FALSE /\ inflight = 0 /\ used = {}
    /\ count = 0 /\ nonInline = 0 /\ barrier = 0 /\ held = << >>
    /\ chan = << >>
    /\ seen = 1 /\ scanned = 0 /\ published = FALSE /\ fenced = FALSE
    /\ coreDirty = TRUE /\ pendingInl = << >>
    /\ shardAfter = NoneCursor
    /\ shardFrontier = 0 /\ shardReplayHold = FALSE /\ holdClearSeq = 0 /\ shardSawHold = FALSE
    /\ qos0State = "none" /\ qos0Violated = FALSE
    /\ reading = FALSE /\ readReady = FALSE /\ readSeen = 0
    /\ readAfter = NoneCursor /\ readItems = {} /\ readNext = NoneCursor
    /\ readFrontier = 0 /\ readInvalidated = FALSE
    /\ rows = {} /\ rowPi = [r \in Rows |-> 0] /\ rowRev = [r \in Rows |-> 0]
    /\ sent = {} /\ lastEmittedCur = NoneCursor
    /\ orderViolated = FALSE /\ dupViolated = FALSE
    /\ witnessReadBeforeHold = FALSE
    /\ witnessPendingInlineAcrossHold = FALSE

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

NotifyWithHold(c, h) ==
    LET m == Mark(c)
        hs == IF h = "clear" THEN m.dirty ELSE 0
    IN IF m.count = 0
       THEN [m EXCEPT !.barrier = 0, !.chan = Append(m.chan, MsgDirty("NotifyDirty", m.dirty, h, hs))]
       ELSE [m EXCEPT !.barrier = m.dirty, !.chan = Append(m.chan, MsgDirty("NotifyDirty", 0, h, hs))]

Notify(c) == NotifyWithHold(c, "keep")

MarkIneligible(c) == LET m == Mark(c) IN [m EXCEPT !.barrier = m.dirty]

FlushIfIdle(c) ==
    IF c.count = 0 /\ c.barrier # 0
    THEN [c EXCEPT !.chan = Append(c.chan, MsgDirty("DirtyBarrier", c.barrier, "keep", 0)), !.barrier = 0]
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

\* Coordinator guards for delegated inline claims:
\* - no SUBSCRIBE, active stream, or ReplayPage in flight (unless inline-without-hold)
\* - no stored publication or unknown delegated inline claim open for this session.
CoordAllowsInline ==
    IF Mutation = "inline-without-hold"
    THEN nonInline = 0 /\ ~Unresolved(C) /\ Reservable
    ELSE /\ ~subReplyPending /\ ~coordStreamsActive /\ ~replayReplyPending
         /\ nonInline = 0 /\ ~Unresolved(C) /\ Reservable

Qos0HoldActive ==
    (Mutation # "qos0-without-hold")
    /\ (shardReplayHold \/ shardFrontier > 0 \/ scanned < holdClearSeq
        \/ (ReplayRow \in (rows \ sent)))

ComputePage(afterCur) ==
    LET F == IF Mutation = "read-ignores-store-frontier"
             THEN shardFrontier
             ELSE (IF streamActive THEN streamCutoff ELSE 0)
        avail == {r \in Rows :
                     /\ store[r] = "committed"
                     /\ (F = 0 \/ commitRev[r] <= F)
                     /\ CursorGt([rev |-> commitRev[r], pub |-> pubId[r]], afterCur)}
        items == IF ~Paged \/ Cardinality(avail) <= 1 THEN avail
                 ELSE {MinRow(avail, commitRev, pubId)}
        hasMore == Paged /\ Cardinality(avail) > 1
        nxt == IF hasMore
               THEN LET m == MinRow(items, commitRev, pubId)
                    IN [rev |-> commitRev[m], pub |-> pubId[m]]
               ELSE NoneCursor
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
\* 1. Coordinator admits live publication next (1..N) onto FIFO store lane.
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
                    replies, subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted,
                    acked, held, chan, shardVars, witnessVars >>

\* 2. Store commits next queued live publication in FIFO lane order.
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
                    next, nextPub, pubId, kind, pid, adm,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
                    shardVars, witnessVars >>

\* 3. Paged SUBSCRIBE commits in store (after any earlier queued admissions on the FIFO lane).
SubscribeCommit ==
    /\ AllowSub /\ ~subCommitted /\ storeQueue = << >>
    /\ rev' = rev + 1
    /\ streamActive' = TRUE
    /\ streamCutoff' = rev + 1
    /\ subCommitted' = TRUE
    /\ subReplyPending' = TRUE
    /\ UNCHANGED << storeQueue, store, commitRev,
                    next, nextPub, pubId, kind, pid, adm, replies, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
                    shardVars, witnessVars >>

\* 4. ReplayPage commits in store (allocating monotonic pubId, order_rev = streamCutoff,
\*    and exhausting the stream; queued after any earlier admissions on the FIFO lane).
ReplayCommit ==
    /\ AllowSub /\ coordStreamsActive /\ ~replayCommitted /\ storeQueue = << >>
    /\ rev' = rev + 1
    /\ pubId' = [pubId EXCEPT ![ReplayRow] = nextPub]
    /\ nextPub' = nextPub + 1
    /\ store' = [store EXCEPT ![ReplayRow] = "committed"]
    /\ commitRev' = [commitRev EXCEPT ![ReplayRow] = streamCutoff]
    /\ streamActive' = FALSE
    /\ streamCutoff' = 0
    /\ replayCommitted' = TRUE
    /\ replayReplyPending' = TRUE
    /\ UNCHANGED << storeQueue, next, kind, pid, adm, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    coordStreamsActive, qos0Admitted,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held, chan,
                    shardVars, witnessVars >>

\* 5. Coordinator admits one post-subscribe live QoS 0 onto the shard's ordered channel.
AdmitQos0 ==
    /\ AllowQos0 /\ subReplyDone /\ ~qos0Admitted
    /\ qos0Admitted' = TRUE
    /\ chan' = Append(chan, MsgQos0)
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, adm, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held,
                    shardVars, witnessVars >>

\* 6. Coordinator steps a live publication store reply.
ReplyPub ==
    /\ replies # << >>
    /\ LET r == Head(replies)
           c1 == IF r.known THEN LearnPub(C, r.p, store[r.p])
                 ELSE [C EXCEPT !.adm[r.p] = "unknown"]
       IN SetC(c1)
    /\ replies' = Tail(replies)
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted, acked, shardVars, witnessVars >>

\* 7. Coordinator resolves an unknown live publication from its receipt.
ResolvePub ==
    /\ \E p \in Pubs :
        /\ adm[p] = "unknown"
        /\ SetC(LearnPub(C, p, store[p]))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted, acked, shardVars, witnessVars >>

\* 8. Coordinator applies paged SUBSCRIBE commit: activates stream hold, marks lease dirty,
\*    and sends NotifyDirty(hold = "set") ahead of any subsequent Qos0Deliver.
CoordApplySub ==
    /\ subReplyPending
    /\ subReplyPending' = FALSE
    /\ subReplyDone' = TRUE
    /\ coordStreamsActive' = TRUE
    /\ SetC(NotifyWithHold(C, "set"))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies,
                    subCommitted, replayCommitted, replayReplyPending,
                    qos0Admitted, acked, shardVars, witnessVars >>

\* 9. Coordinator applies ReplayPageServed (exhausted = TRUE): marks lease dirty and pairs
\*    hold release with the dirty_seq that must be scanned before QoS 0 hold clears.
CoordApplyReplay ==
    /\ replayReplyPending
    /\ replayReplyPending' = FALSE
    /\ coordStreamsActive' = FALSE
    /\ SetC(NotifyWithHold(C, "clear"))
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, qos0Admitted, acked, shardVars, witnessVars >>

-----------------------------------------------------------------------------
\* 10. DeliveryShardWorker::handle_coord_message receives head of ordered chan.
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
                /\ shardReplayHold' = IF m.h = "set" THEN TRUE
                                      ELSE IF m.h = "clear" THEN FALSE
                                      ELSE shardReplayHold
                /\ holdClearSeq' = IF m.h = "clear" THEN Max2(holdClearSeq, m.hs) ELSE holdClearSeq
                /\ shardSawHold' = IF TrackWitness /\ m.h = "set" THEN TRUE ELSE shardSawHold
                /\ witnessPendingInlineAcrossHold' =
                       IF TrackWitness
                       THEN (witnessPendingInlineAcrossHold
                             \/ (m.h = "set" /\ pendingInl # << >> /\ (rows \ sent) # {}))
                       ELSE witnessPendingInlineAcrossHold
                /\ UNCHANGED << pendingInl, qos0State, qos0Violated >>
            [] m.t = "DirtyBarrier" ->
                /\ published' = FALSE
                /\ seen' = Max2(seen, m.s)
                /\ fenced' = FALSE
                /\ coreDirty' = TRUE
                /\ shardAfter' = NoneCursor
                /\ UNCHANGED << pendingInl, shardReplayHold, holdClearSeq, shardSawHold,
                                qos0State, qos0Violated, witnessPendingInlineAcrossHold >>
            [] m.t = "InlineCommitted" ->
                /\ pendingInl' = Append(pendingInl, m.p)
                /\ UNCHANGED << published, seen, fenced, coreDirty, shardAfter,
                                shardReplayHold, holdClearSeq, shardSawHold,
                                qos0State, qos0Violated, witnessPendingInlineAcrossHold >>
            [] m.t = "Qos0Deliver" ->
                /\ IF Qos0HoldActive THEN
                       /\ qos0State' = "parked"
                       /\ UNCHANGED qos0Violated
                   ELSE
                       /\ qos0State' = "delivered"
                       /\ qos0Violated' = (qos0Violated \/ (ReplayRow \notin sent))
                /\ UNCHANGED << published, seen, fenced, coreDirty, shardAfter, pendingInl,
                                shardReplayHold, holdClearSeq, shardSawHold,
                                witnessPendingInlineAcrossHold >>
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, adm, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted,
                    dirty, acked, elig, inflight, used, count, nonInline, barrier, held,
                    scanned, shardFrontier, reading, readReady, readSeen, readAfter,
                    readItems, readNext, readFrontier, readInvalidated,
                    rows, rowPi, rowRev, sent, lastEmittedCur, orderViolated, dupViolated,
                    witnessReadBeforeHold >>

\* 11. DeliveryShardWorker::drain_pending_inline -> Owner::step_shard_inline_committed.
\*     Assigns the shard-side synthetic key (max order_rev held in memory, pub) with
\*     no per-row mark and keeps it as long as the row remains in memory.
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
                    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated,
                    reading, readReady, readSeen, readAfter, readItems, readNext,
                    readFrontier, readInvalidated, lastEmittedCur, orderViolated, dupViolated,
                    witnessVars >>

\* 12. One-step atomic read_work when Paged = FALSE.
Scan ==
    /\ ~Paged /\ coreDirty /\ ~fenced /\ pendingInl = << >>
    /\ LET pg == ComputePage(NoneCursor)
           st == LoadRows([rows |-> rows, pi |-> rowPi, rev |-> rowRev,
                           caught |-> TRUE], pg.items)
           w1 == TrackWitness
                 /\ ~shardSawHold
                 /\ ReplayRow \in pg.items
                 /\ \E p \in (pg.items \cap Pubs) :
                        commitRev[p] > commitRev[ReplayRow] /\ pubId[p] < pubId[ReplayRow]
       IN /\ shardFrontier' = pg.frontier
          /\ rows' = st.rows
          /\ rowPi' = st.pi
          /\ rowRev' = st.rev
          /\ scanned' = IF st.caught THEN Max2(scanned, seen) ELSE scanned
          /\ coreDirty' = ~st.caught
          /\ witnessReadBeforeHold' = (witnessReadBeforeHold \/ w1)
    /\ UNCHANGED << storeVars, coordVars, seen, published, fenced, pendingInl,
                    shardAfter, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated,
                    reading, readReady, readSeen, readAfter, readItems, readNext,
                    readFrontier, readInvalidated, sent, lastEmittedCur,
                    orderViolated, dupViolated, witnessPendingInlineAcrossHold >>

\* 12b. Split paginated LoadWork read (when Paged = TRUE).
BeginRead ==
    /\ Paged /\ ~reading /\ (coreDirty \/ ~IsNone(shardAfter)) /\ ~fenced /\ pendingInl = << >>
    /\ reading' = TRUE
    /\ readReady' = FALSE
    /\ readSeen' = seen
    /\ readAfter' = shardAfter
    /\ readItems' = {}
    /\ readNext' = NoneCursor
    /\ readFrontier' = 0
    /\ readInvalidated' = FALSE
    /\ coreDirty' = FALSE
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, pendingInl,
                    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated, rows, rowPi, rowRev, sent,
                    lastEmittedCur, orderViolated, dupViolated, witnessVars >>

StoreRead ==
    /\ Paged /\ reading /\ ~readReady
    /\ LET pg == ComputePage(readAfter) IN
       /\ readItems' = pg.items
       /\ readNext' = pg.next
       /\ readFrontier' = pg.frontier
       /\ readReady' = TRUE
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated, reading, readSeen, readAfter, readInvalidated,
                    rows, rowPi, rowRev, sent, lastEmittedCur, orderViolated, dupViolated,
                    witnessVars >>

CompleteRead ==
    /\ Paged /\ reading /\ readReady
    /\ IF readInvalidated THEN
           /\ reading' = FALSE
           /\ readReady' = FALSE
           /\ readSeen' = 0
           /\ readAfter' = NoneCursor
           /\ readItems' = {}
           /\ readNext' = NoneCursor
           /\ readFrontier' = 0
           /\ readInvalidated' = FALSE
           /\ shardAfter' = NoneCursor
           /\ coreDirty' = TRUE
           /\ UNCHANGED << scanned, shardFrontier, rows, rowPi, rowRev >>
       ELSE
           LET st == LoadRows([rows |-> rows, pi |-> rowPi, rev |-> rowRev,
                               caught |-> TRUE], readItems)
               doneScan == st.caught /\ IsNone(readNext)
           IN /\ reading' = FALSE
              /\ readReady' = FALSE
              /\ readSeen' = 0
              /\ readAfter' = NoneCursor
              /\ readItems' = {}
              /\ readNext' = NoneCursor
              /\ readFrontier' = 0
              /\ readInvalidated' = FALSE
              /\ shardAfter' = IF st.caught THEN readNext ELSE NoneCursor
              /\ shardFrontier' = readFrontier
              /\ rows' = st.rows
              /\ rowPi' = st.pi
              /\ rowRev' = st.rev
              /\ scanned' = IF doneScan THEN Max2(scanned, readSeen) ELSE scanned
              /\ coreDirty' = (coreDirty \/ ~st.caught)
    /\ UNCHANGED << storeVars, coordVars, seen, published, fenced, pendingInl,
                    shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated, sent,
                    lastEmittedCur, orderViolated, dupViolated, witnessVars >>

\* 15. Shard emits next unsent delivery ALWAYS in (rowRev, pubId) order within Receive Maximum.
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
                    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated,
                    reading, readReady, readSeen, readAfter, readItems, readNext,
                    readFrontier, readInvalidated, rows, rowPi, rowRev, witnessVars >>

\* 16. Outbound lane wake drains parked live QoS 0 once the replay hold clears.
DrainQos0 ==
    /\ AllowQos0 /\ qos0State = "parked" /\ ~Qos0HoldActive
    /\ qos0State' = "delivered"
    /\ qos0Violated' = (qos0Violated \/ (ReplayRow \notin sent))
    /\ UNCHANGED << storeVars, coordVars, seen, scanned, published, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    reading, readReady, readSeen, readAfter, readItems, readNext,
                    readFrontier, readInvalidated, rows, rowPi, rowRev, sent,
                    lastEmittedCur, orderViolated, dupViolated, witnessVars >>

\* 17. Subscriber acknowledges delivery: finishes row and invalidates any in-flight read
\*     under the uniform rule (no per-row mark): a finish spares the read ONLY if both
\*     its key and its DeliveryId strictly precede readAfter.
\*     Mutant "finish-by-key" checks only the key and misses a synthetic-key finish.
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
           IN IF reading /\ ~spare THEN
                  /\ readInvalidated' = TRUE
                  /\ shardAfter' = NoneCursor
              ELSE UNCHANGED << readInvalidated, shardAfter >>
        /\ IF published /\ rowPi[r] \in used
           THEN /\ used' = used \ {rowPi[r]}
                /\ inflight' = inflight - 1
           ELSE UNCHANGED << used, inflight >>
    /\ UNCHANGED << rev, storeQueue, commitRev, streamActive, streamCutoff,
                    next, nextPub, pubId, kind, pid, adm, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted,
                    dirty, acked, elig, count, nonInline, barrier, held, chan,
                    seen, scanned, published, fenced, coreDirty, pendingInl,
                    shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated,
                    reading, readReady, readSeen, readAfter, readItems, readNext, readFrontier,
                    lastEmittedCur, orderViolated, dupViolated, witnessVars >>

\* 18. DeliveryShardWorker::try_publish_lease: publishes lease eligible only when
\*     caught up, unfenced, no pending inline claim, no read/pagination cursor in flight,
\*     no active store frontier from WorkPage, and no unsent replay copy.
TryPublish ==
    /\ ~published /\ seen # 0 /\ scanned >= seen /\ ~coreDirty /\ ~fenced
    /\ ~reading /\ IsNone(shardAfter) /\ pendingInl = << >>
    /\ (Mutation = "inline-without-hold"
        \/ (shardFrontier = 0 /\ ~(ReplayRow \in (rows \ sent))))
    /\ used' = {rowPi[r] : r \in rows}
    /\ inflight' = Cardinality(rows)
    /\ elig' = TRUE
    /\ acked' = seen
    /\ published' = TRUE
    /\ UNCHANGED << storeVars, next, nextPub, pubId, kind, pid, adm, replies,
                    subCommitted, subReplyPending, subReplyDone,
                    replayCommitted, replayReplyPending,
                    coordStreamsActive, qos0Admitted,
                    dirty, count, nonInline, barrier, held, chan,
                    seen, scanned, fenced, coreDirty, pendingInl,
                    shardAfter, shardFrontier, shardReplayHold, holdClearSeq, shardSawHold,
                    qos0State, qos0Violated,
                    reading, readReady, readSeen, readAfter, readItems, readNext,
                    readFrontier, readInvalidated, rows, rowPi, rowRev,
                    sent, lastEmittedCur, orderViolated, dupViolated, witnessVars >>

Terminal ==
    /\ next > N
    /\ storeQueue = << >>
    /\ replies = << >>
    /\ ~\E p \in Pubs : adm[p] = "unknown"
    /\ (~AllowSub \/ (subCommitted /\ subReplyDone /\ ~subReplyPending
                      /\ replayCommitted /\ ~replayReplyPending))
    /\ (~AllowQos0 \/ (qos0Admitted /\ qos0State = "delivered"))
    /\ chan = << >>
    /\ pendingInl = << >>
    /\ ~reading
    /\ ~coreDirty
    /\ IsNone(shardAfter)
    /\ ~fenced
    /\ rows = {}
    /\ published /\ scanned >= seen

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ Admit \/ StoreApplyPub \/ SubscribeCommit \/ ReplayCommit \/ AdmitQos0
    \/ ReplyPub \/ ResolvePub \/ CoordApplySub \/ CoordApplyReplay
    \/ Recv \/ ApplyInline \/ Scan \/ BeginRead \/ StoreRead \/ CompleteRead
    \/ Emit \/ DrainQos0 \/ Ack \/ TryPublish \/ Done

Spec == Init /\ [][Next]_vars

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
    /\ used \subseteq Ids /\ rows \subseteq Rows /\ sent \subseteq Rows
    /\ count \in Nat /\ nonInline \in Nat /\ inflight \in Nat
    /\ qos0State \in {"none", "parked", "delivered"}
    /\ qos0Violated \in BOOLEAN
    /\ orderViolated \in BOOLEAN /\ dupViolated \in BOOLEAN

UniqueIds ==
    \A r1, r2 \in rows : r1 # r2 => rowPi[r1] # rowPi[r2]

InOrder == ~orderViolated

NoDuplicate ==
    /\ ~dupViolated
    /\ \A r \in rows : store[r] # "finished"

Qos0AfterReplay == ~qos0Violated

TerminalDelivered ==
    Terminal =>
        /\ \A r \in Rows : store[r] # "committed"
        /\ (~AllowQos0 \/ qos0State = "delivered")

TerminalEligible ==
    Terminal => (acked = dirty /\ elig /\ shardFrontier = 0 /\ ~shardReplayHold)

-----------------------------------------------------------------------------
\* Reachability witnesses (both former counterexamples reached and pass)
-----------------------------------------------------------------------------

NoReadBeforeHoldWitness ==
    ~(witnessReadBeforeHold /\ Terminal)

NoPendingInlineAcrossHoldWitness ==
    ~(witnessPendingInlineAcrossHold /\ Terminal)

=============================================================================
