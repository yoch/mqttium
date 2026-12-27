----------------------------- MODULE MHeldLive -----------------------------
(***************************************************************************)
(* Retained rows consumed via ConsumeDelivery while live QoS 1/2 copies    *)
(* wait in `held_live` for an `in_memory` (`!session_present &&            *)
(* expiry == OnDisconnect`) session (D1, record 0074).                     *)
(*                                                                         *)
(* An `in_memory` session keeps its live QoS 1/2 deliveries in memory      *)
(* (no store row), while SUBSCRIBE retained replays still create temporary *)
(* stored rows (inline or via `replay_streams` / `ReplayPage`) consumed    *)
(* through `ConsumeDelivery` and handed off to the connection's `Window`.  *)
(*                                                                         *)
(* Exact rule of `held_live`:                                              *)
(* 1. Every committed SUBSCRIBE of the session that creates inline rows    *)
(*    (at QoS 0 or QoS 1/2) or opens a `replay_stream` carries the store's *)
(*    commit revision (`order_rev`, NOT `route_revision`), and raises      *)
(*    `liveMark := max(liveMark, subCommitRev)`.                           *)
(* 2. Every live QoS 1/2 copy routed to the session is stamped with        *)
(*    `liveMark` and takes its `MemoryRoom` unit once at admission.        *)
(* 3. Each contiguous `WorkPage` response `(items, hasMore, readRev,       *)
(*    frontier)` advances `passedRev` with:                                *)
(*      limitRev = IF frontier > 0 THEN min(readRev, frontier - 1)         *)
(*                 ELSE readRev                                            *)
(*      IF ~hasMore THEN passedRev := max(passedRev, limitRev)             *)
(*      ELSE passedRev := max(passedRev, min(last.orderRev - 1, limitRev)) *)
(* 4. Define the flush ceiling from `passedRev` and the earliest           *)
(*    unconsumed row in memory (`MinInMemRev`, or +inf when empty):        *)
(*      ceiling = min(passedRev, MinInMemRev - 1).                         *)
(*    Live copies at the head of `held_live` with `stamp <= ceiling` flush *)
(*    FIFO into `MemoryLine`; entries with `stamp > ceiling` stay held.    *)
(* 5. Before submitting `ConsumeDelivery` for the earliest in-memory row   *)
(*    `r`, `Owner` flushes all `held_live` entries with `stamp <= ceiling` *)
(*    (i.e. `stamp < r.orderRev` and `stamp <= passedRev`).                *)
(* 6. `ConsumeDelivery` checks connection line openness (`memLine`) and    *)
(*    NEVER waits on global `MemoryRoom` (preventing deadlock when         *)
(*    `held_live` fills `MemoryRoom`).                                     *)
(* 7. A row that expires or is purged before `ConsumeDelivery` commits     *)
(*    (`PreconditionFailed`) is removed from `inMem` so `ceiling` advances *)
(*    and `held_live` drains.                                              *)
(*                                                                         *)
(* One `in_memory` session, one topic, two overlapping SUBSCRIBEs (inline  *)
(* or streamed), live QoS 1/2 messages (plain and RETAIN=1), and a         *)
(* RETAIN=1 at QoS 0 between them.                                         *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Events,         \* sequence of incoming events from EventKinds
    RoomLimit,      \* global MemoryRoom capacity for live QoS 1/2 messages
    LineMax,        \* connection MemoryLine queue capacity
    AllowExpiry,    \* BOOLEAN: stored rows may expire/be purged before consume
    Mutation        \* "none", or the one planted defect

Mutations == {
    "none",
    "bare-hold-without-watermark",
    "uses-route-rev",
    "ignores-qos0-replay",
    "consume-passes-ready-held",
    "consume-waits-for-room",
    "ignores-frontier",
    "partial-page-passes-same-rev",
    "stale-scan-passes-live-mark",
    "expired-row-keeps-hold"
}

\* Scenarios referenced by .cfg files.
OverlappingWithRetain0 ==
    <<"sub_inline", "live1_retain", "retain0", "sub_inline", "live1_plain">>
OverlappingWithStream ==
    <<"sub_stream", "live1_plain", "retain0", "sub_stream", "live1_plain">>
TwoRowsAtOneRev ==
    <<"sub_inline2", "live1_plain">>
OverlappingBothQos1Retain ==
    <<"sub_inline", "live1_retain", "live1_retain", "sub_inline">>
ExpiryWhileHeld ==
    <<"sub_inline", "live1_plain", "sub_inline", "live1_plain">>

MaxRev == 12
MaxRows == 6
RowIds == 1..MaxRows

Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
MinOf(S) == CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    \* Event stream and store state.
    next,           \* next event index in 1..(Len(Events) + 1)
    storeRev,       \* global store commit revision (1 = initial retained V0)
    routeRev,       \* store route revision (increments only on SUBSCRIBE)
    retained,       \* current retained value on the topic (0 = V0, or event idx)
    retainedQos,    \* QoS of current retained value (0 or 1)
    retainedRev,    \* commit revision when current retained value was stored
    subInFlight,    \* 0 or event index of SUBSCRIBE currently with the store
    subKind,        \* "none", "sub_inline", "sub_inline2", "sub_stream"
    nextRow,        \* next row id in 1..(MaxRows + 1)
    rows,           \* [RowIds -> record of stored retained row]
    streams,        \* function [sub_idx -> cutoffRev] of open replay_streams

    \* Owner state for this in_memory session.
    liveMark,       \* highest commit_rev of a SUBSCRIBE that owed retained work
    passedRev,      \* highest order_rev proved fully fetched by WorkPage
    inMem,          \* subset of RowIds fetched into Owner and not yet done
    consuming,      \* 0 or row id currently in ConsumeDelivery
    scanCursor,     \* <<orderRev, rowId>> of contiguous WorkPage scan
    dirty,          \* TRUE when a new SUBSCRIBE / ReplayPage requires restart
    needsScan,      \* TRUE when Owner still owes a WorkPage scan
    staleScanUsed,  \* TRUE once a pre-SUBSCRIBE stale scan has been taken
    scan,           \* in-flight WorkPage snapshot
    heldLive,       \* FIFO sequence of [item, val, stamp, retain]
    memLine,        \* connection MemoryLine FIFO of [val, takesRoom]
    room,           \* global MemoryRoom units held by live QoS 1/2 messages

    \* Observed outputs.
    handoff,        \* FIFO sequence handed off by Owner (retained + live)
    wireQos1        \* FIFO sequence of QoS 1/2 values written from memLine

storeVars == <<storeRev, routeRev, retained, retainedQos, retainedRev,
               subInFlight, subKind, nextRow, rows, streams>>
scanVars == <<scanCursor, dirty, needsScan, staleScanUsed, scan>>
ownerVars == <<liveMark, passedRev, inMem, consuming, heldLive, memLine, room>>
outVars == <<handoff, wireQos1>>
vars == <<next, storeVars, scanVars, ownerVars, outVars>>

EmptyRow == [sub |-> 0, val |-> 0, qos |-> 0, orderRev |-> 0, state |-> "none"]
NoScan == [busy |-> FALSE, row |-> 0, hasMore |-> FALSE, snapRev |-> 0, snapFrontier |-> 0]

Init ==
    /\ Mutation \in Mutations
    /\ RoomLimit \in 1..4 /\ LineMax \in 2..8 /\ AllowExpiry \in BOOLEAN
    /\ next = 1
    /\ storeRev = 1 /\ routeRev = 0
    /\ retained = 0 /\ retainedQos = 1 /\ retainedRev = 1
    /\ subInFlight = 0 /\ subKind = "none"
    /\ nextRow = 1 /\ rows = [r \in RowIds |-> EmptyRow]
    /\ streams = <<>>
    /\ liveMark = 0 /\ passedRev = 0
    /\ inMem = {} /\ consuming = 0
    /\ scanCursor = <<0, 0>> /\ dirty = FALSE /\ needsScan = FALSE
    /\ staleScanUsed = FALSE /\ scan = NoScan
    /\ heldLive = <<>> /\ memLine = <<>> /\ room = 0
    /\ handoff = <<>> /\ wireQos1 = <<>>

-----------------------------------------------------------------------------
\* Helpers

Frontier ==
    IF DOMAIN streams = {} THEN 0
    ELSE MinOf({streams[s] : s \in DOMAIN streams})

AfterCursor(r, cur) ==
    \/ rows[r].orderRev > cur[1]
    \/ rows[r].orderRev = cur[1] /\ r > cur[2]

EarliestRow(S) ==
    CHOOSE r \in S : \A q \in S :
        rows[r].orderRev < rows[q].orderRev
        \/ (rows[r].orderRev = rows[q].orderRev /\ r <= q)

MinInMemRev ==
    IF inMem = {} THEN MaxRev + 1
    ELSE MinOf({rows[r].orderRev : r \in inMem})

\* Flush ceiling for held_live: entries with stamp <= Ceiling may flush FIFO.
Ceiling ==
    IF Mutation = "bare-hold-without-watermark" THEN
        IF inMem = {} /\ passedRev >= liveMark /\ DOMAIN streams = {}
           /\ consuming = 0 /\ subInFlight = 0
        THEN liveMark
        ELSE -1
    ELSE
        Min(passedRev, MinInMemRev - 1)

CanFlush == heldLive # <<>> /\ Head(heldLive).stamp <= Ceiling

\* Remove key `k` from a function `f`.
RemoveKey(f, k) == [x \in (DOMAIN f) \ {k} |-> f[x]]

\* Add key `k |-> v` to function `f`.
AddKey(f, k, v) == [x \in (DOMAIN f) \cup {k} |-> IF x = k THEN v ELSE f[x]]

-----------------------------------------------------------------------------
\* Incoming events

SubmitSubscribe ==
    /\ next <= Len(Events) /\ subInFlight = 0
    /\ Events[next] \in {"sub_inline", "sub_inline2", "sub_stream"}
    /\ subInFlight' = next
    /\ subKind' = Events[next]
    /\ next' = next + 1
    /\ UNCHANGED <<storeRev, routeRev, retained, retainedQos, retainedRev,
                   nextRow, rows, streams, scanVars, ownerVars, outVars>>

CommitSubscribe ==
    /\ subInFlight # 0
    /\ LET rev == storeRev + 1
           rrev == routeRev + 1
           mark == IF Mutation = "uses-route-rev" THEN rrev ELSE rev
           sk == subKind
           s == subInFlight
           raiseQos0 == retainedQos # 0 \/ Mutation # "ignores-qos0-replay"
       IN /\ storeRev' = rev /\ routeRev' = rrev
          /\ subInFlight' = 0 /\ subKind' = "none"
          /\ CASE sk = "sub_inline" ->
                  /\ rows' = [rows EXCEPT ![nextRow] =
                                 [sub |-> s, val |-> retained, qos |-> retainedQos,
                                  orderRev |-> rev, state |-> "stored"]]
                  /\ nextRow' = nextRow + 1
                  /\ streams' = streams
                  /\ liveMark' = IF raiseQos0 THEN Max(liveMark, mark) ELSE liveMark
               [] sk = "sub_inline2" ->
                  /\ rows' = [rows EXCEPT
                                 ![nextRow] = [sub |-> s, val |-> retained, qos |-> retainedQos,
                                               orderRev |-> rev, state |-> "stored"],
                                 ![nextRow + 1] = [sub |-> s, val |-> retained, qos |-> retainedQos,
                                                   orderRev |-> rev, state |-> "stored"]]
                  /\ nextRow' = nextRow + 2
                  /\ streams' = streams
                  /\ liveMark' = IF raiseQos0 THEN Max(liveMark, mark) ELSE liveMark
               [] sk = "sub_stream" ->
                  /\ rows' = rows /\ nextRow' = nextRow
                  /\ streams' = AddKey(streams, s, rev)
                  /\ liveMark' = Max(liveMark, mark)
          /\ dirty' = TRUE /\ needsScan' = TRUE
    /\ UNCHANGED <<next, retained, retainedQos, retainedRev,
                   scanCursor, staleScanUsed, scan,
                   passedRev, inMem, consuming, heldLive, memLine, room, outVars>>

\* Live QoS 1/2 publish (RETAIN=0 or RETAIN=1) routed to the in_memory session.
AdmitLive ==
    /\ next <= Len(Events) /\ subInFlight = 0
    /\ Events[next] \in {"live1_plain", "live1_retain"}
    /\ room < RoomLimit
    /\ LET isRet == Events[next] = "live1_retain"
           rev == IF isRet THEN storeRev + 1 ELSE storeRev
           ev == next
           immediate == heldLive = <<>> /\ liveMark <= Ceiling /\ Len(memLine) < LineMax
       IN /\ next' = next + 1
          /\ storeRev' = rev
          /\ IF isRet THEN
                retained' = ev /\ retainedQos' = 1 /\ retainedRev' = rev
             ELSE
                UNCHANGED <<retained, retainedQos, retainedRev>>
          /\ room' = room + 1
          /\ IF immediate THEN
                /\ handoff' = Append(handoff, [kind |-> "live", item |-> ev, val |-> ev,
                                               qos |-> 1, rev |-> liveMark, retain |-> isRet])
                /\ memLine' = Append(memLine, [val |-> ev, takesRoom |-> TRUE])
                /\ UNCHANGED heldLive
             ELSE
                /\ heldLive' = Append(heldLive, [item |-> ev, val |-> ev,
                                                 stamp |-> liveMark, retain |-> isRet])
                /\ UNCHANGED <<handoff, memLine>>
    /\ UNCHANGED <<routeRev, subInFlight, subKind, nextRow, rows, streams,
                   scanVars, liveMark, passedRev, inMem, consuming, wireQos1>>

\* RETAIN=1 at QoS 0: updates retained value in the store at QoS 0 (bumping
\* storeRev, NOT routeRev), takes no MemoryRoom and does not enter held_live.
AdmitRetainQos0 ==
    /\ next <= Len(Events) /\ subInFlight = 0
    /\ Events[next] = "retain0"
    /\ LET rev == storeRev + 1
       IN /\ next' = next + 1
          /\ storeRev' = rev
          /\ retained' = next /\ retainedQos' = 0 /\ retainedRev' = rev
    /\ UNCHANGED <<routeRev, subInFlight, subKind, nextRow, rows, streams,
                   scanVars, ownerVars, outVars>>

-----------------------------------------------------------------------------
\* ReplayPage for open replay_streams (oldest cutoff_rev first)

ServeReplayPage ==
    /\ DOMAIN streams # {}
    /\ LET s == CHOOSE x \in DOMAIN streams :
                   \A y \in DOMAIN streams : streams[x] <= streams[y]
           cutoff == streams[s]
           rev == storeRev + 1
           match == retainedRev <= cutoff
       IN /\ storeRev' = rev
          /\ streams' = RemoveKey(streams, s)
          /\ IF match THEN
                /\ rows' = [rows EXCEPT ![nextRow] =
                               [sub |-> s, val |-> retained, qos |-> retainedQos,
                                orderRev |-> cutoff, state |-> "stored"]]
                /\ nextRow' = nextRow + 1
             ELSE
                UNCHANGED <<rows, nextRow>>
          /\ dirty' = TRUE /\ needsScan' = TRUE
    /\ UNCHANGED <<next, routeRev, retained, retainedQos, retainedRev,
                   subInFlight, subKind, scanCursor, staleScanUsed, scan,
                   ownerVars, outVars>>

-----------------------------------------------------------------------------
\* WorkPage scan (page size 1, bounded by frontier)

StartScanSnapshot(cur) ==
    LET f == Frontier
        avail == {r \in RowIds : /\ rows[r].state = "stored"
                                 /\ AfterCursor(r, cur)
                                 /\ (f = 0 \/ rows[r].orderRev <= f)}
        picked == IF avail = {} THEN 0 ELSE EarliestRow(avail)
        more == avail # {} /\ (avail \ {picked}) # {}
    IN /\ scan' = [busy |-> TRUE, row |-> picked, hasMore |-> more,
                   snapRev |-> storeRev, snapFrontier |-> f]
       /\ dirty' = FALSE

BeginScan ==
    /\ ~scan.busy /\ needsScan
    /\ StartScanSnapshot(IF dirty THEN <<0, 0>> ELSE scanCursor)
    /\ UNCHANGED <<next, storeVars, scanCursor, needsScan, staleScanUsed,
                   ownerVars, outVars>>

\* A WorkPage scan already in flight when SUBSCRIBE is with the store.
BeginStaleScan ==
    /\ ~scan.busy /\ ~staleScanUsed /\ subInFlight # 0
    /\ StartScanSnapshot(IF dirty THEN <<0, 0>> ELSE scanCursor)
    /\ staleScanUsed' = TRUE
    /\ UNCHANGED <<next, storeVars, scanCursor, needsScan, ownerVars, outVars>>

EndScan ==
    /\ scan.busy
    /\ LET r == scan.row
           limitRev ==
               IF Mutation = "ignores-frontier" THEN scan.snapRev
               ELSE IF scan.snapFrontier > 0 THEN Min(scan.snapRev, scan.snapFrontier - 1)
               ELSE scan.snapRev
           nextPassed ==
               IF ~scan.hasMore THEN
                   IF Mutation = "stale-scan-passes-live-mark" THEN Max(passedRev, liveMark)
                   ELSE Max(passedRev, limitRev)
               ELSE
                   LET rRev == rows[r].orderRev
                       step == IF Mutation = "partial-page-passes-same-rev"
                               THEN Min(rRev, limitRev)
                               ELSE Min(rRev - 1, limitRev)
                   IN Max(passedRev, step)
       IN /\ scan' = NoScan
          /\ passedRev' = nextPassed
          /\ needsScan' = (dirty \/ scan.hasMore)
          /\ IF r # 0 THEN
                /\ inMem' = IF rows[r].state = "stored" THEN inMem \cup {r} ELSE inMem
                /\ scanCursor' = IF dirty THEN <<0, 0>> ELSE <<rows[r].orderRev, r>>
             ELSE
                /\ UNCHANGED <<inMem, scanCursor>>
    /\ UNCHANGED <<next, storeVars, dirty, staleScanUsed,
                   liveMark, consuming, heldLive, memLine, room, outVars>>

-----------------------------------------------------------------------------
\* ConsumeDelivery, FlushHeld, WriteMemLine, ExpireRow

StartConsume ==
    /\ consuming = 0 /\ inMem # {}
    /\ ~CanFlush \/ Mutation = "consume-passes-ready-held"
    /\ Len(memLine) < LineMax
    /\ Mutation = "consume-waits-for-room" => room < RoomLimit
    /\ consuming' = EarliestRow(inMem)
    /\ UNCHANGED <<next, storeVars, scanVars,
                   liveMark, passedRev, inMem, heldLive, memLine, room, outVars>>

FinishConsume ==
    /\ consuming # 0
    /\ LET r == consuming
           info == rows[r]
       IN /\ consuming' = 0
          /\ IF info.state = "stored" THEN
                /\ rows' = [rows EXCEPT ![r].state = "consumed"]
                /\ inMem' = inMem \ {r}
                /\ handoff' = Append(handoff,
                       [kind |-> "retained", item |-> info.sub, val |-> info.val,
                        qos |-> info.qos, rev |-> info.orderRev, retain |-> TRUE])
                /\ memLine' = IF info.qos = 1
                              THEN Append(memLine, [val |-> info.val, takesRoom |-> FALSE])
                              ELSE memLine
             ELSE
                \* Row expired/purged before ConsumeDelivery committed (PreconditionFailed).
                /\ UNCHANGED <<rows, handoff, memLine>>
                /\ inMem' = IF Mutation = "expired-row-keeps-hold" THEN inMem ELSE inMem \ {r}
    /\ UNCHANGED <<next, storeRev, routeRev, retained, retainedQos, retainedRev,
                   subInFlight, subKind, nextRow, streams, scanVars,
                   liveMark, passedRev, heldLive, room, wireQos1>>

FlushHeld ==
    /\ CanFlush /\ Len(memLine) < LineMax
    /\ LET h == Head(heldLive)
       IN /\ heldLive' = Tail(heldLive)
          /\ handoff' = Append(handoff,
                 [kind |-> "live", item |-> h.item, val |-> h.val,
                  qos |-> 1, rev |-> h.stamp, retain |-> h.retain])
          /\ memLine' = Append(memLine, [val |-> h.val, takesRoom |-> TRUE])
    /\ UNCHANGED <<next, storeVars, scanVars,
                   liveMark, passedRev, inMem, consuming, room, wireQos1>>

WriteMemLine ==
    /\ memLine # <<>>
    /\ LET m == Head(memLine)
       IN /\ memLine' = Tail(memLine)
          /\ room' = IF m.takesRoom THEN room - 1 ELSE room
          /\ wireQos1' = Append(wireQos1, m.val)
    /\ UNCHANGED <<next, storeVars, scanVars,
                   liveMark, passedRev, inMem, consuming, heldLive, handoff>>

ExpireRow ==
    /\ AllowExpiry
    /\ \E r \in RowIds :
        /\ rows[r].state = "stored"
        /\ rows' = [rows EXCEPT ![r].state = "gone"]
    /\ UNCHANGED <<next, storeRev, routeRev, retained, retainedQos, retainedRev,
                   subInFlight, subKind, nextRow, streams, scanVars, ownerVars, outVars>>

Quiescent ==
    /\ next > Len(Events) /\ subInFlight = 0 /\ DOMAIN streams = {}
    /\ inMem = {} /\ consuming = 0 /\ ~scan.busy /\ ~needsScan
    /\ heldLive = <<>> /\ memLine = <<>>
    /\ \A r \in RowIds : rows[r].state # "stored"

Done == Quiescent /\ UNCHANGED vars

Next ==
    \/ SubmitSubscribe \/ CommitSubscribe
    \/ AdmitLive \/ AdmitRetainQos0
    \/ ServeReplayPage
    \/ BeginScan \/ BeginStaleScan \/ EndScan
    \/ StartConsume \/ FinishConsume
    \/ FlushHeld \/ WriteMemLine
    \/ ExpireRow
    \/ Done

Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(SubmitSubscribe) /\ WF_vars(CommitSubscribe)
    /\ WF_vars(AdmitLive) /\ WF_vars(AdmitRetainQos0)
    /\ WF_vars(ServeReplayPage)
    /\ WF_vars(BeginScan) /\ WF_vars(EndScan)
    /\ WF_vars(StartConsume) /\ WF_vars(FinishConsume)
    /\ WF_vars(FlushHeld) /\ WF_vars(WriteMemLine)

-----------------------------------------------------------------------------
\* Safety invariants

TypeOK ==
    /\ next \in 1..(Len(Events) + 1)
    /\ storeRev \in 1..MaxRev /\ routeRev \in 0..MaxRev
    /\ retained \in 0..Len(Events) /\ retainedQos \in {0, 1}
    /\ retainedRev \in 1..MaxRev
    /\ subInFlight \in 0..Len(Events)
    /\ subKind \in {"none", "sub_inline", "sub_inline2", "sub_stream"}
    /\ nextRow \in 1..(MaxRows + 1)
    /\ liveMark \in 0..MaxRev /\ passedRev \in 0..MaxRev
    /\ inMem \subseteq RowIds /\ consuming \in {0} \cup RowIds
    /\ room \in 0..RoomLimit /\ Len(memLine) <= LineMax

\* Soundness of passedRev: no un-fetched stored row and no open replay_stream
\* exists at or below passedRev.
PassedExact ==
    /\ \A r \in RowIds :
          (rows[r].state = "stored" /\ r \notin inMem) => rows[r].orderRev > passedRev
    /\ \A s \in DOMAIN streams : streams[s] > passedRev

\* Exact lexicographic watermark ordering on Owner handoffs:
\* (orderRev, 0) for retained rows and (stamp, 1) for live copies are
\* monotonically non-decreasing, and live copies remain strictly FIFO.
HandoffTie(e) == IF e.kind = "retained" THEN 0 ELSE 1
MergeOrder ==
    \A i, j \in 1..Len(handoff) : i < j =>
        /\ handoff[i].rev <= handoff[j].rev
        /\ (handoff[i].rev = handoff[j].rev => HandoffTie(handoff[i]) <= HandoffTie(handoff[j]))
        /\ (handoff[i].kind = "live" /\ handoff[j].kind = "live" =>
                handoff[i].item < handoff[j].item)

\* Every entry carrying a RETAIN=1 publication or a retained replay row has
\* monotonically non-decreasing topic value (no older retained value after a
\* newer one, even across overlapping SUBSCRIBEs and RETAIN=1 at QoS 0).
RetainedValuesMonotonic ==
    \A i, j \in 1..Len(handoff) :
        (i < j /\ handoff[i].retain /\ handoff[j].retain) =>
            handoff[i].val <= handoff[j].val

\* QoS 1/2 deliveries leaving MemoryLine preserve strict FIFO order of live
\* messages and monotonic retained values.
Qos1WireMonotonic ==
    \A i, j \in 1..Len(wireQos1) : i < j => wireQos1[i] <= wireQos1[j]

\* MemoryRoom accounts for exactly the live QoS 1/2 copies in heldLive and memLine.
RoomExact ==
    room = Len(heldLive) + Cardinality({i \in 1..Len(memLine) : memLine[i].takesRoom})

\* Liveness: every live message held in heldLive and every row eventually drains.
EverythingDrains == (heldLive # <<>> \/ inMem # {}) ~> Quiescent

-----------------------------------------------------------------------------
\* Reach witnesses (violated when the target state is reachable)

\* A live QoS 1 copy waits in heldLive behind an unconsumed retained row while
\* a second overlapping SUBSCRIBE has already committed after a RETAIN=1 QoS 0.
NoOverlappingSubscribeWithRetain0Witness ==
    ~(heldLive # <<>> /\ retainedQos = 0 /\ routeRev >= 2 /\ inMem # {})

\* A live QoS 1 copy held in heldLive fills global MemoryRoom while a retained
\* row is still waiting to be consumed via ConsumeDelivery.
NoHeldFillsRoomWhileRowWaitsWitness ==
    ~(room = RoomLimit /\ heldLive # <<>> /\ inMem # {})

\* A live QoS 1 copy stamped from SUBSCRIBE #1 flushes while SUBSCRIBE #2's
\* replay_stream is still open.
NoLiveFlushesWhileLaterStreamOpenWitness ==
    ~(DOMAIN streams # {} /\ \E i \in 1..Len(handoff) : handoff[i].kind = "live")

\* A stale WorkPage scan completes after SUBSCRIBE committed.
NoStaleScanOverlapWitness ==
    ~(scan.busy /\ scan.snapRev < liveMark)

\* A row expires while inMem so ConsumeDelivery hits PreconditionFailed.
NoExpiredRowInMemWitness ==
    ~(\E r \in inMem : rows[r].state = "gone")
=============================================================================
