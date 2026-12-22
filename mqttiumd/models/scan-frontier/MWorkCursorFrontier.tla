----------------------- MODULE MWorkCursorFrontier -----------------------
(***************************************************************************)
(* Specification model of commit-order work-page pagination using          *)
(* WorkCursor = (order_rev, pub) for one subscriber session (records 0032, *)
(* 0051, and 0079).                                                        *)
(*                                                                         *)
(* Models:                                                                 *)
(* - store read_work scanning obligations_by_target_order in (order_rev,   *)
(*   pub) order, computing active replay frontier F in the same read,      *)
(*   filtering o.order_rev <= F, and returning (items, next, frontier);    *)
(* - plan_work_page strict-order and cursor-progress validation using      *)
(*   WorkCursor for every session (including non-replay sessions where a   *)
(*   control-lane will and an ordinary-lane publish invert pub vs rev);    *)
(* - the four publication-id comparisons that stay by id (mark_dirty_from, *)
(*   DirtyDuringLoad::Pubs, pending_non_inline_pubs > high.pub, and        *)
(*   advance_known_through guard), verified alongside unconditional        *)
(*   DirtyDuringLoad::Any / cursor clears on will, replay, and frontier    *)
(*   changes;                                                              *)
(* - FinishDelivery invalidation by WorkCursor so a finished delivery      *)
(*   cannot be resurrected by an in-flight read;                           *)
(* - connection disconnect and rebind preserving unfinished discovery.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Page,               \* Max rows returned per WorkPage (1 or 2)
    AllowWill,          \* BOOLEAN: control-lane will with lower pub committing at higher rev
    AllowReplay,        \* BOOLEAN: paged SUBSCRIBE stream + ReplayPage at streamCutoff
    AllowDisconnect,    \* BOOLEAN: disconnect/rebind during pagination
    AllowFinish,        \* BOOLEAN: finish loaded delivery during in-flight scan
    Mutation            \* "none", "validate-by-delivery-id", "read-ignores-frontier",
                        \* "frontier-clear-no-rescan", "advance-under-pending",
                        \* "finish-by-delivery-id"

Mutations == {
    "none",
    "validate-by-delivery-id",
    "read-ignores-frontier",
    "frontier-clear-no-rescan",
    "advance-under-pending",
    "finish-by-delivery-id"
}

\* Slots represent distinct obligations:
\*   1 = control-lane will
\*   2 = ordinary live publish A
\*   3 = ordinary live publish B
\*   4 = paged retained replay copy (order_rev = streamCutoff)
\* Publication ids are allocated monotonically from nextPub at submission time.
Slots == 1..4

NoneCursor == [rev |-> 0, pub |-> 0]
IsNone(c) == c.rev = 0 /\ c.pub = 0

CursorLt(a, b) == (a.rev < b.rev) \/ (a.rev = b.rev /\ a.pub < b.pub)
CursorLe(a, b) == (a = b) \/ CursorLt(a, b)
CursorGt(a, b) == CursorLt(b, a)
MaxCursor(a, b) == IF CursorLe(b, a) THEN a ELSE b

CursorOf(s, revMap, pubMap) == [rev |-> revMap[s], pub |-> pubMap[s]]

SmallestPage(S, revMap, pubMap) ==
    IF Cardinality(S) <= Page THEN S
    ELSE CHOOSE T \in SUBSET S :
        /\ Cardinality(T) = Page
        /\ \A x \in T, y \in (S \ T) :
            CursorLt(CursorOf(x, revMap, pubMap), CursorOf(y, revMap, pubMap))

MaxSlotByCursor(S, revMap, pubMap) ==
    CHOOSE x \in S : \A y \in S :
        CursorLe(CursorOf(y, revMap, pubMap), CursorOf(x, revMap, pubMap))

MinSlotByCursor(S, revMap, pubMap) ==
    CHOOSE x \in S : \A y \in S :
        CursorLe(CursorOf(x, revMap, pubMap), CursorOf(y, revMap, pubMap))

VARIABLES
    rev,                \* Monotonic store commit revision
    nextPub,            \* Monotonic Owner PublicationSeq allocator
    pubId,              \* [Slots -> Nat] allocated PublicationId (0 before allocation)
    submitted,          \* SUBSET {1, 2, 3} submitted to store
    committed,          \* SUBSET Slots committed in store
    commitRev,          \* [Slots -> Nat] durable order_rev assigned in store
    notified,           \* SUBSET {1, 2, 3} whose store commit reached Owner
    willPending,        \* Control-lane will admission in flight
    streamStarted,      \* Paged SUBSCRIBE committed
    streamActive,       \* Replay stream currently active in store
    streamCutoff,       \* Durable stream cutoff_rev (0 when inactive)
    replayCommitted,    \* ReplayPage committed slot 4
    loaded,             \* SUBSET Slots loaded into Owner
    finished,           \* SUBSET Slots finished and deleted
    connected,          \* Session connected
    owed,               \* Session-level discovery debt across disconnect
    rescanNeeded,       \* Connection rescan_needed flag
    after,              \* Connection WorkCursor page cursor
    knownThrough,       \* Connection WorkCursor known_through high-water mark
    dirtyAny,           \* DirtyDuringLoad::Any
    dirtyPubs,          \* DirtyDuringLoad::Pubs (set of PublicationIds)
    loading,            \* LoadWork in flight
    readAfter,          \* WorkCursor sent with in-flight LoadWork
    readInvalidated,    \* In-flight LoadWork invalidated by FinishDelivery
    pageReady,          \* Store produced WorkPage reply
    pageItems,          \* SUBSET Slots in WorkPage reply
    pageNext,           \* WorkCursor next in WorkPage reply
    pageFrontier,       \* Frontier F computed by store inside read_work (0 = none)
    pageFatal,          \* Safety latch: plan_work_page rejected non-monotone page
    didDisconnect

vars == <<
    rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
    streamStarted, streamActive, streamCutoff, replayCommitted,
    loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
    dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
    pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect
>>

PendingLive == (submitted \cap {2, 3}) \ notified

\* Session order_by_rev stays true while a stream is active or any replay copy is unfinished.
OrderByRev == streamActive \/ (4 \in (committed \ finished))

Init ==
    /\ Mutation \in Mutations
    /\ Page \in {1, 2}
    /\ rev = 0
    /\ nextPub = 1
    /\ pubId = [s \in Slots |-> 0]
    /\ submitted = {}
    /\ committed = {}
    /\ commitRev = [s \in Slots |-> 0]
    /\ notified = {}
    /\ willPending = FALSE
    /\ streamStarted = FALSE
    /\ streamActive = FALSE
    /\ streamCutoff = 0
    /\ replayCommitted = FALSE
    /\ loaded = {}
    /\ finished = {}
    /\ connected = TRUE
    /\ owed = FALSE
    /\ rescanNeeded = FALSE
    /\ after = NoneCursor
    /\ knownThrough = NoneCursor
    /\ dirtyAny = FALSE
    /\ dirtyPubs = {}
    /\ loading = FALSE
    /\ readAfter = NoneCursor
    /\ readInvalidated = FALSE
    /\ pageReady = FALSE
    /\ pageItems = {}
    /\ pageNext = NoneCursor
    /\ pageFrontier = 0
    /\ pageFatal = FALSE
    /\ didDisconnect = FALSE

\* 1. Admit control-lane Will (allocates next monotonic PublicationId).
AdmitWill ==
    /\ AllowWill /\ 1 \notin submitted
    /\ submitted' = submitted \cup {1}
    /\ pubId' = [pubId EXCEPT ![1] = nextPub]
    /\ nextPub' = nextPub + 1
    /\ willPending' = TRUE
    /\ UNCHANGED <<rev, committed, commitRev, notified,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                   dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                   pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 2. Admit next ordinary non-inline live publish (slot 2 then slot 3).
AdmitLive ==
    \E s \in {2, 3} :
        /\ s \notin submitted
        /\ (s = 2 \/ 2 \in submitted)
        /\ submitted' = submitted \cup {s}
        /\ pubId' = [pubId EXCEPT ![s] = nextPub]
        /\ nextPub' = nextPub + 1
        /\ UNCHANGED <<rev, committed, commitRev, notified, willPending,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                       dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                       pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 3. Store commits one submitted live or will admission (control-lane will may
\*    commit after a later-allocated ordinary-lane live publish, inverting pub vs rev).
StoreCommit ==
    \E s \in (submitted \ committed) :
        /\ LET r == rev + 1
           IN /\ rev' = r
              /\ committed' = committed \cup {s}
              /\ commitRev' = [commitRev EXCEPT ![s] = r]
              /\ UNCHANGED <<nextPub, pubId, submitted, notified, willPending,
                             streamStarted, streamActive, streamCutoff, replayCommitted,
                             loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                             dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                             pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 4. Owner applies ordinary live commit using mark_dirty_from(pub) (stays by id).
ApplyLiveCommit ==
    \E s \in ((submitted \cap {2, 3} \cap committed) \ notified) :
        /\ notified' = notified \cup {s}
        /\ rescanNeeded' = IF connected THEN TRUE ELSE rescanNeeded
        /\ owed' = IF connected THEN owed ELSE TRUE
        /\ dirtyPubs' = IF loading THEN dirtyPubs \cup {pubId[s]} ELSE dirtyPubs
        \* Stay-by-id mark_dirty_from(pub): clears after/knownThrough if cursor.pub >= pub.
        /\ after' = IF ~IsNone(after) /\ after.pub >= pubId[s] THEN NoneCursor ELSE after
        /\ knownThrough' = IF ~IsNone(knownThrough) /\ knownThrough.pub >= pubId[s]
                           THEN NoneCursor ELSE knownThrough
        /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, willPending,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       loaded, finished, connected, dirtyAny,
                       loading, readAfter, readInvalidated,
                       pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 5. Owner applies control-lane Will commit: unconditional mark_dirty(Any) & cursor clear.
ApplyWillCommit ==
    /\ 1 \in (committed \ notified)
    /\ notified' = notified \cup {1}
    /\ willPending' = FALSE
    /\ rescanNeeded' = IF connected THEN TRUE ELSE rescanNeeded
    /\ owed' = IF connected THEN owed ELSE TRUE
    /\ dirtyAny' = IF loading THEN TRUE ELSE dirtyAny
    /\ after' = NoneCursor
    /\ knownThrough' = NoneCursor
    /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, connected, dirtyPubs,
                   loading, readAfter, readInvalidated,
                   pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 6. Paged SUBSCRIBE commits: sets active stream with cutoff = r and clears cursors.
SubscribePaged ==
    /\ AllowReplay /\ ~streamStarted
    /\ LET r == rev + 1
       IN /\ rev' = r
          /\ streamStarted' = TRUE
          /\ streamActive' = TRUE
          /\ streamCutoff' = r
          /\ rescanNeeded' = IF connected THEN TRUE ELSE rescanNeeded
          /\ owed' = IF connected THEN owed ELSE TRUE
          /\ dirtyAny' = IF loading THEN TRUE ELSE dirtyAny
          /\ after' = NoneCursor
          /\ knownThrough' = NoneCursor
          /\ UNCHANGED <<nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                         replayCommitted, loaded, finished, connected, dirtyPubs,
                         loading, readAfter, readInvalidated,
                         pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 7. ReplayPage commits slot 4 (fresh PublicationId, order_rev = streamCutoff <= later live rev).
CommitReplayPage ==
    /\ AllowReplay /\ streamActive /\ ~replayCommitted
    /\ LET r == rev + 1
       IN /\ rev' = r
          /\ pubId' = [pubId EXCEPT ![4] = nextPub]
          /\ nextPub' = nextPub + 1
          /\ committed' = committed \cup {4}
          /\ commitRev' = [commitRev EXCEPT ![4] = streamCutoff]
          /\ replayCommitted' = TRUE
          /\ rescanNeeded' = IF connected THEN TRUE ELSE rescanNeeded
          /\ owed' = IF connected THEN owed ELSE TRUE
          /\ dirtyAny' = IF loading THEN TRUE ELSE dirtyAny
          /\ after' = NoneCursor
          /\ knownThrough' = NoneCursor
          /\ UNCHANGED <<submitted, notified, willPending,
                         streamStarted, streamActive, streamCutoff,
                         loaded, finished, connected, dirtyPubs,
                         loading, readAfter, readInvalidated,
                         pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 8. Replay stream exhausts: clears frontier F so live rows > cutoff become visible.
\*    Mutant "frontier-clear-no-rescan" clears streamActive without marking rescan/dirty.
StreamExhaust ==
    /\ AllowReplay /\ streamActive /\ replayCommitted
    /\ streamActive' = FALSE
    /\ streamCutoff' = 0
    /\ IF Mutation = "frontier-clear-no-rescan"
       THEN UNCHANGED <<rescanNeeded, owed, dirtyAny, after, knownThrough>>
       ELSE /\ rescanNeeded' = IF connected THEN TRUE ELSE rescanNeeded
            /\ owed' = IF connected THEN owed ELSE TRUE
            /\ dirtyAny' = IF loading THEN TRUE ELSE dirtyAny
            /\ after' = NoneCursor
            /\ knownThrough' = NoneCursor
    /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                   streamStarted, replayCommitted, loaded, finished, connected, dirtyPubs,
                   loading, readAfter, readInvalidated,
                   pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 9. Owner starts a LoadWork scan from after (if set) else knownThrough.
BeginScan ==
    /\ connected /\ ~loading
    /\ (rescanNeeded \/ ~IsNone(after))
    /\ LET cur == IF ~IsNone(after) THEN after ELSE knownThrough
       IN /\ loading' = TRUE
          /\ readAfter' = cur
          /\ readInvalidated' = FALSE
          /\ pageReady' = FALSE
          /\ pageItems' = {}
          /\ pageNext' = NoneCursor
          /\ pageFrontier' = 0
          /\ rescanNeeded' = FALSE
          /\ dirtyAny' = FALSE
          /\ dirtyPubs' = {}
          /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                         streamStarted, streamActive, streamCutoff, replayCommitted,
                         loaded, finished, connected, owed, after, knownThrough,
                         pageFatal, didDisconnect>>

\* 10. Store executes read_work in (order_rev, pub) order, computing frontier F
\*     inside the same read and filtering order_rev <= F when F > 0.
\*     Mutant "read-ignores-frontier" omits the store-computed frontier filter.
StoreSnapshot ==
    /\ loading /\ ~pageReady
    /\ LET F == IF streamActive /\ Mutation # "read-ignores-frontier"
                THEN streamCutoff ELSE 0
           avail == {s \in (committed \ finished) :
                       /\ (F = 0 \/ commitRev[s] <= F)
                       /\ CursorGt(CursorOf(s, commitRev, pubId), readAfter)}
           items == SmallestPage(avail, commitRev, pubId)
           hasMore == Cardinality(avail) > Page
           nxt == IF hasMore THEN CursorOf(MaxSlotByCursor(items, commitRev, pubId), commitRev, pubId)
                  ELSE NoneCursor
       IN /\ pageReady' = TRUE
          /\ pageItems' = items
          /\ pageNext' = nxt
          /\ pageFrontier' = F
          /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                         streamStarted, streamActive, streamCutoff, replayCommitted,
                         loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                         dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                         pageFatal, didDisconnect>>

\* 11. Owner validates (plan_work_page) and applies WorkPage completion.
CompletePage ==
    /\ loading /\ pageReady
    /\ LET discard == readInvalidated
           \* plan_work_page checks: repaired checks WorkCursor; mutant checks pub only.
           badOrder ==
               IF discard THEN FALSE
               ELSE IF Mutation = "validate-by-delivery-id"
               THEN \/ (\E x, y \in pageItems :
                            CursorLt(CursorOf(x, commitRev, pubId), CursorOf(y, commitRev, pubId))
                            /\ pubId[x] >= pubId[y])
                    \/ (~IsNone(readAfter) /\ pageItems # {}
                        /\ pubId[MinSlotByCursor(pageItems, commitRev, pubId)] <= readAfter.pub)
               ELSE \/ (\E x, y \in pageItems :
                            x # y /\ CursorOf(x, commitRev, pubId) = CursorOf(y, commitRev, pubId))
                    \/ (~IsNone(readAfter) /\ pageItems # {}
                        /\ ~CursorGt(CursorOf(MinSlotByCursor(pageItems, commitRev, pubId), commitRev, pubId), readAfter))
           added == IF discard \/ badOrder THEN {} ELSE pageItems
           high == IF ~IsNone(pageNext) THEN pageNext
                   ELSE IF pageItems # {} THEN CursorOf(MaxSlotByCursor(pageItems, commitRev, pubId), commitRev, pubId)
                   ELSE NoneCursor
           \* Guard for advance_known_through: no pending lower pub, no pending will,
           \* order_by_rev is false, and page not frontier-truncated.
           canAdvance ==
               IF Mutation = "advance-under-pending"
               THEN ~IsNone(high)
               ELSE /\ ~IsNone(high)
                    /\ ~willPending
                    /\ ~OrderByRev
                    /\ pageFrontier = 0
                    /\ \A q \in PendingLive : pubId[q] > high.pub
           itemPubs == {pubId[s] : s \in pageItems}
           \* Stay-by-id DirtyDuringLoad::Pubs check (with dirtyAny for non-live events).
           missedNext ==
               dirtyAny \/ (\E p \in dirtyPubs : p <= pageNext.pub /\ p \notin itemPubs)
           missedHigh ==
               dirtyAny \/ (~IsNone(high) /\ \E p \in dirtyPubs : p <= high.pub /\ p \notin itemPubs)
           hasAboveHigh ==
               dirtyAny
               \/ (IsNone(high) /\ dirtyPubs # {})
               \/ (~IsNone(high) /\ \E p \in dirtyPubs : p > high.pub)
       IN /\ pageFatal' = (pageFatal \/ badOrder)
          /\ loaded' = loaded \cup added
          /\ loading' = FALSE
          /\ readAfter' = NoneCursor
          /\ readInvalidated' = FALSE
          /\ pageReady' = FALSE
          /\ pageItems' = {}
          /\ pageNext' = NoneCursor
          /\ pageFrontier' = 0
          /\ dirtyAny' = FALSE
          /\ dirtyPubs' = {}
          /\ IF discard \/ badOrder THEN
                /\ rescanNeeded' = TRUE
                /\ after' = NoneCursor
                /\ knownThrough' = knownThrough
             ELSE IF ~IsNone(pageNext) THEN
                IF missedNext THEN
                    /\ rescanNeeded' = TRUE
                    /\ after' = NoneCursor
                    /\ knownThrough' = knownThrough
                ELSE
                    /\ rescanNeeded' = FALSE
                    /\ after' = pageNext
                    /\ knownThrough' = IF canAdvance THEN MaxCursor(knownThrough, pageNext)
                                       ELSE knownThrough
             ELSE \* Terminal page (pageNext = NoneCursor)
                IF missedHigh THEN
                    /\ rescanNeeded' = TRUE
                    /\ after' = NoneCursor
                    /\ knownThrough' = knownThrough
                ELSE IF hasAboveHigh THEN
                    /\ rescanNeeded' = TRUE
                    /\ after' = NoneCursor
                    /\ knownThrough' = IF canAdvance THEN MaxCursor(knownThrough, high)
                                       ELSE knownThrough
                ELSE
                    /\ rescanNeeded' = FALSE
                    /\ after' = NoneCursor
                    /\ knownThrough' = IF canAdvance THEN MaxCursor(knownThrough, high)
                                       ELSE knownThrough
          /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                         streamStarted, streamActive, streamCutoff, replayCommitted,
                         finished, connected, owed, didDisconnect>>

\* 12. Finish a loaded delivery: invalidates any in-flight scan whose readAfter <= d (WorkCursor).
\*     Mutant "finish-by-delivery-id" compares pub only instead of WorkCursor.
FinishDelivery ==
    /\ AllowFinish
    /\ \E s \in loaded :
        /\ loaded' = loaded \ {s}
        /\ finished' = finished \cup {s}
        /\ LET mayContain ==
                   IF IsNone(readAfter) THEN TRUE
                   ELSE IF Mutation = "finish-by-delivery-id"
                        THEN readAfter.pub <= pubId[s]
                        ELSE CursorLe(readAfter, CursorOf(s, commitRev, pubId))
           IN IF loading /\ mayContain
              THEN /\ readInvalidated' = TRUE
                   /\ after' = NoneCursor
              ELSE UNCHANGED <<readInvalidated, after>>
        /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       connected, owed, rescanNeeded, knownThrough, dirtyAny, dirtyPubs,
                       loading, readAfter, pageReady, pageItems, pageNext, pageFrontier,
                       pageFatal, didDisconnect>>

\* 13. Disconnect preserves unfinished discovery in session-level owed flag.
Disconnect ==
    /\ AllowDisconnect /\ connected /\ ~didDisconnect
    /\ (submitted # {} \/ streamStarted)
    /\ connected' = FALSE
    /\ didDisconnect' = TRUE
    /\ owed' = (owed \/ rescanNeeded \/ ~IsNone(after) \/ loading \/ dirtyAny \/ dirtyPubs # {})
    /\ rescanNeeded' = FALSE
    /\ after' = NoneCursor
    /\ knownThrough' = NoneCursor
    /\ loading' = FALSE
    /\ readAfter' = NoneCursor
    /\ readInvalidated' = FALSE
    /\ pageReady' = FALSE
    /\ pageItems' = {}
    /\ pageNext' = NoneCursor
    /\ pageFrontier' = 0
    /\ dirtyAny' = FALSE
    /\ dirtyPubs' = {}
    /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, pageFatal>>

\* 14. Rebind hands owed discovery back to the new connection.
Rebind ==
    /\ AllowDisconnect /\ ~connected
    /\ connected' = TRUE
    /\ rescanNeeded' = owed
    /\ owed' = FALSE
    /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified, willPending,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, after, knownThrough, dirtyAny, dirtyPubs,
                   loading, readAfter, readInvalidated, pageReady, pageItems,
                   pageNext, pageFrontier, pageFatal, didDisconnect>>

Terminal ==
    /\ connected
    /\ 2 \in submitted /\ 3 \in submitted
    /\ (~AllowWill \/ 1 \in submitted)
    /\ (submitted \subseteq notified)
    /\ ~willPending
    /\ (~AllowReplay \/ (streamStarted /\ replayCommitted /\ ~streamActive))
    /\ ~loading
    /\ ~rescanNeeded
    /\ IsNone(after)

Done ==
    /\ Terminal
    /\ UNCHANGED vars

Next ==
    \/ AdmitWill
    \/ AdmitLive
    \/ StoreCommit
    \/ ApplyLiveCommit
    \/ ApplyWillCommit
    \/ SubscribePaged
    \/ CommitReplayPage
    \/ StreamExhaust
    \/ BeginScan
    \/ StoreSnapshot
    \/ CompletePage
    \/ FinishDelivery
    \/ Disconnect
    \/ Rebind
    \/ Done

Spec == Init /\ [][Next]_vars

\* =========================================================================
\* Safety invariants
\* =========================================================================

TypeOK ==
    /\ rev \in 0..10
    /\ nextPub \in 1..5
    /\ pubId \in [Slots -> 0..4]
    /\ submitted \subseteq {1, 2, 3}
    /\ committed \subseteq Slots
    /\ notified \subseteq {1, 2, 3}
    /\ loaded \subseteq Slots /\ finished \subseteq Slots
    /\ pageFatal \in BOOLEAN

\* plan_work_page never hits fatal non-monotone order rejection.
NoFatalPageOrder == ~pageFatal

\* While a replay stream is active, no post-cutoff live obligation is exposed.
RespectsFrontier ==
    streamActive => \A s \in loaded : commitRev[s] <= streamCutoff

\* A finished delivery is never resurrected by an in-flight read completion.
NoResurrectedFinished ==
    loaded \cap finished = {}

\* Every committed and notified obligation (not yet loaded/finished) lies
\* strictly above knownThrough in WorkCursor order when no stream frontier hides it.
KnownThroughSound ==
    (~streamActive) =>
        /\ \A s \in (committed \ (loaded \cup finished)) :
            (s \in (submitted \ notified))
            \/ IsNone(knownThrough)
            \/ CursorLt(knownThrough, CursorOf(s, commitRev, pubId))
        /\ \A q \in PendingLive :
            IsNone(knownThrough) \/ knownThrough.pub < pubId[q]

\* Once quiescent, every committed obligation has been loaded or finished.
NoInvisibleObligation ==
    Terminal => (committed \subseteq (loaded \cup finished))

=============================================================================
