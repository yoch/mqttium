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
(*   advance_known_through guard), for ordinary publishes and for a Will   *)
(*   alike: its commit marks from its publication, though a publish of a   *)
(*   greater identity may have committed before it. Replay and frontier    *)
(*   changes clear the cursors whatever they are (DirtyDuringLoad::Any);   *)
(* - FinishDelivery invalidation, so a finished delivery cannot be         *)
(*   resurrected by an in-flight read: a finish spares the read only when  *)
(*   WorkCursor and pub both put the row before its cursor;                *)
(* - inline claims, in the owner's memory before their commit, ordered     *)
(*   there by (greatest order_rev held or read, pub), below their key;     *)
(* - connection disconnect and rebind preserving unfinished discovery.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Page,               \* Max rows returned per WorkPage (1 or 2)
    AllowWill,          \* BOOLEAN: control-lane will with lower pub committing at higher rev
    AllowReplay,        \* BOOLEAN: paged SUBSCRIBE stream + ReplayPage at streamCutoff
    AllowDisconnect,    \* BOOLEAN: disconnect/rebind during pagination
    AllowFinish,        \* BOOLEAN: finish loaded delivery during in-flight scan
    AllowInline,        \* BOOLEAN: live publishes may be claimed inline (a third one is added)
    Mutation            \* "none", "validate-by-delivery-id", "read-ignores-frontier",
                        \* "frontier-clear-no-rescan", "advance-under-pending",
                        \* "finish-by-delivery-id", "finish-by-key",
                        \* "will-commit-marks-nothing", "will-not-pending"

Mutations == {
    "none",
    "validate-by-delivery-id",
    "read-ignores-frontier",
    "frontier-clear-no-rescan",
    "advance-under-pending",
    "finish-by-delivery-id",
    "finish-by-key",
    "will-commit-marks-nothing",
    "will-not-pending"
}

\* Slots represent distinct obligations:
\*   1 = control-lane will
\*   2 = ordinary live publish A
\*   3 = ordinary live publish B
\*   4 = paged retained replay copy (order_rev = streamCutoff)
\*   5 = ordinary live publish C (with AllowInline only)
\* Publication ids are allocated monotonically from nextPub at submission time.
Slots == 1..5
LiveSlots == IF AllowInline THEN {2, 3, 5} ELSE {2, 3}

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
    submitted,          \* SUBSET {1, 2, 3, 5} submitted to store
    committed,          \* SUBSET Slots committed in store
    commitRev,          \* [Slots -> Nat] durable order_rev assigned in store
    notified,           \* SUBSET {1, 2, 3, 5} whose store commit reached Owner
    streamStarted,      \* Paged SUBSCRIBE committed
    streamActive,       \* Replay stream currently active in store
    streamCutoff,       \* Durable stream cutoff_rev (0 when inactive)
    replayCommitted,    \* ReplayPage committed slot 4
    claims,             \* SUBSET LiveSlots claimed inline
    place,              \* [Slots -> order_rev an inline claim takes when planned]
    newest,             \* Newest order_rev the owner has read (0 without AllowInline)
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
    rev, nextPub, pubId, submitted, committed, commitRev, notified,
    streamStarted, streamActive, streamCutoff, replayCommitted,
    claims, place, newest,
    loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
    dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
    pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect
>>

\* Publications stored for the session whose commit the owner does not know: the
\* ordinary publishes and the Will. An inline claim is not one of them: its row
\* is in memory.
PendingStored == (submitted \ notified) \ claims

\* The key by which the owner orders a row of its memory.
OwnKey(s) == IF s \in claims THEN [rev |-> place[s], pub |-> pubId[s]]
             ELSE CursorOf(s, commitRev, pubId)

MaxRev(S) == CHOOSE r \in S : \A x \in S : x <= r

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
    /\ streamStarted = FALSE
    /\ streamActive = FALSE
    /\ streamCutoff = 0
    /\ replayCommitted = FALSE
    /\ claims = {}
    /\ place = [s \in Slots |-> 0]
    /\ newest = 0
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
    /\ UNCHANGED <<claims, place, newest, rev, committed, commitRev, notified,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                   dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                   pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 2. Admit next ordinary non-inline live publish (slot 2, 3, then 5).
AdmitLive ==
    \E s \in LiveSlots \ submitted :
        /\ \A x \in LiveSlots \ submitted : s <= x
        /\ submitted' = submitted \cup {s}
        /\ pubId' = [pubId EXCEPT ![s] = nextPub]
        /\ nextPub' = nextPub + 1
        /\ UNCHANGED <<claims, place, newest, rev, committed, commitRev, notified,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                       dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                       pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 2b. A caught-up session claims the next live publish inline: its row is in
\*     memory at once, at the newest order_rev the owner has read, or at the
\*     greatest it still holds: both must do. No read is in flight or owed, and
\*     every publication stored for the session before it is answered.
AdmitInline ==
    /\ AllowInline /\ connected /\ ~loading /\ ~rescanNeeded /\ IsNone(after)
    /\ PendingStored = {} /\ ~streamActive
    /\ \E s \in LiveSlots \ submitted :
        /\ \A x \in LiveSlots \ submitted : s <= x
        /\ submitted' = submitted \cup {s}
        /\ pubId' = [pubId EXCEPT ![s] = nextPub]
        /\ nextPub' = nextPub + 1
        /\ claims' = claims \cup {s}
        /\ loaded' = loaded \cup {s}
        /\ \E r \in {newest, MaxRev({0} \cup {OwnKey(x).rev : x \in loaded})} :
              place' = [place EXCEPT ![s] = r]
        /\ UNCHANGED <<rev, committed, commitRev, notified,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       newest, finished, connected, owed, rescanNeeded, after, knownThrough,
                       dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                       pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 3. Store commits one submitted live or will admission (control-lane will may
\*    commit after a later-allocated ordinary-lane live publish, inverting pub vs rev).
\*    Nothing planned after an inline claim commits before it.
StoreCommit ==
    \E s \in (submitted \ committed) :
        /\ \A c \in claims \ committed : pubId[s] <= pubId[c]
        /\ LET r == rev + 1
           IN /\ rev' = r
              /\ committed' = committed \cup {s}
              /\ commitRev' = [commitRev EXCEPT ![s] = r]
              /\ UNCHANGED <<claims, place, newest, nextPub, pubId, submitted, notified,
                             streamStarted, streamActive, streamCutoff, replayCommitted,
                             loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                             dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                             pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* The commit of publication s, stored for the session, is known: the session
\* owes a scan from it (mark_dirty_from, by publication).
MarkFrom(s) ==
    /\ rescanNeeded' = IF connected THEN TRUE ELSE rescanNeeded
    /\ owed' = IF connected THEN owed ELSE TRUE
    /\ dirtyPubs' = IF loading THEN dirtyPubs \cup {pubId[s]} ELSE dirtyPubs
    \* Clears after/knownThrough if cursor.pub >= pub.
    /\ after' = IF ~IsNone(after) /\ after.pub >= pubId[s] THEN NoneCursor ELSE after
    /\ knownThrough' = IF ~IsNone(knownThrough) /\ knownThrough.pub >= pubId[s]
                       THEN NoneCursor ELSE knownThrough

\* 4. Owner applies the commit of an ordinary publish.
ApplyLiveCommit ==
    \E s \in (((submitted \cap LiveSlots \cap committed) \ notified) \ claims) :
        /\ notified' = notified \cup {s}
        /\ MarkFrom(s)
        /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       loaded, finished, connected, dirtyAny,
                       loading, readAfter, readInvalidated,
                       pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 4b. The commit of an inline claim is known, from its answer or from a
\*     receipt: the row is in memory, nothing is owed.
AnswerClaim ==
    \E s \in ((claims \cap committed) \ notified) :
        /\ notified' = notified \cup {s}
        /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev,
                       streamStarted, streamActive, streamCutoff, replayCommitted,
                       claims, place, newest,
                       loaded, finished, connected, owed, rescanNeeded, after, knownThrough,
                       dirtyAny, dirtyPubs, loading, readAfter, readInvalidated,
                       pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 5. Owner applies the commit of the Will, as that of any other publication
\*    stored for the session. Its publication may be lower than that of a row
\*    read already, which committed before it: the cursors are then cleared; or
\*    greater than that of every row read, and they stand.
ApplyWillCommit ==
    /\ 1 \in (committed \ notified)
    /\ notified' = notified \cup {1}
    /\ IF Mutation = "will-commit-marks-nothing"
       THEN UNCHANGED <<rescanNeeded, owed, dirtyPubs, after, knownThrough>>
       ELSE MarkFrom(1)
    /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, connected, dirtyAny,
                   loading, readAfter, readInvalidated,
                   pageReady, pageItems, pageNext, pageFrontier, pageFatal, didDisconnect>>

\* 6. Paged SUBSCRIBE commits: sets active stream with cutoff = r and clears cursors.
SubscribePaged ==
    /\ AllowReplay /\ ~streamStarted
    /\ claims \subseteq committed    \* first in, first out behind the claims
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
          /\ UNCHANGED <<claims, place, newest, nextPub, pubId, submitted, committed, commitRev, notified,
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
          /\ UNCHANGED <<claims, place, newest, submitted, notified,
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
    /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev, notified,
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
          /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev, notified,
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
          /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev, notified,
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
           \* Guard for advance_known_through: no publication pending below the
           \* page's last one, a Will included; no active stream (no page can still
           \* commit a copy at a lower order_rev); page not frontier-truncated.
           canAdvance ==
               IF Mutation = "advance-under-pending"
               THEN ~IsNone(high)
               ELSE /\ ~IsNone(high)
                    /\ ~streamActive
                    /\ pageFrontier = 0
                    /\ \A q \in PendingStored :
                           \/ pubId[q] > high.pub
                           \/ Mutation = "will-not-pending" /\ q = 1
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
       \* The cursor may also stay for a reason outside the model (inline claims
       \* off, a SUBSCRIBE of another session in flight): both ways must do.
       IN \E advance \in (IF canAdvance THEN BOOLEAN ELSE {FALSE}) :
          /\ pageFatal' = (pageFatal \/ badOrder)
          /\ loaded' = loaded \cup added
          /\ newest' = IF AllowInline
                       THEN MaxRev({newest} \cup {commitRev[x] : x \in added}) ELSE newest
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
                    /\ knownThrough' = IF advance THEN MaxCursor(knownThrough, pageNext)
                                       ELSE knownThrough
             ELSE \* Terminal page (pageNext = NoneCursor)
                IF missedHigh THEN
                    /\ rescanNeeded' = TRUE
                    /\ after' = NoneCursor
                    /\ knownThrough' = knownThrough
                ELSE IF hasAboveHigh THEN
                    /\ rescanNeeded' = TRUE
                    /\ after' = NoneCursor
                    /\ knownThrough' = IF advance THEN MaxCursor(knownThrough, high)
                                       ELSE knownThrough
                ELSE
                    /\ rescanNeeded' = FALSE
                    /\ after' = NoneCursor
                    /\ knownThrough' = IF advance THEN MaxCursor(knownThrough, high)
                                       ELSE knownThrough
          /\ UNCHANGED <<rev, nextPub, pubId, submitted, committed, commitRev, notified,
                         streamStarted, streamActive, streamCutoff, replayCommitted,
                         claims, place, finished, connected, owed, didDisconnect>>

\* 12. Finish a loaded delivery: invalidates an in-flight scan unless its key and
\*     its pub both put it before readAfter. The pub is exact for an inline claim,
\*     whose key is not known: nothing planned after it commits before it. The key
\*     is exact for every other row. Mutants "finish-by-delivery-id" and
\*     "finish-by-key" compare one of the two only.
FinishDelivery ==
    /\ AllowFinish
    /\ \E s \in loaded :
        /\ s \in claims => s \in notified
        /\ loaded' = loaded \ {s}
        /\ finished' = finished \cup {s}
        /\ LET mayContain ==
                   IF IsNone(readAfter) THEN TRUE
                   ELSE \/ /\ Mutation # "finish-by-key"
                           /\ readAfter.pub <= pubId[s]
                        \/ /\ Mutation # "finish-by-delivery-id"
                           /\ CursorLe(readAfter, OwnKey(s))
           IN IF loading /\ mayContain
              THEN /\ readInvalidated' = TRUE
                   /\ after' = NoneCursor
              ELSE UNCHANGED <<readInvalidated, after>>
        /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev, notified,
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
    /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev, notified,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, pageFatal>>

\* 14. Rebind hands owed discovery back to the new connection.
Rebind ==
    /\ AllowDisconnect /\ ~connected
    /\ connected' = TRUE
    /\ rescanNeeded' = owed
    /\ owed' = FALSE
    /\ UNCHANGED <<claims, place, newest, rev, nextPub, pubId, submitted, committed, commitRev, notified,
                   streamStarted, streamActive, streamCutoff, replayCommitted,
                   loaded, finished, after, knownThrough, dirtyAny, dirtyPubs,
                   loading, readAfter, readInvalidated, pageReady, pageItems,
                   pageNext, pageFrontier, pageFatal, didDisconnect>>

Terminal ==
    /\ connected
    /\ LiveSlots \subseteq submitted
    /\ (~AllowWill \/ 1 \in submitted)
    /\ (submitted \subseteq notified)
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
    \/ AdmitInline
    \/ StoreCommit
    \/ ApplyLiveCommit
    \/ AnswerClaim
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
    /\ submitted \subseteq {1, 2, 3, 5}
    /\ committed \subseteq Slots
    /\ notified \subseteq {1, 2, 3, 5}
    /\ claims \subseteq LiveSlots
    /\ loaded \subseteq Slots /\ finished \subseteq Slots
    /\ pageFatal \in BOOLEAN

\* plan_work_page never hits fatal non-monotone order rejection.
NoFatalPageOrder == ~pageFatal

\* While a replay stream is active, no post-cutoff live obligation is exposed.
RespectsFrontier ==
    streamActive => \A s \in loaded : commitRev[s] <= streamCutoff

\* The place of an inline claim gives, against every row the owner read from the
\* store and holds, the order of the store.
PlaceStands ==
    \A c \in claims \cap loaded \cap committed, x \in (loaded \cap committed) \ claims :
        CursorLt(OwnKey(c), OwnKey(x))
        <=> CursorLt(CursorOf(c, commitRev, pubId), CursorOf(x, commitRev, pubId))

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
        /\ \A q \in PendingStored :
            IsNone(knownThrough) \/ knownThrough.pub < pubId[q]

\* Once quiescent, every committed obligation has been loaded or finished.
NoInvisibleObligation ==
    Terminal => (committed \subseteq (loaded \cup finished))

\* =========================================================================
\* Reach witnesses
\* =========================================================================

\* The commit of a Will leaves the cursor of the rows known in place: its
\* publication is greater than theirs. It is not read yet.
NoWillAboveCursorWitness ==
    ~(/\ 1 \in notified \ (loaded \cup finished)
      /\ connected /\ rescanNeeded /\ ~loading
      /\ ~IsNone(knownThrough))

\* A Will of a lower publication than a row read already commits after it, and
\* is read.
NoCrossedWillWitness ==
    ~(\E s \in LiveSlots \cap loaded :
          /\ 1 \in notified \cap loaded
          /\ pubId[1] < pubId[s] /\ commitRev[s] < commitRev[1])

=============================================================================
