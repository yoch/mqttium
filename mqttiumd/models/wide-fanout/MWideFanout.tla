---------------------------- MODULE MWideFanout ----------------------------
(***************************************************************************)
(* Specification model of wide fan-out admission, compact digest receipts, *)
(* standalone commits, shard dirty-batch barriers, and single queue        *)
(* release (records 0065, 0066, and 0079).                                 *)
(*                                                                         *)
(* Models:                                                                 *)
(* - coordinator planning at most 2 wide admissions in flight concurrently *)
(*   (refusing over-cap candidates whole before mutation), reserving per-  *)
(*   target queue counts (skipping full receivers), disabling inline       *)
(*   claims, installing shard dirty barriers before commit, flushing       *)
(*   ordinary predecessors first, and committing each wide command alone;  *)
(* - store computing a compact target-digest receipt on wide commit and    *)
(*   rejecting duplicate OperationId submissions with mutated targets      *)
(*   (RecipeMismatch) while returning cached facts for identical retries;  *)
(* - refusal unwinding reservations and barriers once, unknown outcomes    *)
(*   holding reservations and barriers until ResolveAndFence settles, and  *)
(*   commit invalidating target leases and scan cursors before releasing   *)
(*   dirty barriers in the same step;                                      *)
(* - expiry and policy purge releasing queued_messages exactly once.       *)
(***************************************************************************)
EXTENDS Naturals, Integers, Sequences, FiniteSets

CONSTANTS
    NWide,          \* number of wide admissions attempted (2 or 3)
    QCap,           \* per-session max_queued_messages (2)
    AllowOrd,       \* BOOLEAN: ordinary predecessor admission before/between wide plans
    AllowUnknown,   \* BOOLEAN: unknown wide replies, ResolveAndFence, duplicate digest checks
    AllowExpiry,    \* BOOLEAN: expiry/purge of an unclaimed wide obligation
    AllowOverCap,   \* BOOLEAN: over-cap wide candidate refused whole before mutation
    Mutation        \* "none", "release-barrier-before-invalidation", "group-wide-with-ord",
                    \* "unwind-barrier-on-unknown", "skip-target-digest-check",
                    \* "double-release-queue"

Mutations == {
    "none",
    "release-barrier-before-invalidation",
    "group-wide-with-ord",
    "unwind-barrier-on-unknown",
    "skip-target-digest-check",
    "double-release-queue"
}

Targets == {1, 2}
WideIds == 1..NWide
Pubs == 0..NWide    \* 0 = ordinary predecessor, 1..NWide = wide admissions
Cap == 2            \* runtime target cap C

Max2(a, b) == IF a > b THEN a ELSE b
MaxSet(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : y <= x

VARIABLES
    \* Coordinator state
    ordState,           \* "idle", "queued", "committed", "done"
    pendingOrd,         \* ordinary predecessor buffered in coordinator batch queue
    wideState,          \* [WideIds -> {"idle", "planned", "submitted", "unknown", "committed", "rejected"}]
    wideTargets,        \* [WideIds -> SUBSET Targets] reserved targets for wide plan w
    wideBarrierHeld,    \* [WideIds -> SUBSET Targets] targets holding barrier for w
    wideResHeld,        \* [WideIds -> SUBSET Targets] targets holding queue reservation for w
    coordQueued,        \* [Targets -> Int] coordinator queued_messages counter
    overCapAttempted,   \* over-cap candidate (> Cap targets) was attempted
    overCapRefused,     \* over-cap candidate was refused whole before mutation
    standaloneBroken,   \* safety latch: wide command grouped with ordinary predecessor

    \* Store state
    storeRev,           \* monotonic store commit revision
    storeObl,           \* [Targets -> SUBSET Pubs] live obligations in store
    storeCommitRev,     \* [Pubs -> Nat] commit revision of each publication
    storeOutcome,       \* [WideIds -> {"none", "committed", "rejected"}]
    storeReceiptTargets,\* [WideIds -> SUBSET Targets] canonical targets hashed in digest receipt
    ordReplyPending,    \* ordinary commit reply waiting for coordinator
    wideReplyPending,   \* [WideIds -> {"none", "committed", "rejected", "unknown"}]
    dupSameDone,        \* identical duplicate OperationId check completed
    dupSameResult,      \* "none" or "committed"
    dupMutDone,         \* mutated-target duplicate OperationId check completed
    dupMutResult,       \* "none", "recipe_mismatch", or "committed"
    didExpire,          \* one unclaimed wide obligation was expired
    expiredBatch,       \* [Targets -> SUBSET WideIds] pending MessagesExpired deliveries

    \* Delivery shard state
    shardBarrier,       \* [Targets -> Nat] active wide dirty barriers on shard
    shardPreDirty,      \* [Targets -> BOOLEAN] pre-commit dirty notice from ordinary work
    shardLeaseElig,     \* [Targets -> BOOLEAN] shard published eligible inline-claim lease
    shardCursor,        \* [Targets -> Nat] shard scan cursor (after / known_through rev)
    shardRescan,        \* [Targets -> BOOLEAN] shard must rescan from start
    shardLoaded,        \* [Targets -> SUBSET Pubs] obligations loaded on shard
    shardDelivered      \* [Targets -> SUBSET Pubs] obligations finished on shard

vars == <<
    ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
    dupMutDone, dupMutResult, didExpire, expiredBatch,
    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
    shardLoaded, shardDelivered
>>

InFlightWide == {w \in WideIds : wideState[w] \in {"planned", "submitted", "unknown"}}

Init ==
    /\ Mutation \in Mutations
    /\ ordState = "idle"
    /\ pendingOrd = FALSE
    /\ wideState = [w \in WideIds |-> "idle"]
    /\ wideTargets = [w \in WideIds |-> {}]
    /\ wideBarrierHeld = [w \in WideIds |-> {}]
    /\ wideResHeld = [w \in WideIds |-> {}]
    /\ coordQueued = [t \in Targets |-> 0]
    /\ overCapAttempted = FALSE
    /\ overCapRefused = FALSE
    /\ standaloneBroken = FALSE
    /\ storeRev = 0
    /\ storeObl = [t \in Targets |-> {}]
    /\ storeCommitRev = [p \in Pubs |-> 0]
    /\ storeOutcome = [w \in WideIds |-> "none"]
    /\ storeReceiptTargets = [w \in WideIds |-> {}]
    /\ ordReplyPending = FALSE
    /\ wideReplyPending = [w \in WideIds |-> "none"]
    /\ dupSameDone = FALSE
    /\ dupSameResult = "none"
    /\ dupMutDone = FALSE
    /\ dupMutResult = "none"
    /\ didExpire = FALSE
    /\ expiredBatch = [t \in Targets |-> {}]
    /\ shardBarrier = [t \in Targets |-> 0]
    /\ shardPreDirty = [t \in Targets |-> FALSE]
    /\ shardLeaseElig = [t \in Targets |-> TRUE]
    /\ shardCursor = [t \in Targets |-> 0]
    /\ shardRescan = [t \in Targets |-> FALSE]
    /\ shardLoaded = [t \in Targets |-> {}]
    /\ shardDelivered = [t \in Targets |-> {}]

-----------------------------------------------------------------------------
\* 1. Coordinator queues an ordinary predecessor publication targeting session 1.
QueueOrd ==
    /\ AllowOrd /\ ordState = "idle"
    /\ coordQueued[1] < QCap
    /\ ordState' = "queued"
    /\ pendingOrd' = TRUE
    /\ coordQueued' = [coordQueued EXCEPT ![1] = @ + 1]
    /\ UNCHANGED << wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 2. Store flushes and commits the ordinary predecessor alone before any wide commit.
StoreCommitOrd ==
    /\ pendingOrd
    /\ LET r == storeRev + 1 IN
       /\ storeRev' = r
       /\ pendingOrd' = FALSE
       /\ ordState' = "committed"
       /\ storeObl' = [storeObl EXCEPT ![1] = @ \cup {0}]
       /\ storeCommitRev' = [storeCommitRev EXCEPT ![0] = r]
       /\ ordReplyPending' = TRUE
    /\ UNCHANGED << wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                    storeOutcome, storeReceiptTargets, wideReplyPending,
                    dupSameDone, dupSameResult, dupMutDone, dupMutResult,
                    didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 3. Coordinator applies ordinary predecessor commit reply and marks shard dirty.
ApplyOrdReply ==
    /\ ordReplyPending
    /\ ordReplyPending' = FALSE
    /\ ordState' = "done"
    /\ shardPreDirty' = [shardPreDirty EXCEPT ![1] = TRUE]
    /\ UNCHANGED << pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    wideReplyPending, dupSameDone, dupSameResult, dupMutDone, dupMutResult,
                    didExpire, expiredBatch,
                    shardBarrier, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 4. Candidate exceeding runtime cap C (3 > Cap) is refused whole before mutation.
AttemptOverCap ==
    /\ AllowOverCap /\ ~overCapAttempted
    /\ LET candidateCount == Cap + 1 IN
       /\ candidateCount > Cap
       /\ overCapAttempted' = TRUE
       /\ overCapRefused' = TRUE
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 5. Coordinator plans next idle wide publication (at most 2 wide plans in flight):
\*    reserves queue counts for non-full targets and installs shard dirty barriers
\*    before wide commit.
PlanWide ==
    /\ Cardinality(InFlightWide) < 2
    /\ \E w \in WideIds :
        /\ wideState[w] = "idle"
        /\ \A prev \in WideIds : prev < w => wideState[prev] # "idle"
        /\ LET ts == {t \in Targets : coordQueued[t] < QCap} IN
           /\ ts # {}
           /\ wideState' = [wideState EXCEPT ![w] = "planned"]
           /\ wideTargets' = [wideTargets EXCEPT ![w] = ts]
           /\ wideBarrierHeld' = [wideBarrierHeld EXCEPT ![w] = ts]
           /\ wideResHeld' = [wideResHeld EXCEPT ![w] = ts]
           /\ coordQueued' = [t \in Targets |->
                                IF t \in ts THEN coordQueued[t] + 1 ELSE coordQueued[t]]
           /\ shardBarrier' = [t \in Targets |->
                                IF t \in ts THEN shardBarrier[t] + 1 ELSE shardBarrier[t]]
    /\ UNCHANGED << ordState, pendingOrd, overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire, expiredBatch,
                    shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 6. Coordinator submits a planned wide command alone after predecessor flush.
\*    Mutant "group-wide-with-ord" submits wide without flushing pendingOrd first.
SubmitWide ==
    \E w \in WideIds :
        /\ wideState[w] = "planned"
        /\ (Mutation = "group-wide-with-ord" \/ ~pendingOrd)
        /\ wideState' = [wideState EXCEPT ![w] = "submitted"]
        /\ standaloneBroken' = (standaloneBroken \/ pendingOrd)
        /\ UNCHANGED << ordState, pendingOrd, wideTargets, wideBarrierHeld, wideResHeld,
                        coordQueued, overCapAttempted, overCapRefused,
                        storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                        ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                        dupMutDone, dupMutResult, didExpire, expiredBatch,
                        shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                        shardLoaded, shardDelivered >>

\* 7. Store executes a standalone wide transaction and writes its compact digest receipt.
StoreCommitWide ==
    \E w \in WideIds :
        /\ wideState[w] = "submitted"
        /\ storeOutcome[w] = "none"
        /\ \E out \in (IF AllowUnknown THEN {"committed", "rejected"} ELSE {"committed"}),
              known \in (IF AllowUnknown THEN BOOLEAN ELSE {TRUE}) :
            /\ storeOutcome' = [storeOutcome EXCEPT ![w] = out]
            /\ storeReceiptTargets' = [storeReceiptTargets EXCEPT ![w] = wideTargets[w]]
            /\ wideReplyPending' = [wideReplyPending EXCEPT ![w] = IF known THEN out ELSE "unknown"]
            /\ IF out = "committed" THEN
                   LET r == storeRev + 1 IN
                   /\ storeRev' = r
                   /\ storeCommitRev' = [storeCommitRev EXCEPT ![w] = r]
                   /\ storeObl' = [t \in Targets |->
                                      IF t \in wideTargets[w]
                                      THEN storeObl[t] \cup {w} ELSE storeObl[t]]
               ELSE UNCHANGED << storeRev, storeCommitRev, storeObl >>
        /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                        coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                        ordReplyPending, dupSameDone, dupSameResult, dupMutDone, dupMutResult,
                        didExpire, expiredBatch,
                        shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                        shardLoaded, shardDelivered >>

\* Helper: settle a committed wide plan on coordinator + shard.
\* Repaired: invalidates target leases and scan cursors BEFORE releasing barriers in the same step.
\* Mutant "release-barrier-before-invalidation": releases barriers without invalidating leases/cursors.
SettleCommitted(w) ==
    LET ts == wideTargets[w] IN
    /\ wideState' = [wideState EXCEPT ![w] = "committed"]
    /\ wideBarrierHeld' = [wideBarrierHeld EXCEPT ![w] = {}]
    /\ wideResHeld' = [wideResHeld EXCEPT ![w] = {}]
    /\ shardBarrier' = [t \in Targets |->
                          IF t \in wideBarrierHeld[w] THEN shardBarrier[t] - 1 ELSE shardBarrier[t]]
    /\ IF Mutation = "release-barrier-before-invalidation" THEN
           UNCHANGED << shardLeaseElig, shardCursor, shardRescan >>
       ELSE
           /\ shardLeaseElig' = [t \in Targets |->
                                   IF t \in ts THEN FALSE ELSE shardLeaseElig[t]]
           /\ shardCursor' = [t \in Targets |->
                                IF t \in ts THEN 0 ELSE shardCursor[t]]
           /\ shardRescan' = [t \in Targets |->
                                IF t \in ts THEN TRUE ELSE shardRescan[t]]
    /\ UNCHANGED coordQueued

\* Helper: settle a rejected wide plan — unwind reservations and barriers once.
SettleRejected(w) ==
    /\ wideState' = [wideState EXCEPT ![w] = "rejected"]
    /\ coordQueued' = [t \in Targets |->
                         IF t \in wideResHeld[w] THEN coordQueued[t] - 1 ELSE coordQueued[t]]
    /\ shardBarrier' = [t \in Targets |->
                          IF t \in wideBarrierHeld[w] THEN shardBarrier[t] - 1 ELSE shardBarrier[t]]
    /\ wideBarrierHeld' = [wideBarrierHeld EXCEPT ![w] = {}]
    /\ wideResHeld' = [wideResHeld EXCEPT ![w] = {}]
    /\ UNCHANGED << shardLeaseElig, shardCursor, shardRescan >>

\* 8. Coordinator processes store reply for wide plan w.
\*    On unknown outcome, keeps reservations and barriers until ResolveWide settles.
\*    Mutant "unwind-barrier-on-unknown" releases barriers and reservations early.
ApplyWideReply ==
    \E w \in WideIds :
        /\ wideReplyPending[w] # "none"
        /\ LET rep == wideReplyPending[w] IN
           /\ wideReplyPending' = [wideReplyPending EXCEPT ![w] = "none"]
           /\ CASE rep = "committed" -> SettleCommitted(w)
                [] rep = "rejected"  -> SettleRejected(w)
                [] rep = "unknown"   ->
                    /\ wideState' = [wideState EXCEPT ![w] = "unknown"]
                    /\ IF Mutation = "unwind-barrier-on-unknown" THEN
                           /\ coordQueued' = [t \in Targets |->
                                                IF t \in wideResHeld[w]
                                                THEN coordQueued[t] - 1 ELSE coordQueued[t]]
                           /\ shardBarrier' = [t \in Targets |->
                                                 IF t \in wideBarrierHeld[w]
                                                 THEN shardBarrier[t] - 1 ELSE shardBarrier[t]]
                           /\ wideBarrierHeld' = [wideBarrierHeld EXCEPT ![w] = {}]
                           /\ wideResHeld' = [wideResHeld EXCEPT ![w] = {}]
                           /\ UNCHANGED << shardLeaseElig, shardCursor, shardRescan >>
                       ELSE UNCHANGED << coordQueued, shardBarrier, wideBarrierHeld, wideResHeld,
                                         shardLeaseElig, shardCursor, shardRescan >>
        /\ UNCHANGED << ordState, pendingOrd, wideTargets,
                        overCapAttempted, overCapRefused, standaloneBroken,
                        storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                        ordReplyPending, dupSameDone, dupSameResult, dupMutDone, dupMutResult,
                        didExpire, expiredBatch, shardPreDirty, shardLoaded, shardDelivered >>

\* 9. ResolveAndFence settles an unknown wide outcome using durable storeOutcome[w].
ResolveWide ==
    \E w \in WideIds :
        /\ wideState[w] = "unknown"
        /\ IF storeOutcome[w] = "committed" THEN SettleCommitted(w)
           ELSE SettleRejected(w)
        /\ UNCHANGED << ordState, pendingOrd, wideTargets,
                        overCapAttempted, overCapRefused, standaloneBroken,
                        storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                        ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                        dupMutDone, dupMutResult, didExpire, expiredBatch,
                        shardPreDirty, shardLoaded, shardDelivered >>

\* 10. Duplicate OperationId submission with identical targets hits compact digest receipt
\*     and returns cached "committed" without duplicating obligations.
SubmitDupSame ==
    /\ AllowUnknown /\ ~dupSameDone
    /\ \E w \in WideIds :
        /\ storeOutcome[w] = "committed"
        /\ LET incoming == storeReceiptTargets[w] IN
           /\ incoming = storeReceiptTargets[w]
           /\ dupSameDone' = TRUE
           /\ dupSameResult' = "committed"
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupMutDone, dupMutResult,
                    didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 11. Duplicate OperationId submission with mutated targets compares compact target digest:
\*     repaired returns "recipe_mismatch"; mutant skips target digest check and returns "committed".
SubmitDupMutated ==
    /\ AllowUnknown /\ ~dupMutDone
    /\ \E w \in WideIds :
        /\ storeOutcome[w] = "committed"
        /\ LET mutTargets == IF storeReceiptTargets[w] = {1, 2} THEN {1} ELSE {1, 2} IN
           /\ mutTargets # storeReceiptTargets[w]
           /\ dupMutDone' = TRUE
           /\ dupMutResult' = IF Mutation = "skip-target-digest-check"
                              THEN "committed" ELSE "recipe_mismatch"
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 12. Message expiry / policy purge removes one unclaimed committed wide obligation in store
\*     and enqueues MessagesExpired for coordinator queue release (once, never double-released).
ExpireObligation ==
    /\ AllowExpiry /\ ~didExpire
    /\ \E w \in WideIds, t \in Targets :
        /\ wideState[w] = "committed"
        /\ w \in storeObl[t]
        /\ w \notin shardLoaded[t]
        /\ storeObl' = [storeObl EXCEPT ![t] = @ \ {w}]
        /\ expiredBatch' = [expiredBatch EXCEPT ![t] = @ \cup {w}]
        /\ didExpire' = TRUE
        /\ coordQueued' = IF Mutation = "double-release-queue"
                          THEN [coordQueued EXCEPT ![t] = @ - 1]
                          ELSE coordQueued
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

\* 13. Coordinator applies MessagesExpired and releases queued_messages once per expired obligation.
DeliverMessagesExpired ==
    \E t \in Targets :
        /\ expiredBatch[t] # {}
        /\ \E w \in expiredBatch[t] :
            /\ expiredBatch' = [expiredBatch EXCEPT ![t] = @ \ {w}]
            /\ coordQueued' = [coordQueued EXCEPT ![t] = @ - 1]
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

-----------------------------------------------------------------------------
\* 14. Delivery shard scans target t after its dirty barriers are released:
\*     loads committed obligations with storeCommitRev > shardCursor[t].
ShardScan ==
    \E t \in Targets :
        /\ shardBarrier[t] = 0
        /\ (shardRescan[t] \/ shardPreDirty[t])
        /\ LET found == {p \in storeObl[t] : storeCommitRev[p] > shardCursor[t]}
               revs == {storeCommitRev[p] : p \in found}
               newCur == Max2(shardCursor[t], MaxSet(revs))
           IN /\ shardLoaded' = [shardLoaded EXCEPT ![t] = @ \cup found]
              /\ shardCursor' = [shardCursor EXCEPT ![t] = newCur]
              /\ shardRescan' = [shardRescan EXCEPT ![t] = FALSE]
              /\ shardPreDirty' = [shardPreDirty EXCEPT ![t] = FALSE]
              /\ shardLeaseElig' = [shardLeaseElig EXCEPT ![t] = FALSE]
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire, expiredBatch,
                    shardBarrier, shardDelivered >>

\* 15. Delivery shard delivers and finishes one loaded obligation, releasing queued_messages once.
ShardFinish ==
    \E t \in Targets :
        /\ shardLoaded[t] # {}
        /\ \E p \in shardLoaded[t] :
            /\ shardLoaded' = [shardLoaded EXCEPT ![t] = @ \ {p}]
            /\ shardDelivered' = [shardDelivered EXCEPT ![t] = @ \cup {p}]
            /\ storeObl' = [storeObl EXCEPT ![t] = @ \ {p}]
            /\ coordQueued' = [coordQueued EXCEPT ![t] = @ - 1]
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardLeaseElig, shardCursor, shardRescan >>

\* 16. Delivery shard publishes its inline-claim lease eligible once caught up and unbarriered.
ShardPublishLease ==
    \E t \in Targets :
        /\ shardBarrier[t] = 0
        /\ ~shardRescan[t]
        /\ ~shardPreDirty[t]
        /\ shardLoaded[t] = {}
        /\ ~shardLeaseElig[t]
        /\ shardLeaseElig' = [shardLeaseElig EXCEPT ![t] = TRUE]
    /\ UNCHANGED << ordState, pendingOrd, wideState, wideTargets, wideBarrierHeld, wideResHeld,
                    coordQueued, overCapAttempted, overCapRefused, standaloneBroken,
                    storeRev, storeObl, storeCommitRev, storeOutcome, storeReceiptTargets,
                    ordReplyPending, wideReplyPending, dupSameDone, dupSameResult,
                    dupMutDone, dupMutResult, didExpire, expiredBatch,
                    shardBarrier, shardPreDirty, shardCursor, shardRescan,
                    shardLoaded, shardDelivered >>

Terminal ==
    /\ (~AllowOrd \/ ordState = "done")
    /\ (~AllowOverCap \/ overCapAttempted)
    /\ \A w \in WideIds : wideState[w] \in {"committed", "rejected"}
    /\ ~pendingOrd /\ ~ordReplyPending
    /\ \A w \in WideIds : wideReplyPending[w] = "none"
    /\ \A t \in Targets :
        /\ shardBarrier[t] = 0
        /\ ~shardRescan[t]
        /\ ~shardPreDirty[t]
        /\ shardLoaded[t] = {}
        /\ expiredBatch[t] = {}
        /\ shardLeaseElig[t]
    /\ (~AllowUnknown \/ ~\E w \in WideIds : storeOutcome[w] = "committed" \/ (dupSameDone /\ dupMutDone))

\* Simplify Terminal check for dup checks: require dupSameDone & dupMutDone whenever any wide committed.
TerminalAll ==
    /\ (~AllowOrd \/ ordState = "done")
    /\ (~AllowOverCap \/ overCapAttempted)
    /\ \A w \in WideIds : wideState[w] \in {"committed", "rejected"}
    /\ ~pendingOrd /\ ~ordReplyPending
    /\ \A w \in WideIds : wideReplyPending[w] = "none"
    /\ \A t \in Targets :
        /\ shardBarrier[t] = 0
        /\ ~shardRescan[t]
        /\ ~shardPreDirty[t]
        /\ shardLoaded[t] = {}
        /\ expiredBatch[t] = {}
        /\ shardLeaseElig[t]
    /\ (AllowUnknown /\ (\E w \in WideIds : storeOutcome[w] = "committed")) => (dupSameDone /\ dupMutDone)

Done == TerminalAll /\ UNCHANGED vars

Next ==
    \/ QueueOrd \/ StoreCommitOrd \/ ApplyOrdReply \/ AttemptOverCap
    \/ PlanWide \/ SubmitWide \/ StoreCommitWide \/ ApplyWideReply \/ ResolveWide
    \/ SubmitDupSame \/ SubmitDupMutated
    \/ ExpireObligation \/ DeliverMessagesExpired
    \/ ShardScan \/ ShardFinish \/ ShardPublishLease \/ Done

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Safety invariants
-----------------------------------------------------------------------------

TypeOK ==
    /\ ordState \in {"idle", "queued", "committed", "done"}
    /\ wideState \in [WideIds -> {"idle", "planned", "submitted", "unknown", "committed", "rejected"}]
    /\ coordQueued \in [Targets -> (-2)..(QCap + 2)]
    /\ shardBarrier \in [Targets -> 0..NWide]
    /\ dupSameResult \in {"none", "committed"}
    /\ dupMutResult \in {"none", "recipe_mismatch", "committed"}

\* At most two wide plans are in flight concurrently.
MaxTwoWideInFlight ==
    Cardinality(InFlightWide) <= 2

\* Wide admissions are never grouped with ordinary predecessors.
StandaloneWideCommit == ~standaloneBroken

\* Unknown wide outcomes keep both reservations and shard barriers until ResolveAndFence settles.
NoUnwindWhileUnknown ==
    \A w \in WideIds :
        wideState[w] = "unknown" =>
            (wideBarrierHeld[w] = wideTargets[w] /\ wideResHeld[w] = wideTargets[w])

\* Once a committed wide plan releases a target's barrier, its pre-commit lease
\* is never still eligible while the committed wide obligation has not been loaded.
NoStaleLeaseAfterCommit ==
    \A w \in WideIds, t \in Targets :
        (/\ wideState[w] = "committed"
         /\ t \in wideTargets[w]
         /\ w \in storeObl[t]
         /\ w \notin shardLoaded[t]
         /\ shardBarrier[t] = 0)
        => ~shardLeaseElig[t]

\* Mutated duplicate OperationId always returns recipe_mismatch; identical returns committed.
DigestMismatchDetected ==
    /\ dupMutResult # "committed"
    /\ (dupSameDone => dupSameResult = "committed")

\* Exact queue-count accounting (never negative, never exceeds QCap, matches live + reserved).
QueueCountExact ==
    \A t \in Targets :
        LET reserved == Cardinality({w \in WideIds : t \in wideResHeld[w]})
                        + IF t = 1 /\ pendingOrd THEN 1 ELSE 0
            live == Cardinality(storeObl[t]) + Cardinality(expiredBatch[t])
            \* Subtract wide plans that committed in store while coordinator still holds reservation
            \* (not yet settled in ApplyWideReply / ResolveWide).
            both == Cardinality({w \in WideIds : t \in wideResHeld[w] /\ w \in storeObl[t]})
        IN /\ coordQueued[t] >= 0
           /\ coordQueued[t] <= QCap
           /\ coordQueued[t] = reserved + live - both

\* At quiescence every committed obligation was delivered or expired, barriers and queues are 0.
TerminalDelivered ==
    TerminalAll =>
        /\ \A t \in Targets : storeObl[t] = {} /\ coordQueued[t] = 0
        /\ (~AllowOverCap \/ overCapRefused)

=============================================================================
