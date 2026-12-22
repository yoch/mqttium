----------------------- MODULE MPagedRetainedReplay -----------------------
(***************************************************************************)
(* Specification model of paged retained replay (records 0032, 0033,       *)
(* 0048, and 0063).                                                        *)
(*                                                                         *)
(* Encodes the exact predicates of paged retained replay:                  *)
(* - durable replay_streams keyed by (session, filter) with cutoff_rev;    *)
(* - bounded trie walk (NodeBudget nodes per page, advancing after_topic   *)
(*   even on hidden or empty nodes);                                       *)
(* - expected_cutoff_rev guard against restarted RH=0 SUBSCRIBE and        *)
(*   UNSUBSCRIBE (MQTT-3.10.4-2);                                          *)
(* - store ordering (order_rev, pub) and owner flag order_by_rev (set on   *)
(*   paged SUBSCRIBE or recovery with streams or order-bearing replay      *)
(*   rows; cleared only once no stream, no in-flight page, and no          *)
(*   order-bearing unfinished replay remain);                              *)
(* - pre-subscribe inline claim (ownerOrderRev = 0, known_through not      *)
(*   advanced, stamped provisionally cutoff_rev - 1 when order_by_rev      *)
(*   turns on, unconditionally overwritten from WorkPage);                 *)
(* - sendable-only replay gate, limit=1 emergency bypass on a full store,  *)
(*   a limit comparing only what an operation raises, live QoS 0 parking   *)
(*   independent of quarantined copies, and reopening fit_check;           *)
(* - implementation-independent ghost for wire version order (no orderRev).*)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    AllowSecondSub,     \* BOOLEAN: allow RH=0 restart on an active filter
    AllowF2,            \* BOOLEAN: allow subscribing overlapping filter 2
    AllowUnsub,         \* BOOLEAN: allow UNSUBSCRIBE while stream active
    AllowReplace,       \* BOOLEAN: allow retained replace V1 -> V2 on topic 2
    AllowInline,        \* BOOLEAN: pre-sub M_old + inline claim (ownerOrderRev=0) + fallback
    AllowDisconnect,    \* BOOLEAN: allow disconnect/reconnect with unacked msgs
    AllowCrash,         \* BOOLEAN: allow same-boot process crash/recovery
    AllowReboot,        \* BOOLEAN: allow reboot changing clock domain (record 0033)
    HideTopic1,         \* BOOLEAN: access policy hides topic 1
    Topic1Expiring,     \* BOOLEAN: topic 1 retained value carries expiry
    StoreFull,          \* BOOLEAN: store hits BudgetCap once live L is stored
    AllowExcessOps,     \* BOOLEAN: exercise claim, receipt, and fence while over budget
    AllowLiveQos0,      \* BOOLEAN: exercise live QoS 0 parking and wake-up after quarantine
    NodeBudget,         \* 1 or 2: trie nodes visited per ReplayPage
    Mutation            \* "none", "refused-page-on-full-store",
                        \* "gate-counts-quarantined", "resend-by-publication",
                        \* "order-cleared-on-sent", "provisional-order-kept",
                        \* "compare-uncharged-accounts", "flag-holds-qos0"

Mutations == {
    "none",
    "refused-page-on-full-store",
    "gate-counts-quarantined",
    "resend-by-publication",
    "order-cleared-on-sent",
    "provisional-order-kept",
    "compare-uncharged-accounts",
    "flag-holds-qos0"
}

Topics == {1, 2}
Filters == {1, 2}
MaxSlots == 7
Slots == 1..MaxSlots
GateLimit == 1          \* Abstraction of owner replay_obligations < 32

\* Version tags on topic 2 (pure ghost labels, independent of order_rev):
\*   5 = pre-sub loaded live M_old (before inline)
\*   4 = pre-sub inline-claimed live P_inline (after M_old, before fallback/sub)
\*   6 = pre-sub non-inline fallback P_noninline (after P_inline, before sub)
\*   1 = initial retained V1
\*   2 = retained replacement V2 (strictly newer than V1)
\*   3 = non-retained live L admitted after SUBSCRIBE F1

Matches(f, t) == IF f = 1 THEN t \in {1, 2} ELSE t = 2
Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b

VARIABLES
    running,            \* Process alive
    connected,          \* Session connected
    bootDomain,         \* 1 initial, 2 after Reboot
    rev,                \* Store monotonic commit revision
    nextPub,            \* Monotonic PublicationId sequence
    retained,           \* [Topics -> [ver, storedRev, expiring, domain]]
    routes,             \* SUBSET Filters currently subscribed
    streams,            \* [Filters -> [active, cutoff, after, beforeLive]]
    inflightPage,       \* [active, filter, expectedCutoff, limit]
    obs,                \* [Slots -> [state, loaded, topic, ver, cause, storeRev, ownerRev, pub, expiring, domain, beforeLive]]
    orderByRev,         \* Owner per-session commit-order flag
    pageBudgetRefused,  \* Previous ReplayPage hit store capacity -> retry limit=1
    didF1,
    didF2,
    didSecondSub,
    didUnsub,
    didReplace,
    didLive,
    didPreInline,       \* Pre-sub inline claim committed
    didPreFallback,     \* Pre-sub non-inline fallback committed
    didDisconnect,
    didCrash,
    didReboot,
    wireLast,           \* [Topics -> max storeRev sent on current connection]
    ghostConnVers,      \* [Topics -> SUBSET (1..6) sent on current connection (NO orderRev!)]
    ackedVers,          \* [Topics -> SUBSET (1..6)]
    orderViolated,      \* Safety latch: older storeRev sent after newer on wire
    ghostViolated,      \* Pure ghost latch (no orderRev): V1 after V2/L, M_old/P_inline inverted
    postUnsubPage,      \* Safety latch: page committed for unsubscribed filter
    maxExcessSeen,      \* Max (TotalRefs - BudgetCap) observed
    didExcessClaim,     \* Witness: claim succeeded while TotalRefs > BudgetCap
    didExcessReceipt,   \* Witness: receipt write succeeded while TotalRefs > BudgetCap
    didExcessFence,     \* Witness: fence write succeeded while TotalRefs > BudgetCap
    qos0State,          \* Live QoS 0 state: "none", "parked", "delivered"
    qos0Violated        \* Safety latch: live QoS 0 overtook active stream or unsent replay

vars == <<
    running, connected, bootDomain, rev, nextPub, retained, routes, streams,
    inflightPage, obs, orderByRev, pageBudgetRefused,
    didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
    didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
    wireLast, ghostConnVers, ackedVers,
    orderViolated, ghostViolated, postUnsubPage, maxExcessSeen,
    didExcessClaim, didExcessReceipt, didExcessFence, qos0State, qos0Violated
>>

EmptyOb == [
    state |-> "absent", loaded |-> FALSE, topic |-> 1, ver |-> 0, cause |-> 1,
    storeRev |-> 0, ownerRev |-> 0, pub |-> 0,
    expiring |-> FALSE, domain |-> 1, beforeLive |-> FALSE
]

EmptyStream == [active |-> FALSE, cutoff |-> 0, after |-> 0, beforeLive |-> FALSE]
EmptyPage == [active |-> FALSE, filter |-> 1, expectedCutoff |-> 0, limit |-> 1]

HasActiveStream(st) == \E f \in Filters : st[f].active

MinActiveCutoff(st) ==
    IF ~HasActiveStream(st) THEN 0
    ELSE IF st[1].active /\ (~st[2].active \/ st[1].cutoff <= st[2].cutoff)
         THEN st[1].cutoff
         ELSE st[2].cutoff

HeadStream(st) ==
    IF st[1].active /\ (~st[2].active \/ st[1].cutoff <= st[2].cutoff)
    THEN 1 ELSE 2

IsQuarantined(o, dom) ==
    o.state \in {"queued", "sent", "quarantined"} /\ o.expiring /\ o.domain # dom

IsUnfinished(o) == o.state \in {"queued", "sent", "quarantined"}

UnfinishedReplaySlots(obMap) ==
    {s \in Slots : IsUnfinished(obMap[s]) /\ obMap[s].cause = 2}

QuarantinedReplaySlots(obMap, dom) ==
    {s \in Slots : IsQuarantined(obMap[s], dom) /\ obMap[s].cause = 2}

SendableReplaySlots(obMap, dom) ==
    {s \in Slots : obMap[s].state \in {"queued", "sent"} /\ obMap[s].cause = 2
                   /\ ~IsQuarantined(obMap[s], dom)}

QueuedReplaySlots(obMap, dom) ==
    {s \in Slots : obMap[s].state = "queued" /\ obMap[s].cause = 2
                   /\ ~IsQuarantined(obMap[s], dom)}

ActiveObCount(obMap) == Cardinality({s \in Slots : IsUnfinished(obMap[s])})
RetainedCount(ret) == Cardinality({t \in Topics : ret[t].ver > 0})
TotalRefs(ret, obMap) == RetainedCount(ret) + ActiveObCount(obMap)

\* StoreFull: 2 retained + 1 live = 3 hits BudgetCap immediately.
BudgetCap == IF StoreFull THEN 3 ELSE 10

\* Store read_work frontier visibility: obligations with storeRev > MinActiveCutoff wait.
VisibleInWork(o, st) ==
    ~HasActiveStream(st) \/ o.storeRev <= MinActiveCutoff(st)

\* Store index order over obligations_by_target_order: (order_rev, pub).
StoreOrderEarlier(a, b) ==
    (a.storeRev < b.storeRev) \/ (a.storeRev = b.storeRev /\ a.pub < b.pub)

\* Rows needing a WorkPage visit: unloaded queued rows visible behind the active
\* frontier, OR already-loaded unfinished rows whose ownerRev differs from the
\* store's exact storeRev (overwriting both inline 0 and provisional cutoff - 1;
\* mutant "provisional-order-kept" skips rows stamped cutoff - 1).
NeedsWorkVisit(o, st) ==
    /\ VisibleInWork(o, st)
    /\ \/ (o.state = "queued" /\ ~o.loaded)
       \/ (o.loaded /\ IsUnfinished(o)
           /\ IF Mutation = "provisional-order-kept"
              THEN o.ownerRev = 0
              ELSE o.ownerRev # o.storeRev)

WorkVisitSlots(obMap, st) ==
    {s \in Slots : NeedsWorkVisit(obMap[s], st)}

\* Loaded, sendable, queued obligations visible to owner.
SendableQueued(obMap, st, dom) ==
    {s \in Slots :
        /\ obMap[s].state = "queued"
        /\ obMap[s].loaded
        /\ ~IsQuarantined(obMap[s], dom)
        /\ VisibleInWork(obMap[s], st)}

\* Owner ordering predicate: compares (ownerRev, pub) when orderByRev is set.
EarlierThan(a, b, useRev) ==
    IF useRev /\ Mutation # "resend-by-publication"
    THEN (a.ownerRev < b.ownerRev) \/ (a.ownerRev = b.ownerRev /\ a.pub < b.pub)
    ELSE a.pub < b.pub

\* Universal capacity rule (record 0048): a limit refuses an operation only if
\* the operation raises that total (deltaRefs > 0) and the total after it exceeds
\* BudgetCap. Uncharged accounts (deltaRefs = 0) are not compared unless
\* mutated by compare-uncharged-accounts.
ChargeAllows(ret, obMap, deltaRefs) ==
    IF Mutation = "compare-uncharged-accounts"
    THEN TotalRefs(ret, obMap) + deltaRefs <= BudgetCap
    ELSE (deltaRefs = 0) \/ (TotalRefs(ret, obMap) + deltaRefs <= BudgetCap)

\* Condition 1 (order_by_rev): ignores unstarted quarantined replay copies
\* unless mutated by flag-holds-qos0.
OrderBearingReplaySlots(obMap, dom) ==
    IF Mutation = "flag-holds-qos0"
    THEN UnfinishedReplaySlots(obMap)
    ELSE {s \in Slots : IsUnfinished(obMap[s]) /\ obMap[s].cause = 2
                        /\ ~IsQuarantined(obMap[s], dom)}

ShouldKeepOrderByRev(st, pageActive, obMap, dom) ==
    HasActiveStream(st) \/ pageActive \/ OrderBearingReplaySlots(obMap, dom) # {}

\* Condition 2 (live QoS 0 parking, record 0063): holds live QoS 0 only while
\* an active stream, an in-flight ReplayPage, or a sendable unsent replay copy
\* exists; mutated flag-holds-qos0 gates on orderByRev instead.
Qos0Held(st, pageActive, obMap, dom, flag) ==
    IF Mutation = "flag-holds-qos0"
    THEN flag
    ELSE HasActiveStream(st) \/ pageActive \/ (QueuedReplaySlots(obMap, dom) # {})

\* Pure implementation-independent ghost check on topic 2 wire emission (no orderRev!).
GhostBadSend(o, sentSet) ==
    IF o.topic # 2 THEN FALSE
    ELSE
        \* V1 never leaves after V2 on one connection.
        \/ (o.ver = 1 /\ 2 \in sentSet)
        \* V1 from any SUBSCRIBE committed before live L never leaves after L.
        \/ (o.ver = 1 /\ o.beforeLive /\ 3 \in sentSet)
        \* Pre-subscribe M_old (5) never leaves after P_inline (4), P_noninline (6), V1 (1), V2 (2), or L (3).
        \/ (o.ver = 5 /\ (sentSet \cap {4, 6, 1, 2, 3}) # {})
        \* Pre-subscribe P_inline (4) never leaves after P_noninline (6), V1 (1), V2 (2), or L (3).
        \/ (o.ver = 4 /\ (sentSet \cap {6, 1, 2, 3}) # {})
        \* Pre-subscribe P_noninline (6) never leaves after V1 (1), V2 (2), or L (3).
        \/ (o.ver = 6 /\ (sentSet \cap {1, 2, 3}) # {})

Init ==
    /\ Mutation \in Mutations
    /\ NodeBudget \in {1, 2}
    /\ running = TRUE
    /\ connected = TRUE
    /\ bootDomain = 1
    /\ rev = 1
    /\ nextPub = IF AllowInline THEN 2 ELSE 1
    /\ retained = [t \in Topics |->
        IF t = 1
        THEN [ver |-> 1, storedRev |-> 1, expiring |-> Topic1Expiring, domain |-> 1]
        ELSE [ver |-> 1, storedRev |-> 1, expiring |-> FALSE, domain |-> 1]]
    /\ routes = {}
    /\ streams = [f \in Filters |-> EmptyStream]
    /\ inflightPage = EmptyPage
    \* When AllowInline is TRUE, slot 1 starts with an unacknowledged pre-subscribe
    \* loaded message M_old (ver=5, storeRev=1, ownerRev=1, pub=1, already sent).
    /\ obs = [s \in Slots |->
        IF AllowInline /\ s = 1
        THEN [state |-> "sent", loaded |-> TRUE, topic |-> 2, ver |-> 5, cause |-> 1,
              storeRev |-> 1, ownerRev |-> 1, pub |-> 1,
              expiring |-> FALSE, domain |-> 1, beforeLive |-> FALSE]
        ELSE EmptyOb]
    /\ orderByRev = FALSE
    /\ pageBudgetRefused = FALSE
    /\ didF1 = FALSE
    /\ didF2 = FALSE
    /\ didSecondSub = FALSE
    /\ didUnsub = FALSE
    /\ didReplace = FALSE
    /\ didLive = FALSE
    /\ didPreInline = FALSE
    /\ didPreFallback = FALSE
    /\ didDisconnect = FALSE
    /\ didCrash = FALSE
    /\ didReboot = FALSE
    /\ wireLast = [t \in Topics |-> IF AllowInline /\ t = 2 THEN 1 ELSE 0]
    /\ ghostConnVers = [t \in Topics |-> IF AllowInline /\ t = 2 THEN {5} ELSE {}]
    /\ ackedVers = [t \in Topics |-> {}]
    /\ orderViolated = FALSE
    /\ ghostViolated = FALSE
    /\ postUnsubPage = FALSE
    /\ maxExcessSeen = 0
    /\ didExcessClaim = FALSE
    /\ didExcessReceipt = FALSE
    /\ didExcessFence = FALSE
    /\ qos0State = "none"
    /\ qos0Violated = FALSE

\* 0a. Pre-subscribe inline-claimed live message on caught-up session:
\*     store records storeRev = r; owner holds ownerRev = 0 and sends directly
\*     without advancing known_through.
AdmitPreInline ==
    /\ AllowInline /\ running /\ connected /\ ~didF1 /\ ~didPreInline /\ ~orderByRev
    /\ nextPub <= MaxSlots
    /\ LET r == rev + 1
           p == nextPub
           ob1 == [obs EXCEPT ![p] = [
               state |-> "sent", loaded |-> TRUE, topic |-> 2, ver |-> 4, cause |-> 1,
               storeRev |-> r, ownerRev |-> 0, pub |-> p,
               expiring |-> FALSE, domain |-> bootDomain, beforeLive |-> FALSE
           ]]
       IN /\ rev' = r
          /\ nextPub' = p + 1
          /\ obs' = ob1
          /\ didPreInline' = TRUE
          /\ wireLast' = [wireLast EXCEPT ![2] = Max(@, r)]
          /\ ghostConnVers' = [ghostConnVers EXCEPT ![2] = @ \cup {4}]
          /\ UNCHANGED <<running, connected, bootDomain, retained, routes, streams,
                         inflightPage, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                         didPreFallback, didDisconnect, didCrash, didReboot,
                         ackedVers, orderViolated, ghostViolated,
                         postUnsubPage, maxExcessSeen,
                         didExcessClaim, didExcessReceipt, didExcessFence,
                         qos0State, qos0Violated>>

\* 0b. Pre-subscribe non-inline fallback committed after P_inline (before SUBSCRIBE):
\*     enters store unloaded (waits for LoadWorkPage).
AdmitPreFallback ==
    /\ AllowInline /\ running /\ connected /\ ~didF1 /\ didPreInline /\ ~didPreFallback
    /\ nextPub <= MaxSlots
    /\ LET r == rev + 1
           p == nextPub
           ob1 == [obs EXCEPT ![p] = [
               state |-> "queued", loaded |-> FALSE, topic |-> 2, ver |-> 6, cause |-> 1,
               storeRev |-> r, ownerRev |-> 0, pub |-> p,
               expiring |-> FALSE, domain |-> bootDomain, beforeLive |-> FALSE
           ]]
       IN /\ rev' = r
          /\ nextPub' = p + 1
          /\ obs' = ob1
          /\ didPreFallback' = TRUE
          /\ UNCHANGED <<running, connected, bootDomain, retained, routes, streams,
                         inflightPage, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                         didPreInline, didDisconnect, didCrash, didReboot,
                         wireLast, ghostConnVers, ackedVers,
                         orderViolated, ghostViolated, postUnsubPage, maxExcessSeen,
                         didExcessClaim, didExcessReceipt, didExcessFence,
                         qos0State, qos0Violated>>

\* 1. Initial SUBSCRIBE on filter 1 (paged spill -> durable stream, sets orderByRev,
\*    stamps any existing ownerRev = 0 inline-claimed row provisionally with cutoff - 1).
SubscribeF1 ==
    /\ running /\ connected /\ ~didF1
    /\ (~AllowInline \/ didPreInline)
    /\ LET r == rev + 1
           st1 == [streams EXCEPT ![1] = [active |-> TRUE, cutoff |-> r, after |-> 0, beforeLive |-> ~didLive]]
           ob1 == [s \in Slots |->
               IF obs[s].loaded /\ IsUnfinished(obs[s]) /\ obs[s].ownerRev = 0
               THEN [obs[s] EXCEPT !.ownerRev = r - 1]
               ELSE obs[s]]
       IN /\ rev' = r
          /\ routes' = routes \cup {1}
          /\ streams' = st1
          /\ obs' = ob1
          /\ orderByRev' = TRUE
          /\ didF1' = TRUE
          /\ UNCHANGED <<running, connected, bootDomain, nextPub, retained,
                         inflightPage, pageBudgetRefused,
                         didF2, didSecondSub, didUnsub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence, qos0State, qos0Violated>>

\* 2. Subscribe overlapping filter 2 (matches topic 2).
SubscribeF2 ==
    /\ AllowF2 /\ running /\ connected /\ didF1 /\ ~didF2
    /\ LET r == rev + 1
           st1 == [streams EXCEPT ![2] = [active |-> TRUE, cutoff |-> r, after |-> 0, beforeLive |-> ~didLive]]
       IN /\ rev' = r
          /\ routes' = routes \cup {2}
          /\ streams' = st1
          /\ orderByRev' = TRUE
          /\ didF2' = TRUE
          /\ UNCHANGED <<running, connected, bootDomain, nextPub, retained,
                         inflightPage, obs, pageBudgetRefused,
                         didF1, didSecondSub, didUnsub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence, qos0State, qos0Violated>>

\* 3. Second SUBSCRIBE on filter 1 with RH=0: restarts stream (session, F1).
SecondSubscribeF1 ==
    /\ AllowSecondSub /\ running /\ connected /\ didF1 /\ ~didSecondSub
    /\ 1 \in routes
    /\ LET r == rev + 1
           st1 == [streams EXCEPT ![1] = [active |-> TRUE, cutoff |-> r, after |-> 0, beforeLive |-> ~didLive]]
       IN /\ rev' = r
          /\ streams' = st1
          /\ orderByRev' = TRUE
          /\ didSecondSub' = TRUE
          /\ UNCHANGED <<running, connected, bootDomain, nextPub, retained, routes,
                         inflightPage, obs, pageBudgetRefused,
                         didF1, didF2, didUnsub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence, qos0State, qos0Violated>>

\* 4. UNSUBSCRIBE filter 1 (MQTT-3.10.4-2): atomically removes route and deletes stream.
UnsubscribeF1 ==
    /\ AllowUnsub /\ running /\ connected /\ didF1 /\ ~didUnsub /\ 1 \in routes
    /\ LET r == rev + 1
           st1 == [streams EXCEPT ![1] = EmptyStream]
       IN /\ rev' = r
          /\ routes' = routes \ {1}
          /\ streams' = st1
          /\ orderByRev' = ShouldKeepOrderByRev(st1, inflightPage.active, obs, bootDomain)
          /\ didUnsub' = TRUE
          /\ UNCHANGED <<running, connected, bootDomain, nextPub, retained,
                         inflightPage, obs, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence, qos0State, qos0Violated>>

\* 5. Retained replacement V1 -> V2 on topic 2 (allowed before or after Reboot).
ReplaceRetained ==
    /\ AllowReplace /\ running /\ ~didReplace /\ nextPub <= MaxSlots
    /\ (didF1 \/ AllowInline)
    /\ LET r == rev + 1
           matched == routes # {}
           p == nextPub
           ob1 == IF matched
                  THEN [obs EXCEPT ![p] = [
                      state |-> "queued", loaded |-> FALSE, topic |-> 2, ver |-> 2,
                      cause |-> 1, storeRev |-> r, ownerRev |-> 0, pub |-> p,
                      expiring |-> FALSE, domain |-> bootDomain, beforeLive |-> FALSE
                  ]]
                  ELSE obs
           ret1 == [retained EXCEPT ![2] = [
               ver |-> 2, storedRev |-> r, expiring |-> FALSE, domain |-> bootDomain
           ]]
           refs1 == TotalRefs(ret1, ob1)
       IN /\ ChargeAllows(retained, obs, IF matched THEN 1 ELSE 0)
          /\ rev' = r
          /\ retained' = ret1
          /\ obs' = ob1
          /\ nextPub' = IF matched THEN p + 1 ELSE nextPub
          /\ didReplace' = TRUE
          /\ maxExcessSeen' = Max(maxExcessSeen, IF refs1 > BudgetCap THEN refs1 - BudgetCap ELSE 0)
          /\ UNCHANGED <<running, connected, bootDomain, routes, streams,
                         inflightPage, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         didExcessClaim, didExcessReceipt, didExcessFence,
                         qos0State, qos0Violated>>

\* 6. Non-retained live message L (ver = 3) on topic 2 while subscribed.
AdmitLive ==
    /\ running /\ didF1 /\ ~didLive /\ routes # {} /\ nextPub <= MaxSlots
    /\ LET r == rev + 1
           p == nextPub
           ob1 == [obs EXCEPT ![p] = [
               state |-> "queued", loaded |-> FALSE, topic |-> 2, ver |-> 3,
               cause |-> 1, storeRev |-> r, ownerRev |-> 0, pub |-> p,
               expiring |-> FALSE, domain |-> bootDomain, beforeLive |-> FALSE
           ]]
           refs1 == TotalRefs(retained, ob1)
       IN /\ ChargeAllows(retained, obs, 1)
          /\ rev' = r
          /\ obs' = ob1
          /\ nextPub' = p + 1
          /\ didLive' = TRUE
          /\ UNCHANGED <<running, connected, bootDomain, retained, routes, streams,
                         inflightPage, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didReplace,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence, qos0State, qos0Violated>>

\* 7. Owner reads one WorkPage step from store in obligations_by_target_order
\*    (filtered by frontier <= MinActiveCutoff). Processes the earliest visible
\*    unloaded or stale-ownerRev row (1-row page split lets Disconnect happen
\*    before, between, or after pages) and unconditionally sets ownerRev = storeRev
\*    (unless mutated by "provisional-order-kept", which skips cutoff - 1 rows).
LoadWorkPage ==
    /\ running /\ connected
    /\ LET cands == WorkVisitSlots(obs, streams)
       IN /\ cands # {}
          /\ \E s \in cands :
              /\ \A other \in cands \ {s} : StoreOrderEarlier(obs[s], obs[other])
              /\ obs' = [obs EXCEPT ![s].loaded = TRUE, ![s].ownerRev = obs[s].storeRev]
              /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub, retained, routes,
                             streams, inflightPage, orderByRev, pageBudgetRefused,
                             didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                             didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                             wireLast, ghostConnVers, ackedVers,
                             orderViolated, ghostViolated, postUnsubPage, maxExcessSeen,
                             didExcessClaim, didExcessReceipt, didExcessFence,
                             qos0State, qos0Violated>>

\* 8. Owner plans one ReplayPage (at most 1 in flight, gated on sendable
\*    replay count unless mutated to count quarantined copies).
PlanReplayPage ==
    /\ running /\ connected /\ ~inflightPage.active /\ HasActiveStream(streams)
    /\ LET f == HeadStream(streams)
           gateCount == IF Mutation = "gate-counts-quarantined"
                        THEN Cardinality(UnfinishedReplaySlots(obs))
                        ELSE Cardinality(SendableReplaySlots(obs, bootDomain))
           lim == IF pageBudgetRefused /\ SendableReplaySlots(obs, bootDomain) = {}
                  THEN 1 ELSE 2
       IN /\ gateCount < GateLimit
          /\ inflightPage' = [
                 active |-> TRUE, filter |-> f,
                 expectedCutoff |-> streams[f].cutoff, limit |-> lim
             ]
          /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub, retained,
                         routes, streams, obs, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash,
                         didReboot, wireLast, ghostConnVers,
                         ackedVers, orderViolated, ghostViolated, postUnsubPage,
                         maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence, qos0State, qos0Violated>>

\* 9. Store executes ReplayPage: checks expected_cutoff_rev & route, walks up
\*    to NodeBudget trie nodes, enforces budget with limit=1 full-store bypass.
CommitReplayPage ==
    /\ running /\ inflightPage.active
    /\ LET f == inflightPage.filter
           st == streams[f]
           valid == (f \in routes) /\ st.active /\ (st.cutoff = inflightPage.expectedCutoff)
       IN IF ~valid
          THEN /\ inflightPage' = EmptyPage
               /\ pageBudgetRefused' = FALSE
               /\ orderByRev' = ShouldKeepOrderByRev(streams, FALSE, obs, bootDomain)
               /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub,
                              retained, routes, streams, obs,
                              didF1, didF2, didSecondSub, didUnsub, didReplace,
                              didLive, didPreInline, didPreFallback, didDisconnect,
                              didCrash, didReboot, wireLast, ghostConnVers,
                              ackedVers, orderViolated,
                              ghostViolated, postUnsubPage, maxExcessSeen,
                              didExcessClaim, didExcessReceipt, didExcessFence,
                              qos0State, qos0Violated>>
          ELSE LET start == st.after + 1
                   endNode == Min(2, st.after + NodeBudget)
                   visited == start..endNode
                   eligible(t) ==
                       /\ Matches(f, t)
                       /\ retained[t].ver > 0
                       /\ retained[t].storedRev <= st.cutoff
                       /\ ~(HideTopic1 /\ t = 1)
                       /\ ~(retained[t].expiring /\ retained[t].domain # bootDomain)
                   pick1 == IF 1 \in visited /\ eligible(1) THEN {1} ELSE {}
                   pick2 == IF 2 \in visited /\ eligible(2) /\ Cardinality(pick1) < inflightPage.limit
                            THEN {2} ELSE {}
                   chosen == pick1 \cup pick2
                   k == Cardinality(chosen)
                   emergency == (Mutation # "refused-page-on-full-store")
                                /\ inflightPage.limit = 1
                                /\ SendableReplaySlots(obs, bootDomain) = {}
                   refsAfter == TotalRefs(retained, obs) + k
                   fits == (k = 0) \/ (refsAfter <= BudgetCap) \/ emergency
               IN IF ~fits
                  THEN /\ inflightPage' = EmptyPage
                       /\ pageBudgetRefused' = TRUE
                       /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub,
                                      retained, routes, streams, obs, orderByRev,
                                      didF1, didF2, didSecondSub, didUnsub,
                                      didReplace, didLive, didPreInline,
                                      didPreFallback, didDisconnect, didCrash,
                                      didReboot, wireLast, ghostConnVers,
                                      ackedVers, orderViolated,
                                      ghostViolated, postUnsubPage, maxExcessSeen,
                                      didExcessClaim, didExcessReceipt,
                                      didExcessFence, qos0State, qos0Violated>>
                  ELSE /\ nextPub + k <= MaxSlots + 1
                       /\ LET r == rev + 1
                              obA == IF 1 \in chosen
                                     THEN [obs EXCEPT ![nextPub] = [
                                         state |-> "queued", loaded |-> FALSE, topic |-> 1,
                                         ver |-> retained[1].ver, cause |-> 2,
                                         storeRev |-> st.cutoff, ownerRev |-> 0,
                                         pub |-> nextPub,
                                         expiring |-> retained[1].expiring,
                                         domain |-> retained[1].domain,
                                         beforeLive |-> st.beforeLive
                                     ]]
                                     ELSE obs
                              p2 == IF 1 \in chosen THEN nextPub + 1 ELSE nextPub
                              obB == IF 2 \in chosen
                                     THEN [obA EXCEPT ![p2] = [
                                         state |-> "queued", loaded |-> FALSE, topic |-> 2,
                                         ver |-> retained[2].ver, cause |-> 2,
                                         storeRev |-> st.cutoff, ownerRev |-> 0,
                                         pub |-> p2,
                                         expiring |-> retained[2].expiring,
                                         domain |-> retained[2].domain,
                                         beforeLive |-> st.beforeLive
                                     ]]
                                     ELSE obA
                              exhausted == endNode = 2
                              st1 == IF exhausted
                                     THEN [streams EXCEPT ![f] = EmptyStream]
                                     ELSE [streams EXCEPT ![f].after = endNode]
                              excess == IF refsAfter > BudgetCap THEN refsAfter - BudgetCap ELSE 0
                          IN /\ rev' = r
                             /\ nextPub' = nextPub + k
                             /\ obs' = obB
                             /\ streams' = st1
                             /\ inflightPage' = EmptyPage
                             /\ pageBudgetRefused' = FALSE
                             /\ orderByRev' = ShouldKeepOrderByRev(st1, FALSE, obB, bootDomain)
                             /\ postUnsubPage' = (postUnsubPage \/ (f \notin routes))
                             /\ maxExcessSeen' = Max(maxExcessSeen, excess)
                             /\ UNCHANGED <<running, connected, bootDomain,
                                            retained, routes,
                                            didF1, didF2, didSecondSub, didUnsub,
                                            didReplace, didLive, didPreInline,
                                            didPreFallback, didDisconnect, didCrash,
                                            didReboot, wireLast, ghostConnVers,
                                            ackedVers, orderViolated,
                                            ghostViolated, didExcessClaim,
                                            didExcessReceipt, didExcessFence,
                                            qos0State, qos0Violated>>

\* 10. Owner claims (charges 0 refs, +1 exchange slot, +1 receipt slot) and
\*     sends the next visible sendable queued obligation on the wire.
SendNext ==
    /\ running /\ connected
    /\ ChargeAllows(retained, obs, 0)
    /\ LET cands == SendableQueued(obs, streams, bootDomain)
       IN /\ cands # {}
          /\ \E s \in cands :
              /\ \A other \in cands \ {s} : EarlierThan(obs[s], obs[other], orderByRev)
              /\ LET o == obs[s]
                     ob1 == [obs EXCEPT ![s].state = "sent"]
                     badRev == o.storeRev < wireLast[o.topic]
                     badGhost == GhostBadSend(o, ghostConnVers[o.topic])
                     clearEarly == (Mutation = "order-cleared-on-sent")
                                   /\ ~HasActiveStream(streams)
                                   /\ ~inflightPage.active
                                   /\ QueuedReplaySlots(ob1, bootDomain) = {}
                 IN /\ obs' = ob1
                    /\ wireLast' = [wireLast EXCEPT ![o.topic] = Max(@, o.storeRev)]
                    /\ ghostConnVers' = [ghostConnVers EXCEPT ![o.topic] = @ \cup {o.ver}]
                    /\ orderViolated' = (orderViolated \/ badRev)
                    /\ ghostViolated' = (ghostViolated \/ badGhost)
                    /\ orderByRev' = IF clearEarly THEN FALSE ELSE orderByRev
                    /\ didExcessClaim' = (didExcessClaim \/ (AllowExcessOps /\ TotalRefs(retained, obs) > BudgetCap))
                    /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub,
                                   retained, routes, streams, inflightPage,
                                   pageBudgetRefused,
                                   didF1, didF2, didSecondSub, didUnsub,
                                   didReplace, didLive, didPreInline, didPreFallback,
                                   didDisconnect, didCrash, didReboot,
                                   ackedVers, postUnsubPage,
                                   maxExcessSeen, didExcessReceipt,
                                   didExcessFence, qos0State, qos0Violated>>

\* 10b. Store writes a receipt (0 refs, +1 receipt slot) while TotalRefs > BudgetCap.
WriteReceiptUnderExcess ==
    /\ AllowExcessOps /\ running /\ TotalRefs(retained, obs) > BudgetCap
    /\ ~didExcessReceipt
    /\ ChargeAllows(retained, obs, 0)
    /\ didExcessReceipt' = TRUE
    /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub, retained, routes,
                   streams, inflightPage, obs, orderByRev, pageBudgetRefused,
                   didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                   didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                   wireLast, ghostConnVers, ackedVers, orderViolated, ghostViolated,
                   postUnsubPage, maxExcessSeen, didExcessClaim, didExcessFence,
                   qos0State, qos0Violated>>

\* 10c. Store writes a fence (0 refs, +1 receipt slot) while TotalRefs > BudgetCap.
WriteFenceUnderExcess ==
    /\ AllowExcessOps /\ running /\ TotalRefs(retained, obs) > BudgetCap
    /\ ~didExcessFence
    /\ ChargeAllows(retained, obs, 0)
    /\ didExcessFence' = TRUE
    /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub, retained, routes,
                   streams, inflightPage, obs, orderByRev, pageBudgetRefused,
                   didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                   didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                   wireLast, ghostConnVers, ackedVers, orderViolated, ghostViolated,
                   postUnsubPage, maxExcessSeen, didExcessClaim, didExcessReceipt,
                   qos0State, qos0Violated>>

\* 10d. Live non-retained QoS 0 admitted after reboot quarantine (or subscribe).
\*      Parks in the session queue while Qos0Held, else sends directly.
AdmitLiveQos0 ==
    /\ AllowLiveQos0 /\ running /\ connected /\ didF1 /\ routes # {}
    /\ (~AllowReboot \/ didReboot)
    /\ qos0State = "none"
    /\ LET held == Qos0Held(streams, inflightPage.active, obs, bootDomain, orderByRev)
           bad == ~held /\ (HasActiveStream(streams) \/ QueuedReplaySlots(obs, bootDomain) # {})
       IN /\ qos0State' = IF held THEN "parked" ELSE "delivered"
          /\ qos0Violated' = (qos0Violated \/ bad)
          /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub, retained, routes,
                         streams, inflightPage, obs, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                         wireLast, ghostConnVers, ackedVers, orderViolated, ghostViolated,
                         postUnsubPage, maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence>>

\* 10e. Outbound lane wake-up drains parked live QoS 0 once Qos0Held becomes FALSE.
DrainParkedQos0 ==
    /\ AllowLiveQos0 /\ running /\ connected /\ qos0State = "parked"
    /\ ~Qos0Held(streams, inflightPage.active, obs, bootDomain, orderByRev)
    /\ LET bad == HasActiveStream(streams) \/ QueuedReplaySlots(obs, bootDomain) # {}
       IN /\ qos0State' = "delivered"
          /\ qos0Violated' = (qos0Violated \/ bad)
          /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub, retained, routes,
                         streams, inflightPage, obs, orderByRev, pageBudgetRefused,
                         didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                         didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                         wireLast, ghostConnVers, ackedVers, orderViolated, ghostViolated,
                         postUnsubPage, maxExcessSeen, didExcessClaim, didExcessReceipt,
                         didExcessFence>>

\* 11. Client acknowledges one sent obligation (releases 1 ref, charges 1 receipt).
AckDelivery ==
    /\ running /\ connected
    /\ \E s \in Slots :
        /\ obs[s].state = "sent"
        /\ LET o == obs[s]
               ob1 == [obs EXCEPT ![s] = EmptyOb]
           IN /\ ChargeAllows(retained, ob1, 0)
              /\ obs' = ob1
              /\ ackedVers' = [ackedVers EXCEPT ![o.topic] = @ \cup {o.ver}]
              /\ orderByRev' = ShouldKeepOrderByRev(streams, inflightPage.active, ob1, bootDomain)
              /\ UNCHANGED <<running, connected, bootDomain, rev, nextPub,
                             retained, routes, streams, inflightPage,
                             pageBudgetRefused,
                             didF1, didF2, didSecondSub, didUnsub, didReplace,
                             didLive, didPreInline, didPreFallback, didDisconnect,
                             didCrash, didReboot, wireLast, ghostConnVers,
                             orderViolated, ghostViolated,
                             postUnsubPage, maxExcessSeen,
                             didExcessClaim, didExcessReceipt, didExcessFence,
                             qos0State, qos0Violated>>

\* 12. Client disconnects with at least two messages unacknowledged; resets
\*     sent rows to queued (keeping ownerRev!) and resets per-connection wire ghosts.
Disconnect ==
    /\ AllowDisconnect /\ running /\ connected /\ ~didDisconnect
    /\ Cardinality({s \in Slots : obs[s].state = "sent"}) >= 2
    /\ connected' = FALSE
    /\ didDisconnect' = TRUE
    /\ wireLast' = [t \in Topics |-> 0]
    /\ ghostConnVers' = [t \in Topics |-> {}]
    /\ obs' = [s \in Slots |->
        IF obs[s].state = "sent" THEN [obs[s] EXCEPT !.state = "queued"] ELSE obs[s]]
    /\ UNCHANGED <<running, bootDomain, rev, nextPub, retained, routes, streams,
                   inflightPage, orderByRev, pageBudgetRefused,
                   didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                   didPreInline, didPreFallback, didCrash, didReboot,
                   ackedVers, orderViolated, ghostViolated,
                   postUnsubPage, maxExcessSeen,
                   didExcessClaim, didExcessReceipt, didExcessFence,
                   qos0State, qos0Violated>>

\* 13. Client reconnects to its persistent session.
Reconnect ==
    /\ running /\ ~connected
    /\ connected' = TRUE
    /\ UNCHANGED <<running, bootDomain, rev, nextPub, retained, routes, streams,
                   inflightPage, obs, orderByRev, pageBudgetRefused,
                   didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                   didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                   wireLast, ghostConnVers, ackedVers,
                   orderViolated, ghostViolated, postUnsubPage, maxExcessSeen,
                   didExcessClaim, didExcessReceipt, didExcessFence,
                   qos0State, qos0Violated>>

\* 14. Process crash: volatile state lost; durable tables survive.
Crash ==
    /\ AllowCrash /\ running /\ didF1 /\ ~didCrash
    /\ running' = FALSE
    /\ connected' = FALSE
    /\ inflightPage' = EmptyPage
    /\ orderByRev' = FALSE
    /\ pageBudgetRefused' = FALSE
    /\ wireLast' = [t \in Topics |-> 0]
    /\ ghostConnVers' = [t \in Topics |-> {}]
    /\ obs' = [s \in Slots |->
        IF obs[s].state = "sent"
        THEN [obs[s] EXCEPT !.state = "queued", !.loaded = FALSE, !.ownerRev = 0]
        ELSE IF obs[s].state = "queued"
        THEN [obs[s] EXCEPT !.loaded = FALSE, !.ownerRev = 0]
        ELSE obs[s]]
    /\ didCrash' = TRUE
    /\ UNCHANGED <<bootDomain, rev, nextPub, retained, routes, streams,
                   didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                   didPreInline, didPreFallback, didDisconnect, didReboot,
                   ackedVers, orderViolated, ghostViolated,
                   postUnsubPage, maxExcessSeen,
                   didExcessClaim, didExcessReceipt, didExcessFence,
                   qos0State, qos0Violated>>

\* 15. Same-boot recovery: rebuilds orderByRev from durable streams OR
\*     order-bearing cause=2 replay obligations; recovery loads durable storeRev.
Recover ==
    /\ ~running
    /\ running' = TRUE
    /\ connected' = TRUE
    /\ orderByRev' = ShouldKeepOrderByRev(streams, FALSE, obs, bootDomain)
    /\ UNCHANGED <<bootDomain, rev, nextPub, retained, routes, streams,
                   inflightPage, obs, pageBudgetRefused,
                   didF1, didF2, didSecondSub, didUnsub, didReplace, didLive,
                   didPreInline, didPreFallback, didDisconnect, didCrash, didReboot,
                   wireLast, ghostConnVers, ackedVers,
                   orderViolated, ghostViolated, postUnsubPage, maxExcessSeen,
                   didExcessClaim, didExcessReceipt, didExcessFence,
                   qos0State, qos0Violated>>

\* 16. Reboot: new monotonic clock domain (bootDomain = 2), quarantining
\*     unfinished expiring copies from domain 1 (record 0033).
Reboot ==
    /\ AllowReboot /\ running /\ ~didReboot
    /\ \E s \in Slots : obs[s].state \in {"queued", "sent"} /\ obs[s].expiring /\ obs[s].domain = 1
    /\ LET ob1 == [s \in Slots |->
            IF obs[s].state \in {"queued", "sent"} /\ obs[s].expiring /\ obs[s].domain = 1
            THEN [obs[s] EXCEPT !.state = "quarantined", !.loaded = FALSE, !.ownerRev = 0]
            ELSE IF obs[s].state \in {"queued", "sent"}
            THEN [obs[s] EXCEPT !.state = "queued", !.loaded = FALSE, !.ownerRev = 0]
            ELSE obs[s]]
       IN /\ bootDomain' = 2
          /\ obs' = ob1
          /\ inflightPage' = EmptyPage
          /\ pageBudgetRefused' = FALSE
          /\ wireLast' = [t \in Topics |-> 0]
          /\ ghostConnVers' = [t \in Topics |-> {}]
          /\ orderByRev' = ShouldKeepOrderByRev(streams, FALSE, ob1, 2)
          /\ didReboot' = TRUE
          /\ UNCHANGED <<running, connected, rev, nextPub, retained, routes,
                         streams, didF1, didF2, didSecondSub, didUnsub,
                         didReplace, didLive, didPreInline, didPreFallback,
                         didDisconnect, didCrash, ackedVers,
                         orderViolated, ghostViolated, postUnsubPage, maxExcessSeen,
                         didExcessClaim, didExcessReceipt, didExcessFence,
                         qos0State, qos0Violated>>

\* 17. Terminal idle step.
Idle ==
    /\ running /\ connected
    /\ ~HasActiveStream(streams)
    /\ ~inflightPage.active
    /\ WorkVisitSlots(obs, streams) = {}
    /\ SendableQueued(obs, streams, bootDomain) = {}
    /\ {s \in Slots : obs[s].state = "sent"} = {}
    /\ (~AllowLiveQos0 \/ qos0State # "parked")
    /\ didF1
    /\ UNCHANGED vars

Next ==
    \/ AdmitPreInline
    \/ AdmitPreFallback
    \/ SubscribeF1
    \/ SubscribeF2
    \/ SecondSubscribeF1
    \/ UnsubscribeF1
    \/ ReplaceRetained
    \/ AdmitLive
    \/ LoadWorkPage
    \/ PlanReplayPage
    \/ CommitReplayPage
    \/ SendNext
    \/ WriteReceiptUnderExcess
    \/ WriteFenceUnderExcess
    \/ AdmitLiveQos0
    \/ DrainParkedQos0
    \/ AckDelivery
    \/ Disconnect
    \/ Reconnect
    \/ Crash
    \/ Recover
    \/ Reboot
    \/ Idle

FairProgress ==
    /\ WF_vars(LoadWorkPage)
    /\ WF_vars(PlanReplayPage)
    /\ WF_vars(CommitReplayPage)
    /\ WF_vars(SendNext)
    /\ WF_vars(DrainParkedQos0)
    /\ WF_vars(AckDelivery)
    /\ WF_vars(Reconnect)
    /\ WF_vars(Recover)

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ FairProgress

\* =========================================================================
\* Safety invariants
\* =========================================================================

TypeOK ==
    /\ running \in BOOLEAN /\ connected \in BOOLEAN /\ bootDomain \in {1, 2}
    /\ rev \in 1..25 /\ nextPub \in 1..(MaxSlots + 1)
    /\ routes \subseteq Filters
    /\ orderByRev \in BOOLEAN /\ pageBudgetRefused \in BOOLEAN
    /\ orderViolated \in BOOLEAN /\ ghostViolated \in BOOLEAN
    /\ postUnsubPage \in BOOLEAN
    /\ didExcessClaim \in BOOLEAN /\ didExcessReceipt \in BOOLEAN
    /\ didExcessFence \in BOOLEAN
    /\ qos0State \in {"none", "parked", "delivered"}
    /\ qos0Violated \in BOOLEAN

\* Live QoS 0 ordering safety: live QoS 0 never overtakes an active stream
\* or an unsent sendable replay copy.
Qos0Order == ~qos0Violated

\* Implementation-key ordering invariant.
MonotoneTopicOrder == ~orderViolated

\* Implementation-independent ghost invariant (knows nothing of orderRev).
GhostMonotoneOrder == ~ghostViolated

\* MQTT-3.10.4-2: no ReplayPage commits for an unsubscribed filter.
NoPageAfterUnsubscribe ==
    /\ ~postUnsubPage
    /\ \A f \in Filters : streams[f].active => f \in routes

\* On overlap topic 2, once subscribed filter(s) drained and all obligations
\* finished, either V1 was delivered or replaced by V2 and V2 was delivered.
NoMissedUnreplaced ==
    (didF1 /\ (routes # {}) /\ ~HasActiveStream(streams) /\ ~inflightPage.active
     /\ (\A s \in Slots : ~(obs[s].state \in {"queued", "sent"} /\ obs[s].topic = 2)))
    => (1 \in ackedVers[2] \/ (didReplace /\ 2 \in ackedVers[2]))

\* Full-store emergency excess invariant: at most 1 excess ref on a single
\* boot, plus at most 1 retained quarantined cause=2 ref per reboot.
ExcessBounded ==
    /\ TotalRefs(retained, obs) <= BudgetCap + 1 + Cardinality(QuarantinedReplaySlots(obs, bootDomain))
    /\ maxExcessSeen <= bootDomain

\* Reopening fit_check invariant (record 0048):
\* fit_check compares a limit only if run.limit < meta.limit (or formula
\* constants changed); same/higher limits always reopen without refusal,
\* lowered limits compare raw held usage with zero allowance.
FitCheckPasses(runLimit, metaLimit) ==
    (runLimit < metaLimit) => (TotalRefs(retained, obs) <= runLimit)

FitCheckOpens ==
    /\ FitCheckPasses(BudgetCap, BudgetCap)
    /\ FitCheckPasses(BudgetCap + 1, BudgetCap)
    /\ (TotalRefs(retained, obs) >= BudgetCap => ~FitCheckPasses(BudgetCap - 1, BudgetCap))

\* =========================================================================
\* Liveness properties (checked under FairSpec)
\* =========================================================================

HeldLiveDelivered ==
    didLive ~> (3 \in ackedVers[2])

LiveQos0Delivered ==
    (qos0State = "parked") ~> (qos0State = "delivered")

\* =========================================================================
\* Reach witnesses
\* =========================================================================

NoFullStoreWitness ==
    ~(StoreFull /\ didLive /\ HasActiveStream(streams)
      /\ TotalRefs(retained, obs) = BudgetCap)

NoQuarantineWitness ==
    ~(didReboot /\ didLive /\ HasActiveStream(streams)
      /\ \E s \in Slots : obs[s].state = "quarantined")

NoHiddenWitness ==
    ~(HideTopic1 /\ didLive /\ HasActiveStream(streams) /\ streams[1].after = 1)

NoExcessOpsWitness ==
    ~(didExcessClaim /\ didExcessReceipt /\ didExcessFence)

NoQos0AfterQuarantineWitness ==
    ~(didReboot /\ qos0State = "delivered"
      /\ \E s \in Slots : obs[s].state = "quarantined")
=============================================================================
