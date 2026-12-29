-------------------------- MODULE MRetainedPages ---------------------------
(* Retained messages served in pages.                                        *)
(*                                                                           *)
(* Rules modelled:                                                           *)
(* 1. Replays carry (cutoff, place, filter, frozen qos, after); SUBSCRIBE    *)
(*    never touches earlier replays and opens none if filter matches nothing;*)
(*    UNSUBSCRIBE ends those of its filter; SessionEnd ends all.             *)
(* 2. Old values [birth, end) are kept on Set/Clear if an open cutoff lies   *)
(*    in [birth, end). Expired values swept by Expire are not kept.          *)
(* 3. Each old value is handed to the greatest open cutoff in [birth, end).  *)
(*    Reclaim runs ONLY between groups (never inside a command or WAL replay)*)
(*    handing closed cutoffs' values to a lower open cutoff or letting go.   *)
(* 4. Cap runs ONLY between groups, evicting oldest old values without       *)
(*    moving any cutoff; affected replays pass over and count overtaken.     *)
(* 5. WAL page frames record BOTH served publication IDs and `after_topic`;  *)
(*    recovery copies the named IDs and sets `after_topic` without walking.  *)
(* 6. Groups are cut before a page following a command of the SAME session,  *)
(*    not before a page following a publication of another session.          *)
(*    A restarted store may hold a superset of live `old` and still agree.   *)

EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    MAX_REV,             (* bound on commit revisions                        *)
    OLD_CAP,             (* cap on kept old values (Rule 4)                  *)
    TRACK_REACH,         (* TRUE only in reach-* configs                     *)
    MUT_LIVE_QOS,        (* Rule 1 mutant: read current routes[f] on Page    *)
    MUT_KEEP_EXPIRED,    (* Rule 2 mutant: Expire keeps expired value in old *)
    MUT_MIN_CUTOFF_ONLY, (* Rule 3 mutant: reclaim only end <= min cutoff    *)
    MUT_MOVE_CUTOFF,     (* Rule 4 mutant: CapStep raises overtaken cutoff   *)
    MUT_NO_AFTER,        (* Rule 5 mutant: frame names IDs only, re-walks    *)
    MUT_NO_SAME_SPLIT    (* Rule 6 mutant: allow [Unsub, Page] in one group  *)

ASSUME /\ MAX_REV \in Nat \ {0}
       /\ OLD_CAP \in Nat
       /\ {TRACK_REACH, MUT_LIVE_QOS, MUT_KEEP_EXPIRED, MUT_MIN_CUTOFF_ONLY,
           MUT_MOVE_CUTOFF, MUT_NO_AFTER, MUT_NO_SAME_SPLIT} \subseteq BOOLEAN

TOPICS == {1, 2}
FILTERS == {"all", "t1"}
NONE == [id |-> 0, birth |-> 0, qos |-> 0, exp |-> FALSE]

Matches(f, t) == (f = "all") \/ (f = "t1" /\ t = 1)
Min(a, b) == IF a <= b THEN a ELSE b

OpenCutoffs(rs) == {r.cutoff : r \in rs}

OpenIn(rs, b, e) == {c \in OpenCutoffs(rs) : b <= c /\ c < e}

NeededBy(rs, b, e) == OpenIn(rs, b, e) # {}

GreatestIn(S) == CHOOSE c \in S : \A d \in S : c >= d

LeastIn(S) == CHOOSE c \in S : \A d \in S : c <= d

FirstReplay(rs) ==
    CHOOSE r \in rs :
        \A q \in rs :
            r.cutoff < q.cutoff \/ (r.cutoff = q.cutoff /\ r.place <= q.place)

Cover(c, o, t, cut) ==
    IF c[t].id # 0 /\ c[t].birth <= cut
    THEN [val |-> c[t], fromOld |-> FALSE]
    ELSE LET olds == {v \in o : v.topic = t /\ v.birth <= cut /\ cut < v.end}
         IN IF olds # {}
            THEN LET v == CHOOSE x \in olds : TRUE
                 IN [val |-> [id |-> v.id, birth |-> v.birth, qos |-> v.qos, exp |-> v.exp],
                     fromOld |-> TRUE]
            ELSE [val |-> NONE, fromOld |-> FALSE]

TopicExists(c, o, t) ==
    c[t].id # 0 \/ \E v \in o : v.topic = t

LiveIds(c, o) ==
    {c[t].id : t \in {x \in TOPICS : c[x].id # 0}} \cup {v.id : v \in o}

\* Live page walk (PAGE_LIMIT = 1, EMPTY_NODE_BUDGET = 1 when t1 exists and is skipped).
PageWalkLive(c, o, rt, r) ==
    LET grantQos == IF MUT_LIVE_QOS /\ rt[r.filter] # -1 THEN rt[r.filter] ELSE r.qos
        c1 == IF r.after < 1 /\ Matches(r.filter, 1) THEN Cover(c, o, 1, r.cutoff) ELSE [val |-> NONE, fromOld |-> FALSE]
        ok1 == c1.val.id # 0 /\ ~c1.val.exp
        t1Exists == r.after < 1 /\ Matches(r.filter, 1) /\ TopicExists(c, o, 1)
        c2 == IF r.after < 2 /\ Matches(r.filter, 2) THEN Cover(c, o, 2, r.cutoff) ELSE [val |-> NONE, fromOld |-> FALSE]
        ok2 == c2.val.id # 0 /\ ~c2.val.exp
        lost1 == r.after < 1 /\ 1 \in r.lost /\ ~ok1
        lost2 == r.after < 2 /\ 2 \in r.lost /\ ~ok2
    IN IF ok1
       THEN [named |-> <<c1.val.id>>,
             after |-> IF Matches(r.filter, 2) THEN 1 ELSE 0,
             fromOld |-> c1.fromOld,
             item |-> [topic |-> 1, id |-> c1.val.id, qos |-> Min(c1.val.qos, grantQos)],
             passedLost |-> FALSE]
       ELSE IF t1Exists /\ Matches(r.filter, 2)
            THEN [named |-> <<>>, after |-> 1, fromOld |-> FALSE, item |-> NONE, passedLost |-> lost1]
            ELSE IF ok2
                 THEN [named |-> <<c2.val.id>>,
                       after |-> 0,
                       fromOld |-> c2.fromOld,
                       item |-> [topic |-> 2, id |-> c2.val.id, qos |-> Min(c2.val.qos, grantQos)],
                       passedLost |-> lost1]
                 ELSE [named |-> <<>>, after |-> 0, fromOld |-> FALSE, item |-> NONE,
                       passedLost |-> (lost1 \/ lost2)]

\* WAL replay walk when MUT_NO_AFTER = TRUE (Rule 5 broken: no `after` in frame, re-walks trie).
PageWalkNoAfter(c, o, r, named) ==
    LET c1 == IF r.after < 1 /\ Matches(r.filter, 1) THEN Cover(c, o, 1, r.cutoff) ELSE [val |-> NONE, fromOld |-> FALSE]
        ok1 == c1.val.id # 0 /\ Len(named) > 0 /\ Head(named) = c1.val.id
        t1Exists == r.after < 1 /\ Matches(r.filter, 1) /\ TopicExists(c, o, 1)
        c2 == IF r.after < 2 /\ Matches(r.filter, 2) THEN Cover(c, o, 2, r.cutoff) ELSE [val |-> NONE, fromOld |-> FALSE]
        ok2 == c2.val.id # 0 /\ Len(named) > 0 /\ Head(named) = c2.val.id
    IN IF ok1
       THEN [served |-> <<c1.val.id>>, after |-> IF Matches(r.filter, 2) THEN 1 ELSE 0]
       ELSE IF t1Exists /\ Matches(r.filter, 2)
            THEN [served |-> <<>>, after |-> 1]
            ELSE IF ok2
                 THEN [served |-> <<c2.val.id>>, after |-> 0]
                 ELSE [served |-> <<>>, after |-> 0]

\* Strip oracle-only fields from replays when comparing durable state across restart.
DurableReplays(rs) ==
    {[cutoff |-> r.cutoff, place |-> r.place, filter |-> r.filter,
      qos |-> r.qos, after |-> r.after] : r \in rs}

\* Strip owner from old values when checking superset relation (owner is derived).
CoreOld(o) ==
    {[topic |-> v.topic, id |-> v.id, birth |-> v.birth, end |-> v.end,
      qos |-> v.qos, exp |-> v.exp] : v \in o}

\* Check one served delivery against replay `r`'s frozen snapshot and options.
DeliveryOk(r, item) ==
    LET snap == IF item.topic = 1 THEN r.s1 ELSE r.s2
    IN /\ item.id <= r.origCutoff
       /\ item.topic \notin {g.topic : g \in r.got}
       /\ snap.id = item.id
       /\ ~snap.exp
       /\ item.qos = Min(snap.qos, r.qos)

\* Check completeness when replay `r` finishes (`after = 0`).
ReplayCompleteOk(r, gotNow, overtakenNow) ==
    LET checkTopic(t, snap) ==
            IF ~Matches(r.filter, t) \/ snap.id = 0 \/ snap.exp
            THEN TRUE
            ELSE IF \E g \in gotNow : g.topic = t
                 THEN TRUE
                 ELSE (t \in r.lost /\ overtakenNow)
    IN checkTopic(1, r.s1) /\ checkTopic(2, r.s2)

-----------------------------------------------------------------------------

VARIABLES
    \* Live store state
    rev, cur, old, closed, routes, replays,
    \* Shadow WAL-replayed store state (from last Checkpoint; no Reclaim/Cap)
    rRev, rCur, rOld, rRoutes, rReplays,
    \* Safety violation latches
    badDelivery, badComplete, badNewer, badDup, expiredKept, walCorrupt, walMismatch,
    \* Reachability witness flags (populated only when TRACK_REACH = TRUE)
    reached

vars == <<rev, cur, old, closed, routes, replays,
          rRev, rCur, rOld, rRoutes, rReplays,
          badDelivery, badComplete, badNewer, badDup, expiredKept, walCorrupt, walMismatch,
          reached>>

Init ==
    /\ rev = 0
    /\ cur = [t \in TOPICS |-> NONE]
    /\ old = {}
    /\ closed = {}
    /\ routes = [f \in FILTERS |-> -1]
    /\ replays = {}
    /\ rRev = 0
    /\ rCur = [t \in TOPICS |-> NONE]
    /\ rOld = {}
    /\ rRoutes = [f \in FILTERS |-> -1]
    /\ rReplays = {}
    /\ badDelivery = FALSE
    /\ badComplete = FALSE
    /\ badNewer = FALSE
    /\ badDup = FALSE
    /\ expiredKept = FALSE
    /\ walCorrupt = FALSE
    /\ walMismatch = FALSE
    /\ reached = {}

-----------------------------------------------------------------------------
(* Durable commands: live store and shadow WAL replay execute each frame.    *)
(* Rules 3 & 4: neither reclaim nor cap runs inside any command.             *)

Set(t, e) ==
    /\ rev < MAX_REV
    /\ LET nr == rev + 1
           prev == cur[t]
           ins == IF prev.id # 0 /\ NeededBy(replays, prev.birth, nr)
                  THEN {[topic |-> t, id |-> prev.id, birth |-> prev.birth, end |-> nr,
                         qos |-> prev.qos, exp |-> prev.exp,
                         owner |-> GreatestIn(OpenIn(replays, prev.birth, nr))]}
                  ELSE {}
           nv == [id |-> nr, birth |-> nr, qos |-> 1, exp |-> e]
           rPrev == rCur[t]
           rIns == IF rPrev.id # 0 /\ NeededBy(rReplays, rPrev.birth, nr)
                   THEN {[topic |-> t, id |-> rPrev.id, birth |-> rPrev.birth, end |-> nr,
                          qos |-> rPrev.qos, exp |-> rPrev.exp,
                          owner |-> GreatestIn(OpenIn(rReplays, rPrev.birth, nr))]}
                   ELSE {}
       IN /\ rev' = nr
          /\ cur' = [cur EXCEPT ![t] = nv]
          /\ old' = old \cup ins
          /\ rRev' = rRev + 1
          /\ rCur' = [rCur EXCEPT ![t] = nv]
          /\ rOld' = rOld \cup rIns
          /\ UNCHANGED <<closed, routes, replays, rRoutes, rReplays,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

Clear(t) ==
    /\ rev < MAX_REV
    /\ cur[t].id # 0
    /\ LET nr == rev + 1
           prev == cur[t]
           ins == IF NeededBy(replays, prev.birth, nr)
                  THEN {[topic |-> t, id |-> prev.id, birth |-> prev.birth, end |-> nr,
                         qos |-> prev.qos, exp |-> prev.exp,
                         owner |-> GreatestIn(OpenIn(replays, prev.birth, nr))]}
                  ELSE {}
           rPrev == rCur[t]
           rIns == IF rPrev.id # 0 /\ NeededBy(rReplays, rPrev.birth, nr)
                   THEN {[topic |-> t, id |-> rPrev.id, birth |-> rPrev.birth, end |-> nr,
                          qos |-> rPrev.qos, exp |-> rPrev.exp,
                          owner |-> GreatestIn(OpenIn(rReplays, rPrev.birth, nr))]}
                   ELSE {}
       IN /\ rev' = nr
          /\ cur' = [cur EXCEPT ![t] = NONE]
          /\ old' = old \cup ins
          /\ rRev' = rRev + 1
          /\ rCur' = [rCur EXCEPT ![t] = NONE]
          /\ rOld' = rOld \cup rIns
          /\ UNCHANGED <<closed, routes, replays, rRoutes, rReplays,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

(* Rule 2: expired value is NOT kept in old values (unless MUT_KEEP_EXPIRED). *)
Expire(t) ==
    /\ rev < MAX_REV
    /\ cur[t].id # 0 /\ cur[t].exp
    /\ LET nr == rev + 1
           prev == cur[t]
           ins == IF MUT_KEEP_EXPIRED /\ NeededBy(replays, prev.birth, nr)
                  THEN {[topic |-> t, id |-> prev.id, birth |-> prev.birth, end |-> nr,
                         qos |-> prev.qos, exp |-> prev.exp,
                         owner |-> GreatestIn(OpenIn(replays, prev.birth, nr))]}
                  ELSE {}
           rPrev == rCur[t]
           rIns == IF MUT_KEEP_EXPIRED /\ rPrev.id # 0 /\ NeededBy(rReplays, rPrev.birth, nr)
                   THEN {[topic |-> t, id |-> rPrev.id, birth |-> rPrev.birth, end |-> nr,
                          qos |-> rPrev.qos, exp |-> rPrev.exp,
                          owner |-> GreatestIn(OpenIn(rReplays, rPrev.birth, nr))]}
                   ELSE {}
       IN /\ rev' = nr
          /\ cur' = [cur EXCEPT ![t] = NONE]
          /\ old' = old \cup ins
          /\ rRev' = rRev + 1
          /\ rCur' = [rCur EXCEPT ![t] = NONE]
          /\ rOld' = rOld \cup rIns
          /\ expiredKept' = (expiredKept \/ (ins # {}))
          /\ UNCHANGED <<closed, routes, replays, rRoutes, rReplays,
                         badDelivery, badComplete, badNewer, badDup,
                         walCorrupt, walMismatch, reached>>

(* Rule 1: SUBSCRIBE never touches earlier replays; opens none if filter matches nothing; *)
(* session has at most 2 open replays (= Cardinality(FILTERS)).                           *)
Subscribe(f, q) ==
    /\ rev < MAX_REV
    /\ Cardinality(replays) < 2
    /\ LET nr == rev + 1
           opens == \E t \in TOPICS : Matches(f, t) /\ cur[t].id # 0
           newR == [cutoff |-> nr, origCutoff |-> nr, place |-> 0, filter |-> f,
                    qos |-> q, after |-> 0, overtaken |-> FALSE,
                    s1 |-> cur[1], s2 |-> cur[2], got |-> {}, lost |-> {}]
           rOpens == \E t \in TOPICS : Matches(f, t) /\ rCur[t].id # 0
           rNewR == [cutoff |-> rRev + 1, origCutoff |-> rRev + 1, place |-> 0, filter |-> f,
                     qos |-> q, after |-> 0, overtaken |-> FALSE,
                     s1 |-> rCur[1], s2 |-> rCur[2], got |-> {}, lost |-> {}]
       IN /\ rev' = nr
          /\ routes' = [routes EXCEPT ![f] = q]
          /\ replays' = IF opens THEN replays \cup {newR} ELSE replays
          /\ rRev' = rRev + 1
          /\ rRoutes' = [rRoutes EXCEPT ![f] = q]
          /\ rReplays' = IF rOpens THEN rReplays \cup {rNewR} ELSE rReplays
          /\ UNCHANGED <<cur, old, closed, rCur, rOld,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

(* Rule 1: SUBSCRIBE with two filters in one packet shares one cutoff (place 0 and 1). *)
SubscribeTwo ==
    /\ rev < MAX_REV
    /\ replays = {}
    /\ cur[1].id # 0 /\ cur[2].id # 0
    /\ LET nr == rev + 1
           r0 == [cutoff |-> nr, origCutoff |-> nr, place |-> 0, filter |-> "t1",
                  qos |-> 0, after |-> 0, overtaken |-> FALSE,
                  s1 |-> cur[1], s2 |-> cur[2], got |-> {}, lost |-> {}]
           r1 == [cutoff |-> nr, origCutoff |-> nr, place |-> 1, filter |-> "all",
                  qos |-> 1, after |-> 0, overtaken |-> FALSE,
                  s1 |-> cur[1], s2 |-> cur[2], got |-> {}, lost |-> {}]
       IN /\ rev' = nr
          /\ routes' = [all |-> 1, t1 |-> 0]
          /\ replays' = {r0, r1}
          /\ rRev' = rRev + 1
          /\ rRoutes' = [all |-> 1, t1 |-> 0]
          /\ rReplays' = {r0, r1}
          /\ UNCHANGED <<cur, old, closed, rCur, rOld,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

(* Rule 1: UNSUBSCRIBE ends all replays of filter f; closed cutoffs await ReclaimStep. *)
Unsubscribe(f) ==
    /\ rev < MAX_REV
    /\ routes[f] # -1
    /\ LET rem == {r \in replays : r.filter # f}
           newlyClosed == OpenCutoffs(replays) \ OpenCutoffs(rem)
           rRem == {r \in rReplays : r.filter # f}
       IN /\ rev' = rev + 1
          /\ routes' = [routes EXCEPT ![f] = -1]
          /\ replays' = rem
          /\ closed' = closed \cup newlyClosed
          /\ rRev' = rRev + 1
          /\ rRoutes' = [rRoutes EXCEPT ![f] = -1]
          /\ rReplays' = rRem
          /\ UNCHANGED <<cur, old, rCur, rOld,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

(* Rule 1: SessionEnd ends all replays; closed cutoffs await ReclaimStep. *)
SessionEnd ==
    /\ rev < MAX_REV
    /\ (replays # {} \/ \E f \in FILTERS : routes[f] # -1)
    /\ LET newlyClosed == OpenCutoffs(replays)
       IN /\ rev' = rev + 1
          /\ routes' = [f \in FILTERS |-> -1]
          /\ replays' = {}
          /\ closed' = closed \cup newlyClosed
          /\ rRev' = rRev + 1
          /\ rRoutes' = [f \in FILTERS |-> -1]
          /\ rReplays' = {}
          /\ UNCHANGED <<cur, old, rCur, rOld,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

(* Single ReplayPage commit (Rule 5: frame carries named IDs and `after`). *)
Page ==
    /\ rev < MAX_REV
    /\ replays # {}
    /\ LET r == FirstReplay(replays)
           p == PageWalkLive(cur, old, routes, r)
           hasItem == Len(p.named) = 1
           gotNow == IF hasItem THEN r.got \cup {p.item} ELSE r.got
           ovNow == r.overtaken \/ p.passedLost
           rem == IF p.after = 0
                  THEN replays \ {r}
                  ELSE (replays \ {r}) \cup {[r EXCEPT !.after = p.after, !.got = gotNow, !.overtaken = ovNow]}
           newlyClosed == OpenCutoffs(replays) \ OpenCutoffs(rem)
           \* Shadow WAL replay of the page frame
           rr == FirstReplay(rReplays)
           rServed == IF MUT_NO_AFTER THEN PageWalkNoAfter(rCur, rOld, rr, p.named)
                      ELSE [served |-> IF hasItem /\ Head(p.named) \in LiveIds(rCur, rOld) THEN p.named ELSE <<>>,
                            after  |-> p.after]
           \* Remember cap-evicted topics already skipped by a committed page on `rr.lost`.
           rLost == rr.lost \cup {t \in r.lost : p.after = 0 \/ t <= p.after}
           rRem == IF rServed.after = 0
                   THEN rReplays \ {rr}
                   ELSE (rReplays \ {rr}) \cup {[rr EXCEPT !.after = rServed.after, !.got = gotNow,
                                                           !.overtaken = ovNow, !.lost = rLost]}
       IN /\ rev' = rev + 1
          /\ replays' = rem
          /\ closed' = closed \cup newlyClosed
          /\ rRev' = rRev + 1
          /\ rReplays' = rRem
          /\ badDelivery' = (badDelivery \/ (hasItem /\ ~DeliveryOk(r, p.item)))
          /\ badNewer' = (badNewer \/ (hasItem /\ p.item.id > r.origCutoff))
          /\ badDup' = (badDup \/ (hasItem /\ p.item.topic \in {g.topic : g \in r.got}))
          /\ badComplete' = (badComplete \/ (p.after = 0 /\ ~ReplayCompleteOk(r, gotNow, ovNow)))
          /\ walMismatch' = (walMismatch \/ rServed.served # p.named \/ rServed.after # p.after)
          /\ reached' = IF TRACK_REACH
                        THEN reached
                             \cup (IF hasItem /\ p.fromOld THEN {"old"} ELSE {})
                             \cup (IF p.passedLost THEN {"cap"} ELSE {})
                        ELSE reached
          /\ UNCHANGED <<cur, old, routes, rCur, rOld, rRoutes, expiredKept, walCorrupt>>

(* Rule 6: 2-command group [Set(t), Page(r)] — another session's publish before Page. *)
(* Pre-group ruling runs on (cur, old) and frames (named, after).                     *)
GroupPubThenPage(t) ==
    /\ rev + 2 <= MAX_REV
    /\ replays # {}
    /\ LET r == FirstReplay(replays)
           p == PageWalkLive(cur, old, routes, r)
           hasItem == Len(p.named) = 1
           \* Execute Set(t) on live and shadow WAL store (no CapStep inside group!)
           nr1 == rev + 1
           prev == cur[t]
           ins == IF prev.id # 0 /\ NeededBy(replays, prev.birth, nr1)
                  THEN {[topic |-> t, id |-> prev.id, birth |-> prev.birth, end |-> nr1,
                         qos |-> prev.qos, exp |-> prev.exp,
                         owner |-> GreatestIn(OpenIn(replays, prev.birth, nr1))]}
                  ELSE {}
           nv == [id |-> nr1, birth |-> nr1, qos |-> 1, exp |-> FALSE]
           cur1 == [cur EXCEPT ![t] = nv]
           old1 == old \cup ins
           rPrev == rCur[t]
           rIns == IF rPrev.id # 0 /\ NeededBy(rReplays, rPrev.birth, nr1)
                   THEN {[topic |-> t, id |-> rPrev.id, birth |-> rPrev.birth, end |-> nr1,
                          qos |-> rPrev.qos, exp |-> rPrev.exp,
                          owner |-> GreatestIn(OpenIn(rReplays, rPrev.birth, nr1))]}
                   ELSE {}
           rCur1 == [rCur EXCEPT ![t] = nv]
           rOld1 == rOld \cup rIns
           \* Live Page executes from (named, after)
           liveServed == IF hasItem /\ Head(p.named) \in LiveIds(cur1, old1) THEN p.named ELSE <<>>
           liveHas == Len(liveServed) = 1
           gotNow == IF liveHas THEN r.got \cup {p.item} ELSE r.got
           ovNow == r.overtaken \/ p.passedLost
           rem == IF p.after = 0
                  THEN replays \ {r}
                  ELSE (replays \ {r}) \cup {[r EXCEPT !.after = p.after, !.got = gotNow, !.overtaken = ovNow]}
           newlyClosed == OpenCutoffs(replays) \ OpenCutoffs(rem)
           \* Shadow WAL replay of Page on (rCur1, rOld1)
           rr == FirstReplay(rReplays)
           rPage == IF MUT_NO_AFTER THEN PageWalkNoAfter(rCur1, rOld1, rr, p.named)
                    ELSE [served |-> IF hasItem /\ Head(p.named) \in LiveIds(rCur1, rOld1) THEN p.named ELSE <<>>,
                          after  |-> p.after]
           rLost == rr.lost \cup {x \in r.lost : p.after = 0 \/ x <= p.after}
           rRem == IF rPage.after = 0
                   THEN rReplays \ {rr}
                   ELSE (rReplays \ {rr}) \cup {[rr EXCEPT !.after = rPage.after, !.got = gotNow,
                                                           !.overtaken = ovNow, !.lost = rLost]}
       IN /\ rev' = rev + 2
          /\ cur' = cur1
          /\ old' = old1
          /\ replays' = rem
          /\ closed' = closed \cup newlyClosed
          /\ rRev' = rRev + 2
          /\ rCur' = rCur1
          /\ rOld' = rOld1
          /\ rReplays' = rRem
          /\ badDelivery' = (badDelivery \/ (liveHas /\ ~DeliveryOk(r, p.item)))
          /\ badNewer' = (badNewer \/ (liveHas /\ p.item.id > r.origCutoff))
          /\ badDup' = (badDup \/ (liveHas /\ p.item.topic \in {g.topic : g \in r.got}))
          /\ badComplete' = (badComplete \/ (p.after = 0 /\ ~ReplayCompleteOk(r, gotNow, ovNow)))
          /\ walMismatch' = (walMismatch \/ rPage.served # liveServed \/ rPage.after # p.after)
          /\ reached' = IF TRACK_REACH
                        THEN reached
                             \cup (IF liveHas THEN {"gpub"} ELSE {})
                             \cup (IF liveHas /\ p.fromOld THEN {"old"} ELSE {})
                             \cup (IF p.passedLost THEN {"cap"} ELSE {})
                        ELSE reached
          /\ UNCHANGED <<routes, rRoutes, expiredKept, walCorrupt>>

(* Failed group flush containing a SUBSCRIBE: atomic rollback (neither store changes). *)
GroupFailSub(f, q) ==
    /\ rev < MAX_REV
    /\ Cardinality(replays) < 2
    /\ reached' = IF TRACK_REACH THEN reached \cup {"gfail"} ELSE reached
    /\ UNCHANGED <<rev, cur, old, closed, routes, replays,
                   rRev, rCur, rOld, rRoutes, rReplays,
                   badDelivery, badComplete, badNewer, badDup, expiredKept, walCorrupt, walMismatch>>

(* Rule 6 mutant action: [Unsubscribe(f), Page(r)] without same-session split. *)
GroupUnsubThenPage(f) ==
    /\ MUT_NO_SAME_SPLIT
    /\ rev + 2 <= MAX_REV
    /\ replays # {}
    /\ routes[f] # -1
    /\ LET r == FirstReplay(replays)
           p == PageWalkLive(cur, old, routes, r)
           rem1 == {q \in replays : q.filter # f}
           gone == r \notin rem1
           newlyClosed == OpenCutoffs(replays) \ OpenCutoffs(rem1)
       IN /\ rev' = IF gone THEN rev + 1 ELSE rev + 2
          /\ routes' = [routes EXCEPT ![f] = -1]
          /\ rRev' = IF gone THEN rRev + 1 ELSE rRev + 2
          /\ rRoutes' = [rRoutes EXCEPT ![f] = -1]
          /\ IF gone
             THEN /\ replays' = rem1
                  /\ rReplays' = {q \in rReplays : q.filter # f}
                  /\ closed' = closed \cup newlyClosed
                  /\ walCorrupt' = (walCorrupt \/ Len(p.named) > 0)
                  /\ UNCHANGED <<badDelivery, badComplete, badNewer, badDup, walMismatch>>
             ELSE /\ LET rem2 == IF p.after = 0 THEN rem1 \ {r}
                                 ELSE (rem1 \ {r}) \cup {[r EXCEPT !.after = p.after]}
                         rRem1 == {q \in rReplays : q.filter # f}
                         rr == FirstReplay(rRem1)
                         rRem2 == IF p.after = 0 THEN rRem1 \ {rr}
                                  ELSE (rRem1 \ {rr}) \cup {[rr EXCEPT !.after = p.after]}
                     IN /\ replays' = rem2
                        /\ rReplays' = rRem2
                        /\ closed' = closed \cup (OpenCutoffs(replays) \ OpenCutoffs(rem2))
                        /\ UNCHANGED <<badDelivery, badComplete, badNewer, badDup, walCorrupt, walMismatch>>
          /\ UNCHANGED <<cur, old, rCur, rOld, expiredKept, reached>>

-----------------------------------------------------------------------------
(* Between-group maintenance (Rules 3 & 4): live store only, NEVER WAL replay.*)

(* Rule 3: hand over or drop old values owned by one closed cutoff. *)
ReclaimStep ==
    /\ closed # {}
    /\ LET c == CHOOSE x \in closed : TRUE
           stay == {v \in old : v.owner # c}
           mine == {v \in old : v.owner = c}
           handed == IF MUT_MIN_CUTOFF_ONLY
                     THEN IF replays = {} THEN {}
                          ELSE {v \in mine : v.end > LeastIn(OpenCutoffs(replays))}
                     ELSE {[v EXCEPT !.owner = GreatestIn(OpenIn(replays, v.birth, v.end))] :
                           v \in {x \in mine : NeededBy(replays, x.birth, x.end)}}
       IN /\ old' = stay \cup handed
          /\ closed' = closed \ {c}
          /\ reached' = IF TRACK_REACH /\ mine # {} THEN reached \cup {"reclaim"} ELSE reached
          /\ UNCHANGED <<rev, cur, routes, replays,
                         rRev, rCur, rOld, rRoutes, rReplays,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch>>

(* Rule 4: cap evicts oldest live old value between groups; no cutoff moves (unless MUT_MOVE_CUTOFF). *)
CapStep ==
    /\ Cardinality(old) > OLD_CAP
    /\ LET oldest == CHOOSE v \in old :
               \A w \in old : v.end < w.end \/ (v.end = w.end /\ v.topic <= w.topic)
           markLost(r) ==
               IF oldest.birth <= r.cutoff /\ r.cutoff < oldest.end
                  /\ Matches(r.filter, oldest.topic) /\ r.after < oldest.topic
               THEN [r EXCEPT !.lost = r.lost \cup {oldest.topic},
                              !.cutoff = IF MUT_MOVE_CUTOFF THEN rev ELSE r.cutoff]
               ELSE r
       IN /\ old' = old \ {oldest}
          /\ replays' = {markLost(r) : r \in replays}
          /\ UNCHANGED <<rev, cur, closed, routes,
                         rRev, rCur, rOld, rRoutes, rReplays,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch, reached>>

(* Checkpoint brings live state to the durable file (new WAL baseline). *)
Checkpoint ==
    /\ (rRev # rev \/ rOld # old)
    /\ rRev' = rev
    /\ rCur' = cur
    /\ rOld' = old
    /\ rRoutes' = routes
    /\ rReplays' = replays
    /\ UNCHANGED <<rev, cur, old, closed, routes, replays,
                   badDelivery, badComplete, badNewer, badDup, expiredKept,
                   walCorrupt, walMismatch, reached>>

(* Restart replays WAL from last Checkpoint: live store becomes shadow WAL store *)
(* (so live `old` grows to the superset `rOld`, and dead owners enter `closed`). *)
Restart ==
    /\ ~walCorrupt /\ ~walMismatch
    /\ CoreOld(old) # CoreOld(rOld)
    /\ LET deadOwners == {v.owner : v \in rOld} \ OpenCutoffs(rReplays)
           midReplay == \E r \in rReplays : r.after > 0
           isSuperset == CoreOld(old) \subseteq CoreOld(rOld) /\ CoreOld(old) # CoreOld(rOld)
       IN /\ rev' = rRev
          /\ cur' = rCur
          /\ old' = rOld
          /\ closed' = deadOwners
          /\ routes' = rRoutes
          /\ replays' = rReplays
          /\ reached' = IF TRACK_REACH /\ midReplay /\ isSuperset
                        THEN reached \cup {"rmid"} ELSE reached
          /\ UNCHANGED <<rRev, rCur, rOld, rRoutes, rReplays,
                         badDelivery, badComplete, badNewer, badDup, expiredKept,
                         walCorrupt, walMismatch>>

Done ==
    /\ rev = MAX_REV
    /\ closed = {}
    /\ Cardinality(old) <= OLD_CAP
    /\ UNCHANGED vars

Next ==
    \/ \E t \in TOPICS, e \in BOOLEAN : Set(t, e)
    \/ \E t \in TOPICS : Clear(t) \/ Expire(t)
    \/ \E f \in FILTERS, q \in {0, 1} : Subscribe(f, q)
    \/ SubscribeTwo
    \/ \E f \in FILTERS : Unsubscribe(f)
    \/ SessionEnd
    \/ Page
    \/ \E t \in TOPICS : GroupPubThenPage(t)
    \/ \E f \in FILTERS, q \in {0, 1} : GroupFailSub(f, q)
    \/ \E f \in FILTERS : GroupUnsubThenPage(f)
    \/ ReclaimStep
    \/ CapStep
    \/ Checkpoint
    \/ Restart
    \/ Done

Spec == Init /\ [][Next]_vars

FairSpec == Spec /\ WF_vars(ReclaimStep)

-----------------------------------------------------------------------------
(* Invariants and temporal properties. *)

TypeOK ==
    /\ rev \in 0..MAX_REV
    /\ rRev \in 0..MAX_REV
    /\ closed \subseteq 1..MAX_REV
    /\ {badDelivery, badComplete, badNewer, badDup, expiredKept, walCorrupt, walMismatch} \subseteq BOOLEAN

DeliveredExact == ~badDelivery /\ ~badComplete
NoDuplicate == ~badDup
NoNewerThanCutoff == ~badNewer
ExpireKeepsNone == ~expiredKept

OwnerValid ==
    \A v \in old :
        /\ v.birth <= v.owner /\ v.owner < v.end
        /\ v.owner \in OpenCutoffs(replays) \cup closed

CleanLeavesNoDead ==
    closed = {} => \A v \in old : NeededBy(replays, v.birth, v.end)

RestartExact ==
    /\ ~walCorrupt
    /\ ~walMismatch
    /\ rRev = rev
    /\ rCur = cur
    /\ rRoutes = routes
    /\ DurableReplays(rReplays) = DurableReplays(replays)
    /\ CoreOld(old) \subseteq CoreOld(rOld)

(* Liveness: closed cutoffs always drain via ReclaimStep. *)
ClosedAlwaysDrains == (closed # {}) ~> (closed = {})

(* Reachability witnesses (violated in reach-* configs). *)
NoOldServedWitness == "old" \notin reached
NoCapWitness == "cap" \notin reached
NoGroupPubPageWitness == "gpub" \notin reached
NoGroupFailSubWitness == "gfail" \notin reached
NoRestartMidReplayWitness == "rmid" \notin reached
NoReclaimWitness == "reclaim" \notin reached

=============================================================================
