--------------------------- MODULE MStoredBudget ---------------------------
(***************************************************************************)
(* Specification model of the two-share stored-message budget and          *)
(* read-only limit- and constant-change opening (records 0032, 0034,       *)
(* 0037, 0048, 0055, and 0075).                                            *)
(*                                                                         *)
(* Covers:                                                                 *)
(* - exact telescoping identity over raw meta counters (payload bytes,     *)
(*   payload count, publication topic and property bytes, references,      *)
(*   wills, will bytes, retained count, retained bytes) and formula (M, E);*)
(* - two shares of stored_budget and max_stored_messages:                  *)
(*   * ordinary messages compare with 7/8 (limit_messages / limit_refs);   *)
(*   * arming a Will compares with 1/8 (willBudget / willRefs) AND with    *)
(*     the whole (stored_budget / max_stored_messages);                    *)
(*   * the message a fired Will becomes compares with the whole only,      *)
(*     taking the place its Will had so a cut client whose CONNECT waits   *)
(*     for its pending Will (record 0037) always comes back and drains;    *)
(*   * the whole is never passed across repeated cuts and returns;         *)
(*   * an opening under the same limits accepts every store a run makes;   *)
(* - universal capacity rule: a limit refuses an operation only if the     *)
(*   operation raises that total and the total after it exceeds the limit; *)
(* - read-only fit_check: compares a limit only if strictly lowered. The   *)
(*   same size under changed (M, E), and calculated budgets, never refuse  *)
(*   start-up and drain downward under the capacity rule;                  *)
(* - replays of retained messages in pages: the text of the cursor of a    *)
(*   replay counts with the text of the publications, and is given back    *)
(*   each time the cursor moves or the replay ends. A session has one      *)
(*   cursor at most, for the store serves only its first replay. A full    *)
(*   store takes a page of one copy above its limits if the session has    *)
(*   no copy left at all, expired or not, so each session with a replay    *)
(*   can pass them by one copy and one cursor                              *)
(*   (`OneCopyAndOneCursorAbove`).                                         *)
(*   Two sessions are checked without expiry, and one whose copies expire: *)
(*   two sessions meet only in the totals of the store, and each rule of   *)
(*   the replays left out fails with one session;                          *)
(* - append-only log opening with half-done .mlog.next rotation, valid     *)
(*   trailing unreceipted frame, SQLite WAL checkpoint before sidecar      *)
(*   removal, revision bump R_lim = R2 + 1, and crashes at every step.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    AllowBudgetOps,     \* BOOLEAN: exercise full telescoping table ops and over-budget rules
    WillFillMode,       \* "none", "bytes", "refs": exercise cut/return with record 0037 wait
    AllowRotation,      \* BOOLEAN: exercise half-done .mlog.next rotation and limit raise
    AllowNoReceiptLog,  \* BOOLEAN: exercise valid trailing unreceipted frame at R2 = C
    AllowLowerOpen,     \* BOOLEAN: exercise lowered explicit limit, changed (M,E)
    AllowCalcLower,     \* BOOLEAN: exercise lowered calculated budget
    StartWalPending,    \* BOOLEAN: start from crashed SQLite file with uncheckpointed -wal
    AllowCrashInOpen,   \* BOOLEAN: allow Crash between every pair of opening commit steps
    ReplaySessions,     \* sessions that replay retained messages in pages; 0: the other modes
    AllowExpiry,        \* BOOLEAN: the copies of a replay may expire
    Mutation            \* "none", "replay-under-new-limits", "rotation-after-image",
                        \* "rlim-equals-r2", "refused-open-writes", "skip-wal-checkpoint",
                        \* "fire-against-messages-share", "arm-not-against-whole",
                        \* "opening-against-messages-share", "page-of-any-replay",
                        \* "page-keeps-the-old-cursor", "last-page-keeps-the-cursor",
                        \* "unsubscribe-keeps-the-cursor", "subscribe-keeps-the-cursor",
                        \* "session-end-keeps-the-cursor", "page-skips-expired-copies",
                        \* "compares-what-is-not-raised", "compares-what-counts-more"

Mutations == {
    "none",
    "replay-under-new-limits",
    "rotation-after-image",
    "rlim-equals-r2",
    "refused-open-writes",
    "skip-wal-checkpoint",
    "fire-against-messages-share",
    "arm-not-against-whole",
    "opening-against-messages-share",
    "page-of-any-replay",
    "page-keeps-the-old-cursor",
    "last-page-keeps-the-cursor",
    "unsubscribe-keeps-the-cursor",
    "subscribe-keeps-the-cursor",
    "session-end-keeps-the-cursor",
    "page-skips-expired-copies",
    "compares-what-is-not-raised",
    "compares-what-counts-more"
}

FillModes == {"none", "bytes", "refs"}

Min(a, b) == IF a <= b THEN a ELSE b

\* Budget formula constants (M, E) with M >= E.
ConstsBase == [M |-> 2, E |-> 1]    \* Initial formula constants (B = 1)
ConstsRaised == [M |-> 4, E |-> 2]  \* Raised overhead constants (B = 2)

\* Limit profiles with exact two-share proportions:
\*   willBudget    = budget / 8          (1/8 for armed Wills)
\*   limitMessages = budget - willBudget (7/8 for ordinary messages)
\*   retBudget     = budget / 2          (1/2 sub-cap for retained messages)
\*   willRefs      = refs / 8            (1/8 for armed Wills)
\*   limitMsgRefs  = refs - willRefs     (7/8 for ordinary message references)
\*
\* Under ConstsBase=(2,1):
\*   cmd 1 (live):      L=9,  H=2, r=1 -> messages=13, refs=1  (Raised: 15)
\*   cmd 2 (large):     L=14, H=2, r=1 -> messages=18, refs=1  (13+18=31 > 28 => REFUSED under L1)
\*   cmd 3 (ret v1):    L=8,  H=2, r=1 -> messages=12, ret=12, refs=1  (Raised: 14)
\*   cmd 3b (ret v2):   L=4,  H=1, r=1 -> messages=7,  ret=7,  refs=1  (smaller replacement)
\*   cmd 4 (will):      topic=1, payload=1 -> will=4, wills=1  (fire: -4 wills, +4 messages; net 0 whole)
\*   cmd 5 (post-rot):  L=6,  H=2, r=1 -> messages=10, refs=1  (13+10=23 <= 28)
\*   replay copy:       existing payload of cmd 3, own pub H=2 -> delta messages = E + 2 = 3 (Raised: 4), refs = +1
\*                      cmd 1 + ret v1 + replay = 28 <= 28 (Base), 33 > 32 = L1.budget (Raised)
\*   LWill queue items:
\*     bytes mode: q1 (L=44,H=2,r=1 -> 48), q2 (L=5,H=1,r=1 -> 8), q3 (L=5,H=1,r=1 -> 8)
\*                 q1+q2 = 56 == limitMessages(LWill); q3 refused (64 > 56)
\*     refs mode:  q1 (L=1,H=13,p=1,r=13 -> 28, 13 refs), q2 (L=1,H=1,r=1 -> 4, 1 ref), q3 (same)
\*                 q1+q2 = 14 refs == limitMsgRefs(LWill); q3 refused (15 > 14)
L1        == [budget |-> 32, retBudget |-> 16, willBudget |-> 4, refs |-> 8,  willRefs |-> 1]
L2High    == [budget |-> 56, retBudget |-> 28, willBudget |-> 7, refs |-> 16, willRefs |-> 2]
L2Low     == [budget |-> 8,  retBudget |-> 4,  willBudget |-> 1, refs |-> 1,  willRefs |-> 0]
L2CalcLow == [budget |-> 8,  retBudget |-> 4,  willBudget |-> 1, refs |-> 8,  willRefs |-> 1]
LWill     == [budget |-> 64, retBudget |-> 32, willBudget |-> 8, refs |-> 16, willRefs |-> 2]
\* Without a share for Wills, so that the messages of the others can fill it whole.
LReplay   == [budget |-> 10, retBudget |-> 5,  willBudget |-> 0, refs |-> 4,  willRefs |-> 0]

\* Exact raw counter record.
ZeroAcc == [
    payloadBytes |-> 0, payloads |-> 0, pubBytes |-> 0, refs |-> 0,
    wills |-> 0, willBytes |-> 0, retained |-> 0, retBytes |-> 0
]

\* Business state held in store tables.
\*   live:       SUBSET {1, 2, 5}                (live QoS 1 messages currently stored)
\*   retVer:     0 (none), 1 (v1), 2 (v2)
\*   replay:     BOOLEAN                         (single-copy emergency replay of retained v1)
\*   willSt:     "none" | "armed" | "fired"
\*   qMsgs:      SUBSET {1, 2, 3}                (client's queued messages in WillFillMode)
\*   cWill:      "none" | "armed" | "pending_fire" (client's Will in wills table)
\*   firedWills: SUBSET {1, 2}                   (fired Will publications from cuts 1..2)
\*   others:     BOOLEAN                         (messages of other clients fill the store)
\*   streams:    [session -> its replays, the lowest cut-off first: the filter, and the
\*               topic of the cursor, or 0]
\*   toSend:     [session -> [topic -> copies left to send]]
\*   expired:    [session -> [topic -> copies that have expired and still count]]
\*   acc:        raw meta.used_* counters updated incrementally
Sessions == 1..ReplaySessions
Topics == 1..3
Filters == 1..2
NoCopies == [topic \in Topics |-> 0]

EmptyState == [
    live |-> {}, retVer |-> 0, replay |-> FALSE, willSt |-> "none",
    qMsgs |-> {}, cWill |-> "none", firedWills |-> {},
    others |-> FALSE, streams |-> [s \in Sessions |-> <<>>],
    toSend |-> [s \in Sessions |-> NoCopies], expired |-> [s \in Sessions |-> NoCopies],
    acc |-> ZeroAcc
]

WillInitState ==
    [EmptyState EXCEPT !.cWill = "armed", !.acc.wills = 1, !.acc.willBytes = 2]

\* Queue message dimensions for WillFillMode ("bytes" vs "refs").
QBytes(id) ==
    IF WillFillMode = "bytes"
    THEN IF id = 1 THEN 44 ELSE 5
    ELSE 1

QPubH(id) ==
    IF WillFillMode = "bytes"
    THEN IF id = 1 THEN 2 ELSE 1
    ELSE IF id = 1 THEN 13 ELSE 1

QRefs(id) ==
    IF WillFillMode = "refs" /\ id = 1 THEN 13 ELSE 1

\* Replays: a filter matches the three topics, whose texts have these lengths. A cursor
\* goes to a longer text and to a shorter one. A copy costs its reference (E) and the text
\* of its topic; its payload is the one of the retained message.
TextLen(topic) == IF topic = 0 THEN 0 ELSE <<3, 1, 2>>[topic]
Longest == 3
PageMax == 2

\* The messages of the others: they fill both limits of LReplay exactly.
OthersBytes == 5
OthersRefs == 4

RECURSIVE SumOver(_, _)
SumOver(f, S) ==
    IF S = {} THEN 0 ELSE LET x == CHOOSE x \in S : TRUE IN f[x] + SumOver(f, S \ {x})
Sum(f) == SumOver(f, DOMAIN f)

TextOf(copies) == Sum([topic \in Topics |-> copies[topic] * TextLen(topic)])
CursorText(streams) == Sum([i \in DOMAIN streams |-> TextLen(streams[i].after)])

\* Independent recomputation of raw counters from tables (for BudgetExact).
RecomputeAcc(st) ==
    LET livePB == (IF 1 \in st.live THEN 9 ELSE 0)
                  + (IF 2 \in st.live THEN 14 ELSE 0)
                  + (IF 5 \in st.live THEN 6 ELSE 0)
        liveH  == (IF 1 \in st.live THEN 2 ELSE 0)
                  + (IF 2 \in st.live THEN 2 ELSE 0)
                  + (IF 5 \in st.live THEN 2 ELSE 0)
        liveN  == Cardinality(st.live)
        \* Retained payload stays alive if retVer > 0 OR replay copy still references v1.
        retOwnPB == IF st.retVer = 1 THEN 8 ELSE IF st.retVer = 2 THEN 4 ELSE 0
        retOwnH  == IF st.retVer = 1 THEN 2 ELSE IF st.retVer = 2 THEN 1 ELSE 0
        retN     == IF st.retVer > 0 THEN 1 ELSE 0
        extraReplayPB == IF st.replay /\ st.retVer # 1 THEN 8 ELSE 0
        extraReplayP  == IF st.replay /\ st.retVer # 1 THEN 1 ELSE 0
        replayH       == IF st.replay THEN 2 ELSE 0
        replayR       == IF st.replay THEN 1 ELSE 0
        \* Client queue messages in WillFillMode.
        qPB == (IF 1 \in st.qMsgs THEN QBytes(1) ELSE 0)
               + (IF 2 \in st.qMsgs THEN QBytes(2) ELSE 0)
               + (IF 3 \in st.qMsgs THEN QBytes(3) ELSE 0)
        qH  == (IF 1 \in st.qMsgs THEN QPubH(1) ELSE 0)
               + (IF 2 \in st.qMsgs THEN QPubH(2) ELSE 0)
               + (IF 3 \in st.qMsgs THEN QPubH(3) ELSE 0)
        qP  == Cardinality(st.qMsgs)
        qR  == (IF 1 \in st.qMsgs THEN QRefs(1) ELSE 0)
               + (IF 2 \in st.qMsgs THEN QRefs(2) ELSE 0)
               + (IF 3 \in st.qMsgs THEN QRefs(3) ELSE 0)
        \* Fired Wills become payloads (L=1) + publications (H=1) + 1 ref each.
        fwN  == (IF st.willSt = "fired" THEN 1 ELSE 0) + Cardinality(st.firedWills)
        fwPB == fwN
        fwH  == fwN
        \* Armed or pending-fire Wills sit in wills (topic=1 + payload=1 => willBytes=2 each).
        awN  == (IF st.willSt = "armed" THEN 1 ELSE 0)
                + (IF st.cWill \in {"armed", "pending_fire"} THEN 1 ELSE 0)
        awB  == 2 * awN
        \* Replays in pages: the copies and the text of the cursors.
        othersN == IF st.others THEN 1 ELSE 0
        rpR == Sum([s \in Sessions |-> Sum(st.toSend[s]) + Sum(st.expired[s])])
        rpH == Sum([s \in Sessions |-> TextOf(st.toSend[s]) + TextOf(st.expired[s])
                                       + CursorText(st.streams[s])])
    IN [
        payloadBytes |-> livePB + retOwnPB + extraReplayPB + fwPB + qPB + othersN * OthersBytes,
        payloads     |-> liveN + retN + extraReplayP + fwN + qP + othersN,
        pubBytes     |-> liveH + retOwnH + replayH + fwH + qH + rpH,
        refs         |-> liveN + retN + replayR + fwN + qR + othersN * OthersRefs + rpR,
        wills        |-> awN,
        willBytes    |-> awB,
        retained     |-> retN,
        retBytes     |-> retOwnPB + retOwnH
    ]

MessagesBudget(acc, c) ==
    acc.payloadBytes + acc.pubBytes + (c.M - c.E) * acc.payloads + c.E * acc.refs

RetainedBudget(acc, c) ==
    acc.retBytes + c.M * acc.retained

WillsBudget(acc, c) ==
    acc.willBytes + c.M * acc.wills

TotalBudget(acc, c) ==
    MessagesBudget(acc, c) + WillsBudget(acc, c)

TotalRefs(acc) ==
    acc.refs + acc.wills

LimitMessages(lim) == lim.budget - lim.willBudget
LimitMsgRefs(lim)  == lim.refs - lim.willRefs

\* Universal capacity rule (record 0048): a limit refuses an operation only if
\* the operation raises that total (after > before) AND after > limit.
\* Mutant "compares-what-is-not-raised" forgets the first half.
FitsRaised(before, after, limit) ==
    \/ after <= before /\ Mutation # "compares-what-is-not-raised"
    \/ after <= limit

\* Arming a Will compares against its 1/8 share AND against the whole (bytes and refs).
\* Mutant "arm-not-against-whole" skips the whole comparisons.
CanArmWill(before, after, lim, c) ==
    IF Mutation = "arm-not-against-whole"
    THEN /\ FitsRaised(WillsBudget(before, c), WillsBudget(after, c), lim.willBudget)
         /\ FitsRaised(before.wills, after.wills, lim.willRefs)
    ELSE /\ FitsRaised(WillsBudget(before, c), WillsBudget(after, c), lim.willBudget)
         /\ FitsRaised(TotalBudget(before, c), TotalBudget(after, c), lim.budget)
         /\ FitsRaised(before.wills, after.wills, lim.willRefs)
         /\ FitsRaised(TotalRefs(before), TotalRefs(after), lim.refs)

\* Firing an armed Will compares against the whole ONLY (bytes and refs).
\* Mutant "fire-against-messages-share" compares against the 7/8 messages share.
CanFireWill(before, after, lim, c) ==
    IF Mutation = "fire-against-messages-share"
    THEN /\ FitsRaised(MessagesBudget(before, c), MessagesBudget(after, c), LimitMessages(lim))
         /\ FitsRaised(before.refs, after.refs, LimitMsgRefs(lim))
    ELSE /\ FitsRaised(TotalBudget(before, c), TotalBudget(after, c), lim.budget)
         /\ FitsRaised(TotalRefs(before), TotalRefs(after), lim.refs)

\* Opening budget and reference check under limits (runLim, runC):
\* compares messages + wills against the whole (so a store with fired Wills
\* standing above the 7/8 messages share is accepted under the same limits).
\* Mutant "opening-against-messages-share" compares against the 7/8 share instead.
OpenFitsBudgetAndRefs(st, runLim, runC) ==
    IF Mutation = "opening-against-messages-share"
    THEN /\ MessagesBudget(st.acc, runC) <= LimitMessages(runLim)
         /\ RetainedBudget(st.acc, runC) <= runLim.retBudget
         /\ WillsBudget(st.acc, runC) <= runLim.willBudget
         /\ st.acc.refs <= LimitMsgRefs(runLim)
         /\ st.acc.wills <= runLim.willRefs
    ELSE /\ TotalBudget(st.acc, runC) <= runLim.budget
         /\ RetainedBudget(st.acc, runC) <= runLim.retBudget
         /\ WillsBudget(st.acc, runC) <= runLim.willBudget
         /\ TotalRefs(st.acc) <= runLim.refs
         /\ st.acc.wills <= runLim.willRefs

\* Execute one logged ordinary command on business state st under (lim, c).
\* Ordinary messages compare against the 7/8 messages share (bytes and refs).
ApplyCmd(st, cmd, lim, c) ==
    IF cmd = 1 THEN
        IF 1 \in st.live THEN [ok |-> FALSE, st |-> st]
        ELSE LET acc1 == [st.acc EXCEPT
                    !.payloadBytes = @ + 9, !.payloads = @ + 1,
                    !.pubBytes = @ + 2, !.refs = @ + 1]
                 ok == /\ FitsRaised(MessagesBudget(st.acc, c), MessagesBudget(acc1, c), LimitMessages(lim))
                       /\ FitsRaised(st.acc.refs, acc1.refs, LimitMsgRefs(lim))
             IN IF ok THEN [ok |-> TRUE, st |-> [st EXCEPT !.live = @ \cup {1}, !.acc = acc1]]
                ELSE [ok |-> FALSE, st |-> st]
    ELSE IF cmd = 2 THEN
        IF 2 \in st.live THEN [ok |-> FALSE, st |-> st]
        ELSE LET acc1 == [st.acc EXCEPT
                    !.payloadBytes = @ + 14, !.payloads = @ + 1,
                    !.pubBytes = @ + 2, !.refs = @ + 1]
                 ok == /\ FitsRaised(MessagesBudget(st.acc, c), MessagesBudget(acc1, c), LimitMessages(lim))
                       /\ FitsRaised(st.acc.refs, acc1.refs, LimitMsgRefs(lim))
             IN IF ok THEN [ok |-> TRUE, st |-> [st EXCEPT !.live = @ \cup {2}, !.acc = acc1]]
                ELSE [ok |-> FALSE, st |-> st]
    ELSE IF cmd = 5 THEN
        IF 5 \in st.live THEN [ok |-> FALSE, st |-> st]
        ELSE LET acc1 == [st.acc EXCEPT
                    !.payloadBytes = @ + 6, !.payloads = @ + 1,
                    !.pubBytes = @ + 2, !.refs = @ + 1]
                 ok == /\ FitsRaised(MessagesBudget(st.acc, c), MessagesBudget(acc1, c), LimitMessages(lim))
                       /\ FitsRaised(st.acc.refs, acc1.refs, LimitMsgRefs(lim))
             IN IF ok THEN [ok |-> TRUE, st |-> [st EXCEPT !.live = @ \cup {5}, !.acc = acc1]]
                ELSE [ok |-> FALSE, st |-> st]
    ELSE [ok |-> FALSE, st |-> st]

\* Replay a sequence of up to 2 commands under (lim, c).
ReplaySeq(st0, rev0, seq, lim, c) ==
    IF Len(seq) = 0 THEN [st |-> st0, rev |-> rev0]
    ELSE LET r1 == ApplyCmd(st0, seq[1], lim, c)
             st1 == IF r1.ok THEN r1.st ELSE st0
             rv1 == IF r1.ok THEN rev0 + 1 ELSE rev0
         IN IF Len(seq) = 1 THEN [st |-> st1, rev |-> rv1]
            ELSE LET r2 == ApplyCmd(st1, seq[2], lim, c)
                     st2 == IF r2.ok THEN r2.st ELSE st1
                     rv2 == IF r2.ok THEN rv1 + 1 ELSE rv1
                 IN [st |-> st2, rev |-> rv2]

\* Read-only fit_check (record 0048):
\* - compares a limit only if strictly lowered: the 3 budgets are shares of one size, so
\*   changed (M,E) refuse nothing under the same size;
\* Mutant "compares-what-counts-more" compares the 3 budgets also when (M,E) changed.
\* - stored_memory_budget compares the whole (messages + wills <= budget);
\* - max_stored_messages compares the whole (refs + wills <= refs);
\* - calculated budgets never refuse start-up.
FitCheck(st, metaLim, metaC, runLim, runC, isCalc) ==
    LET constsChanged == Mutation = "compares-what-counts-more" /\ runC # metaC
        bOk == (isCalc \/ (~(runLim.budget < metaLim.budget) /\ ~constsChanged))
               \/ (TotalBudget(st.acc, runC) <= runLim.budget)
        rOk == (isCalc \/ (~(runLim.retBudget < metaLim.retBudget) /\ ~constsChanged))
               \/ (RetainedBudget(st.acc, runC) <= runLim.retBudget)
        wOk == (isCalc \/ (~(runLim.willBudget < metaLim.willBudget) /\ ~constsChanged))
               \/ (WillsBudget(st.acc, runC) <= runLim.willBudget)
        refOk == (~(runLim.refs < metaLim.refs)) \/ (TotalRefs(st.acc) <= runLim.refs)
    IN bOk /\ rOk /\ wOk /\ refOk

EmptyLog == [present |-> FALSE, sealed |-> FALSE, baseRev |-> 0, frames |-> <<>>]

VARIABLES
    phase,                  \* "running", "crashed", "ro_checked", "step_2_0",
                            \* "step_2a_img", "step_2a_ren", "step_2b",
                            \* "step_2c_sidecars", "step_2c_img", "step_2d_mlog"
    ram,                    \* Current live store state
    ramRev,                 \* Current live revision
    ramLim,                 \* Current active limits
    ramC,                   \* Current active formula constants (M, E)
    ramCalcLow,             \* Whether current run opened above its budget: a lowered calculated
                            \* one, or the same size under raised (M, E)
    calcPeakBudget,         \* Upper watermark after such an open (must only decrease)
    calcGrewUnderExcess,    \* Safety latch: a run above its budget raised usage
    img,                    \* Disk checkpoint image: [rev, limits, consts, st]
    walPending,             \* Uncheckpointed SQLite -wal holding walImg
    walImg,                 \* State committed in SQLite -wal
    mlog,                   \* Disk .mlog: [present, sealed, baseRev, frames]
    mlogNext,               \* Disk .mlog.next: [present, sealed, baseRev, frames]
    \* Opening working variables (volatile during log recovery)
    openLim,                \* Target run limits
    openC,                  \* Target run constants
    openCalc,               \* Target budget is calculated rather than explicit
    recState,               \* Recovered business state from read-only pass
    recRev,                 \* Recovered revision R2 from read-only pass
    recR1Img,               \* Retained state_at_R1 when C == R0 and .mlog.next exists
    openStatus,             \* "none", "ok", "refused", "corrupt"
    diskMutatedOnOpen,      \* Latch: did disk content mutate during current open attempt?
    \* Scenario step flags
    didCmd1,
    didCmd2,
    didRetV1,
    didRetV2,
    didEmergencyReplay,
    didWillArm,
    didWillFire,
    didFinish,
    didStartRot,
    didCmd5,
    openAttempts,
    \* Ghost authority sets
    ackedCmds,              \* Commands ever acknowledged as committed (excluding finished)
    refusedCmds,            \* Commands ever refused under the run's limits
    \* Cut/return and record 0037 wait state (WillFillMode # "none")
    clientSt,               \* "connected" | "cut"
    didAdmitQ,              \* Queue admission counter 0..3 (q1, q2, q3)
    cuts,                   \* Number of network cuts suffered (0..2)
    didReopenCheck,         \* Exercised same-limit opening above the 7/8 messages share
    hadFullCutFire,         \* Witness helper: Will fired pushing messages or refs past 7/8
    sawCutFullBytesDrained, \* Reach witness (bytes mode): fired over 7/8, reconnected, drained
    sawCutFullRefsDrained   \* Reach witness (refs mode): fired over 7/8, reconnected, drained

willModeVars == <<
    clientSt, didAdmitQ, cuts, didReopenCheck,
    hadFullCutFire, sawCutFullBytesDrained, sawCutFullRefsDrained
>>

\* Everything but the state of the store, for the actions of the replays.
allButRam == <<
    phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget, calcGrewUnderExcess,
    img, walPending, walImg, mlog, mlogNext,
    openLim, openC, openCalc, recState, recRev, recR1Img,
    openStatus, diskMutatedOnOpen,
    didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay, didWillArm, didWillFire,
    didFinish, didStartRot, didCmd5, openAttempts,
    ackedCmds, refusedCmds,
    willModeVars
>>

vars == <<
    phase, ram, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget, calcGrewUnderExcess,
    img, walPending, walImg, mlog, mlogNext,
    openLim, openC, openCalc, recState, recRev, recR1Img,
    openStatus, diskMutatedOnOpen,
    didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay, didWillArm, didWillFire,
    didFinish, didStartRot, didCmd5, openAttempts,
    ackedCmds, refusedCmds,
    willModeVars
>>

InitLim ==
    IF ReplaySessions > 0 THEN LReplay ELSE IF WillFillMode # "none" THEN LWill ELSE L1
InitRam == IF WillFillMode # "none" THEN WillInitState ELSE EmptyState
InitState1 == ApplyCmd(EmptyState, 1, L1, ConstsBase).st

Init ==
    /\ Mutation \in Mutations
    /\ WillFillMode \in FillModes
    /\ ReplaySessions > 0 => WillFillMode = "none"
    /\ phase = IF StartWalPending THEN "crashed" ELSE "running"
    /\ ram = InitRam
    /\ ramRev = IF StartWalPending THEN 0 ELSE 1
    /\ ramLim = InitLim
    /\ ramC = ConstsBase
    /\ ramCalcLow = FALSE
    /\ calcPeakBudget = 0
    /\ calcGrewUnderExcess = FALSE
    /\ img = [rev |-> 1, limits |-> InitLim, consts |-> ConstsBase, st |-> EmptyState]
    /\ walPending = StartWalPending
    /\ walImg = IF StartWalPending
                THEN [rev |-> 2, limits |-> L1, consts |-> ConstsBase, st |-> InitState1]
                ELSE [rev |-> 1, limits |-> InitLim, consts |-> ConstsBase, st |-> EmptyState]
    /\ mlog = IF StartWalPending
              THEN EmptyLog
              ELSE [present |-> TRUE, sealed |-> FALSE, baseRev |-> 1, frames |-> <<>>]
    /\ mlogNext = EmptyLog
    /\ openLim = InitLim
    /\ openC = ConstsBase
    /\ openCalc = FALSE
    /\ recState = EmptyState
    /\ recRev = 1
    /\ recR1Img = [rev |-> 1, limits |-> InitLim, consts |-> ConstsBase, st |-> EmptyState]
    /\ openStatus = "none"
    /\ diskMutatedOnOpen = FALSE
    /\ didCmd1 = StartWalPending
    /\ didCmd2 = FALSE
    /\ didRetV1 = FALSE
    /\ didRetV2 = FALSE
    /\ didEmergencyReplay = FALSE
    /\ didWillArm = FALSE
    /\ didWillFire = FALSE
    /\ didFinish = FALSE
    /\ didStartRot = FALSE
    /\ didCmd5 = FALSE
    /\ openAttempts = 0
    /\ ackedCmds = IF StartWalPending THEN {1} ELSE {}
    /\ refusedCmds = {}
    /\ clientSt = "connected"
    /\ didAdmitQ = 0
    /\ cuts = 0
    /\ didReopenCheck = FALSE
    /\ hadFullCutFire = FALSE
    /\ sawCutFullBytesDrained = FALSE
    /\ sawCutFullRefsDrained = FALSE

\* =========================================================================
\* Live store operations (while phase = "running")
\* =========================================================================

\* 1. Admit live QoS 1 message cmd 1 (L=9, H=2, r=1; fits under L1, logged & acked).
AdmitCmd1 ==
    /\ phase = "running" /\ WillFillMode = "none" /\ ReplaySessions = 0
    /\ ~didCmd1 /\ ~didStartRot
    /\ LET res == ApplyCmd(ram, 1, ramLim, ramC)
           grew == ramCalcLow /\ TotalBudget(ram.acc, ramC) > ramLim.budget /\ res.ok
       IN /\ res.ok
          /\ ram' = res.st
          /\ ramRev' = ramRev + 1
          /\ mlog' = [mlog EXCEPT !.frames = Append(@, 1)]
          /\ ackedCmds' = ackedCmds \cup {1}
          /\ didCmd1' = TRUE
          /\ calcGrewUnderExcess' = (calcGrewUnderExcess \/ grew)
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         img, walPending, walImg, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, refusedCmds, willModeVars>>

\* 2. Attempt large live message cmd 2 (L=14, H=2, r=1; refused under L1 when cmd 1
\*    is held, and logged either as a receipted refusal or as a valid trailing
\*    unreceipted frame at R2 = C).
AttemptRefusedCmd2 ==
    /\ phase = "running" /\ ~didCmd2 /\ ~didStartRot
    /\ (AllowRotation \/ AllowNoReceiptLog \/ AllowLowerOpen \/ AllowCalcLower)
    /\ IF AllowNoReceiptLog
       THEN /\ didCmd1 /\ img.rev = ramRev /\ Len(mlog.frames) = 0
            /\ ~ApplyCmd(ram, 2, ramLim, ramC).ok
            /\ mlog' = [mlog EXCEPT !.frames = Append(@, 2)]
            /\ refusedCmds' = refusedCmds \cup {2}
            /\ didCmd2' = TRUE
            /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                           calcPeakBudget, calcGrewUnderExcess,
                           img, walPending, walImg, mlogNext,
                           openLim, openC, openCalc, recState, recRev,
                           recR1Img, openStatus, diskMutatedOnOpen,
                           didCmd1, didRetV1, didRetV2, didEmergencyReplay,
                           didWillArm, didWillFire, didFinish, didStartRot,
                           didCmd5, openAttempts, ackedCmds, willModeVars>>
       ELSE /\ didCmd1
            /\ LET res == ApplyCmd(ram, 2, ramLim, ramC)
               IN /\ ~res.ok
                  /\ mlog' = [mlog EXCEPT !.frames = Append(@, 2)]
                  /\ refusedCmds' = refusedCmds \cup {2}
                  /\ didCmd2' = TRUE
                  /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                                 calcPeakBudget, calcGrewUnderExcess,
                                 img, walPending, walImg, mlogNext,
                                 openLim, openC, openCalc, recState, recRev,
                                 recR1Img, openStatus, diskMutatedOnOpen,
                                 didCmd1, didRetV1, didRetV2, didEmergencyReplay,
                                 didWillArm, didWillFire, didFinish, didStartRot,
                                 didCmd5, openAttempts, ackedCmds, willModeVars>>

\* 2b. Checkpoint current RAM state cleanly to img with fresh empty .mlog at ramRev
\*     (sets up R2 = C before a trailing unreceipted frame in AllowNoReceiptLog).
CheckpointClean ==
    /\ phase = "running" /\ AllowNoReceiptLog /\ didCmd1 /\ ~didCmd2
    /\ img.rev < ramRev
    /\ img' = [rev |-> ramRev, limits |-> ramLim, consts |-> ramC, st |-> ram]
    /\ mlog' = [present |-> TRUE, sealed |-> FALSE, baseRev |-> ramRev, frames |-> <<>>]
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   walPending, walImg, mlogNext,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 3. Admit retained v1 (L=8, H=2, r=1; checks 7/8 messages share, retained sub-cap, and 7/8 refs).
AdmitRetainedV1 ==
    /\ phase = "running" /\ (AllowBudgetOps \/ AllowLowerOpen)
    /\ ~didRetV1 /\ ram.retVer = 0
    /\ LET acc1 == [ram.acc EXCEPT
               !.payloadBytes = @ + 8, !.payloads = @ + 1,
               !.pubBytes = @ + 2, !.refs = @ + 1,
               !.retained = @ + 1, !.retBytes = @ + 10]
           ok == /\ FitsRaised(MessagesBudget(ram.acc, ramC), MessagesBudget(acc1, ramC), LimitMessages(ramLim))
                 /\ FitsRaised(RetainedBudget(ram.acc, ramC), RetainedBudget(acc1, ramC), ramLim.retBudget)
                 /\ FitsRaised(ram.acc.refs, acc1.refs, LimitMsgRefs(ramLim))
       IN /\ ok
          /\ ram' = [ram EXCEPT !.retVer = 1, !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didRetV1' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 4. Single-copy emergency replay page copying retained v1 over budget/refs:
\*    shares v1 payload, inserts own pub (H=2), adds +1 ref and E+2 bytes.
EmergencyReplayOverBudget ==
    /\ phase = "running" /\ (AllowBudgetOps \/ AllowLowerOpen)
    /\ didRetV1 /\ ~didEmergencyReplay /\ ram.retVer = 1 /\ ~ram.replay
    /\ LET acc1 == [ram.acc EXCEPT !.pubBytes = @ + 2, !.refs = @ + 1]
       IN /\ ram' = [ram EXCEPT !.replay = TRUE, !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didEmergencyReplay' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 5. Replace retained v1 -> smaller retained v2 (L=4, H=1):
\*    credits old retained ref first (keeping v1 payload alive if replay still holds it).
ReplaceRetainedSmaller ==
    /\ phase = "running" /\ AllowBudgetOps /\ didRetV1 /\ ~didRetV2 /\ ram.retVer = 1
    /\ LET accAfterCredit == IF ram.replay
                             THEN [ram.acc EXCEPT !.pubBytes = @ - 2, !.refs = @ - 1,
                                                  !.retained = @ - 1, !.retBytes = @ - 10]
                             ELSE [ram.acc EXCEPT !.payloadBytes = @ - 8, !.payloads = @ - 1,
                                                  !.pubBytes = @ - 2, !.refs = @ - 1,
                                                  !.retained = @ - 1, !.retBytes = @ - 10]
           acc1 == [accAfterCredit EXCEPT !.payloadBytes = @ + 4, !.payloads = @ + 1,
                                          !.pubBytes = @ + 1, !.refs = @ + 1,
                                          !.retained = @ + 1, !.retBytes = @ + 5]
           ok == /\ FitsRaised(MessagesBudget(ram.acc, ramC), MessagesBudget(acc1, ramC), LimitMessages(ramLim))
                 /\ FitsRaised(RetainedBudget(ram.acc, ramC), RetainedBudget(acc1, ramC), ramLim.retBudget)
                 /\ FitsRaised(ram.acc.refs, acc1.refs, LimitMsgRefs(ramLim))
       IN /\ ok
          /\ ram' = [ram EXCEPT !.retVer = 2, !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didRetV2' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 6. Arm Will (topic=1, payload=1 => willBytes=2, wills=1): compares against 1/8 AND whole.
ArmWill ==
    /\ phase = "running" /\ AllowBudgetOps /\ ~didWillArm /\ ram.willSt = "none"
    /\ LET acc1 == [ram.acc EXCEPT !.wills = @ + 1, !.willBytes = @ + 2]
       IN /\ CanArmWill(ram.acc, acc1, ramLim, ramC)
          /\ ram' = [ram EXCEPT !.willSt = "armed", !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didWillArm' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 7. Fire armed Will to 1 target: moves charge from wills to messages, compared against whole only.
FireWill ==
    /\ phase = "running" /\ AllowBudgetOps /\ didWillArm /\ ~didWillFire /\ ram.willSt = "armed"
    /\ LET acc1 == [ram.acc EXCEPT
               !.wills = @ - 1, !.willBytes = @ - 2,
               !.payloadBytes = @ + 1, !.payloads = @ + 1,
               !.pubBytes = @ + 1, !.refs = @ + 1]
       IN /\ CanFireWill(ram.acc, acc1, ramLim, ramC)
          /\ ram' = [ram EXCEPT !.willSt = "fired", !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didWillFire' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 8. Finish / release one reference (live cmd 1, replay copy, or fired Will).
FinishOneRef ==
    /\ phase = "running" /\ (AllowBudgetOps \/ ramCalcLow)
    /\ (1 \in ram.live \/ ram.replay \/ ram.willSt = "fired")
    /\ \/ /\ 1 \in ram.live
          /\ LET acc1 == [ram.acc EXCEPT !.payloadBytes = @ - 9, !.payloads = @ - 1,
                                         !.pubBytes = @ - 2, !.refs = @ - 1]
             IN /\ ram' = [ram EXCEPT !.live = @ \ {1}, !.acc = acc1]
                /\ ackedCmds' = ackedCmds \ {1}
       \/ /\ ram.replay
          /\ LET acc1 == IF ram.retVer = 1
                         THEN [ram.acc EXCEPT !.pubBytes = @ - 2, !.refs = @ - 1]
                         ELSE [ram.acc EXCEPT !.payloadBytes = @ - 8, !.payloads = @ - 1,
                                              !.pubBytes = @ - 2, !.refs = @ - 1]
             IN /\ ram' = [ram EXCEPT !.replay = FALSE, !.acc = acc1]
                /\ ackedCmds' = ackedCmds
       \/ /\ ram.willSt = "fired"
          /\ LET acc1 == [ram.acc EXCEPT !.payloadBytes = @ - 1, !.payloads = @ - 1,
                                         !.pubBytes = @ - 1, !.refs = @ - 1]
             IN /\ ram' = [ram EXCEPT !.willSt = "none", !.acc = acc1]
                /\ ackedCmds' = ackedCmds
    /\ ramRev' = ramRev + 1
    /\ didFinish' = TRUE
    /\ calcPeakBudget' = IF ramCalcLow THEN Min(calcPeakBudget, TotalBudget(ram'.acc, ramC)) ELSE calcPeakBudget
    /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcGrewUnderExcess,
                   img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didStartRot,
                   didCmd5, openAttempts, refusedCmds, willModeVars>>

\* =========================================================================
\* Cut / return with record 0037 CONNECT wait (WillFillMode \in {"bytes", "refs"})
\* =========================================================================

\* 8a. Admit ordinary messages q1, q2, q3 into the client's queue: q1+q2 fill 7/8
\*     of stored_budget (bytes mode) or 7/8 of max_stored_messages (refs mode),
\*     and q3 is refused against the 7/8 share.
AdmitClientQueueMsg ==
    /\ phase = "running" /\ WillFillMode # "none" /\ didAdmitQ < 3
    /\ LET id == didAdmitQ + 1
           acc1 == [ram.acc EXCEPT
                       !.payloadBytes = @ + QBytes(id), !.payloads = @ + 1,
                       !.pubBytes = @ + QPubH(id), !.refs = @ + QRefs(id)]
           ok == /\ FitsRaised(MessagesBudget(ram.acc, ramC), MessagesBudget(acc1, ramC), LimitMessages(ramLim))
                 /\ FitsRaised(ram.acc.refs, acc1.refs, LimitMsgRefs(ramLim))
       IN /\ IF ok THEN ram' = [ram EXCEPT !.qMsgs = @ \cup {id}, !.acc = acc1]
             ELSE UNCHANGED ram
          /\ didAdmitQ' = didAdmitQ + 1
          /\ UNCHANGED <<phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds,
                         clientSt, cuts, didReopenCheck,
                         hadFullCutFire, sawCutFullBytesDrained, sawCutFullRefsDrained>>

\* 8b. Network cuts the connected client (up to 2 cuts): its armed Will becomes
\*     pending_fire (still in wills until FireClientWill publishes it).
CutClient ==
    /\ phase = "running" /\ WillFillMode # "none"
    /\ clientSt = "connected" /\ cuts < 2 /\ didAdmitQ >= 2
    /\ clientSt' = "cut"
    /\ ram' = [ram EXCEPT !.cWill = IF @ = "armed" THEN "pending_fire" ELSE @]
    /\ cuts' = cuts + 1
    /\ UNCHANGED <<phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                   calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds,
                   didAdmitQ, didReopenCheck,
                   hadFullCutFire, sawCutFullBytesDrained, sawCutFullRefsDrained>>

\* 8c. Fire the cut client's pending Will: moves charge from wills to messages,
\*     compared against the whole ONLY (bytes and refs). Under mutant
\*     "fire-against-messages-share", this waits forever while CONNECT waits
\*     for the Will under record 0037.
FireClientWill ==
    /\ phase = "running" /\ WillFillMode # "none" /\ ram.cWill = "pending_fire"
    /\ LET acc1 == [ram.acc EXCEPT
                       !.wills = @ - 1, !.willBytes = @ - 2,
                       !.payloadBytes = @ + 1, !.payloads = @ + 1,
                       !.pubBytes = @ + 1, !.refs = @ + 1]
           overShare == \/ MessagesBudget(acc1, ramC) > LimitMessages(ramLim)
                        \/ acc1.refs > LimitMsgRefs(ramLim)
       IN /\ CanFireWill(ram.acc, acc1, ramLim, ramC)
          /\ ram' = [ram EXCEPT !.cWill = "none",
                                !.firedWills = @ \cup {cuts},
                                !.acc = acc1]
          /\ hadFullCutFire' = (hadFullCutFire \/ overShare)
          /\ UNCHANGED <<phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds,
                         clientSt, didAdmitQ, cuts, didReopenCheck,
                         sawCutFullBytesDrained, sawCutFullRefsDrained>>

\* 8d. Cut client reconnects with a new Will: MUST wait until ram.cWill = "none"
\*     (record 0037 Will barrier), and arming compares against BOTH the 1/8 share
\*     AND the whole (bytes and refs).
ReconnectClientWithWill ==
    /\ phase = "running" /\ WillFillMode # "none"
    /\ clientSt = "cut" /\ ram.cWill = "none"
    /\ LET acc1 == [ram.acc EXCEPT !.wills = @ + 1, !.willBytes = @ + 2]
       IN /\ CanArmWill(ram.acc, acc1, ramLim, ramC)
          /\ clientSt' = "connected"
          /\ ram' = [ram EXCEPT !.cWill = "armed", !.acc = acc1]
          /\ UNCHANGED <<phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds,
                         didAdmitQ, cuts, didReopenCheck,
                         hadFullCutFire, sawCutFullBytesDrained, sawCutFullRefsDrained>>

\* 8e. Cut client reconnects without a Will (used if the 1/8 share is filled by
\*     unreceived fired Wills): STILL waits for ram.cWill = "none" (record 0037).
ReconnectClientNoWill ==
    /\ phase = "running" /\ WillFillMode # "none"
    /\ clientSt = "cut" /\ ram.cWill = "none"
    /\ clientSt' = "connected"
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                   calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds,
                   didAdmitQ, cuts, didReopenCheck,
                   hadFullCutFire, sawCutFullBytesDrained, sawCutFullRefsDrained>>

\* 8f. Connected client drains one queued message.
DrainClientQueue ==
    /\ phase = "running" /\ WillFillMode # "none"
    /\ clientSt = "connected" /\ ram.qMsgs # {}
    /\ \E id \in ram.qMsgs :
        LET acc1 == [ram.acc EXCEPT
                        !.payloadBytes = @ - QBytes(id), !.payloads = @ - 1,
                        !.pubBytes = @ - QPubH(id), !.refs = @ - QRefs(id)]
            rem == ram.qMsgs \ {id}
        IN /\ ram' = [ram EXCEPT !.qMsgs = rem, !.acc = acc1]
           /\ sawCutFullBytesDrained' =
                  (sawCutFullBytesDrained \/ (WillFillMode = "bytes" /\ hadFullCutFire /\ rem = {}))
           /\ sawCutFullRefsDrained' =
                  (sawCutFullRefsDrained \/ (WillFillMode = "refs" /\ hadFullCutFire /\ rem = {}))
           /\ UNCHANGED <<phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                          calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                          openLim, openC, openCalc, recState, recRev,
                          recR1Img, openStatus, diskMutatedOnOpen,
                          didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                          didWillArm, didWillFire, didFinish, didStartRot,
                          didCmd5, openAttempts, ackedCmds, refusedCmds,
                          clientSt, didAdmitQ, cuts, didReopenCheck, hadFullCutFire>>

\* 8g. Subscriber finishes one fired Will delivery.
FinishFiredWill ==
    /\ phase = "running" /\ WillFillMode # "none" /\ ram.firedWills # {}
    /\ \E w \in ram.firedWills :
        LET acc1 == [ram.acc EXCEPT
                        !.payloadBytes = @ - 1, !.payloads = @ - 1,
                        !.pubBytes = @ - 1, !.refs = @ - 1]
        IN /\ ram' = [ram EXCEPT !.firedWills = @ \ {w}, !.acc = acc1]
           /\ UNCHANGED <<phase, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                          calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                          openLim, openC, openCalc, recState, recRev,
                          recR1Img, openStatus, diskMutatedOnOpen,
                          didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                          didWillArm, didWillFire, didFinish, didStartRot,
                          didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 8h. Reopen check under the exact same limits when fired Wills stand above the 7/8
\*     messages share: accepted when opening compares with the whole, refused under
\*     mutant "opening-against-messages-share".
ReopenSameLimits ==
    /\ phase = "running" /\ WillFillMode # "none" /\ ~didReopenCheck
    /\ (MessagesBudget(ram.acc, ramC) > LimitMessages(ramLim) \/ ram.acc.refs > LimitMsgRefs(ramLim))
    /\ openStatus' = IF OpenFitsBudgetAndRefs(ram, ramLim, ramC) THEN "ok" ELSE "refused"
    /\ didReopenCheck' = TRUE
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget,
                   calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds,
                   clientSt, didAdmitQ, cuts,
                   hadFullCutFire, sawCutFullBytesDrained, sawCutFullRefsDrained>>

\* =========================================================================
\* Replays of retained messages in pages (ReplaySessions > 0)
\* =========================================================================

\* The store after an operation of a session: pubBytes and references that it adds, then
\* those that it gives back.
Charged(bytes, refs, backBytes, backRefs) ==
    [ram.acc EXCEPT !.pubBytes = (@ + bytes) - backBytes, !.refs = (@ + refs) - backRefs]

FitsLimits(acc1) ==
    /\ FitsRaised(MessagesBudget(ram.acc, ramC), MessagesBudget(acc1, ramC), LimitMessages(ramLim))
    /\ FitsRaised(ram.acc.refs, acc1.refs, LimitMsgRefs(ramLim))

\* What the end of a replay gives back, unless the mutant forgets it for this end.
GivenBack(text, mutant) == IF Mutation = mutant THEN 0 ELSE text

Without(streams, filter) == SelectSeq(streams, LAMBDA r : r.filter # filter)
CursorOf(streams, filter) == CursorText(SelectSeq(streams, LAMBDA r : r.filter = filter))

\* 8i. The other clients fill the store, and leave it.
OthersFill ==
    /\ ReplaySessions > 0 /\ phase = "running" /\ ~ram.others
    /\ LET acc1 == [ram.acc EXCEPT !.payloadBytes = @ + OthersBytes, !.payloads = @ + 1,
                                   !.refs = @ + OthersRefs]
       IN /\ FitsLimits(acc1)
          /\ ram' = [ram EXCEPT !.others = TRUE, !.acc = acc1]
    /\ UNCHANGED allButRam

OthersLeave ==
    /\ phase = "running" /\ ram.others
    /\ ram' = [ram EXCEPT !.others = FALSE,
                          !.acc.payloadBytes = @ - OthersBytes, !.acc.payloads = @ - 1,
                          !.acc.refs = @ - OthersRefs]
    /\ UNCHANGED allButRam

\* 8j. A SUBSCRIBE starts the replay of a filter, or starts it again, behind the others and
\*     without a cursor.
StartReplay ==
    /\ phase = "running"
    /\ \E s \in Sessions, filter \in Filters :
        LET text == CursorOf(ram.streams[s], filter)
        IN ram' = [ram EXCEPT
               !.streams[s] = Append(Without(@, filter), [filter |-> filter, after |-> 0]),
               !.acc = Charged(0, 0, GivenBack(text, "subscribe-keeps-the-cursor"), 0)]
    /\ UNCHANGED allButRam

\* 8k. An UNSUBSCRIBE ends the replay of its filter.
RemoveReplay ==
    /\ phase = "running"
    /\ \E s \in Sessions : \E i \in DOMAIN ram.streams[s] :
        LET filter == ram.streams[s][i].filter
            text == TextLen(ram.streams[s][i].after)
        IN ram' = [ram EXCEPT
               !.streams[s] = Without(@, filter),
               !.acc = Charged(0, 0, GivenBack(text, "unsubscribe-keeps-the-cursor"), 0)]
    /\ UNCHANGED allButRam

\* 8l. The store serves a page of the first replay of a session. It visits the next topics,
\*     as many as the limit of the page at most, and copies those that the session is to
\*     have. The page charges the text of its new cursor and gives back the one of the old,
\*     which is all it does with the last topic. It must fit the limits, unless it was asked
\*     for one copy and the session has none left at all: one that has expired still takes
\*     its place.
NoCopyLeft(s) ==
    /\ ram.toSend[s] = NoCopies
    /\ ram.expired[s] = NoCopies \/ Mutation = "page-skips-expired-copies"

ServeReplayPage ==
    /\ phase = "running"
    /\ \E s \in Sessions, limit \in {1, PageMax} : \E i \in DOMAIN ram.streams[s] :
        /\ i = 1 \/ Mutation = "page-of-any-replay"
        /\ LET r == ram.streams[s][i]
               last == Min(r.after + limit, 3)
               ends == last = 3
               text == IF ends THEN 0 ELSE TextLen(last)
               back == GivenBack(TextLen(r.after), IF ends THEN "last-page-keeps-the-cursor"
                                                   ELSE "page-keeps-the-old-cursor")
           IN \E copied \in SUBSET ((r.after + 1)..last) :
               LET new == [topic \in Topics |-> IF topic \in copied THEN 1 ELSE 0]
                   acc1 == Charged(TextOf(new) + text, Cardinality(copied), back, 0)
               IN /\ FitsLimits(acc1) \/ (limit = 1 /\ NoCopyLeft(s))
                  /\ ram' = [ram EXCEPT
                         !.streams[s] = IF ends THEN Without(@, r.filter)
                                        ELSE [@ EXCEPT ![i].after = last],
                         !.toSend[s] = [topic \in Topics |-> @[topic] + new[topic]],
                         !.acc = acc1]
    /\ UNCHANGED allButRam

\* 8m. A copy is sent and finished. Its claim comes first, and raises neither total.
FinishReplayCopy ==
    /\ phase = "running"
    /\ \E s \in Sessions, topic \in Topics :
        /\ ram.toSend[s][topic] > 0
        /\ FitsLimits(ram.acc)
        /\ ram' = [ram EXCEPT !.toSend[s][topic] = @ - 1,
                              !.acc = Charged(0, 0, TextLen(topic), 1)]
    /\ UNCHANGED allButRam

\* 8n. A copy expires: it is not to be sent any more, but it counts until the sweep has
\*     removed it.
ExpireReplayCopy ==
    /\ phase = "running" /\ AllowExpiry
    /\ \E s \in Sessions, topic \in Topics :
        /\ ram.toSend[s][topic] > 0
        /\ ram' = [ram EXCEPT !.toSend[s][topic] = @ - 1, !.expired[s][topic] = @ + 1]
    /\ UNCHANGED allButRam

SweepReplayCopy ==
    /\ phase = "running"
    /\ \E s \in Sessions, topic \in Topics :
        /\ ram.expired[s][topic] > 0
        /\ ram' = [ram EXCEPT !.expired[s][topic] = @ - 1,
                              !.acc = Charged(0, 0, TextLen(topic), 1)]
    /\ UNCHANGED allButRam

\* 8o. A session ends, with its copies and its replays; its identity can be taken again.
EndReplaySession ==
    /\ phase = "running"
    /\ \E s \in Sessions :
        LET copies == [topic \in Topics |-> ram.toSend[s][topic] + ram.expired[s][topic]]
            text == GivenBack(CursorText(ram.streams[s]), "session-end-keeps-the-cursor")
        IN /\ ram.streams[s] # <<>> \/ copies # NoCopies
           /\ ram' = [ram EXCEPT
                  !.streams[s] = <<>>, !.toSend[s] = NoCopies, !.expired[s] = NoCopies,
                  !.acc = Charged(0, 0, TextOf(copies) + text, Sum(copies))]
    /\ UNCHANGED allButRam

\* 9. Start log rotation (seals .mlog at R0, creates unsealed .mlog.next at R1 = ramRev;
\*    leaves rotation half-done without yet updating img or renaming .mlog.next).
StartRotation ==
    /\ phase = "running" /\ AllowRotation /\ didCmd1 /\ didCmd2 /\ ~didStartRot
    /\ mlog.present /\ ~mlog.sealed /\ ~mlogNext.present
    /\ ramRev > mlog.baseRev
    /\ mlog' = [mlog EXCEPT !.sealed = TRUE]
    /\ mlogNext' = [present |-> TRUE, sealed |-> FALSE, baseRev |-> ramRev, frames |-> <<>>]
    /\ didStartRot' = TRUE
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish,
                   didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 10. Admit post-rotation live message cmd 5 into .mlog.next (acknowledged to client).
AdmitPostRotCmd5 ==
    /\ phase = "running" /\ AllowRotation /\ didStartRot /\ ~didCmd5
    /\ mlogNext.present
    /\ LET res == ApplyCmd(ram, 5, ramLim, ramC)
       IN /\ res.ok
          /\ ram' = res.st
          /\ ramRev' = ramRev + 1
          /\ mlogNext' = [mlogNext EXCEPT !.frames = Append(@, 5)]
          /\ ackedCmds' = ackedCmds \cup {5}
          /\ didCmd5' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow,
                         calcPeakBudget, calcGrewUnderExcess,
                         img, walPending, walImg, mlog,
                         openLim, openC, openCalc, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         openAttempts, refusedCmds, willModeVars>>

\* 11. Persist current RAM state to img before a lowered/calculated open test.
PersistStateForOpen ==
    /\ phase = "running" /\ (AllowLowerOpen \/ AllowCalcLower)
    /\ didCmd1 /\ img.rev < ramRev
    /\ img' = [rev |-> ramRev, limits |-> ramLim, consts |-> ramC, st |-> ram]
    /\ mlog' = [present |-> TRUE, sealed |-> FALSE, baseRev |-> ramRev, frames |-> <<>>]
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   walPending, walImg, mlogNext,
                   openLim, openC, openCalc, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* =========================================================================
\* Crash & Split Read-Only + Commit Opening (record 0075)
\* =========================================================================

\* 12. Process crash: from running, OR between ANY two steps of the commit pass.
Crash ==
    /\ openAttempts < 2
    /\ \/ /\ phase = "running"
          /\ \/ (AllowRotation /\ didCmd5)
             \/ (AllowNoReceiptLog /\ didCmd2)
             \/ (AllowLowerOpen /\ didCmd1 /\ img.rev = ramRev)
             \/ (AllowCalcLower /\ didCmd1 /\ img.rev = ramRev /\ ~ramCalcLow)
       \/ /\ AllowCrashInOpen
          /\ phase \in {"step_2_0", "step_2a_img", "step_2a_ren",
                        "step_2b", "step_2c_sidecars", "step_2c_img"}
    /\ phase' = "crashed"
    /\ ram' = EmptyState
    /\ ramRev' = 0
    /\ ramCalcLow' = FALSE
    /\ openStatus' = "none"
    /\ diskMutatedOnOpen' = FALSE
    /\ UNCHANGED <<ramLim, ramC, calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* Candidate opening profiles (run limits, run constants, isCalc) per config.
OpenTargets ==
    IF AllowRotation \/ AllowNoReceiptLog \/ StartWalPending
    THEN { [lim |-> L2High, c |-> ConstsBase,   calc |-> FALSE],
           [lim |-> L2High, c |-> ConstsRaised, calc |-> FALSE] }
    ELSE IF AllowLowerOpen
    THEN { [lim |-> L2Low,    c |-> ConstsBase,   calc |-> FALSE],
           [lim |-> L1,       c |-> ConstsRaised, calc |-> FALSE],
           [lim |-> L2High,   c |-> ConstsBase,   calc |-> FALSE] }
    ELSE IF AllowCalcLower
    THEN { [lim |-> L2CalcLow, c |-> ConstsBase, calc |-> TRUE] }
    ELSE {}

\* 13. Read-only pass: read img (through -wal if walPending), verify headers,
\*     replay .mlog / .mlog.next under meta's recorded limits and constants
\*     (unless mutated to replay under the new limits), and run fit_check in
\*     memory before modifying disk content.
OpenReadOnlyPass ==
    /\ phase = "crashed" /\ openStatus = "none"
    /\ openAttempts < 2
    /\ \E tgt \in OpenTargets :
        LET baseImg == IF walPending THEN walImg ELSE img
            rLim == IF Mutation = "replay-under-new-limits" THEN tgt.lim ELSE baseImg.limits
            rC   == IF Mutation = "replay-under-new-limits" THEN tgt.c   ELSE baseImg.consts
            corrupt ==
                \/ (mlogNext.present /\ (~mlog.present \/ ~mlog.sealed
                                         \/ baseImg.rev \notin {mlog.baseRev, mlogNext.baseRev}))
                \/ (~mlogNext.present /\ mlog.present /\ mlog.baseRev > baseImg.rev)
        IN IF corrupt
           THEN /\ openStatus' = "corrupt"
                /\ openAttempts' = openAttempts + 1
                /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                               calcPeakBudget, calcGrewUnderExcess,
                               img, walPending, walImg, mlog, mlogNext,
                               openLim, openC, openCalc, recState,
                               recRev, recR1Img, diskMutatedOnOpen,
                               didCmd1, didCmd2, didRetV1, didRetV2,
                               didEmergencyReplay, didWillArm, didWillFire,
                               didFinish, didStartRot, didCmd5,
                               ackedCmds, refusedCmds, willModeVars>>
           ELSE LET afterMlog ==
                        IF mlogNext.present /\ baseImg.rev = mlog.baseRev
                        THEN ReplaySeq(baseImg.st, baseImg.rev, mlog.frames, rLim, rC)
                        ELSE [st |-> baseImg.st, rev |-> baseImg.rev]
                    r1Img == [rev |-> afterMlog.rev, limits |-> baseImg.limits,
                              consts |-> baseImg.consts, st |-> afterMlog.st]
                    afterAll ==
                        IF mlogNext.present
                        THEN ReplaySeq(afterMlog.st, afterMlog.rev, mlogNext.frames, rLim, rC)
                        ELSE IF mlog.present /\ mlog.baseRev = baseImg.rev
                        THEN ReplaySeq(baseImg.st, baseImg.rev, mlog.frames, rLim, rC)
                        ELSE [st |-> baseImg.st, rev |-> baseImg.rev]
                    fits == FitCheck(afterAll.st, baseImg.limits, baseImg.consts,
                                     tgt.lim, tgt.c, tgt.calc)
                IN IF ~fits
                   THEN /\ openStatus' = "refused"
                        /\ openAttempts' = openAttempts + 1
                        /\ diskMutatedOnOpen' = (Mutation = "refused-open-writes")
                        /\ openLim' = tgt.lim
                        /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                                       calcPeakBudget, calcGrewUnderExcess,
                                       img, walPending, walImg, mlog, mlogNext,
                                       openC, openCalc,
                                       recState, recRev, recR1Img,
                                       didCmd1, didCmd2, didRetV1, didRetV2,
                                       didEmergencyReplay, didWillArm, didWillFire,
                                       didFinish, didStartRot, didCmd5,
                                       ackedCmds, refusedCmds, willModeVars>>
                   ELSE /\ phase' = "ro_checked"
                        /\ openLim' = tgt.lim
                        /\ openC' = tgt.c
                        /\ openCalc' = tgt.calc
                        /\ recState' = afterAll.st
                        /\ recRev' = afterAll.rev
                        /\ recR1Img' = r1Img
                        /\ openStatus' = "ok"
                        /\ diskMutatedOnOpen' = FALSE
                        /\ openAttempts' = openAttempts + 1
                        /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                                       calcPeakBudget, calcGrewUnderExcess,
                                       img, walPending, walImg, mlog, mlogNext,
                                       didCmd1, didCmd2, didRetV1, didRetV2,
                                       didEmergencyReplay, didWillArm, didWillFire,
                                       didFinish, didStartRot, didCmd5,
                                       ackedCmds, refusedCmds, willModeVars>>

\* Allow retrying with different limits after a clean refusal (proves store still opens).
RetryAfterRefusal ==
    /\ phase = "crashed" /\ openStatus = "refused" /\ openAttempts < 2
    /\ openStatus' = "none"
    /\ diskMutatedOnOpen' = FALSE
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 14. Commit pass step 0: checkpoint SQLite -wal into checkpoint file before sidecar removal.
Step2_0_WalCheckpoint ==
    /\ phase = "ro_checked"
    /\ IF walPending /\ Mutation # "skip-wal-checkpoint"
       THEN /\ img' = walImg
            /\ walPending' = FALSE
            /\ diskMutatedOnOpen' = TRUE
       ELSE /\ UNCHANGED <<img, walPending, diskMutatedOnOpen>>
    /\ phase' = "step_2_0"
    /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 15. Commit pass step 2a part 1: write state_at_R1 under old limits if .mlog.next exists and C == R0.
\*     Skipped before limit-change image write under mutant "rotation-after-image".
Step2a_WriteImgR1 ==
    /\ phase = "step_2_0" /\ mlogNext.present /\ Mutation # "rotation-after-image"
    /\ IF img.rev = mlog.baseRev
       THEN /\ img' = recR1Img
            /\ diskMutatedOnOpen' = TRUE
       ELSE /\ UNCHANGED <<img, diskMutatedOnOpen>>
    /\ phase' = "step_2a_img"
    /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 16. Commit pass step 2a part 2: rename .mlog.next over .mlog.
Step2a_RenameNext ==
    /\ phase = "step_2a_img" /\ mlogNext.present
    /\ mlog' = [present |-> TRUE, sealed |-> FALSE,
                baseRev |-> mlogNext.baseRev, frames |-> mlogNext.frames]
    /\ mlogNext' = EmptyLog
    /\ diskMutatedOnOpen' = TRUE
    /\ phase' = "step_2a_ren"
    /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 17. Commit pass step 2b: finish unrotated log housekeeping (or advance after 2a).
Step2b_CleanLog ==
    /\ \/ (phase = "step_2_0" /\ ~mlogNext.present)
       \/ (phase = "step_2a_ren")
       \/ (phase = "step_2_0" /\ mlogNext.present /\ Mutation = "rotation-after-image")
    /\ LET limsUnchanged == (openLim = img.limits /\ openC = img.consts)
       IN IF ~mlogNext.present /\ (~mlog.present \/ mlog.baseRev < img.rev) /\ limsUnchanged
          THEN /\ mlog' = [present |-> TRUE, sealed |-> FALSE, baseRev |-> img.rev, frames |-> <<>>]
               /\ diskMutatedOnOpen' = TRUE
          ELSE /\ UNCHANGED <<mlog, diskMutatedOnOpen>>
    /\ phase' = "step_2b"
    /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 18. Commit pass step 2c part 1: remove SQLite sidecars before renaming new image.
Step2c_RemoveSidecars ==
    /\ phase = "step_2b"
    /\ (openLim # img.limits \/ openC # img.consts)
    /\ walPending' = FALSE
    /\ diskMutatedOnOpen' = TRUE
    /\ phase' = "step_2c_sidecars"
    /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 19. Commit pass step 2c part 2: write limit-change image at R_lim = R2 + 1
\*     (mutated to R_lim = R2 under "rlim-equals-r2").
Step2c_WriteImgRlim ==
    /\ phase = "step_2c_sidecars"
    /\ LET rLim == IF Mutation = "rlim-equals-r2" THEN recRev ELSE recRev + 1
       IN /\ img' = [rev |-> rLim, limits |-> openLim, consts |-> openC, st |-> recState]
          /\ recRev' = rLim
          /\ diskMutatedOnOpen' = TRUE
          /\ phase' = "step_2c_img"
          /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                         calcPeakBudget, calcGrewUnderExcess,
                         walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, recState, recR1Img,
                         openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                         didEmergencyReplay, didWillArm, didWillFire, didFinish,
                         didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 20. Commit pass step 2d: write fresh empty .mlog at base_revision = R_lim.
Step2d_FreshMlog ==
    /\ phase = "step_2c_img"
    /\ mlog' = [present |-> TRUE, sealed |-> FALSE, baseRev |-> img.rev, frames |-> <<>>]
    /\ mlogNext' = IF Mutation = "rotation-after-image" THEN EmptyLog ELSE mlogNext
    /\ diskMutatedOnOpen' = TRUE
    /\ phase' = "step_2d_mlog"
    /\ UNCHANGED <<ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 21. Commit pass step 2e: install new limits and constants in memory and open epoch.
Step2e_OpenEpoch ==
    /\ \/ (phase = "step_2d_mlog")
       \/ (phase = "step_2b" /\ openLim = img.limits /\ openC = img.consts)
    /\ phase' = "running"
    /\ ram' = recState
    /\ ramRev' = recRev
    /\ ramLim' = openLim
    /\ ramC' = openC
    /\ ramCalcLow' = (TotalBudget(recState.acc, openC) > openLim.budget)
    /\ calcPeakBudget' = TotalBudget(recState.acc, openC)
    /\ UNCHANGED <<calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, recState, recRev, recR1Img,
                   openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds, willModeVars>>

\* 22. Terminal idle step (keeps CHECK_DEADLOCK TRUE on repaired configs).
Idle ==
    /\ \/ /\ phase = "running"
          /\ (~AllowRotation \/ openAttempts >= 1)
          /\ (~AllowNoReceiptLog \/ openAttempts >= 1)
          /\ (~AllowLowerOpen \/ openAttempts >= 1)
          /\ (~AllowCalcLower \/ (openAttempts >= 1 /\ ram.live = {}))
          /\ (~StartWalPending \/ openAttempts >= 1)
          /\ (WillFillMode = "none" \/ (didAdmitQ = 3 /\ clientSt = "connected"
                                        /\ ram.cWill # "pending_fire" /\ ram.qMsgs = {}))
       \/ /\ phase = "crashed"
          /\ openAttempts >= 2
          /\ openStatus \in {"refused", "none"}
    /\ UNCHANGED vars

Next ==
    \/ AdmitCmd1
    \/ AttemptRefusedCmd2
    \/ CheckpointClean
    \/ AdmitRetainedV1
    \/ EmergencyReplayOverBudget
    \/ ReplaceRetainedSmaller
    \/ ArmWill
    \/ FireWill
    \/ FinishOneRef
    \/ AdmitClientQueueMsg
    \/ CutClient
    \/ FireClientWill
    \/ ReconnectClientWithWill
    \/ ReconnectClientNoWill
    \/ DrainClientQueue
    \/ FinishFiredWill
    \/ ReopenSameLimits
    \/ OthersFill
    \/ OthersLeave
    \/ StartReplay
    \/ RemoveReplay
    \/ ServeReplayPage
    \/ FinishReplayCopy
    \/ ExpireReplayCopy
    \/ SweepReplayCopy
    \/ EndReplaySession
    \/ StartRotation
    \/ AdmitPostRotCmd5
    \/ PersistStateForOpen
    \/ Crash
    \/ OpenReadOnlyPass
    \/ RetryAfterRefusal
    \/ Step2_0_WalCheckpoint
    \/ Step2a_WriteImgR1
    \/ Step2a_RenameNext
    \/ Step2b_CleanLog
    \/ Step2c_RemoveSidecars
    \/ Step2c_WriteImgRlim
    \/ Step2d_FreshMlog
    \/ Step2e_OpenEpoch
    \/ Idle

Spec == Init /\ [][Next]_vars

FairWillRecovery ==
    /\ WF_vars(FireClientWill)
    /\ WF_vars(ReconnectClientWithWill)
    /\ WF_vars(ReconnectClientNoWill)
    /\ WF_vars(DrainClientQueue)

FairSpec == Spec /\ FairWillRecovery

\* =========================================================================
\* Safety invariants
\* =========================================================================

TypeOK ==
    /\ phase \in {"running", "crashed", "ro_checked", "step_2_0",
                  "step_2a_img", "step_2a_ren", "step_2b",
                  "step_2c_sidecars", "step_2c_img", "step_2d_mlog"}
    /\ openStatus \in {"none", "ok", "refused", "corrupt"}
    /\ ram.live \subseteq {1, 2, 5}
    /\ ram.retVer \in {0, 1, 2}
    /\ ram.willSt \in {"none", "armed", "fired"}
    /\ ram.qMsgs \subseteq {1, 2, 3}
    /\ ram.cWill \in {"none", "armed", "pending_fire"}
    /\ ram.firedWills \subseteq {1, 2}
    /\ ram.others \in BOOLEAN
    /\ \A s \in Sessions : \A i \in DOMAIN ram.streams[s] :
           ram.streams[s][i].filter \in Filters /\ ram.streams[s][i].after \in 0..2
    /\ clientSt \in {"connected", "cut"}
    /\ didAdmitQ \in 0..3
    /\ cuts \in 0..2

\* Exact telescoping identity: incremental meta counters match independent table sums.
BudgetExact ==
    /\ (phase = "running") => (ram.acc = RecomputeAcc(ram))
    /\ img.st.acc = RecomputeAcc(img.st)

\* Retained and armed-Will sub-caps hold (except a store opened above its budget draining down).
SubCapsHold ==
    (phase = "running" /\ ~ramCalcLow) =>
        /\ RetainedBudget(ram.acc, ramC) <= ramLim.retBudget
        /\ WillsBudget(ram.acc, ramC) <= ramLim.willBudget
        /\ ram.acc.wills <= ramLim.willRefs

\* The whole stored_budget and whole max_stored_messages are never passed across
\* repeated cuts, returns, and Will firings (except a store opened above its budget
\* draining down or an active single-copy emergency replay excess).
SumWithinBudget ==
    (phase = "running" /\ ~ramCalcLow /\ ~ram.replay) =>
        /\ TotalBudget(ram.acc, ramC) <= ramLim.budget
        /\ TotalRefs(ram.acc) <= ramLim.refs

\* Only the first replay of a session has a cursor.
OneCursorEach ==
    \A s \in Sessions : \A i \in DOMAIN ram.streams[s] : i > 1 => ram.streams[s][i].after = 0

\* A session with a replay, or with the last copy of one, passes the limits of the store by
\* one copy and one cursor at most.
Replaying ==
    {s \in Sessions : \/ ram.streams[s] # <<>>
                      \/ ram.toSend[s] # NoCopies \/ ram.expired[s] # NoCopies}
OneCopyAndOneCursorAbove ==
    /\ TotalBudget(ram.acc, ramC)
           <= ramLim.budget + Cardinality(Replaying) * ((ramC.E + Longest) + Longest)
    /\ TotalRefs(ram.acc) <= ramLim.refs + Cardinality(Replaying)

\* A copy can be claimed and leave whatever the store holds: above the limits too, for
\* only what leaves brings it down again.
EveryCopyCanLeave ==
    phase = "running" /\ (\E s \in Sessions : ram.toSend[s] # NoCopies) => FitsLimits(ram.acc)

\* An opening under the same limits accepts every store a run can make
\* (even when fired Wills leave messages_budget or refs above the 7/8 share).
SameLimitsOpenAccepts ==
    /\ (WillFillMode # "none" => openStatus # "refused")
    /\ (phase = "running" /\ ~ramCalcLow /\ ~ram.replay) =>
           OpenFitsBudgetAndRefs(ram, ramLim, ramC)

\* Every acknowledged message (not finished by client) survives any crash and recovery.
AckedSurvivesCrash ==
    (phase = "running") => (ackedCmds \subseteq ram.live)

\* No command that was refused under the run's limits ever becomes accepted.
NoRefusedAccepted ==
    /\ (phase = "running") => (refusedCmds \cap ram.live = {})
    /\ (refusedCmds \cap img.st.live = {})

\* Only a limit that was lowered refuses an opening, whatever a message counts for.
SameSizeOpens ==
    openStatus = "refused" => \/ openLim.budget < img.limits.budget
                              \/ openLim.refs < img.limits.refs

\* A refused opening leaves the store content on disk completely unchanged.
RefusedOpenWritesNothing ==
    (openStatus = "refused") => ~diskMutatedOnOpen

\* A crash at any opening commit step never leaves the store Corrupt.
NeverCorrupt ==
    openStatus # "corrupt"

\* Lowered calculated budget never refuses start-up, and what a run opened above its budget
\* holds only drains downward.
CalculatedDrainsDown ==
    /\ (AllowCalcLower => openStatus # "refused")
    /\ ~calcGrewUnderExcess
    /\ (phase = "running" /\ ramCalcLow) => (TotalBudget(ram.acc, ramC) <= calcPeakBudget)

\* =========================================================================
\* Liveness property and reachability witnesses
\* =========================================================================

\* A client cut with an armed Will while its queue fills the store (bytes or
\* references) always gets its Will published past the record 0037 wait,
\* comes back, and drains its queue.
ClientDrains ==
    (WillFillMode # "none" /\ clientSt = "cut" /\ ram.cWill = "pending_fire" /\ ram.qMsgs # {})
    ~> (clientSt = "connected" /\ ram.qMsgs = {})

NoCutFullBytesWitness == ~sawCutFullBytesDrained

NoCutFullRefsWitness == ~sawCutFullRefsDrained

\* Two sessions pass the limits at the same time, each by the longest copy and cursor.
NoTwoSessionsAboveWitness ==
    ~(/\ TotalBudget(ram.acc, ramC) = ramLim.budget + 2 * ((ramC.E + Longest) + Longest)
      /\ TotalRefs(ram.acc) = ramLim.refs + 2)

=============================================================================
