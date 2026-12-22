--------------------------- MODULE MStoredBudget ---------------------------
(***************************************************************************)
(* Specification model of the single stored-message budget and read-only   *)
(* limit- and constant-change opening (records 0032, 0034, 0048, 0055,     *)
(* and 0075).                                                              *)
(*                                                                         *)
(* Covers:                                                                 *)
(* - exact telescoping identity over raw meta counters (payload bytes,     *)
(*   payload count, publication topic and property bytes, references,      *)
(*   wills, will bytes, retained count, retained bytes) and formula (M, E);*)
(* - retained and will sub-caps, net-zero will fire transfer, smaller      *)
(*   retained replacement, and a single-copy replay page on a full store;  *)
(* - universal capacity rule: a limit refuses an operation only if the     *)
(*   operation raises that total and the total after it exceeds the limit; *)
(* - read-only fit_check: compares a limit only if strictly lowered (or    *)
(*   for the three budgets only when (M, E) changes; secured client owners *)
(*   compared on every opening; calculated budgets never refuse start-up   *)
(*   and drain downward under the capacity rule);                          *)
(* - append-only log opening with half-done .mlog.next rotation, valid     *)
(*   trailing unreceipted frame, SQLite WAL checkpoint before sidecar      *)
(*   removal, revision bump R_lim = R2 + 1, and crashes at every step.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    AllowBudgetOps,     \* BOOLEAN: exercise full telescoping table ops and over-budget rules
    AllowRotation,      \* BOOLEAN: exercise half-done .mlog.next rotation and limit raise
    AllowNoReceiptLog,  \* BOOLEAN: exercise valid trailing unreceipted frame at R2 = C
    AllowLowerOpen,     \* BOOLEAN: exercise lowered explicit limit, changed (M,E), secured owners
    AllowCalcLower,     \* BOOLEAN: exercise lowered calculated budget
    StartWalPending,    \* BOOLEAN: start from crashed SQLite file with uncheckpointed -wal
    AllowCrashInOpen,   \* BOOLEAN: allow Crash between every pair of opening commit steps
    Mutation            \* "none", "replay-under-new-limits", "rotation-after-image",
                        \* "rlim-equals-r2", "refused-open-writes", "skip-wal-checkpoint"

Mutations == {
    "none",
    "replay-under-new-limits",
    "rotation-after-image",
    "rlim-equals-r2",
    "refused-open-writes",
    "skip-wal-checkpoint"
}

Min(a, b) == IF a <= b THEN a ELSE b

\* Budget formula constants (M, E) with M >= E.
ConstsBase == [M |-> 4, E |-> 1]    \* Initial formula constants (B = 3)
ConstsRaised == [M |-> 6, E |-> 2]  \* Raised overhead constants (B = 4)

\* Limit profiles.
\* Under ConstsBase=(4,1):
\*   cmd 1 (live):      L=5,  H=2, r=1 -> budget=11, refs=1
\*   cmd 2 (large):     L=16, H=2, r=1 -> budget=22, refs=1  (11+22=33 > 28 => REFUSED under L1)
\*   cmd 3 (ret v1):    L=4,  H=2, r=1 -> budget=10, ret=10, refs=1
\*   cmd 3b (ret v2):   L=2,  H=1, r=1 -> budget=7,  ret=7,  refs=1 (smaller replacement)
\*   cmd 4 (will):      L=2,  H=1      -> budget=7,  will=7  (fire: net 0 -> 1 live ref)
\*   cmd 5 (post-rot):  L=3,  H=1, r=1 -> budget=8,  refs=1
\*   replay copy:       existing payload of cmd 3, own pub H=2 -> delta budget = E + 2 = 3, refs = +1
L1 == [budget |-> 28, retBudget |-> 12, willBudget |-> 8, refs |-> 4, sessions |-> 4]
L2High == [budget |-> 45, retBudget |-> 20, willBudget |-> 12, refs |-> 6, sessions |-> 4]
L2Low == [budget |-> 10, retBudget |-> 8, willBudget |-> 5, refs |-> 1, sessions |-> 4]
L2CalcLow == [budget |-> 10, retBudget |-> 6, willBudget |-> 5, refs |-> 4, sessions |-> 4]
L2SecLow == [budget |-> 28, retBudget |-> 12, willBudget |-> 8, refs |-> 4, sessions |-> 1]

\* Secured client-owner count (written by policy outside run admissions).
SecClientOwners == 2

\* Exact raw counter record.
ZeroAcc == [
    payloadBytes |-> 0, payloads |-> 0, pubBytes |-> 0, refs |-> 0,
    wills |-> 0, willBytes |-> 0, retained |-> 0, retBytes |-> 0
]

\* Business state held in store tables.
\*   live:    SUBSET {1, 2, 5}      (live QoS 1 messages currently stored)
\*   retVer:  0 (none), 1 (v1: L=4,H=2), 2 (v2: L=2,H=1)
\*   replay:  BOOLEAN               (single-copy emergency replay of retained v1, shares v1 payload)
\*   willSt:  "none" | "armed" | "fired"
\*   acc:     raw meta.used_* counters updated incrementally
EmptyState == [live |-> {}, retVer |-> 0, replay |-> FALSE, willSt |-> "none", acc |-> ZeroAcc]

\* Independent recomputation of raw counters from tables (for BudgetExact).
RecomputeAcc(st) ==
    LET livePB == (IF 1 \in st.live THEN 5 ELSE 0)
                  + (IF 2 \in st.live THEN 16 ELSE 0)
                  + (IF 5 \in st.live THEN 3 ELSE 0)
        liveH  == (IF 1 \in st.live THEN 2 ELSE 0)
                  + (IF 2 \in st.live THEN 2 ELSE 0)
                  + (IF 5 \in st.live THEN 1 ELSE 0)
        liveN  == Cardinality(st.live)
        \* Retained payload stays alive if retVer > 0 OR replay copy still references v1.
        retOwnPB == IF st.retVer = 1 THEN 4 ELSE IF st.retVer = 2 THEN 2 ELSE 0
        retOwnH  == IF st.retVer = 1 THEN 2 ELSE IF st.retVer = 2 THEN 1 ELSE 0
        retN     == IF st.retVer > 0 THEN 1 ELSE 0
        \* If replay copy exists and retVer = 1, they share payload (1 payload, 2 refs, 2 pubs).
        \* If replay copy exists and retVer # 1, v1 payload stays alive independently (1 payload, 1 ref, 1 pub).
        extraReplayPB == IF st.replay /\ st.retVer # 1 THEN 4 ELSE 0
        extraReplayP  == IF st.replay /\ st.retVer # 1 THEN 1 ELSE 0
        replayH       == IF st.replay THEN 2 ELSE 0
        replayR       == IF st.replay THEN 1 ELSE 0
        \* Fired Will becomes a payload (L=2) + publication (H=1) + 1 ref; armed Will sits in wills.
        fwPB   == IF st.willSt = "fired" THEN 2 ELSE 0
        fwH    == IF st.willSt = "fired" THEN 1 ELSE 0
        fwN    == IF st.willSt = "fired" THEN 1 ELSE 0
        awN    == IF st.willSt = "armed" THEN 1 ELSE 0
        awB    == IF st.willSt = "armed" THEN 3 ELSE 0  \* topic(1) + payload(2)
    IN [
        payloadBytes |-> livePB + retOwnPB + extraReplayPB + fwPB,
        payloads     |-> liveN + retN + extraReplayP + fwN,
        pubBytes     |-> liveH + retOwnH + replayH + fwH,
        refs         |-> liveN + retN + replayR + fwN,
        wills        |-> awN,
        willBytes    |-> awB,
        retained     |-> retN,
        retBytes     |-> retOwnPB + retOwnH
    ]

UsedBudget(acc, c) ==
    acc.payloadBytes + acc.pubBytes + (c.M - c.E) * acc.payloads
    + c.E * acc.refs + acc.willBytes + c.M * acc.wills

RetainedBudget(acc, c) ==
    acc.retBytes + c.M * acc.retained

WillsBudget(acc, c) ==
    acc.willBytes + c.M * acc.wills

\* Universal capacity rule (record 0048): a limit refuses an operation only if
\* the operation raises that total (after > before) AND after > limit.
FitsRaised(before, after, limit) ==
    (after <= before) \/ (after <= limit)

\* Execute one logged command on business state st under (lim, c).
\* Returns [ok |-> BOOLEAN, st |-> newState].
ApplyCmd(st, cmd, lim, c) ==
    IF cmd = 1 THEN
        IF 1 \in st.live THEN [ok |-> FALSE, st |-> st]
        ELSE LET acc1 == [st.acc EXCEPT
                    !.payloadBytes = @ + 5, !.payloads = @ + 1,
                    !.pubBytes = @ + 2, !.refs = @ + 1]
                 ok == /\ FitsRaised(UsedBudget(st.acc, c), UsedBudget(acc1, c), lim.budget)
                       /\ FitsRaised(st.acc.refs, acc1.refs, lim.refs)
             IN IF ok THEN [ok |-> TRUE, st |-> [st EXCEPT !.live = @ \cup {1}, !.acc = acc1]]
                ELSE [ok |-> FALSE, st |-> st]
    ELSE IF cmd = 2 THEN
        IF 2 \in st.live THEN [ok |-> FALSE, st |-> st]
        ELSE LET acc1 == [st.acc EXCEPT
                    !.payloadBytes = @ + 16, !.payloads = @ + 1,
                    !.pubBytes = @ + 2, !.refs = @ + 1]
                 ok == /\ FitsRaised(UsedBudget(st.acc, c), UsedBudget(acc1, c), lim.budget)
                       /\ FitsRaised(st.acc.refs, acc1.refs, lim.refs)
             IN IF ok THEN [ok |-> TRUE, st |-> [st EXCEPT !.live = @ \cup {2}, !.acc = acc1]]
                ELSE [ok |-> FALSE, st |-> st]
    ELSE IF cmd = 5 THEN
        IF 5 \in st.live THEN [ok |-> FALSE, st |-> st]
        ELSE LET acc1 == [st.acc EXCEPT
                    !.payloadBytes = @ + 3, !.payloads = @ + 1,
                    !.pubBytes = @ + 1, !.refs = @ + 1]
                 ok == /\ FitsRaised(UsedBudget(st.acc, c), UsedBudget(acc1, c), lim.budget)
                       /\ FitsRaised(st.acc.refs, acc1.refs, lim.refs)
             IN IF ok THEN [ok |-> TRUE, st |-> [st EXCEPT !.live = @ \cup {5}, !.acc = acc1]]
                ELSE [ok |-> FALSE, st |-> st]
    ELSE [ok |-> FALSE, st |-> st]

\* Replay a sequence of up to 2 commands under (lim, c).
\* Returns [st, rev].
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
\* - compares a limit only if strictly lowered (or for the 3 budgets only when (M,E) changed);
\* - calculated budgets never refuse start-up;
\* - secured store compares security_client_owners on every opening.
FitCheck(st, metaLim, metaC, runLim, runC, isCalc, isSecured) ==
    LET constsChanged == (runC # metaC)
        bOk == (isCalc \/ (~(runLim.budget < metaLim.budget) /\ ~constsChanged))
               \/ (UsedBudget(st.acc, runC) <= runLim.budget)
        rOk == (isCalc \/ (~(runLim.retBudget < metaLim.retBudget) /\ ~constsChanged))
               \/ (RetainedBudget(st.acc, runC) <= runLim.retBudget)
        wOk == (isCalc \/ (~(runLim.willBudget < metaLim.willBudget) /\ ~constsChanged))
               \/ (WillsBudget(st.acc, runC) <= runLim.willBudget)
        refOk == (~(runLim.refs < metaLim.refs)) \/ (st.acc.refs <= runLim.refs)
        secOk == (~isSecured) \/ (SecClientOwners <= runLim.sessions)
    IN bOk /\ rOk /\ wOk /\ refOk /\ secOk

EmptyLog == [present |-> FALSE, sealed |-> FALSE, baseRev |-> 0, frames |-> <<>>]

VARIABLES
    phase,                  \* "running", "crashed", "ro_checked", "step_2_0",
                            \* "step_2a_img", "step_2a_ren", "step_2b",
                            \* "step_2c_sidecars", "step_2c_img", "step_2d_mlog"
    ram,                    \* Current live store state
    ramRev,                 \* Current live revision
    ramLim,                 \* Current active limits
    ramC,                   \* Current active formula constants (M, E)
    ramCalcLow,             \* Whether current run opened under a lowered calculated budget
    calcPeakBudget,         \* Upper watermark after calculated lower open (must only decrease)
    calcGrewUnderExcess,    \* Safety latch: a run with a lowered calculated budget raised usage
    img,                    \* Disk checkpoint image: [rev, limits, consts, st]
    walPending,             \* Uncheckpointed SQLite -wal holding walImg
    walImg,                 \* State committed in SQLite -wal
    mlog,                   \* Disk .mlog: [present, sealed, baseRev, frames]
    mlogNext,               \* Disk .mlog.next: [present, sealed, baseRev, frames]
    \* Opening working variables (volatile during log recovery)
    openLim,                \* Target run limits
    openC,                  \* Target run constants
    openCalc,               \* Target budget is calculated rather than explicit
    openSec,                \* Secured store check enabled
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
    refusedCmds             \* Commands ever refused under the run's limits

vars == <<
    phase, ram, ramRev, ramLim, ramC, ramCalcLow, calcPeakBudget, calcGrewUnderExcess,
    img, walPending, walImg, mlog, mlogNext,
    openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
    openStatus, diskMutatedOnOpen,
    didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay, didWillArm, didWillFire,
    didFinish, didStartRot, didCmd5, openAttempts,
    ackedCmds, refusedCmds
>>

InitState1 == ApplyCmd(EmptyState, 1, L1, ConstsBase).st

Init ==
    /\ Mutation \in Mutations
    /\ phase = IF StartWalPending THEN "crashed" ELSE "running"
    /\ ram = EmptyState
    /\ ramRev = IF StartWalPending THEN 0 ELSE 1
    /\ ramLim = L1
    /\ ramC = ConstsBase
    /\ ramCalcLow = FALSE
    /\ calcPeakBudget = 0
    /\ calcGrewUnderExcess = FALSE
    /\ img = [rev |-> 1, limits |-> L1, consts |-> ConstsBase, st |-> EmptyState]
    /\ walPending = StartWalPending
    /\ walImg = IF StartWalPending
                THEN [rev |-> 2, limits |-> L1, consts |-> ConstsBase, st |-> InitState1]
                ELSE [rev |-> 1, limits |-> L1, consts |-> ConstsBase, st |-> EmptyState]
    /\ mlog = IF StartWalPending
              THEN EmptyLog
              ELSE [present |-> TRUE, sealed |-> FALSE, baseRev |-> 1, frames |-> <<>>]
    /\ mlogNext = EmptyLog
    /\ openLim = L1
    /\ openC = ConstsBase
    /\ openCalc = FALSE
    /\ openSec = FALSE
    /\ recState = EmptyState
    /\ recRev = 1
    /\ recR1Img = [rev |-> 1, limits |-> L1, consts |-> ConstsBase, st |-> EmptyState]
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

\* =========================================================================
\* Live store operations (while phase = "running")
\* =========================================================================

\* 1. Admit live QoS 1 message cmd 1 (L=5, H=2, r=1; fits under L1, logged & acked).
AdmitCmd1 ==
    /\ phase = "running" /\ ~didCmd1 /\ ~didStartRot
    /\ LET res == ApplyCmd(ram, 1, ramLim, ramC)
           grew == ramCalcLow /\ UsedBudget(ram.acc, ramC) > ramLim.budget /\ res.ok
       IN /\ res.ok
          /\ ram' = res.st
          /\ ramRev' = ramRev + 1
          /\ mlog' = [mlog EXCEPT !.frames = Append(@, 1)]
          /\ ackedCmds' = ackedCmds \cup {1}
          /\ didCmd1' = TRUE
          /\ calcGrewUnderExcess' = (calcGrewUnderExcess \/ grew)
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         img, walPending, walImg, mlogNext,
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, refusedCmds>>

\* 2. Attempt large live message cmd 2 (L=16, H=2, r=1; refused under L1 when cmd 1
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
                           openLim, openC, openCalc, openSec, recState, recRev,
                           recR1Img, openStatus, diskMutatedOnOpen,
                           didCmd1, didRetV1, didRetV2, didEmergencyReplay,
                           didWillArm, didWillFire, didFinish, didStartRot,
                           didCmd5, openAttempts, ackedCmds>>
       ELSE /\ didCmd1
            /\ LET res == ApplyCmd(ram, 2, ramLim, ramC)
               IN /\ ~res.ok
                  /\ mlog' = [mlog EXCEPT !.frames = Append(@, 2)]
                  /\ refusedCmds' = refusedCmds \cup {2}
                  /\ didCmd2' = TRUE
                  /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                                 calcPeakBudget, calcGrewUnderExcess,
                                 img, walPending, walImg, mlogNext,
                                 openLim, openC, openCalc, openSec, recState, recRev,
                                 recR1Img, openStatus, diskMutatedOnOpen,
                                 didCmd1, didRetV1, didRetV2, didEmergencyReplay,
                                 didWillArm, didWillFire, didFinish, didStartRot,
                                 didCmd5, openAttempts, ackedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 3. Admit retained v1 (L=4, H=2, r=1; checks stored budget, retained sub-cap, and refs).
AdmitRetainedV1 ==
    /\ phase = "running" /\ (AllowBudgetOps \/ AllowLowerOpen)
    /\ ~didRetV1 /\ ram.retVer = 0
    /\ LET acc1 == [ram.acc EXCEPT
               !.payloadBytes = @ + 4, !.payloads = @ + 1,
               !.pubBytes = @ + 2, !.refs = @ + 1,
               !.retained = @ + 1, !.retBytes = @ + 6]
           ok == /\ FitsRaised(UsedBudget(ram.acc, ramC), UsedBudget(acc1, ramC), ramLim.budget)
                 /\ FitsRaised(RetainedBudget(ram.acc, ramC), RetainedBudget(acc1, ramC), ramLim.retBudget)
                 /\ FitsRaised(ram.acc.refs, acc1.refs, ramLim.refs)
       IN /\ ok
          /\ ram' = [ram EXCEPT !.retVer = 1, !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didRetV1' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 5. Replace retained v1 -> smaller retained v2 (L=2, H=1):
\*    credits old retained ref first (keeping v1 payload alive if replay still holds it).
ReplaceRetainedSmaller ==
    /\ phase = "running" /\ AllowBudgetOps /\ didRetV1 /\ ~didRetV2 /\ ram.retVer = 1
    /\ LET accAfterCredit == IF ram.replay
                             THEN [ram.acc EXCEPT !.pubBytes = @ - 2, !.refs = @ - 1,
                                                  !.retained = @ - 1, !.retBytes = @ - 6]
                             ELSE [ram.acc EXCEPT !.payloadBytes = @ - 4, !.payloads = @ - 1,
                                                  !.pubBytes = @ - 2, !.refs = @ - 1,
                                                  !.retained = @ - 1, !.retBytes = @ - 6]
           acc1 == [accAfterCredit EXCEPT !.payloadBytes = @ + 2, !.payloads = @ + 1,
                                          !.pubBytes = @ + 1, !.refs = @ + 1,
                                          !.retained = @ + 1, !.retBytes = @ + 3]
           ok == /\ FitsRaised(UsedBudget(ram.acc, ramC), UsedBudget(acc1, ramC), ramLim.budget)
                 /\ FitsRaised(RetainedBudget(ram.acc, ramC), RetainedBudget(acc1, ramC), ramLim.retBudget)
                 /\ FitsRaised(ram.acc.refs, acc1.refs, ramLim.refs)
       IN /\ ok
          /\ ram' = [ram EXCEPT !.retVer = 2, !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didRetV2' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 6. Arm Will (topic=1, payload=2 => willBytes=3, wills=1; checks wills sub-cap and budget).
ArmWill ==
    /\ phase = "running" /\ AllowBudgetOps /\ ~didWillArm /\ ram.willSt = "none"
    /\ LET acc1 == [ram.acc EXCEPT !.wills = @ + 1, !.willBytes = @ + 3]
           ok == /\ FitsRaised(UsedBudget(ram.acc, ramC), UsedBudget(acc1, ramC), ramLim.budget)
                 /\ FitsRaised(WillsBudget(ram.acc, ramC), WillsBudget(acc1, ramC), ramLim.willBudget)
       IN /\ ok
          /\ ram' = [ram EXCEPT !.willSt = "armed", !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didWillArm' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillFire, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 7. Fire armed Will to 1 target: net-zero budget transfer from wills to payloads and pubs
\*    (succeeds even when UsedBudget > ramLim.budget because budget total does not rise).
FireWill ==
    /\ phase = "running" /\ AllowBudgetOps /\ didWillArm /\ ~didWillFire /\ ram.willSt = "armed"
    /\ LET acc1 == [ram.acc EXCEPT
               !.wills = @ - 1, !.willBytes = @ - 3,
               !.payloadBytes = @ + 2, !.payloads = @ + 1,
               !.pubBytes = @ + 1, !.refs = @ + 1]
           ok == /\ FitsRaised(UsedBudget(ram.acc, ramC), UsedBudget(acc1, ramC), ramLim.budget)
                 /\ FitsRaised(ram.acc.refs, acc1.refs, ramLim.refs)
       IN /\ ok
          /\ ram' = [ram EXCEPT !.willSt = "fired", !.acc = acc1]
          /\ ramRev' = ramRev + 1
          /\ didWillFire' = TRUE
          /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcPeakBudget,
                         calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didFinish, didStartRot,
                         didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 8. Finish / release one reference (live cmd 1, replay copy, or fired Will).
FinishOneRef ==
    /\ phase = "running" /\ (AllowBudgetOps \/ ramCalcLow)
    /\ (1 \in ram.live \/ ram.replay \/ ram.willSt = "fired")
    /\ \/ /\ 1 \in ram.live
          /\ LET acc1 == [ram.acc EXCEPT !.payloadBytes = @ - 5, !.payloads = @ - 1,
                                         !.pubBytes = @ - 2, !.refs = @ - 1]
             IN /\ ram' = [ram EXCEPT !.live = @ \ {1}, !.acc = acc1]
                /\ ackedCmds' = ackedCmds \ {1}
       \/ /\ ram.replay
          /\ LET acc1 == IF ram.retVer = 1
                         THEN [ram.acc EXCEPT !.pubBytes = @ - 2, !.refs = @ - 1]
                         ELSE [ram.acc EXCEPT !.payloadBytes = @ - 4, !.payloads = @ - 1,
                                              !.pubBytes = @ - 2, !.refs = @ - 1]
             IN /\ ram' = [ram EXCEPT !.replay = FALSE, !.acc = acc1]
                /\ ackedCmds' = ackedCmds
       \/ /\ ram.willSt = "fired"
          /\ LET acc1 == [ram.acc EXCEPT !.payloadBytes = @ - 2, !.payloads = @ - 1,
                                         !.pubBytes = @ - 1, !.refs = @ - 1]
             IN /\ ram' = [ram EXCEPT !.willSt = "none", !.acc = acc1]
                /\ ackedCmds' = ackedCmds
    /\ ramRev' = ramRev + 1
    /\ didFinish' = TRUE
    /\ calcPeakBudget' = IF ramCalcLow THEN Min(calcPeakBudget, UsedBudget(ram'.acc, ramC)) ELSE calcPeakBudget
    /\ UNCHANGED <<phase, ramLim, ramC, ramCalcLow, calcGrewUnderExcess,
                   img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, openSec, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didStartRot,
                   didCmd5, openAttempts, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish,
                   didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                         openLim, openC, openCalc, openSec, recState, recRev,
                         recR1Img, openStatus, diskMutatedOnOpen,
                         didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                         didWillArm, didWillFire, didFinish, didStartRot,
                         openAttempts, refusedCmds>>

\* 11. Persist current RAM state to img before a lowered/calculated open test.
PersistStateForOpen ==
    /\ phase = "running" /\ (AllowLowerOpen \/ AllowCalcLower)
    /\ didCmd1 /\ img.rev < ramRev
    /\ img' = [rev |-> ramRev, limits |-> ramLim, consts |-> ramC, st |-> ram]
    /\ mlog' = [present |-> TRUE, sealed |-> FALSE, baseRev |-> ramRev, frames |-> <<>>]
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   walPending, walImg, mlogNext,
                   openLim, openC, openCalc, openSec, recState, recRev,
                   recR1Img, openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* Candidate opening profiles (run limits, run constants, isCalc, isSecured) per config.
OpenTargets ==
    IF AllowRotation \/ AllowNoReceiptLog \/ StartWalPending
    THEN { [lim |-> L2High, c |-> ConstsBase,   calc |-> FALSE, sec |-> FALSE],
           [lim |-> L2High, c |-> ConstsRaised, calc |-> FALSE, sec |-> FALSE] }
    ELSE IF AllowLowerOpen
    THEN { [lim |-> L2Low,    c |-> ConstsBase,   calc |-> FALSE, sec |-> FALSE],
           [lim |-> L1,       c |-> ConstsRaised, calc |-> FALSE, sec |-> FALSE],
           [lim |-> L2SecLow, c |-> ConstsBase,   calc |-> FALSE, sec |-> TRUE],
           [lim |-> L2High,   c |-> ConstsBase,   calc |-> FALSE, sec |-> FALSE] }
    ELSE IF AllowCalcLower
    THEN { [lim |-> L2CalcLow, c |-> ConstsBase, calc |-> TRUE, sec |-> FALSE] }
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
                               openLim, openC, openCalc, openSec, recState,
                               recRev, recR1Img, diskMutatedOnOpen,
                               didCmd1, didCmd2, didRetV1, didRetV2,
                               didEmergencyReplay, didWillArm, didWillFire,
                               didFinish, didStartRot, didCmd5,
                               ackedCmds, refusedCmds>>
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
                                     tgt.lim, tgt.c, tgt.calc, tgt.sec)
                IN IF ~fits
                   THEN /\ openStatus' = "refused"
                        /\ openAttempts' = openAttempts + 1
                        /\ diskMutatedOnOpen' = (Mutation = "refused-open-writes")
                        /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                                       calcPeakBudget, calcGrewUnderExcess,
                                       img, walPending, walImg, mlog, mlogNext,
                                       openLim, openC, openCalc, openSec,
                                       recState, recRev, recR1Img,
                                       didCmd1, didCmd2, didRetV1, didRetV2,
                                       didEmergencyReplay, didWillArm, didWillFire,
                                       didFinish, didStartRot, didCmd5,
                                       ackedCmds, refusedCmds>>
                   ELSE /\ phase' = "ro_checked"
                        /\ openLim' = tgt.lim
                        /\ openC' = tgt.c
                        /\ openCalc' = tgt.calc
                        /\ openSec' = tgt.sec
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
                                       ackedCmds, refusedCmds>>

\* Allow retrying with different limits after a clean refusal (proves store still opens).
RetryAfterRefusal ==
    /\ phase = "crashed" /\ openStatus = "refused" /\ openAttempts < 2
    /\ openStatus' = "none"
    /\ diskMutatedOnOpen' = FALSE
    /\ UNCHANGED <<phase, ram, ramRev, ramLim, ramC, ramCalcLow,
                   calcPeakBudget, calcGrewUnderExcess,
                   img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                         openLim, openC, openCalc, openSec, recState, recR1Img,
                         openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                         didEmergencyReplay, didWillArm, didWillFire, didFinish,
                         didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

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
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, didCmd1, didCmd2, didRetV1, didRetV2,
                   didEmergencyReplay, didWillArm, didWillFire, didFinish,
                   didStartRot, didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 21. Commit pass step 2e: install new limits and constants in memory and open epoch.
Step2e_OpenEpoch ==
    /\ \/ (phase = "step_2d_mlog")
       \/ (phase = "step_2b" /\ openLim = img.limits /\ openC = img.consts)
    /\ phase' = "running"
    /\ ram' = recState
    /\ ramRev' = recRev
    /\ ramLim' = openLim
    /\ ramC' = openC
    /\ ramCalcLow' = (openCalc /\ UsedBudget(recState.acc, openC) > openLim.budget)
    /\ calcPeakBudget' = UsedBudget(recState.acc, openC)
    /\ UNCHANGED <<calcGrewUnderExcess, img, walPending, walImg, mlog, mlogNext,
                   openLim, openC, openCalc, openSec, recState, recRev, recR1Img,
                   openStatus, diskMutatedOnOpen,
                   didCmd1, didCmd2, didRetV1, didRetV2, didEmergencyReplay,
                   didWillArm, didWillFire, didFinish, didStartRot,
                   didCmd5, openAttempts, ackedCmds, refusedCmds>>

\* 22. Terminal idle step (keeps CHECK_DEADLOCK TRUE on repaired configs).
Idle ==
    /\ \/ /\ phase = "running"
          /\ (~AllowRotation \/ openAttempts >= 1)
          /\ (~AllowNoReceiptLog \/ openAttempts >= 1)
          /\ (~AllowLowerOpen \/ openAttempts >= 1)
          /\ (~AllowCalcLower \/ (openAttempts >= 1 /\ ram.live = {}))
          /\ (~StartWalPending \/ openAttempts >= 1)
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

\* Exact telescoping identity: incremental meta counters match independent table sums.
BudgetExact ==
    /\ (phase = "running") => (ram.acc = RecomputeAcc(ram))
    /\ img.st.acc = RecomputeAcc(img.st)

\* Retained and Will sub-caps hold (except when a lowered calculated budget starts
\* above its new cap and drains downward without admitting growth).
SubCapsHold ==
    (phase = "running" /\ ~ramCalcLow) =>
        /\ RetainedBudget(ram.acc, ramC) <= ramLim.retBudget
        /\ WillsBudget(ram.acc, ramC) <= ramLim.willBudget

\* Every acknowledged message (not finished by client) survives any crash and recovery.
AckedSurvivesCrash ==
    (phase = "running") => (ackedCmds \subseteq ram.live)

\* No command that was refused under the run's limits ever becomes accepted.
NoRefusedAccepted ==
    /\ (phase = "running") => (refusedCmds \cap ram.live = {})
    /\ (refusedCmds \cap img.st.live = {})

\* A refused opening leaves the store content on disk completely unchanged.
RefusedOpenWritesNothing ==
    (openStatus = "refused") => ~diskMutatedOnOpen

\* A crash at any opening commit step never leaves the store Corrupt.
NeverCorrupt ==
    openStatus # "corrupt"

\* Lowered calculated budget never refuses start-up and held total only drains downward.
CalculatedDrainsDown ==
    /\ (AllowCalcLower => openStatus # "refused")
    /\ ~calcGrewUnderExcess
    /\ (phase = "running" /\ ramCalcLow) => (UsedBudget(ram.acc, ramC) <= calcPeakBudget)

=============================================================================
