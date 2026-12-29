----------------------------- MODULE MWillDelay -----------------------------
EXTENDS Naturals, Integers, Sequences, FiniteSets, TLC

CONSTANTS
    MaxTime,        \* Maximum logical broker time (e.g. 3)
    MaxOpens,       \* Maximum number of client openings (e.g. 2)
    MaxCrashes,     \* Maximum broker crashes (e.g. 1 or 2)
    MaxLost,        \* Maximum lost end-command answers resolved via ResolveAndFence
    Mutation,       \* "none" or one of the planted faults
    AllowReturn,    \* TRUE normally; FALSE for stays-away liveness
    AllowSecondWill,\* TRUE to include a second ClientID's due Will for shared wake
    TrackReach      \* FALSE in safety/liveness/mutants; TRUE in reach configs

INF == 99
MaxLane == 2

\* Profiles: <<delay, expiry>> covering zero delay, delay shorter than session,
\* delay longer than session, and delay with an infinite session.
Profiles == {<<0, 0>>, <<1, 3>>, <<3, 1>>, <<2, INF>>}

Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b

\* Durable store state (survives Crash / Restart / RestartLostClock):
\*   sess       : active session for ClientID C1
\*   will       : armed or due Will for ClientID C1
\*   w2         : second ClientID's due Will (shared single runtime wake)
\*   storeClock : durable SessionClockAnchor logical instant (record 0030)
\*   retained   : last retained message on C1's status topic ("online"/"offline")
\*
\* Volatile runtime/owner state (wiped on Crash):
\*   running, crashes, lostCount, now
\*   connected  : opening id currently attached & CONNACKed (0 = none)
\*   takeover   : incoming takeover waiting for incumbent EndWill to commit & apply
\*   stagedOpen : CONNECT that passed WillBarrier and holds its stamp before SendOpen
\*   lane       : ONE FIFO lane for Open and ReadWills (reads and Opens leave in order)
\*   endFlight  : EndWill / Close / Expire that may wait in the owner's box while
\*                ReadWills overtakes it (mail 258), and whose answer may be lost
\*                and then resolved (ResolveAndFence) before setting wake
\*   latest     : greatest instant T given to a ReadWills (mail 257 rule 2)
\*   readReply  : in-flight ReadWills answer returning (picked will, nextDue)
\*   willPage   : Will publication currently held by owner / in flight to store
\*   wake       : single runtime wake instant (INF = disarmed)
\*
\* Ghost / history state:
\*   nextOp, pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
\*   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
\*   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
\*   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
\*   hPublishedEarlySess, reached

VARIABLES
    sess, will, w2, storeClock, retained,
    running, crashes, lostCount, now, connected, takeover, stagedOpen, lane,
    endFlight, latest, readReply, willPage, wake,
    nextOp, pubCount,
    hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
    hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
    hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
    hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
    hPublishedEarlySess, reached

storeVars   == <<sess, will, w2, storeClock, retained>>
runtimeVars == <<running, crashes, lostCount, now, connected, takeover, stagedOpen,
                 lane, endFlight, latest, readReply, willPage, wake>>
histVars    == <<nextOp, pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                 hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                 hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                 hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                 hPublishedEarlySess, reached>>
vars        == <<sess, will, w2, storeClock, retained,
                 running, crashes, lostCount, now, connected, takeover, stagedOpen,
                 lane, endFlight, latest, readReply, willPage, wake,
                 nextOp, pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                 hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                 hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                 hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                 hPublishedEarlySess, reached>>

NoSess     == [present |-> FALSE, id |-> 0, owner |-> 0, attached |-> FALSE,
               expiry |-> 0, deadline |-> INF]
NoWill     == [state |-> "none", id |-> 0, session |-> 0, owner |-> 0,
               delay |-> 0, at |-> 0, delayEnd |-> 0]
NoW2       == [state |-> "none", at |-> 0]
NoTakeover == [waiting |-> FALSE, cleanStart |-> FALSE, delay |-> 0, expiry |-> 0]
NoStaged   == [present |-> FALSE, cleanStart |-> FALSE, delay |-> 0, expiry |-> 0,
               stamp |-> 0, barrierDueAt |-> INF, expectSess |-> 0]
NoEnd      == [state |-> "none", kind |-> "none", op |-> 0, publish |-> FALSE,
               obs |-> 0, expiry |-> 0, sessId |-> 0, wakeAt |-> INF]
NoReply    == [present |-> FALSE, which |-> "none", willId |-> 0,
               readAt |-> 0, nextDue |-> INF]
NoPage     == [inFlight |-> FALSE, which |-> "none", willId |-> 0, readAt |-> 0]

Mark(tag) == IF TrackReach THEN reached \cup {tag} ELSE reached

\* The single due-time formula: observed_at + min(delay, session_remaining).
DueAt(obs, delay, expiry) ==
    IF expiry = 0 THEN obs
    ELSE obs + Min(delay, expiry)

\* Earliest due time strictly after T (for the single runtime wake).
NextDueAfter(w, w2State, T) ==
    LET c1 == IF w.state = "due" /\ w.at > T THEN w.at ELSE INF
        c2 == IF w2State.state = "due" /\ w2State.at > T THEN w2State.at ELSE INF
    IN Min(c1, c2)

\* Earliest due time in the store (at startup).
EarliestDue(w, w2State) ==
    LET c1 == IF w.state = "due" THEN w.at ELSE INF
        c2 == IF w2State.state = "due" THEN w2State.at ELSE INF
    IN Min(c1, c2)

\* Whether an Open is already queued in the FIFO lane.
LaneHasOpen ==
    \E i \in 1..Len(lane) : lane[i].kind = "open"

\* Whether a ReadWills is already queued in the FIFO lane.
LaneHasRead ==
    \E i \in 1..Len(lane) : lane[i].kind = "readWills"

\* Whether any lifecycle command for C1 is currently in flight (Open in lane or endFlight).
HasLifecycleFlight ==
    LaneHasOpen \/ endFlight.state # "none"

\* Whether the owner currently holds C1's Will (a read reply or publication in flight).
OwnerHoldsC1Will ==
    \/ (readReply.present /\ readReply.which = "c1")
    \/ (willPage.inFlight /\ willPage.which = "c1")

Init ==
    /\ sess = NoSess
    /\ will = NoWill
    /\ w2 = NoW2
    /\ storeClock = 0
    /\ retained = [kind |-> "none", from |-> 0]
    /\ running = TRUE
    /\ crashes = 0
    /\ lostCount = 0
    /\ now = 0
    /\ connected = 0
    /\ takeover = NoTakeover
    /\ stagedOpen = NoStaged
    /\ lane = <<>>
    /\ endFlight = NoEnd
    /\ latest = 0
    /\ readReply = NoReply
    /\ willPage = NoPage
    /\ wake = INF
    /\ nextOp = 1
    /\ pubCount = [o \in 1..MaxOpens |-> 0]
    /\ hEarlyBeforeAt = FALSE
    /\ hEarlyBeforeDelayLive = FALSE
    /\ hPubAfterResume = FALSE
    /\ hDroppedDueOnOpen = FALSE
    /\ hCleanStartDroppedWill = FALSE
    /\ hOlderWillOverwroteOnline = FALSE
    /\ hStoreRefusedOpenOnWill = FALSE
    /\ hWillFixedAt = 0
    /\ hWillHasFixed = FALSE
    /\ hClientOnlineOp = 0
    /\ hCancelledByResume = {}
    /\ hCancelledByNormal = {}
    /\ hCancelledByPolicy = {}
    /\ hPublishedEarlySess = {}
    /\ reached = {}

\* ---------------------------------------------------------------------------
\* Time advances (both while running and while stopped: record 0030).
\* ---------------------------------------------------------------------------
Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, connected, takeover,
                   stagedOpen, lane, endFlight, latest, readReply, willPage, wake,
                   histVars>>

\* ---------------------------------------------------------------------------
\* Stage 1 of CONNECT: WillBarrier answer + lifecycle_plan stamps `now`.
\* ---------------------------------------------------------------------------
StageOpen ==
    /\ running
    /\ connected = 0
    /\ ~takeover.waiting
    /\ ~stagedOpen.present
    /\ ~HasLifecycleFlight
    /\ nextOp <= MaxOpens
    /\ (AllowReturn \/ nextOp = 1)
    /\ \E cs \in (IF sess.present THEN BOOLEAN ELSE {FALSE}),
          prof \in (IF nextOp = 1 THEN Profiles ELSE {<<1, 3>>}) :
        LET d == prof[1]
            e == prof[2]
            mustEndFirst ==
                /\ sess.present /\ ~sess.attached /\ will.state = "due"
                /\ cs
                /\ Mutation # "clean-start-removes"
            sessResumable ==
                sess.present /\ (~cs \/ Mutation = "clean-start-removes")
                /\ sess.expiry # 0 /\ now < sess.deadline
            barrierBlocks ==
                /\ Mutation # "open-ignores-time"
                /\ Mutation # "open-no-wait-due"
                /\ (OwnerHoldsC1Will
                    \/ (will.state = "due" /\ (~sessResumable \/ now >= will.at)))
            barrierDue == IF will.state = "due" THEN will.at ELSE INF
        IN /\ ~mustEndFirst
           /\ ~barrierBlocks
           /\ stagedOpen' = [present |-> TRUE, cleanStart |-> cs, delay |-> d, expiry |-> e,
                             stamp |-> now, barrierDueAt |-> barrierDue,
                             expectSess |-> IF sess.present THEN sess.id ELSE 0]
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   lane, endFlight, latest, readReply, willPage, wake, histVars>>

\* ---------------------------------------------------------------------------
\* Stage 2 of CONNECT: classify_other_input (`open_blocked_again`) + owner
\* emits Open onto the ONE FIFO lane with instant = max(stamp, latest).
\* ---------------------------------------------------------------------------
SendOpen ==
    /\ running
    /\ stagedOpen.present
    /\ ~HasLifecycleFlight
    /\ Len(lane) < MaxLane
    /\ nextOp <= MaxOpens
    /\ LET st == stagedOpen
           effNow == IF Mutation = "no-latest" THEN st.stamp ELSE Max(st.stamp, latest)
           \* Mail 257 item 3: if C1's Will became due (or is held by owner) between the
           \* barrier's answer and this step, park the CONNECT again before sending Open.
           stillDue ==
               /\ (will.state = "due" \/ OwnerHoldsC1Will)
               /\ (OwnerHoldsC1Will \/ effNow >= st.barrierDueAt \/ now >= st.barrierDueAt)
               /\ Mutation # "open-ignores-time"
               /\ Mutation # "open-no-wait-due"
       IN IF stillDue THEN
              /\ stagedOpen' = NoStaged
              /\ reached' = Mark("open-parked-again")
              /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                             lane, endFlight, latest, readReply, willPage, wake, nextOp,
                             pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                             hDroppedDueOnOpen, hCleanStartDroppedWill,
                             hOlderWillOverwroteOnline, hStoreRefusedOpenOnWill,
                             hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                             hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                             hPublishedEarlySess>>
          ELSE
              /\ lane' = Append(lane, [kind |-> "open", op |-> nextOp,
                                       cleanStart |-> st.cleanStart,
                                       delay |-> st.delay, expiry |-> st.expiry,
                                       stampNow |-> effNow, expectSess |-> st.expectSess])
              /\ nextOp' = nextOp + 1
              /\ stagedOpen' = NoStaged
              /\ reached' = IF st.stamp < latest THEN Mark("open-raised-to-latest") ELSE reached
              /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                             endFlight, latest, readReply, willPage, wake, pubCount,
                             hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                             hDroppedDueOnOpen, hCleanStartDroppedWill,
                             hOlderWillOverwroteOnline, hStoreRefusedOpenOnWill,
                             hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                             hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                             hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Runtime ends the absent old session first for Clean Start = 1 before `at`.
\* Command stays in endFlight ("boxed"); ReadWills may overtake it (mail 258).
\* Normal rule: wake is set when its answer is applied, NOT at issue.
\* ---------------------------------------------------------------------------
IssueCloseForCleanStart ==
    /\ running
    /\ AllowReturn
    /\ connected = 0
    /\ ~stagedOpen.present
    /\ ~HasLifecycleFlight
    /\ sess.present /\ ~sess.attached
    /\ will.state = "due"
    /\ LET newAt == Min(will.at, now)
       IN /\ endFlight' = [state |-> "boxed", kind |-> "close", op |-> 0, publish |-> TRUE,
                           obs |-> now, expiry |-> 0, sessId |-> sess.id, wakeAt |-> newAt]
          /\ wake' = IF Mutation = "wake-at-issue" THEN Min(wake, newAt) ELSE wake
          /\ reached' = Mark("clean-start-ended-old")
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   stagedOpen, lane, latest, readReply, willPage, nextOp, pubCount,
                   hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Connected client publishes retained "online" on its status topic.
\* ---------------------------------------------------------------------------
ClientPublishOnline ==
    /\ running
    /\ connected # 0
    /\ retained' = [kind |-> "client", from |-> connected]
    /\ hClientOnlineOp' = Max(hClientOnlineOp, connected)
    /\ reached' = Mark("client-online")
    /\ UNCHANGED <<sess, will, w2, storeClock, running, crashes, lostCount, now, connected,
                   takeover, stagedOpen, lane, endFlight, latest, readReply, willPage, wake,
                   nextOp, pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Connected client issues Normal (DISCONNECT 0x00) or Abnormal close into box.
\* ReadWills may overtake a boxed end (mail 258); wake is set when answer applies.
\* ---------------------------------------------------------------------------
IssueNormalDisconnect ==
    /\ running
    /\ connected # 0
    /\ ~HasLifecycleFlight
    /\ sess.present /\ sess.attached
    /\ endFlight' = [state |-> "boxed", kind |-> "endWill", op |-> connected, publish |-> FALSE,
                     obs |-> now, expiry |-> sess.expiry, sessId |-> sess.id, wakeAt |-> INF]
    /\ connected' = 0
    /\ reached' = Mark("normal-disconnect")
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, takeover, stagedOpen, lane,
                   latest, readReply, willPage, wake, nextOp, pubCount, hEarlyBeforeAt,
                   hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                   hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

IssueAbnormalClose ==
    /\ running
    /\ connected # 0
    /\ ~HasLifecycleFlight
    /\ sess.present /\ sess.attached
    /\ LET hasArmed == will.state = "armed" /\ will.id = connected
           due == IF hasArmed THEN DueAt(now, will.delay, sess.expiry) ELSE INF
       IN /\ endFlight' = [state |-> "boxed", kind |-> "endWill", op |-> connected,
                           publish |-> TRUE, obs |-> now, expiry |-> sess.expiry,
                           sessId |-> sess.id, wakeAt |-> due]
          /\ connected' = 0
          /\ wake' = IF hasArmed /\ Mutation = "wake-at-issue" THEN Min(wake, due) ELSE wake
          /\ reached' = Mark("abnormal-close")
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, takeover, stagedOpen, lane,
                   latest, readReply, willPage, nextOp, pubCount, hEarlyBeforeAt,
                   hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                   hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Takeover by a second connection of User 1 while connected # 0.
\* ---------------------------------------------------------------------------
TakeoverBegin ==
    /\ running
    /\ AllowReturn
    /\ connected # 0
    /\ ~takeover.waiting
    /\ ~stagedOpen.present
    /\ ~HasLifecycleFlight
    /\ nextOp <= MaxOpens
    /\ sess.present /\ sess.attached
    /\ \E cs \in (IF sess.present THEN BOOLEAN ELSE {FALSE}),
          prof \in (IF nextOp = 1 THEN Profiles ELSE {<<1, 3>>}) :
        LET hasArmed == will.state = "armed" /\ will.id = connected
            due == IF hasArmed THEN DueAt(now, will.delay, sess.expiry) ELSE INF
        IN /\ endFlight' = [state |-> "boxed", kind |-> "endWill", op |-> connected,
                            publish |-> TRUE, obs |-> now, expiry |-> sess.expiry,
                            sessId |-> sess.id, wakeAt |-> due]
           /\ connected' = 0
           /\ wake' = IF hasArmed /\ Mutation = "wake-at-issue" THEN Min(wake, due) ELSE wake
           /\ takeover' = [waiting |-> TRUE, cleanStart |-> cs,
                           delay |-> prof[1], expiry |-> prof[2]]
           /\ reached' = Mark("takeover")
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, stagedOpen, lane, latest,
                   readReply, willPage, nextOp, pubCount, hEarlyBeforeAt,
                   hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                   hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

TakeoverAdvance ==
    /\ running
    /\ takeover.waiting
    /\ connected = 0
    /\ ~stagedOpen.present
    /\ ~HasLifecycleFlight
    /\ nextOp <= MaxOpens
    /\ LET cs == takeover.cleanStart
           d == takeover.delay
           e == takeover.expiry
           mustEndFirst ==
               /\ sess.present /\ ~sess.attached /\ will.state = "due"
               /\ cs
               /\ Mutation # "clean-start-removes"
           sessResumable ==
               sess.present /\ (~cs \/ Mutation = "clean-start-removes")
               /\ sess.expiry # 0 /\ now < sess.deadline
           barrierBlocks ==
               /\ Mutation # "open-ignores-time"
               /\ Mutation # "open-no-wait-due"
               /\ (OwnerHoldsC1Will
                   \/ (will.state = "due" /\ (~sessResumable \/ now >= will.at)))
           barrierDue == IF will.state = "due" THEN will.at ELSE INF
       IN IF mustEndFirst THEN
              LET newAt == Min(will.at, now)
              IN /\ endFlight' = [state |-> "boxed", kind |-> "close", op |-> 0,
                                  publish |-> TRUE, obs |-> now, expiry |-> 0,
                                  sessId |-> sess.id, wakeAt |-> newAt]
                 /\ wake' = IF Mutation = "wake-at-issue" THEN Min(wake, newAt) ELSE wake
                 /\ UNCHANGED <<stagedOpen, takeover, reached>>
          ELSE /\ ~barrierBlocks
               /\ stagedOpen' = [present |-> TRUE, cleanStart |-> cs, delay |-> d, expiry |-> e,
                                 stamp |-> now, barrierDueAt |-> barrierDue,
                                 expectSess |-> IF sess.present THEN sess.id ELSE 0]
               /\ takeover' = NoTakeover
               /\ UNCHANGED <<endFlight, wake, reached>>
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, lane, latest,
                   readReply, willPage, nextOp, pubCount, hEarlyBeforeAt,
                   hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                   hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Another user (owner = 2) asks for the same ClientID: refused, nothing changes.
\* ---------------------------------------------------------------------------
ForeignConnectRefused ==
    /\ running
    /\ sess.present /\ sess.owner = 1
    /\ reached' = Mark("foreign-refused")
    /\ UNCHANGED <<storeVars, runtimeVars, nextOp, pubCount, hEarlyBeforeAt,
                   hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                   hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Session expiry timer issues Expire into box; policy revoke removes both.
\* ---------------------------------------------------------------------------
IssueExpireSession ==
    /\ running
    /\ ~HasLifecycleFlight
    /\ sess.present /\ ~sess.attached
    /\ now >= sess.deadline
    /\ LET hasDue == will.state = "due" /\ will.session = sess.id
           newAt == IF hasDue THEN Min(will.at, now) ELSE INF
       IN /\ endFlight' = [state |-> "boxed", kind |-> "expire", op |-> 0, publish |-> TRUE,
                           obs |-> now, expiry |-> 0, sessId |-> sess.id, wakeAt |-> newAt]
          /\ reached' = Mark("session-expired")
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   stagedOpen, lane, latest, readReply, willPage, wake, nextOp, pubCount,
                   hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

PolicyRevoke ==
    /\ running
    /\ AllowReturn
    /\ ~HasLifecycleFlight
    /\ (sess.present \/ will.state # "none")
    /\ sess' = NoSess
    /\ will' = NoWill
    /\ connected' = 0
    /\ hCancelledByPolicy' = IF will.state # "none"
                             THEN hCancelledByPolicy \cup {will.id}
                             ELSE hCancelledByPolicy
    /\ hWillHasFixed' = FALSE
    /\ hWillFixedAt' = 0
    /\ reached' = Mark("policy-revoked")
    /\ UNCHANGED <<w2, storeClock, retained, running, crashes, lostCount, now, takeover,
                   stagedOpen, lane, endFlight, latest, readReply, willPage, wake, nextOp,
                   pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hClientOnlineOp, hCancelledByResume,
                   hCancelledByNormal, hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Store commits the boxed end command (EndWill / Close / Expire).
\* Its answer is now pending ("committed"); it may be applied directly or lost
\* and then resolved via ResolveAndFence (mail 258).
\* ---------------------------------------------------------------------------
CommitEnd ==
    /\ running
    /\ endFlight.state = "boxed"
    /\ LET e == endFlight
       IN IF e.kind = "endWill" THEN
              IF sess.present /\ sess.attached /\ sess.id = e.sessId THEN
                  LET endSess == e.expiry = 0
                      dl == IF e.expiry = INF THEN INF ELSE e.obs + e.expiry
                      hasArmed == will.state = "armed" /\ will.id = e.op
                      due == DueAt(e.obs, will.delay, e.expiry)
                      dEnd == e.obs + will.delay
                  IN /\ sess' = IF endSess THEN NoSess
                                ELSE [sess EXCEPT !.attached = FALSE, !.deadline = dl]
                     /\ will' = IF ~hasArmed THEN will
                                ELSE IF ~e.publish THEN NoWill
                                ELSE [will EXCEPT !.state = "due", !.at = due, !.delayEnd = dEnd]
                     /\ storeClock' = Max(storeClock, e.obs)
                     /\ endFlight' = [e EXCEPT !.state = "committed",
                                      !.wakeAt = IF hasArmed /\ e.publish THEN due ELSE INF]
                     /\ hWillFixedAt' = IF hasArmed /\ e.publish THEN due ELSE hWillFixedAt
                     /\ hWillHasFixed' = IF hasArmed THEN e.publish ELSE hWillHasFixed
                     /\ hCancelledByNormal' = IF hasArmed /\ ~e.publish
                                              THEN hCancelledByNormal \cup {will.id}
                                              ELSE hCancelledByNormal
                     /\ UNCHANGED <<w2, retained, running, crashes, lostCount, now, connected,
                                    takeover, stagedOpen, lane, latest, readReply, willPage,
                                    wake, nextOp, pubCount, hEarlyBeforeAt,
                                    hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                                    hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                                    hStoreRefusedOpenOnWill, hClientOnlineOp,
                                    hCancelledByResume, hCancelledByPolicy,
                                    hPublishedEarlySess, reached>>
              ELSE
                  /\ endFlight' = [e EXCEPT !.state = "committed", !.wakeAt = INF]
                  /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected,
                                 takeover, stagedOpen, lane, latest, readReply, willPage,
                                 wake, histVars>>
          ELSE IF e.kind = "close" THEN
              IF sess.present /\ ~sess.attached /\ sess.id = e.sessId THEN
                  LET hasDue == will.state = "due" /\ will.session = sess.id
                      newAt == IF hasDue THEN Min(will.at, e.obs) ELSE INF
                  IN /\ sess' = NoSess
                     /\ will' = IF hasDue THEN [will EXCEPT !.at = newAt] ELSE will
                     /\ storeClock' = Max(storeClock, e.obs)
                     /\ endFlight' = [e EXCEPT !.state = "committed", !.wakeAt = newAt]
                     /\ hWillFixedAt' = IF hasDue /\ hWillHasFixed
                                        THEN Min(hWillFixedAt, newAt) ELSE hWillFixedAt
                     /\ UNCHANGED <<w2, retained, running, crashes, lostCount, now, connected,
                                    takeover, stagedOpen, lane, latest, readReply, willPage,
                                    wake, nextOp, pubCount, hEarlyBeforeAt,
                                    hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                                    hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                                    hStoreRefusedOpenOnWill, hWillHasFixed, hClientOnlineOp,
                                    hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                                    hPublishedEarlySess, reached>>
              ELSE
                  /\ endFlight' = [e EXCEPT !.state = "committed", !.wakeAt = INF]
                  /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected,
                                 takeover, stagedOpen, lane, latest, readReply, willPage,
                                 wake, histVars>>
          ELSE \* e.kind = "expire"
              IF sess.present /\ ~sess.attached /\ sess.id = e.sessId /\ e.obs >= sess.deadline THEN
                  LET hasDue == will.state = "due" /\ will.session = sess.id
                      newAt == IF hasDue THEN Min(will.at, e.obs) ELSE INF
                  IN /\ sess' = NoSess
                     /\ will' = IF hasDue THEN [will EXCEPT !.at = newAt] ELSE will
                     /\ storeClock' = Max(storeClock, e.obs)
                     /\ endFlight' = [e EXCEPT !.state = "committed", !.wakeAt = newAt]
                     /\ hWillFixedAt' = IF hasDue /\ hWillHasFixed
                                        THEN Min(hWillFixedAt, newAt) ELSE hWillFixedAt
                     /\ UNCHANGED <<w2, retained, running, crashes, lostCount, now, connected,
                                    takeover, stagedOpen, lane, latest, readReply, willPage,
                                    wake, nextOp, pubCount, hEarlyBeforeAt,
                                    hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                                    hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                                    hStoreRefusedOpenOnWill, hWillHasFixed, hClientOnlineOp,
                                    hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                                    hPublishedEarlySess, reached>>
              ELSE
                  /\ endFlight' = [e EXCEPT !.state = "committed", !.wakeAt = INF]
                  /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected,
                                 takeover, stagedOpen, lane, latest, readReply, willPage,
                                 wake, histVars>>

\* Normal answer delivery: owner applies the committed end answer and sets wake (mail 258).
ApplyEndAnswer ==
    /\ running
    /\ endFlight.state = "committed"
    /\ wake' = IF Mutation = "wake-at-issue" THEN wake ELSE Min(wake, endFlight.wakeAt)
    /\ endFlight' = NoEnd
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   stagedOpen, lane, latest, readReply, willPage, histVars>>

\* The end command's answer is lost (indeterminate outcome): owner will resolve it.
LoseEndAnswer ==
    /\ running
    /\ endFlight.state = "committed"
    /\ endFlight.wakeAt # INF
    /\ lostCount < MaxLost
    /\ endFlight' = [endFlight EXCEPT !.state = "lost"]
    /\ lostCount' = lostCount + 1
    /\ reached' = Mark("end-answer-lost")
    /\ UNCHANGED <<storeVars, running, crashes, now, connected, takeover, stagedOpen,
                   lane, latest, readReply, willPage, wake, nextOp, pubCount,
                   hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ResolveAndFence retrieves the committed outcome of the lost answer and applies wake.
ResolveEndAnswer ==
    /\ running
    /\ endFlight.state = "lost"
    /\ wake' = IF Mutation = "wake-at-issue" THEN wake ELSE Min(wake, endFlight.wakeAt)
    /\ endFlight' = NoEnd
    /\ reached' = Mark("end-answer-resolved")
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   stagedOpen, lane, latest, readReply, willPage, nextOp, pubCount,
                   hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Optional second ClientID's due Will to exercise the single shared wake.
\* ---------------------------------------------------------------------------
InstallSecondWill ==
    /\ running
    /\ AllowSecondWill
    /\ w2.state = "none"
    /\ now + 2 <= MaxTime
    /\ w2' = [state |-> "due", at |-> now + 2]
    /\ wake' = Min(wake, now + 2)
    /\ reached' = Mark("second-will")
    /\ UNCHANGED <<sess, will, storeClock, retained, running, crashes, lostCount, now,
                   connected, takeover, stagedOpen, lane, endFlight, latest, readReply,
                   willPage, nextOp, pubCount, hEarlyBeforeAt, hEarlyBeforeDelayLive,
                   hPubAfterResume, hDroppedDueOnOpen, hCleanStartDroppedWill,
                   hOlderWillOverwroteOnline, hStoreRefusedOpenOnWill, hWillFixedAt,
                   hWillHasFixed, hClientOnlineOp, hCancelledByResume, hCancelledByNormal,
                   hCancelledByPolicy, hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Begin a Will pass: enqueue ReadWills(T = now) onto the ONE FIFO lane.
\* May overtake a boxed endFlight (mail 258). Updates latest := max(latest, now)
\* and clears wake ONLY when the pass begins.
\* ---------------------------------------------------------------------------
SendReadWills ==
    /\ running
    /\ ~LaneHasRead
    /\ ~readReply.present
    /\ ~willPage.inFlight
    /\ Len(lane) < MaxLane
    /\ (wake <= now \/ (Mutation = "read-without-time" /\ will.state = "due"))
    /\ lane' = Append(lane, [kind |-> "readWills", readAt |-> now])
    /\ latest' = Max(latest, now)
    /\ wake' = IF Mutation = "wake-cleared-at-end" THEN wake ELSE INF
    /\ reached' = IF endFlight.state = "boxed" THEN Mark("read-overtook-end") ELSE reached
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   stagedOpen, endFlight, readReply, willPage, nextOp, pubCount,
                   hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                   hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Store executes the HEAD of the ONE FIFO lane (Open or ReadWills in FIFO order).
\* ---------------------------------------------------------------------------
ExecLaneHead ==
    /\ running
    /\ Len(lane) > 0
    /\ LET item == Head(lane)
           rest == Tail(lane)
       IN
       IF item.kind = "open" THEN
           LET curId == IF sess.present THEN sess.id ELSE 0
               guardOk == curId = item.expectSess
               expiredAtStamp == sess.present /\ ~sess.attached /\ sess.deadline <= item.stampNow
               replace == sess.present /\ (item.cleanStart \/ sess.expiry = 0 \/ expiredAtStamp)
               resumes == sess.present /\ ~replace
               hasWill == will.state # "none"
               canRemoveWill ==
                   IF Mutation = "open-ignores-time" THEN resumes /\ will.state = "due"
                   ELSE IF Mutation = "clean-start-removes" THEN (resumes \/ item.cleanStart) /\ will.state = "due"
                   ELSE resumes /\ will.state = "due" /\ will.session = sess.id /\ item.stampNow < will.at
               willBlocks == hasWill /\ ~canRemoveWill /\ Mutation # "open-no-wait-due"
               succeeds == guardOk /\ ~willBlocks
           IN IF ~succeeds THEN
                  /\ lane' = rest
                  /\ hStoreRefusedOpenOnWill' = (hStoreRefusedOpenOnWill \/ (guardOk /\ willBlocks))
                  /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected,
                                 takeover, stagedOpen, endFlight, latest, readReply,
                                 willPage, wake, nextOp, pubCount, hEarlyBeforeAt,
                                 hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                                 hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                                 hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                                 hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                                 hPublishedEarlySess, reached>>
              ELSE
                  LET newSessId == IF resumes THEN sess.id ELSE item.op
                      newSess == [present |-> TRUE, id |-> newSessId, owner |-> 1,
                                  attached |-> TRUE, expiry |-> item.expiry, deadline |-> INF]
                      keptOldDue == Mutation = "open-no-wait-due" /\ hasWill /\ ~canRemoveWill
                      newWill == IF keptOldDue THEN will
                                 ELSE [state |-> "armed", id |-> item.op, session |-> newSessId,
                                       owner |-> 1, delay |-> item.delay, at |-> 0, delayEnd |-> 0]
                      droppedDue == canRemoveWill /\ item.stampNow >= will.at
                      cleanDropped == canRemoveWill /\ item.cleanStart
                      resumedAfterEarlyWill == resumes /\ sess.id \in hPublishedEarlySess
                  IN /\ lane' = rest
                     /\ sess' = newSess
                     /\ will' = newWill
                     /\ storeClock' = Max(storeClock, item.stampNow)
                     /\ connected' = item.op
                     /\ hWillHasFixed' = IF keptOldDue THEN hWillHasFixed ELSE FALSE
                     /\ hWillFixedAt' = IF keptOldDue THEN hWillFixedAt ELSE 0
                     /\ hCancelledByResume' =
                            IF canRemoveWill /\ ~item.cleanStart
                            THEN hCancelledByResume \cup {will.id}
                            ELSE hCancelledByResume
                     /\ hDroppedDueOnOpen' = (hDroppedDueOnOpen \/ droppedDue)
                     /\ hCleanStartDroppedWill' = (hCleanStartDroppedWill \/ cleanDropped)
                     /\ hEarlyBeforeDelayLive' = (hEarlyBeforeDelayLive \/ resumedAfterEarlyWill)
                     /\ reached' = IF canRemoveWill /\ LaneHasRead
                                   THEN Mark("open-before-read")
                                   ELSE IF resumes THEN Mark("resumed")
                                   ELSE Mark("opened")
                     /\ UNCHANGED <<w2, retained, running, crashes, lostCount, now, takeover,
                                    stagedOpen, endFlight, latest, readReply, willPage, wake,
                                    nextOp, pubCount, hEarlyBeforeAt, hPubAfterResume,
                                    hOlderWillOverwroteOnline, hStoreRefusedOpenOnWill,
                                    hClientOnlineOp, hCancelledByNormal, hCancelledByPolicy,
                                    hPublishedEarlySess>>

       ELSE \* item.kind = "readWills"
           LET T == item.readAt
               c1Due == will.state = "due" /\ (Mutation = "read-without-time" \/ will.at <= T)
               c2Due == w2.state = "due" /\ w2.at <= T
               pick == IF c1Due /\ (~c2Due \/ will.at <= w2.at) THEN "c1"
                       ELSE IF c2Due THEN "c2"
                       ELSE "none"
               otherStillDue == (pick = "c1" /\ c2Due) \/ (pick = "c2" /\ c1Due)
               nextD == IF otherStillDue THEN T ELSE NextDueAfter(will, w2, T)
           IN /\ lane' = rest
              /\ readReply' = [present |-> TRUE, which |-> pick,
                               willId |-> IF pick = "c1" THEN will.id ELSE 0,
                               readAt |-> T, nextDue |-> nextD]
              /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                             stagedOpen, endFlight, latest, willPage, wake, histVars>>

\* ---------------------------------------------------------------------------
\* Owner applies the ReadWills reply:
\*   - Normal: wake := Min(wake, reply.nextDue) (may ONLY bring wake nearer).
\*   - Mutant "wake-cleared-at-end": overwrites wake := reply.nextDue.
\* ---------------------------------------------------------------------------
ApplyReadReply ==
    /\ running
    /\ readReply.present
    /\ LET r == readReply
       IN /\ readReply' = NoReply
          /\ willPage' = IF r.which = "none" THEN NoPage
                         ELSE [inFlight |-> TRUE, which |-> r.which,
                               willId |-> r.willId, readAt |-> r.readAt]
          /\ wake' = IF Mutation = "wake-cleared-at-end" THEN r.nextDue
                     ELSE Min(wake, r.nextDue)
          /\ reached' = IF r.which = "none" /\ r.nextDue # INF
                        THEN Mark("empty-read-rearms-wake")
                        ELSE reached
    /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                   stagedOpen, lane, endFlight, latest, nextOp, pubCount, hEarlyBeforeAt,
                   hEarlyBeforeDelayLive, hPubAfterResume, hDroppedDueOnOpen,
                   hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                   hStoreRefusedOpenOnWill, hWillFixedAt, hWillHasFixed, hClientOnlineOp,
                   hCancelledByResume, hCancelledByNormal, hCancelledByPolicy,
                   hPublishedEarlySess>>

\* ---------------------------------------------------------------------------
\* Store commits the in-flight Will publication and leaves readAt in storeClock.
\* ---------------------------------------------------------------------------
CommitWillPublish ==
    /\ running
    /\ willPage.inFlight
    /\ IF willPage.which = "c2" THEN
           /\ w2' = IF w2.state = "due" THEN [state |-> "published", at |-> w2.at] ELSE w2
           /\ storeClock' = IF Mutation = "will-pub-no-clock" THEN storeClock
                            ELSE Max(storeClock, willPage.readAt)
           /\ willPage' = NoPage
           /\ UNCHANGED <<sess, will, retained, running, crashes, lostCount, now, connected,
                          takeover, stagedOpen, lane, endFlight, latest, readReply, wake,
                          histVars>>
       ELSE
           IF will.state = "due" /\ will.id = willPage.willId THEN
               LET wid == will.id
                   sessAlive == sess.present /\ sess.id = will.session
                   earlyAt == sessAlive /\ now < will.at
                   earlyDelay == now < will.delayEnd
                   afterResume == wid \in hCancelledByResume
                   overwritesOnline == hClientOnlineOp > wid
               IN /\ will' = NoWill
                  /\ retained' = [kind |-> "will", from |-> wid]
                  /\ storeClock' = IF Mutation = "will-pub-no-clock" THEN storeClock
                                   ELSE Max(storeClock, willPage.readAt)
                  /\ willPage' = NoPage
                  /\ pubCount' = [pubCount EXCEPT ![wid] = @ + 1]
                  /\ hEarlyBeforeAt' = (hEarlyBeforeAt \/ earlyAt)
                  /\ hPubAfterResume' = (hPubAfterResume \/ afterResume)
                  /\ hOlderWillOverwroteOnline' = (hOlderWillOverwroteOnline \/ overwritesOnline)
                  /\ hWillHasFixed' = FALSE
                  /\ hWillFixedAt' = 0
                  /\ hPublishedEarlySess' = IF earlyDelay /\ sessAlive
                                            THEN hPublishedEarlySess \cup {will.session}
                                            ELSE hPublishedEarlySess
                  /\ reached' = IF stagedOpen.present THEN Mark("will-pub-with-staged-open")
                                ELSE Mark("will-published")
                  /\ UNCHANGED <<sess, w2, running, crashes, lostCount, now, connected,
                                 takeover, stagedOpen, lane, endFlight, latest, readReply,
                                 wake, nextOp, hEarlyBeforeDelayLive, hDroppedDueOnOpen,
                                 hCleanStartDroppedWill, hStoreRefusedOpenOnWill,
                                 hClientOnlineOp, hCancelledByResume, hCancelledByNormal,
                                 hCancelledByPolicy>>
           ELSE
               /\ willPage' = NoPage
               /\ UNCHANGED <<storeVars, running, crashes, lostCount, now, connected, takeover,
                              stagedOpen, lane, endFlight, latest, readReply, wake, histVars>>

\* ---------------------------------------------------------------------------
\* Broker stop / crash at any moment; restart with clock intact OR lost clock.
\* ---------------------------------------------------------------------------
Crash ==
    /\ running
    /\ crashes < MaxCrashes
    /\ running' = FALSE
    /\ crashes' = crashes + 1
    /\ connected' = 0
    /\ takeover' = NoTakeover
    /\ stagedOpen' = NoStaged
    /\ lane' = <<>>
    /\ endFlight' = NoEnd
    /\ latest' = 0
    /\ readReply' = NoReply
    /\ willPage' = NoPage
    /\ wake' = INF
    /\ UNCHANGED <<storeVars, lostCount, now, histVars>>

RestartAt(startNow, tag) ==
    LET sessAfter ==
            IF ~sess.present THEN NoSess
            ELSE IF sess.attached THEN
                IF sess.expiry = 0 THEN NoSess
                ELSE [sess EXCEPT !.attached = FALSE,
                      !.deadline = IF sess.expiry = INF THEN INF ELSE startNow + sess.expiry]
            ELSE
                IF startNow >= sess.deadline THEN NoSess ELSE sess
        willAfter ==
            IF will.state = "none" THEN NoWill
            ELSE IF will.state = "armed" THEN
                LET due == DueAt(startNow, will.delay, sess.expiry)
                IN [will EXCEPT !.state = "due", !.at = due, !.delayEnd = startNow + will.delay]
            ELSE
                IF Mutation = "recompute-at-restart" THEN
                    LET rem == IF sess.present /\ ~sess.attached /\ sess.deadline # INF
                               THEN (IF sess.deadline > startNow THEN sess.deadline - startNow ELSE 0)
                               ELSE IF sess.present THEN INF ELSE 0
                        recomp == startNow + Min(will.delay, rem)
                    IN [will EXCEPT !.at = recomp]
                ELSE will
        newFixedAt == IF will.state = "armed" THEN willAfter.at ELSE hWillFixedAt
        newHasFixed == IF will.state = "armed" THEN TRUE ELSE hWillHasFixed
        startWake == IF Mutation = "no-wake-on-restart" THEN INF
                     ELSE EarliestDue(willAfter, w2)
    IN /\ sess' = sessAfter
       /\ will' = willAfter
       /\ storeClock' = Max(storeClock, startNow)
       /\ now' = startNow
       /\ running' = TRUE
       /\ wake' = startWake
       /\ hWillFixedAt' = newFixedAt
       /\ hWillHasFixed' = newHasFixed
       /\ reached' = Mark(tag)
       /\ UNCHANGED <<w2, retained, crashes, lostCount, connected, takeover, stagedOpen,
                      lane, endFlight, latest, readReply, willPage, nextOp, pubCount,
                      hEarlyBeforeAt, hEarlyBeforeDelayLive, hPubAfterResume,
                      hDroppedDueOnOpen, hCleanStartDroppedWill, hOlderWillOverwroteOnline,
                      hStoreRefusedOpenOnWill, hClientOnlineOp, hCancelledByResume,
                      hCancelledByNormal, hCancelledByPolicy, hPublishedEarlySess>>

Restart ==
    /\ ~running
    /\ RestartAt(now, "restarted")

\* A start that has lost its clock (record 0030): logical time resumes at storeClock.
RestartLostClock ==
    /\ ~running
    /\ storeClock < now
    /\ RestartAt(storeClock, "restarted-lost-clock")

Done ==
    /\ running
    /\ now = MaxTime
    /\ ~stagedOpen.present
    /\ ~takeover.waiting
    /\ Len(lane) = 0
    /\ endFlight.state = "none"
    /\ ~readReply.present
    /\ ~willPage.inFlight
    /\ (will.state # "due" \/ will.at > MaxTime)
    /\ (w2.state # "due" \/ w2.at > MaxTime)
    /\ UNCHANGED vars

Next ==
    \/ Tick
    \/ StageOpen
    \/ SendOpen
    \/ IssueCloseForCleanStart
    \/ ClientPublishOnline
    \/ IssueNormalDisconnect
    \/ IssueAbnormalClose
    \/ TakeoverBegin
    \/ TakeoverAdvance
    \/ ForeignConnectRefused
    \/ IssueExpireSession
    \/ PolicyRevoke
    \/ CommitEnd
    \/ ApplyEndAnswer
    \/ LoseEndAnswer
    \/ ResolveEndAnswer
    \/ InstallSecondWill
    \/ SendReadWills
    \/ ExecLaneHead
    \/ ApplyReadReply
    \/ CommitWillPublish
    \/ Crash
    \/ Restart
    \/ RestartLostClock
    \/ Done

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ WF_vars(Tick)
    /\ WF_vars(Restart)
    /\ WF_vars(IssueExpireSession)
    /\ WF_vars(CommitEnd)
    /\ WF_vars(ApplyEndAnswer)
    /\ WF_vars(ResolveEndAnswer)
    /\ WF_vars(SendReadWills)
    /\ WF_vars(ExecLaneHead)
    /\ WF_vars(ApplyReadReply)
    /\ WF_vars(CommitWillPublish)

\* ---------------------------------------------------------------------------
\* Invariants (Properties 1, 2, 3, 5 + Mail 257 item 3) and Liveness (Prop 4)
\* ---------------------------------------------------------------------------
TypeOK ==
    /\ now \in 0..MaxTime
    /\ storeClock \in 0..MaxTime
    /\ latest \in 0..MaxTime
    /\ crashes \in 0..MaxCrashes
    /\ lostCount \in 0..MaxLost
    /\ running \in BOOLEAN
    /\ connected \in 0..MaxOpens
    /\ Len(lane) <= MaxLane
    /\ endFlight.state \in {"none", "boxed", "committed", "lost"}
    /\ will.state \in {"none", "armed", "due"}
    /\ w2.state \in {"none", "due", "published"}

\* Property 1: no Will goes before its due time while its session lives.
NoEarlyWill ==
    /\ ~hEarlyBeforeAt
    /\ ~hEarlyBeforeDelayLive

\* Property 2: none goes after a resumption that came first, none goes twice,
\* and none is dropped by a late Open or by a Clean Start.
NoAfterResumeOrTwice ==
    /\ ~hPubAfterResume
    /\ ~hDroppedDueOnOpen
    /\ ~hCleanStartDroppedWill
    /\ \A o \in 1..MaxOpens : pubCount[o] <= 1
    /\ \A o \in hCancelledByNormal : pubCount[o] = 0
    /\ \A o \in hCancelledByPolicy : pubCount[o] = 0

\* Property 3: the client that is back never sees its own older Will replace
\* what it published since.
NoOlderWillReplacesRetained ==
    ~hOlderWillOverwroteOnline

\* Property 5: the due time does not move at a restart once it is fixed.
DueTimeFixed ==
    (will.state = "due" /\ hWillHasFixed) => will.at = hWillFixedAt

\* Mail 257 item 3: the store's Will-refusal on Open is never reached.
NoStoreWillRefusal ==
    ~hStoreRefusedOpenOnWill

\* Property 4 (liveness): a Will whose client stays away always goes in the end,
\* across stops (for any due time within the modelled horizon).
DueWillEventuallyPublishes ==
    /\ \A o \in 1..MaxOpens :
         (will.state = "due" /\ will.id = o /\ will.at <= MaxTime)
            ~> (pubCount[o] = 1 \/ o \in hCancelledByResume \/ o \in hCancelledByPolicy)
    /\ (w2.state = "due" /\ w2.at <= MaxTime) ~> (w2.state = "published")

\* Reachability witnesses (used only when TrackReach = TRUE).
NoOpenRaisedToLatestWitness == "open-raised-to-latest" \notin reached
NoOpenParkedAgainWitness    == "open-parked-again" \notin reached
NoLostClockRestartWitness   == "restarted-lost-clock" \notin reached
NoReadOvertookEndWitness    == ~("read-overtook-end" \in reached /\ "end-answer-resolved" \in reached)
NoEmptyReadRearmsWitness    == "empty-read-rearms-wake" \notin reached
NoTakeoverAndCleanWitness   == ~("takeover" \in reached /\ "clean-start-ended-old" \in reached)
NoOnlineAndWillWitness      == ~("client-online" \in reached /\ "will-published" \in reached)

=============================================================================
