------------------------- MODULE MSessionExpiry -------------------------
EXTENDS Integers, TLC

CONSTANTS MaxReal, MaxOps, MaxCrashes, MaxReboots, Civil, Mutation

VARIABLES session, anchor, domain, tick, running, active, request, timer,
          issued, crashes, real, civil, behind, hFixedDeadline, hStaleTimer,
          hExpiredResume, hProgressFloor, hDelayedDetach, hDetachedRestart,
          hClosed

clocks == <<domain, tick, real, civil>>
vars == <<session, anchor, domain, tick, running, active, request, timer,
          issued, crashes, real, civil, behind, hFixedDeadline, hStaleTimer,
          hExpiredResume, hProgressFloor, hDelayedDetach, hDetachedRestart,
          hClosed>>

TTL == 2
NoRequest == [operation |-> 0, session |-> 0, token |-> 0, observed |-> 0,
              real |-> 0]
Max(a, b) == IF a > b THEN a ELSE b
NoTimer == [session |-> 0, token |-> 0, detachedBy |-> 0, deadline |-> 0]
Now == anchor.logical + (tick - anchor.tick)
Applicable == running /\ domain = anchor.domain /\ tick >= anchor.tick
Due == session.present /\ ~session.attached /\ Now >= session.deadline
TimerMatches == session.present /\ ~session.attached
             /\ timer.session = session.incarnation
             /\ timer.token = session.token
             /\ timer.detachedBy = session.detachedBy
             /\ timer.deadline = session.deadline
             /\ Now >= session.deadline

Init == /\ session = [present |-> TRUE, incarnation |-> 1, token |-> 1,
                       attached |-> TRUE, detachedBy |-> 0, deadline |-> 0]
        /\ anchor = [domain |-> 1, tick |-> 0, civil |-> 0, logical |-> 0]
        /\ domain = 1 /\ tick = 0 /\ real = 0 /\ civil = 0 /\ behind = 0
        /\ running = TRUE /\ active = TRUE
        /\ request = NoRequest /\ timer = NoTimer /\ issued = 1
        /\ crashes = 0 /\ hFixedDeadline = 0 /\ hClosed = 0
        /\ hStaleTimer = FALSE /\ hExpiredResume = FALSE
        /\ hProgressFloor = 0 /\ hDelayedDetach = FALSE
        /\ hDetachedRestart = FALSE

\* Real time passes, and every clock with it.
Tick == /\ real < MaxReal /\ real' = real + 1 /\ tick' = tick + 1
        /\ civil' = civil + 1
        /\ UNCHANGED <<session, anchor, domain, running, active, request,
                       timer, issued, crashes, behind, hFixedDeadline,
                       hStaleTimer, hExpiredResume, hProgressFloor,
                       hDelayedDetach, hDetachedRestart, hClosed>>

\* Somebody sets the civil clock, and a run sees that it changed.
SetCivil == /\ civil # real /\ civil' = real /\ behind' = 0
            /\ UNCHANGED <<session, anchor, domain, tick, real, running,
                           active, request, timer, issued, crashes,
                           hFixedDeadline, hStaleTimer, hExpiredResume,
                           hProgressFloor, hDelayedDetach, hDetachedRestart,
                           hClosed>>

ObserveClose == /\ Applicable /\ active /\ request = NoRequest
                /\ issued < MaxOps
                /\ request' = [operation |-> issued + 1,
                                session |-> session.incarnation,
                                token |-> session.token, observed |-> Now,
                                real |-> real]
                /\ issued' = issued + 1 /\ active' = FALSE
                /\ UNCHANGED <<session, anchor, clocks, behind, running, timer,
                               crashes, hFixedDeadline, hStaleTimer,
                               hExpiredResume, hProgressFloor,
                               hDelayedDetach, hDetachedRestart, hClosed>>

CommitDetach ==
    /\ Applicable /\ request # NoRequest /\ session.present
    /\ session.attached /\ request.session = session.incarnation
    /\ request.token = session.token
    /\ LET captured == request.observed + TTL
           committed == IF Mutation = "deadline-at-commit" THEN Now + TTL
                        ELSE captured
       IN /\ session' = [session EXCEPT !.attached = FALSE,
                             !.detachedBy = request.operation,
                             !.deadline = committed]
          /\ hFixedDeadline' = captured /\ hClosed' = request.real
    /\ hDelayedDetach' = (hDelayedDetach \/ Now > request.observed)
    /\ request' = NoRequest
    /\ UNCHANGED <<anchor, clocks, behind, running, active, timer, issued,
                   crashes, hStaleTimer, hExpiredResume, hProgressFloor,
                   hDetachedRestart>>

QueueTimer == /\ Applicable /\ Due /\ timer = NoTimer
              /\ timer' = [session |-> session.incarnation,
                            token |-> session.token,
                            detachedBy |-> session.detachedBy,
                            deadline |-> session.deadline]
              /\ UNCHANGED <<session, anchor, clocks, behind, running, active,
                             request, issued, crashes, hFixedDeadline,
                             hStaleTimer, hExpiredResume, hProgressFloor,
                             hDelayedDetach, hDetachedRestart, hClosed>>

ApplyTimer ==
    /\ Applicable /\ timer # NoTimer
    /\ LET applies == IF Mutation = "stale-timer"
                      THEN session.present /\ Now >= timer.deadline
                      ELSE TimerMatches
       IN /\ session' = IF applies
                        THEN [session EXCEPT !.present = FALSE,
                                                 !.attached = FALSE]
                        ELSE session
          /\ active' = IF applies THEN FALSE ELSE active
          /\ hStaleTimer' = (hStaleTimer \/ (applies /\ ~TimerMatches))
    \* The retained copy models one duplicated already-associated timer fact.
    \* It is not an unbounded product timer history.
    /\ UNCHANGED <<anchor, clocks, behind, running, request, timer, issued,
                   crashes, hFixedDeadline, hExpiredResume, hProgressFloor,
                   hDelayedDetach, hDetachedRestart, hClosed>>

Open ==
    /\ Applicable /\ request = NoRequest /\ issued < MaxOps
    /\ LET resumes == session.present /\
               (Mutation = "wait-for-timer" \/ ~Due)
           fresh == IF resumes THEN session.incarnation
                    ELSE session.incarnation + 1
       IN /\ session' = [present |-> TRUE, incarnation |-> fresh,
                          token |-> issued + 1, attached |-> TRUE,
                          detachedBy |-> 0, deadline |-> 0]
          /\ hExpiredResume' = (hExpiredResume \/ (resumes /\ Due))
    /\ issued' = issued + 1 /\ active' = TRUE /\ hFixedDeadline' = 0
    /\ UNCHANGED <<anchor, clocks, behind, running, request, timer, crashes,
                   hStaleTimer, hProgressFloor, hDelayedDetach,
                   hDetachedRestart, hClosed>>

\* What an anchor records of the civil clock: until somebody sets it, one
\* that started behind goes on from the anchor of the start.
Recorded == civil + (IF Mutation = "record-unset" THEN 0 ELSE behind)

Checkpoint ==
    /\ Applicable /\ session.present /\ ~session.attached
    /\ tick > anchor.tick
    /\ anchor' = [domain |-> domain, tick |-> tick, civil |-> Recorded,
                   logical |-> Now]
    /\ hProgressFloor' = Now
    /\ UNCHANGED <<session, clocks, behind, running, active, request, timer,
                   issued, crashes, hFixedDeadline, hStaleTimer,
                   hExpiredResume, hDelayedDetach, hDetachedRestart, hClosed>>

Crash == /\ Applicable /\ crashes < MaxCrashes
         /\ running' = FALSE /\ active' = FALSE /\ request' = NoRequest
         /\ crashes' = crashes + 1 /\ hProgressFloor' = Now /\ behind' = 0
         /\ UNCHANGED <<session, anchor, clocks, timer, issued,
                        hFixedDeadline, hStaleTimer, hExpiredResume,
                        hDelayedDetach, hDetachedRestart, hClosed>>

\* The machine restarts: its monotonic clock is another one, and its civil
\* clock is right, or starts behind (no battery), or ahead.
Reboot ==
    /\ ~running /\ domain <= MaxReboots
    /\ domain' = domain + 1 /\ tick' = 0
    /\ civil' \in CASE Civil = "right" -> {real}
                    [] Civil = "behind" -> 0..real
                    [] Civil = "ahead" -> real..real + TTL
    \* What was not committed may be lost with a civil clock that is behind.
    /\ hProgressFloor' = anchor.logical
    /\ UNCHANGED <<session, anchor, real, behind, running, active, request,
                   timer, issued, crashes, hFixedDeadline, hStaleTimer,
                   hExpiredResume, hDelayedDetach, hDetachedRestart, hClosed>>

\* The one rule: the monotonic clock while it is the same one, else what the
\* civil clock advanced since the anchor, never backwards.
Passed(start) ==
    IF domain = anchor.domain
    THEN IF Mutation = "lose-progress" THEN 0 ELSE tick - anchor.tick
    ELSE CASE Mutation = "stop-not-counted" -> 0
           [] Mutation = "negative-stop" -> civil - anchor.civil
           [] OTHER -> Max(0, start - anchor.civil)

\* `known`: the start knows that the civil clock was set. Otherwise one that
\* is behind the anchor is taken for the anchor's.
Restart ==
    /\ ~running
    /\ \E known \in BOOLEAN :
        /\ known => civil = real
        /\ LET late == IF domain = anchor.domain \/ known THEN 0
                       ELSE Max(0, anchor.civil - civil)
               start == civil + late
               now == anchor.logical + Passed(start)
               lost == session.present /\ session.attached
           IN /\ behind' = late
              /\ anchor' = [domain |-> domain, tick |-> tick,
                             civil |-> IF Mutation = "record-unset"
                                       THEN civil ELSE start,
                             logical |-> now]
              /\ session' = IF lost
                            THEN [session EXCEPT !.attached = FALSE,
                                    !.detachedBy = session.token,
                                    !.deadline = now + TTL]
                            ELSE session
              /\ hFixedDeadline' = IF lost THEN now + TTL ELSE hFixedDeadline
              /\ hClosed' = IF lost THEN real ELSE hClosed
    /\ running' = TRUE
    /\ hDetachedRestart' = (hDetachedRestart \/
                               (session.present /\ ~session.attached))
    /\ UNCHANGED <<clocks, active, request, timer, issued, crashes,
                   hStaleTimer, hExpiredResume, hProgressFloor,
                   hDelayedDetach>>

Idle == UNCHANGED vars

Next == Tick \/ SetCivil \/ ObserveClose \/ CommitDetach \/ QueueTimer
        \/ ApplyTimer \/ Open \/ Checkpoint \/ Crash \/ Reboot \/ Restart
        \/ Idle
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ session \in [present : BOOLEAN, incarnation : 1..MaxOps,
                      token : 1..MaxOps, attached : BOOLEAN,
                      detachedBy : 0..MaxOps, deadline : Nat]
    /\ anchor \in [domain : 1..MaxReboots + 1, tick : 0..MaxReal,
                     civil : Nat, logical : Nat]
    /\ domain \in 1..MaxReboots + 1 /\ tick \in 0..MaxReal
    /\ real \in 0..MaxReal /\ civil \in Nat /\ behind \in Nat
    /\ running \in BOOLEAN /\ active \in BOOLEAN
    /\ request \in [operation : 0..MaxOps, session : 0..MaxOps,
                      token : 0..MaxOps, observed : Nat, real : Nat]
    /\ timer \in [session : 0..MaxOps, token : 0..MaxOps,
                    detachedBy : 0..MaxOps, deadline : Nat]
    /\ issued \in 1..MaxOps /\ crashes \in 0..MaxCrashes
    /\ hFixedDeadline \in Nat /\ hClosed \in Nat
    /\ hStaleTimer \in BOOLEAN /\ hExpiredResume \in BOOLEAN
    /\ hProgressFloor \in Nat /\ hDelayedDetach \in BOOLEAN
    /\ hDetachedRestart \in BOOLEAN

FixedDetachDeadline == session.present /\ ~session.attached
                       => session.deadline = hFixedDeadline
NoStaleTimer == ~hStaleTimer
NoExpiredResume == ~hExpiredResume
NeverBackwards == Applicable => Now >= hProgressFloor
\* With a civil clock that is right at each start.
RealTime == Applicable => Now = real
\* With one that may be behind: a stop is then counted in part, or not.
NeverAhead == Applicable => Now <= real
NoEarlyExpiry == Applicable /\ Due => real >= hClosed + TTL
ActiveSessionPreserved == active => session.present /\ session.attached
NoBoundaryWitness == ~(hDelayedDetach /\ hDetachedRestart /\ timer # NoTimer)
=============================================================================
