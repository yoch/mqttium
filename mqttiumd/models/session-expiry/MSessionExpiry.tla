------------------------- MODULE MSessionExpiry -------------------------
EXTENDS Integers, TLC

CONSTANTS MaxReal, MaxOps, MaxCrashes, MaxReboots, Mutation

VARIABLES session, anchor, domain, tick, running, active, request, timer,
          issued, crashes, real, hFixedDeadline, hStaleTimer, hExpiredResume,
          hProgressFloor, hDelayedDetach, hDetachedRestart, hClosed

clocks == <<domain, tick, real>>
vars == <<session, anchor, domain, tick, running, active, request, timer,
          issued, crashes, real, hFixedDeadline, hStaleTimer, hExpiredResume,
          hProgressFloor, hDelayedDetach, hDetachedRestart, hClosed>>

TTL == 2
NoRequest == [operation |-> 0, session |-> 0, token |-> 0, observed |-> 0,
              real |-> 0]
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
        /\ anchor = [domain |-> 1, tick |-> 0, real |-> 0, logical |-> 0]
        /\ domain = 1 /\ tick = 0 /\ real = 0
        /\ running = TRUE /\ active = TRUE
        /\ request = NoRequest /\ timer = NoTimer /\ issued = 1
        /\ crashes = 0 /\ hFixedDeadline = 0 /\ hClosed = 0
        /\ hStaleTimer = FALSE /\ hExpiredResume = FALSE
        /\ hProgressFloor = 0 /\ hDelayedDetach = FALSE
        /\ hDetachedRestart = FALSE

\* Real time passes, and the monotonic clock with it.
Tick == /\ real < MaxReal /\ real' = real + 1 /\ tick' = tick + 1
        /\ UNCHANGED <<session, anchor, domain, running, active, request,
                       timer, issued, crashes, hFixedDeadline, hStaleTimer,
                       hExpiredResume, hProgressFloor, hDelayedDetach,
                       hDetachedRestart, hClosed>>

ObserveClose == /\ Applicable /\ active /\ request = NoRequest
                /\ issued < MaxOps
                /\ request' = [operation |-> issued + 1,
                                session |-> session.incarnation,
                                token |-> session.token, observed |-> Now,
                                real |-> real]
                /\ issued' = issued + 1 /\ active' = FALSE
                /\ UNCHANGED <<session, anchor, clocks, running, timer,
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
    /\ UNCHANGED <<anchor, clocks, running, active, timer, issued,
                   crashes, hStaleTimer, hExpiredResume, hProgressFloor,
                   hDetachedRestart>>

QueueTimer == /\ Applicable /\ Due /\ timer = NoTimer
              /\ timer' = [session |-> session.incarnation,
                            token |-> session.token,
                            detachedBy |-> session.detachedBy,
                            deadline |-> session.deadline]
              /\ UNCHANGED <<session, anchor, clocks, running, active,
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
    /\ UNCHANGED <<anchor, clocks, running, request, timer, issued,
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
    /\ UNCHANGED <<anchor, clocks, running, request, timer, crashes,
                   hStaleTimer, hProgressFloor, hDelayedDetach,
                   hDetachedRestart, hClosed>>

Checkpoint ==
    /\ Applicable /\ session.present /\ ~session.attached
    /\ tick > anchor.tick
    /\ anchor' = [domain |-> domain, tick |-> tick, real |-> real,
                   logical |-> Now]
    /\ hProgressFloor' = Now
    /\ UNCHANGED <<session, clocks, running, active, request, timer,
                   issued, crashes, hFixedDeadline, hStaleTimer,
                   hExpiredResume, hDelayedDetach, hDetachedRestart, hClosed>>

Crash == /\ Applicable /\ crashes < MaxCrashes
         /\ running' = FALSE /\ active' = FALSE /\ request' = NoRequest
         /\ crashes' = crashes + 1 /\ hProgressFloor' = Now
         /\ UNCHANGED <<session, anchor, clocks, timer, issued,
                        hFixedDeadline, hStaleTimer, hExpiredResume,
                        hDelayedDetach, hDetachedRestart, hClosed>>

\* The machine restarts: its monotonic clock is another one.
Reboot ==
    /\ ~running /\ domain <= MaxReboots
    /\ domain' = domain + 1 /\ tick' = 0
    \* What was not committed is lost when the stop is not counted.
    /\ hProgressFloor' = anchor.logical
    /\ UNCHANGED <<session, anchor, real, running, active, request, timer,
                   issued, crashes, hFixedDeadline, hStaleTimer,
                   hExpiredResume, hDelayedDetach, hDetachedRestart, hClosed>>

\* What the broker's time advances by since the anchor: the ticks of the same
\* monotonic clock; with another one, the real time or nothing. MBrokerClock
\* says which, and when its civil clock can make it something else.
Passed ==
    IF domain # anchor.domain THEN {0, real - anchor.real}
    ELSE {IF Mutation = "lose-progress" THEN 0 ELSE tick - anchor.tick}

Restart ==
    /\ ~running
    /\ \E passed \in Passed :
        LET now == anchor.logical + passed
            lost == session.present /\ session.attached
        IN /\ anchor' = [domain |-> domain, tick |-> tick, real |-> real,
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

Next == Tick \/ ObserveClose \/ CommitDetach \/ QueueTimer
        \/ ApplyTimer \/ Open \/ Checkpoint \/ Crash \/ Reboot \/ Restart
        \/ Idle
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ session \in [present : BOOLEAN, incarnation : 1..MaxOps,
                      token : 1..MaxOps, attached : BOOLEAN,
                      detachedBy : 0..MaxOps, deadline : Nat]
    /\ anchor \in [domain : 1..MaxReboots + 1, tick : 0..MaxReal,
                     real : 0..MaxReal, logical : Nat]
    /\ domain \in 1..MaxReboots + 1 /\ tick \in 0..MaxReal
    /\ real \in 0..MaxReal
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
\* On one monotonic clock.
RealTime == Applicable => Now = real
\* Whatever restarts: a stop is counted, or it is not.
NeverAhead == Applicable => Now <= real
NoEarlyExpiry == Applicable /\ Due => real >= hClosed + TTL
ActiveSessionPreserved == active => session.present /\ session.attached
NoBoundaryWitness == ~(hDelayedDetach /\ hDetachedRestart /\ timer # NoTimer)
=============================================================================
