---------------------------- MODULE MDeadlineWait ----------------------------
(***************************************************************************)
(* MDeadlineWait: a thread that sleeps "until an event or until D", as the *)
(* coordinator's served loop does (runtime/start.rs: turn_at, after_pass,  *)
(* Wake::wait_until), with the idle tick that bounds every wait today       *)
(* (IDLE_TICK, 20 ms) present or absent.                                   *)
(*                                                                         *)
(* Obligations have due times on a small logical clock. Local ones are     *)
(* armed, moved earlier or cancelled by the thread's own steps            *)
(* (runtime/sink.rs: Effect::ArmDeadline into Runtime::timers; a          *)
(* cancelled one leaves its token, which fires and is ignored). Remote     *)
(* ones are published by another thread, which then signals the Wake; the *)
(* thread takes them into its timers at its next pass. `due` is the truth; *)
(* `timers` is the thread's map, from which it computes D.                 *)
(*                                                                         *)
(* Work: inputs published by another thread then signalled (inbox), taken  *)
(* by a pass; an input needs a resource (a slot of a lane another thread   *)
(* drains) and waits as `residue` while the resource is full. Today the    *)
(* release of that space signals nobody but a blocked sender (wake.rs:     *)
(* LaneReceiver::try_recv notifies `not_full` only for send waiters; the   *)
(* coordinator uses try_send).                                             *)
(*                                                                         *)
(* After a pass (Runtime::after_pass):                                     *)
(*   current  : wait if the pass made no progress, or if it is settled;    *)
(*              D = min(timers, passClock + TickLen when Ticked).          *)
(*   repaired : run again while work is runnable (inbox, or residue whose  *)
(*              resource is free); else wait with D = min(timers), no cap: *)
(*              the release of the resource signals the Wake.              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Locals,    \* obligations armed by the thread's own steps
    Remotes,   \* obligations published by another thread
    MaxTime,   \* the clock runs 0..MaxTime
    Budget,    \* due timers one pass fires at most
    MaxWork,   \* inputs published in a run
    MaxFills,  \* times the resource fills up in a run
    Mode,      \* "current" or "repaired"
    Ticked,    \* TRUE: every wait is capped by TickLen
    TickLen,
    DeferStep, \* how far a deferred obligation is judged again
    MaxDefers, \* deferrals in a run
    Mutation   \* "none" or the name of a model mutation

Mutations == {"none", "EarlierNoWake", "FlagNoNotify", "DeferInPast", "SourceMissing"}

Obligations == Locals \cup Remotes
NoDue == MaxTime + 1   \* no obligation; as a D: wait for an event only

ASSUME /\ Locals \cap Remotes = {} /\ Obligations # {}
       /\ MaxTime \in Nat \ {0} /\ Budget \in Nat \ {0}
       /\ MaxWork \in Nat /\ MaxFills \in Nat /\ TickLen \in Nat \ {0}
       /\ Mode \in {"current", "repaired"} /\ Ticked \in BOOLEAN
       /\ DeferStep \in Nat \ {0} /\ MaxDefers \in Nat
       /\ Mutation \in Mutations

Min(a, b) == IF a < b THEN a ELSE b
MinOf(S) == IF S = {} THEN NoDue ELSE CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    clock,     \* the time now
    due,       \* per obligation: its due time while live, else NoDue
    life,      \* per obligation: "new", "live", "done"
    timers,    \* per obligation: the token in Runtime::timers, else NoDue
    inbox,     \* inputs published, not taken by a pass
    residue,   \* inputs taken, waiting for the resource
    res,       \* the resource: "free" or "full"
    fills,     \* times it filled up so far
    worked,    \* inputs published so far
    wake,      \* Wake::pending
    phase,     \* "run", "decide" (pass over), "prepare", "sleep"
    passClock, \* the clock reading of the last pass
    progress,  \* whether the last pass made progress
    armed,     \* D of the wait being prepared or slept
    defers,    \* deferrals so far
    overBudget \* the last pass left due tokens unfired (more than Budget)

vars == <<clock, due, life, timers, inbox, residue, res, fills, worked, wake, phase,
          passClock, progress, armed, defers, overBudget>>

\* Computed from the obligations, never from the thread's timers.
EarliestDue == MinOf({due[o] : o \in {x \in Obligations : life[x] = "live"}})
Runnable == inbox > 0 \/ (residue > 0 /\ res = "free")
TimerMin == MinOf({timers[o] : o \in Obligations} \ {NoDue})
LocalTimerMin == MinOf({timers[o] : o \in Locals} \ {NoDue})

Init ==
    /\ clock = 0
    /\ due = [o \in Obligations |-> NoDue]
    /\ life = [o \in Obligations |-> "new"]
    /\ timers = [o \in Obligations |-> NoDue]
    /\ inbox = 0 /\ residue = 0 /\ res = "free" /\ fills = 0 /\ worked = 0
    /\ wake = FALSE /\ phase = "run" /\ passClock = 0 /\ progress = FALSE
    /\ armed = NoDue /\ defers = 0 /\ overBudget = FALSE

(***************************************************************************)
(* The signal of another thread after it published: as in MReadyWork.      *)
(* FlagNoNotify sets `pending` and leaves a sleeper asleep.                *)
(***************************************************************************)
Signal ==
    IF wake
    THEN UNCHANGED <<wake, phase>>
    ELSE IF phase = "sleep" /\ Mutation # "FlagNoNotify"
         THEN phase' = "run" /\ wake' = FALSE
         ELSE wake' = TRUE /\ UNCHANGED phase

(***************************************************************************)
(* Time and the timer of the wait.                                         *)
(***************************************************************************)
Tick ==
    /\ clock < MaxTime
    /\ clock' = clock + 1
    /\ UNCHANGED <<due, life, timers, inbox, residue, res, fills, worked, wake, phase,
                   passClock, progress, armed, defers, overBudget>>

\* The wait times out at D.
Fire ==
    /\ phase = "sleep" /\ armed <= clock
    /\ phase' = "run"
    /\ UNCHANGED <<clock, due, life, timers, inbox, residue, res, fills, worked, wake,
                   passClock, progress, armed, defers, overBudget>>

(***************************************************************************)
(* Obligations.                                                            *)
(***************************************************************************)

\* The thread's own step arms a deadline, or moves one earlier: the token
\* is in Runtime::timers at once.
LocalArm(o, t) ==
    /\ phase = "run" /\ o \in Locals /\ t \in clock..MaxTime
    /\ \/ life[o] = "new"
       \/ life[o] = "live" /\ t < due[o]
    /\ life' = [life EXCEPT ![o] = "live"]
    /\ due' = [due EXCEPT ![o] = t]
    /\ timers' = [timers EXCEPT ![o] = t]
    /\ UNCHANGED <<clock, inbox, residue, res, fills, worked, wake, phase, passClock,
                   progress, armed, defers, overBudget>>

\* Cancelled by the thread's own step: the token stays and is ignored
\* when it fires.
LocalCancel(o) ==
    /\ phase = "run" /\ o \in Locals /\ life[o] = "live"
    /\ life' = [life EXCEPT ![o] = "done"]
    /\ due' = [due EXCEPT ![o] = NoDue]
    /\ UNCHANGED <<clock, timers, inbox, residue, res, fills, worked, wake, phase,
                   passClock, progress, armed, defers, overBudget>>

\* Another thread publishes an obligation, or moves it earlier, then
\* signals. EarlierNoWake publishes without a signal.
RemoteArm(o, t) ==
    /\ o \in Remotes /\ t \in clock..MaxTime
    /\ \/ life[o] = "new"
       \/ life[o] = "live" /\ t < due[o]
    /\ life' = [life EXCEPT ![o] = "live"]
    /\ due' = [due EXCEPT ![o] = t]
    /\ IF Mutation = "EarlierNoWake" THEN UNCHANGED <<wake, phase>> ELSE Signal
    /\ UNCHANGED <<clock, timers, inbox, residue, res, fills, worked, passClock, progress,
                   armed, defers, overBudget>>

\* A later or cancelled remote obligation needs no wake: waking at a
\* stale earlier time is safe.
RemoteCancel(o) ==
    /\ o \in Remotes /\ life[o] = "live"
    /\ life' = [life EXCEPT ![o] = "done"]
    /\ due' = [due EXCEPT ![o] = NoDue]
    /\ UNCHANGED <<clock, timers, inbox, residue, res, fills, worked, wake, phase,
                   passClock, progress, armed, defers, overBudget>>

(***************************************************************************)
(* Work and the resource.                                                  *)
(***************************************************************************)
ArriveWork ==
    /\ worked < MaxWork
    /\ worked' = worked + 1 /\ inbox' = inbox + 1
    /\ Signal
    /\ UNCHANGED <<clock, due, life, timers, residue, res, fills, passClock, progress, armed,
                   defers, overBudget>>

\* Another user of the lane takes its last slot.
Fill ==
    /\ res = "free" /\ fills < MaxFills
    /\ res' = "full" /\ fills' = fills + 1
    /\ UNCHANGED <<clock, due, life, timers, inbox, residue, worked, wake, phase, passClock,
                   progress, armed, defers, overBudget>>

\* The thread that drains the lane frees a slot. Today it signals only a
\* blocked sender; the repaired adapter registered as a space waiter.
Release ==
    /\ res = "full"
    /\ res' = "free"
    /\ IF Mode = "repaired" THEN Signal ELSE UNCHANGED <<wake, phase>>
    /\ UNCHANGED <<clock, due, life, timers, inbox, residue, fills, worked, passClock,
                   progress, armed, defers, overBudget>>

(***************************************************************************)
(* The thread.                                                             *)
(***************************************************************************)

\* One pass (Runtime::turn_at) at the clock reading `clock`: the remote
\* obligations published so far reach the timers; due_deadlines_at fires
\* at most Budget due tokens (a token of an obligation still live and
\* due completes it; a stale one is ignored); the inputs are taken and
\* served while the resource is free.
Pass ==
    /\ phase = "run"
    /\ LET intake == [o \in Obligations |->
                        IF o \in Remotes THEN due[o] ELSE timers[o]]
           dueNow == {o \in Obligations : intake[o] <= clock}
           fired == IF Cardinality(dueNow) <= Budget THEN dueNow
                    ELSE CHOOSE F \in SUBSET dueNow : Cardinality(F) = Budget
           completes == {o \in fired : life[o] = "live" /\ due[o] <= clock}
           work == residue + inbox
           \* A deferred obligation is judged again DeferStep later
           \* (Peer::read_grace); DeferInPast leaves it at its past instant.
           later == [o \in Obligations |->
                       IF Mutation = "DeferInPast" THEN due[o]
                       ELSE Min(clock + DeferStep, MaxTime)]
       IN /\ \E deferred \in SUBSET (completes \cap Locals) :
                /\ \/ deferred = {}
                   \/ defers + Cardinality(deferred) <= MaxDefers /\ clock < MaxTime
                /\ timers' = [o \in Obligations |->
                                IF o \in deferred THEN later[o]
                                ELSE IF o \in fired THEN NoDue ELSE intake[o]]
                /\ life' = [o \in Obligations |->
                              IF o \in completes \ deferred THEN "done" ELSE life[o]]
                /\ due' = [o \in Obligations |->
                             IF o \in completes \ deferred THEN NoDue
                             ELSE IF o \in deferred THEN later[o] ELSE due[o]]
                /\ defers' = defers + Cardinality(deferred)
          /\ inbox' = 0
          /\ residue' = IF res = "free" THEN 0 ELSE work
          /\ progress' = (fired # {} \/ inbox > 0 \/ (res = "free" /\ work > 0))
          /\ overBudget' = (Cardinality(dueNow) > Budget)
    /\ passClock' = clock
    /\ phase' = "decide"
    /\ UNCHANGED <<clock, res, fills, worked, wake, armed>>

\* Runtime::after_pass, Runtime::settled and Runtime::idle_until; or the
\* repaired decision. SourceMissing: the bound leaves the remote
\* obligations' instants out (an owed source missing from the wait).
Decide ==
    /\ phase = "decide"
    /\ LET settled == residue = 0 /\ inbox = 0
           cap == IF Ticked THEN Min(passClock + TickLen, MaxTime) ELSE NoDue
           waits == IF Mode = "current" THEN ~progress \/ settled ELSE ~Runnable
       IN IF waits
          THEN /\ phase' = "prepare"
               /\ armed' = IF Mode = "current" THEN Min(TimerMin, cap)
                           ELSE IF Mutation = "SourceMissing" THEN LocalTimerMin
                           ELSE TimerMin
          ELSE /\ phase' = "run"
               /\ UNCHANGED armed
    /\ UNCHANGED <<clock, due, life, timers, inbox, residue, res, fills, worked, wake,
                   passClock, progress, defers, overBudget>>

\* Wake::wait_until: a signal pending ends the wait at once.
Block ==
    /\ phase = "prepare"
    /\ IF wake
       THEN wake' = FALSE /\ phase' = "run"
       ELSE phase' = "sleep" /\ UNCHANGED wake
    /\ UNCHANGED <<clock, due, life, timers, inbox, residue, res, fills, worked, passClock,
                   progress, armed, defers, overBudget>>

\* Time has run out, nothing is owed and the thread waits for an event
\* that will not come.
Terminal ==
    /\ phase = "sleep" /\ clock = MaxTime /\ armed > clock
    /\ EarliestDue = NoDue /\ ~Runnable /\ inbox = 0 /\ residue = 0
    /\ worked = MaxWork /\ ~wake
    /\ \A o \in Obligations : life[o] # "live"

Quiescent == Terminal /\ UNCHANGED vars

Next ==
    \/ Tick
    \/ Fire
    \/ \E o \in Obligations, t \in 0..MaxTime : LocalArm(o, t)
    \/ \E o \in Obligations : LocalCancel(o)
    \/ \E o \in Obligations, t \in 0..MaxTime : RemoteArm(o, t)
    \/ \E o \in Obligations : RemoteCancel(o)
    \/ ArriveWork
    \/ Fill
    \/ Release
    \/ Pass
    \/ Decide
    \/ Block
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* The thread runs when it has a step; time advances; an armed timer
\* fires; a full resource is eventually released once. Nothing is assumed
\* of new obligations, new inputs or other traffic.
ThreadStep == Pass \/ Decide \/ Block

FairSpec ==
    /\ Spec
    /\ WF_vars(ThreadStep)
    /\ WF_vars(Tick)
    /\ WF_vars(Fire)
    /\ WF_vars(Release)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

TypeOK ==
    /\ clock \in 0..MaxTime
    /\ due \in [Obligations -> 0..NoDue]
    /\ life \in [Obligations -> {"new", "live", "done"}]
    /\ timers \in [Obligations -> 0..NoDue]
    /\ inbox \in 0..MaxWork /\ residue \in 0..MaxWork
    /\ res \in {"free", "full"} /\ fills \in 0..MaxFills /\ worked \in 0..MaxWork
    /\ wake \in BOOLEAN
    /\ phase \in {"run", "decide", "prepare", "sleep"}
    /\ passClock \in 0..MaxTime /\ progress \in BOOLEAN
    /\ armed \in 0..NoDue
    /\ defers \in 0..MaxDefers /\ overBudget \in BOOLEAN

\* Whenever the thread sleeps, D is at most the earliest live due time:
\* an obligation created or moved earlier while it sleeps woke it, or is
\* not earlier than D.
DeadlineBound == phase = "sleep" => armed <= EarliestDue

\* A thread asleep with work it could do now sleeps until a time already
\* reached, not longer.
NoSleepOverRunnable == (phase = "sleep" /\ Runnable) => armed <= clock

\* The dual of DeadlineBound: after a pass that fired every due token, the
\* thread sleeps until a time later than the pass. An obligation the pass
\* handled is done or judged again later; one left at or before the pass
\* would end the wait at once and the thread would spin at zero time.
NoSpinAfterPass == (phase = "sleep" /\ ~overBudget) => armed > passClock

(***************************************************************************)
(* Progress under FairSpec: every live obligation fires or is cancelled,  *)
(* and every input is served.                                              *)
(***************************************************************************)
Progress ==
    /\ \A o \in Obligations : (life[o] = "live") ~> (life[o] = "done")
    /\ (inbox + residue > 0) ~> (inbox + residue = 0)

(***************************************************************************)
(* Non-vacuity.                                                            *)
(***************************************************************************)

\* A remote obligation earlier than D is published while the thread sleeps.
NoEarlierWhileAsleepWitness ==
    ~(phase = "run" /\ armed < NoDue
      /\ \E o \in Remotes : life[o] = "live" /\ due[o] < armed /\ timers[o] = NoDue)

\* The thread sleeps with no deadline at all: an indefinite idle.
NoIndefiniteIdleWitness == ~(phase = "sleep" /\ armed = NoDue)

\* A pass leaves inputs waiting for a full resource and the thread sleeps.
NoBlockedSleepWitness == ~(phase = "sleep" /\ residue > 0 /\ res = "full")

=============================================================================
