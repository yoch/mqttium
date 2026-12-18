---------------------------- MODULE MDeadlineWait ----------------------------
(***************************************************************************)
(* MDeadlineWait: a thread that sleeps "until an event or until D", as the *)
(* coordinator's served loop does (runtime/start.rs: turn_at, end_pass,   *)
(* Wake::wait_until).                                                      *)
(*                                                                         *)
(* What D must cover, by the code's own sources:                          *)
(*  - core timers (Runtime::timers): the owner arms a deadline, moves it  *)
(*    earlier or cancels it; a cancelled one leaves its token, which      *)
(*    fires and is ignored. Runtime::due_deadlines_at scans EVERY due     *)
(*    token and queues each while the lane has room for a deadline input  *)
(*    (DEADLINE_INPUTS); a token without room stays in the map at its     *)
(*    past instant.                                                        *)
(*  - connection deadlines (PeerDeadlines): the heap entry is a lower     *)
(*    bound of the deadline, which activity slides later without moving   *)
(*    the entry. A pass pops every entry at or before its clock, with no  *)
(*    budget, and revalidates it: dropped when no longer owed, pushed     *)
(*    back at the deadline when that is later, else fired: the visit      *)
(*    judges it, and may defer it to read what the peer sent             *)
(*    (Peer::read_grace), re-armed strictly later.                        *)
(*  - scalar instants, each owed on its own (wait_bound.rs, the registry  *)
(*    of deadline sources): here PolicyReload (Runtime::reload_due, a     *)
(*    page the store deferred, sent again through the writer's lane) and  *)
(*    QueueDropped (QueueDroppedJournal::due, a dropped-copies record).   *)
(*    A lane scalar whose submission the full lane refuses has no instant *)
(*    (page_blocked) and waits for a slot like an input.                  *)
(*  - remote obligations: a protocol the product does NOT have (another   *)
(*    thread publishes an obligation, then signals). Kept for the design  *)
(*    comparisons only; the product configurations set Remotes = {}.      *)
(*                                                                         *)
(* Work: inputs published by another thread then signalled (inbox), taken  *)
(* by a pass, served while the lane (LaneCap counted slots, which other   *)
(* senders fill and its reader releases) has a slot; else left as residue.*)
(*                                                                         *)
(* After a pass:                                                           *)
(*   current  : (before Runtime::after_pass) wait if the pass made no      *)
(*              progress or is settled; D = min(timers, pass + TickLen).   *)
(*   repaired : (Runtime::pass_runnable, Runtime::end_pass) run again      *)
(*              while work is runnable; else wait with D = the earliest    *)
(*              of every source, no cap; a lane's release signals.         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
    CoreTimers,  \* obligations held as Runtime::timers tokens
    Peers,       \* connection deadlines held as PeerDeadlines entries
    Remotes,     \* comparison only: obligations published by another thread
    Scalars,     \* scalar instants (deadline source names)
    LaneScalars, \* the scalars submitted through the lane
    MaxTime,     \* the clock runs 0..MaxTime
    Budget,      \* room for deadline inputs at a pass (due_deadlines_at)
    MaxWork,     \* inputs published in a run
    MaxFills,    \* slots other senders take in a run
    LaneCap,     \* slots of the lane
    Mode,        \* "current" or "repaired"
    Ticked,      \* TRUE: every wait is capped by TickLen
    TickLen,
    DeferStep,   \* how much later a deferred deadline is judged again
    MaxDefers,   \* deferrals in a run
    Mutation     \* "none" or the name of a model mutation

Mutations == {"none", "EarlierNoWake", "FlagNoNotify", "DeferInPast",
              "OmitReloadRetry", "OmitDroppedSummary", "NoReleaseSignal"}

Obligations == CoreTimers \cup Peers \cup Remotes
NoDue == MaxTime + 1   \* no instant; as a D: wait for an event only

ASSUME /\ CoreTimers \cap Peers = {} /\ CoreTimers \cap Remotes = {}
       /\ Peers \cap Remotes = {}
       /\ LaneScalars \subseteq Scalars
       /\ MaxTime \in Nat \ {0} /\ Budget \in Nat \ {0}
       /\ MaxWork \in Nat /\ MaxFills \in Nat /\ LaneCap \in Nat \ {0}
       /\ TickLen \in Nat \ {0}
       /\ Mode \in {"current", "repaired"} /\ Ticked \in BOOLEAN
       /\ DeferStep \in Nat \ {0} /\ MaxDefers \in Nat
       /\ Mutation \in Mutations

Min(a, b) == IF a < b THEN a ELSE b
MinOf(S) == IF S = {} THEN NoDue ELSE CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    clock,       \* the time now
    due,         \* per obligation: the instant it is owed at while live
    life,        \* per obligation: "new", "live", "done"
    timers,      \* per obligation: its token (core) or heap entry (peer)
    scalarDue,   \* per scalar: its instant while owed, else NoDue
    blocked,     \* lane scalars due whose submission the full lane refused
    inbox,       \* inputs published, not taken by a pass
    residue,     \* inputs taken, refused for want of a slot
    slots,       \* free slots of the lane
    fills,       \* slots other senders took so far
    worked,      \* inputs published so far
    wake,        \* Wake::pending
    phase,       \* "run", "decide" (pass over), "prepare", "sleep"
    passClock,   \* the clock reading of the last pass
    progress,    \* whether the last pass made progress
    armed,       \* D of the wait being prepared or slept
    defers,      \* deferrals so far
    unfired,     \* core tokens due at the last pass left for want of room
    deferredAt,  \* per obligation: the pass that last deferred it, else -1
    pushedBack,  \* peers the last pass popped and pushed back later
    twoRefused   \* a pass left two inputs refused with no slot (witness)

vars == <<clock, due, life, timers, scalarDue, blocked, inbox, residue, slots,
          fills, worked, wake, phase, passClock, progress, armed, defers,
          unfired, deferredAt, pushedBack, twoRefused>>

\* Computed from the obligations and the scalars, never from the timers.
EarliestDue ==
    Min(MinOf({due[o] : o \in {x \in Obligations : life[x] = "live"}}),
        MinOf({scalarDue[s] : s \in Scalars} \ {NoDue}))
Runnable == inbox > 0 \/ ((residue > 0 \/ blocked # {}) /\ slots > 0)
TimerMin == MinOf({timers[o] : o \in Obligations} \ {NoDue})

\* The scalars the wait's bound reads: each OmitX mutant leaves one out.
IncludedScalars ==
    IF Mutation = "OmitReloadRetry" THEN Scalars \ {"PolicyReload"}
    ELSE IF Mutation = "OmitDroppedSummary" THEN Scalars \ {"QueueDropped"}
    ELSE Scalars
IncludedScalarMin == MinOf({scalarDue[s] : s \in IncludedScalars} \ {NoDue})

Init ==
    /\ clock = 0
    /\ due = [o \in Obligations |-> NoDue]
    /\ life = [o \in Obligations |-> "new"]
    /\ timers = [o \in Obligations |-> NoDue]
    /\ scalarDue = [s \in Scalars |-> NoDue]
    /\ blocked = {}
    /\ inbox = 0 /\ residue = 0 /\ slots = LaneCap /\ fills = 0 /\ worked = 0
    /\ wake = FALSE /\ phase = "run" /\ passClock = 0 /\ progress = FALSE
    /\ armed = NoDue /\ defers = 0 /\ unfired = {}
    /\ deferredAt = [o \in Obligations |-> -1]
    /\ pushedBack = {} /\ twoRefused = FALSE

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
(* Time and the timer of the wait. Tick is unguarded but for the end of    *)
(* the clock.                                                              *)
(***************************************************************************)
Tick ==
    /\ clock < MaxTime
    /\ clock' = clock + 1
    /\ UNCHANGED <<due, life, timers, scalarDue, blocked, inbox, residue, slots,
                   fills, worked, wake, phase, passClock, progress, armed, defers,
                   unfired, deferredAt, pushedBack, twoRefused>>

\* The wait times out at D.
Fire ==
    /\ phase = "sleep" /\ armed <= clock
    /\ phase' = "run"
    /\ UNCHANGED <<clock, due, life, timers, scalarDue, blocked, inbox, residue,
                   slots, fills, worked, wake, passClock, progress, armed, defers,
                   unfired, deferredAt, pushedBack, twoRefused>>

(***************************************************************************)
(* The thread's own steps on its obligations (before its pass).            *)
(***************************************************************************)

\* An accepted Effect::ArmDeadline, or one that moves it earlier: the
\* token is in Runtime::timers at once (runtime/sink.rs).
TimerArm(o, t) ==
    /\ phase = "run" /\ o \in CoreTimers /\ t \in clock..MaxTime
    /\ \/ life[o] = "new"
       \/ life[o] = "live" /\ t < due[o]
    /\ life' = [life EXCEPT ![o] = "live"]
    /\ due' = [due EXCEPT ![o] = t]
    /\ timers' = [timers EXCEPT ![o] = t]
    /\ UNCHANGED <<clock, scalarDue, blocked, inbox, residue, slots, fills, worked,
                   wake, phase, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

\* The owner no longer owes it: the token stays and is ignored when it fires.
TimerCancel(o) ==
    /\ phase = "run" /\ o \in CoreTimers /\ life[o] = "live"
    /\ life' = [life EXCEPT ![o] = "done"]
    /\ due' = [due EXCEPT ![o] = NoDue]
    /\ UNCHANGED <<clock, timers, scalarDue, blocked, inbox, residue, slots, fills,
                   worked, wake, phase, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

\* A connection deadline armed at the instant its check first holds
\* (PeerDeadlines::arm, PeerDeadlines::push).
PeerArm(o, t) ==
    /\ phase = "run" /\ o \in Peers /\ life[o] = "new" /\ t \in clock..MaxTime
    /\ life' = [life EXCEPT ![o] = "live"]
    /\ due' = [due EXCEPT ![o] = t]
    /\ timers' = [timers EXCEPT ![o] = t]
    /\ UNCHANGED <<clock, scalarDue, blocked, inbox, residue, slots, fills, worked,
                   wake, phase, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

\* Activity (a packet heard, a credit returned) moves the deadline later;
\* the heap entry stays at the earlier instant, a lower bound.
PeerSlideLater(o, t) ==
    /\ phase = "run" /\ o \in Peers /\ life[o] = "live" /\ t \in (due[o] + 1)..MaxTime
    /\ due' = [due EXCEPT ![o] = t]
    /\ UNCHANGED <<clock, life, timers, scalarDue, blocked, inbox, residue, slots,
                   fills, worked, wake, phase, passClock, progress, armed, defers,
                   unfired, deferredAt, pushedBack, twoRefused>>

\* The connection no longer owes it (closed, established): the entry stays
\* until a pass pops and drops it.
PeerCancel(o) ==
    /\ phase = "run" /\ o \in Peers /\ life[o] = "live"
    /\ life' = [life EXCEPT ![o] = "done"]
    /\ due' = [due EXCEPT ![o] = NoDue]
    /\ deferredAt' = [deferredAt EXCEPT ![o] = -1]
    /\ UNCHANGED <<clock, timers, scalarDue, blocked, inbox, residue, slots, fills,
                   worked, wake, phase, passClock, progress, armed, defers, unfired,
                   pushedBack, twoRefused>>

\* A scalar instant becomes owed, or earlier, by the thread's own step:
\* PolicyReload when the store defers a page (reconcile_page_done sets
\* retry_at = now + PAGE_RETRY), QueueDropped when a skip is taken within
\* its session's interval (write_queue_dropped: the end of the interval).
\* Each independent of the others, and always later than now.
ScalarArm(s, t) ==
    /\ phase = "run" /\ s \in Scalars /\ s \notin blocked /\ t \in (clock + 1)..MaxTime
    /\ scalarDue[s] = NoDue \/ t < scalarDue[s]
    /\ scalarDue' = [scalarDue EXCEPT ![s] = t]
    /\ UNCHANGED <<clock, due, life, timers, blocked, inbox, residue, slots, fills,
                   worked, wake, phase, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

(***************************************************************************)
(* Comparison only: remote obligations (no such protocol in the product).  *)
(***************************************************************************)

\* Another thread publishes an obligation, or moves it earlier, then
\* signals. EarlierNoWake publishes without a signal.
RemoteArm(o, t) ==
    /\ o \in Remotes /\ t \in clock..MaxTime
    /\ \/ life[o] = "new"
       \/ life[o] = "live" /\ t < due[o]
    /\ life' = [life EXCEPT ![o] = "live"]
    /\ due' = [due EXCEPT ![o] = t]
    /\ IF Mutation = "EarlierNoWake" THEN UNCHANGED <<wake, phase>> ELSE Signal
    /\ UNCHANGED <<clock, timers, scalarDue, blocked, inbox, residue, slots, fills,
                   worked, passClock, progress, armed, defers, unfired, deferredAt,
                   pushedBack, twoRefused>>

RemoteCancel(o) ==
    /\ o \in Remotes /\ life[o] = "live"
    /\ life' = [life EXCEPT ![o] = "done"]
    /\ due' = [due EXCEPT ![o] = NoDue]
    /\ UNCHANGED <<clock, timers, scalarDue, blocked, inbox, residue, slots, fills,
                   worked, wake, phase, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

(***************************************************************************)
(* Work and the lane.                                                      *)
(***************************************************************************)
ArriveWork ==
    /\ worked < MaxWork
    /\ worked' = worked + 1 /\ inbox' = inbox + 1
    /\ Signal
    /\ UNCHANGED <<clock, due, life, timers, scalarDue, blocked, residue, slots,
                   fills, passClock, progress, armed, defers, unfired, deferredAt,
                   pushedBack, twoRefused>>

\* Another sender takes a slot of the lane.
Fill ==
    /\ slots > 0 /\ fills < MaxFills
    /\ slots' = slots - 1 /\ fills' = fills + 1
    /\ UNCHANGED <<clock, due, life, timers, scalarDue, blocked, inbox, residue,
                   worked, wake, phase, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

\* The lane's reader frees one slot (LaneReceiver::try_recv). Repaired:
\* the coordinator registered as a space waiter and is signalled
\* (signalled_with_space); NoReleaseSignal omits that signal. Current: only
\* a blocked sender is told.
Release ==
    /\ slots < LaneCap
    /\ slots' = slots + 1
    /\ IF Mode = "repaired" /\ Mutation # "NoReleaseSignal"
       THEN Signal ELSE UNCHANGED <<wake, phase>>
    /\ UNCHANGED <<clock, due, life, timers, scalarDue, blocked, inbox, residue,
                   fills, worked, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

(***************************************************************************)
(* One pass (Runtime::turn_from) at the clock reading `clock`, in the      *)
(* code's order:                                                           *)
(*  1. reload_progress: a due lane scalar (and one blocked before) is sent *)
(*     while the lane has a slot, else blocked; the other due scalars are  *)
(*     acted on (journal_queue_dropped in drain_inputs: it takes no slot,  *)
(*     so its place in the pass is immaterial).                            *)
(*  2. connections_at -> PeerDeadlines::take_due: EVERY entry at or before *)
(*     the clock is popped and revalidated; each fired one is judged by    *)
(*     its visit, which completes it or defers it (Peer::read_grace) to a  *)
(*     recheck strictly later; DeferInPast keeps its past instant.         *)
(*  3. due_deadlines_at: every due core token is queued while there is     *)
(*     room (Budget), in ANY order: the fired subset is any one of the     *)
(*     right size; a token left stays at its past instant. A fired token  *)
(*     of an obligation still live and due completes it; a stale one is    *)
(*     ignored. Remote obligations published so far reach the timers here. *)
(*  4. drain_inputs: the inputs are taken and served while a slot is free.*)
(***************************************************************************)
Pass ==
    /\ phase = "run"
    /\ LET dueScalars == {s \in Scalars : scalarDue[s] <= clock}
           wantLane == (dueScalars \cap LaneScalars) \cup blocked
           nLane == Min(Cardinality(wantLane), slots)
           intake == [o \in Obligations |->
                        IF o \in Remotes THEN due[o] ELSE timers[o]]
           popped == {o \in Peers : timers[o] <= clock}
           firedPeers == {o \in popped : life[o] = "live" /\ due[o] <= clock}
           later == {o \in popped : life[o] = "live" /\ due[o] > clock}
           coreDue == {o \in CoreTimers \cup Remotes : intake[o] <= clock}
           work == residue + inbox
       IN \E sent \in {S \in SUBSET wantLane : Cardinality(S) = nLane} :
          \E fired \in IF Cardinality(coreDue) <= Budget THEN {coreDue}
                       ELSE {F \in SUBSET coreDue : Cardinality(F) = Budget} :
          \E deferred \in SUBSET firedPeers :
            LET recheck == [o \in Obligations |->
                              IF Mutation = "DeferInPast" THEN due[o]
                              ELSE clock + DeferStep]
                completes == {o \in fired : life[o] = "live" /\ due[o] <= clock}
                             \cup (firedPeers \ deferred)
                free == slots - nLane
                served == Min(work, free)
            IN /\ \/ deferred = {}
                  \/ /\ defers + Cardinality(deferred) <= MaxDefers
                     /\ clock + DeferStep <= MaxTime
               /\ timers' = [o \in Obligations |->
                               IF o \in deferred THEN recheck[o]
                               ELSE IF o \in fired THEN NoDue
                               ELSE IF o \in later THEN due[o]
                               ELSE IF o \in popped THEN NoDue
                               ELSE intake[o]]
               /\ life' = [o \in Obligations |->
                             IF o \in completes THEN "done" ELSE life[o]]
               /\ due' = [o \in Obligations |->
                            IF o \in completes THEN NoDue
                            ELSE IF o \in deferred THEN recheck[o] ELSE due[o]]
               /\ deferredAt' = [o \in Obligations |->
                                   IF o \in deferred THEN clock
                                   ELSE IF o \in completes THEN -1
                                   ELSE deferredAt[o]]
               /\ defers' = defers + Cardinality(deferred)
               /\ scalarDue' = [s \in Scalars |->
                                  IF s \in dueScalars THEN NoDue ELSE scalarDue[s]]
               /\ blocked' = wantLane \ sent
               /\ inbox' = 0
               /\ residue' = work - served
               /\ slots' = free - served
               /\ twoRefused' = (twoRefused \/ (work - served >= 2 /\ free - served = 0))
               /\ unfired' = coreDue \ fired
               /\ pushedBack' = later
               \* Only the current decision reads it.
               /\ progress' = (Mode = "current"
                               /\ (fired # {} \/ firedPeers # {} \/ dueScalars # {}
                                   \/ sent # {} \/ inbox > 0 \/ served > 0))
    /\ passClock' = clock
    /\ phase' = "decide"
    \* The D of the last wait is over: the decision sets the next one.
    /\ armed' = NoDue
    /\ UNCHANGED <<clock, fills, worked, wake>>

\* The decision after the pass. Repaired: Runtime::pass_runnable, then
\* Runtime::end_pass with the bound of Runtime::wait_bound (every source;
\* OmitReloadRetry / OmitDroppedSummary leave one scalar out). Current: the
\* decision before it, D capped by the tick when Ticked.
Decide ==
    /\ phase = "decide"
    /\ LET settled == residue = 0 /\ inbox = 0 /\ blocked = {}
           cap == IF Ticked THEN Min(passClock + TickLen, MaxTime) ELSE NoDue
           waits == IF Mode = "current" THEN ~progress \/ settled ELSE ~Runnable
       IN IF waits
          THEN /\ phase' = "prepare"
               /\ armed' = IF Mode = "current"
                           THEN Min(Min(TimerMin, IncludedScalarMin), cap)
                           ELSE Min(TimerMin, IncludedScalarMin)
          ELSE /\ phase' = "run"
               /\ UNCHANGED armed
    /\ UNCHANGED <<clock, due, life, timers, scalarDue, blocked, inbox, residue,
                   slots, fills, worked, wake, passClock, progress, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

\* Wake::wait_until: a signal pending ends the wait at once.
Block ==
    /\ phase = "prepare"
    /\ IF wake
       THEN wake' = FALSE /\ phase' = "run"
       ELSE phase' = "sleep" /\ UNCHANGED wake
    /\ UNCHANGED <<clock, due, life, timers, scalarDue, blocked, inbox, residue,
                   slots, fills, worked, passClock, progress, armed, defers, unfired,
                   deferredAt, pushedBack, twoRefused>>

\* Time has run out, nothing is owed and the thread waits for an event
\* that will not come.
Terminal ==
    /\ phase = "sleep" /\ clock = MaxTime /\ armed > clock
    /\ EarliestDue = NoDue /\ ~Runnable /\ inbox = 0 /\ residue = 0
    /\ blocked = {} /\ worked = MaxWork /\ ~wake
    /\ \A o \in Obligations : life[o] # "live"

Quiescent == Terminal /\ UNCHANGED vars

Next ==
    \/ Tick
    \/ Fire
    \* Each quantified over its own set: an action whose set a configuration
    \* leaves empty is absent from it (TLC reports no coverage line for it).
    \/ \E o \in CoreTimers, t \in 0..MaxTime : TimerArm(o, t)
    \/ \E o \in CoreTimers : TimerCancel(o)
    \/ \E o \in Peers, t \in 0..MaxTime : PeerArm(o, t)
    \/ \E o \in Peers, t \in 0..MaxTime : PeerSlideLater(o, t)
    \/ \E o \in Peers : PeerCancel(o)
    \/ \E s \in Scalars, t \in 0..MaxTime : ScalarArm(s, t)
    \/ \E o \in Remotes, t \in 0..MaxTime : RemoteArm(o, t)
    \/ \E o \in Remotes : RemoteCancel(o)
    \/ ArriveWork
    \/ Fill
    \/ Release
    \/ Pass
    \/ Decide
    \/ Block
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* The thread runs when it has a step; time advances; an armed timer
\* fires; a taken slot is eventually released. Nothing is assumed of new
\* obligations, new inputs, cancellations or other senders.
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
    /\ scalarDue \in [Scalars -> 0..NoDue]
    /\ blocked \subseteq LaneScalars
    /\ inbox \in 0..MaxWork /\ residue \in 0..MaxWork
    /\ slots \in 0..LaneCap /\ fills \in 0..MaxFills /\ worked \in 0..MaxWork
    /\ wake \in BOOLEAN
    /\ phase \in {"run", "decide", "prepare", "sleep"}
    /\ passClock \in 0..MaxTime /\ progress \in BOOLEAN
    /\ armed \in 0..NoDue
    /\ defers \in 0..MaxDefers /\ unfired \subseteq CoreTimers \cup Remotes
    /\ deferredAt \in [Obligations -> -1..MaxTime]
    /\ pushedBack \subseteq Peers
    /\ twoRefused \in BOOLEAN

\* Asleep, D is at most the earliest instant owed, by any obligation or
\* scalar: one created or moved earlier while it sleeps woke it, or is
\* not earlier than D.
DeadlineBound == phase = "sleep" => armed <= EarliestDue

\* Asleep with work it could do now, D is already reached.
NoSleepOverRunnable == (phase = "sleep" /\ Runnable) => armed <= clock

\* The dual of DeadlineBound: asleep, D is later than the pass, unless D
\* is the token of a core deadline that very pass left for want of room
\* (per token, never the pass as a whole).
NoSpinAfterPass ==
    phase = "sleep" => (armed > passClock \/ \E o \in unfired : timers[o] = armed)

\* Per obligation, whatever the budget: a deferred obligation still live
\* is judged again strictly later than the pass that deferred it.
EveryDeferredStrictlyLater ==
    \A o \in Obligations :
        (deferredAt[o] # -1 /\ life[o] = "live") => timers[o] > deferredAt[o]

(***************************************************************************)
(* Progress under FairSpec: every live obligation fires or is cancelled    *)
(* (the cancellation is the owner's, never forced by fairness), every      *)
(* owed scalar is acted on, and every input is served.                     *)
(***************************************************************************)
Progress ==
    /\ \A o \in Obligations : (life[o] = "live") ~> (life[o] = "done")
    /\ \A s \in Scalars :
          (scalarDue[s] # NoDue \/ s \in blocked)
              ~> (scalarDue[s] = NoDue /\ s \notin blocked)
    /\ (inbox + residue > 0) ~> (inbox + residue = 0)

(***************************************************************************)
(* Non-vacuity: each is violated by a reachable state.                     *)
(***************************************************************************)

\* Comparison: a remote obligation earlier than D is published while asleep.
NoEarlierWhileAsleepWitness ==
    ~(phase = "run" /\ armed < NoDue
      /\ \E o \in Remotes : life[o] = "live" /\ due[o] < armed /\ timers[o] = NoDue)

\* The thread sleeps with no deadline at all: an indefinite idle.
NoIndefiniteIdleWitness == ~(phase = "sleep" /\ armed = NoDue)

\* A pass leaves inputs refused for want of a slot and the thread sleeps.
NoBlockedSleepWitness == ~(phase = "sleep" /\ residue > 0 /\ slots = 0)

\* Two inputs were refused with no slot; since, one was served and the
\* other refused again, and the thread sleeps: a second release and a
\* second wake are needed.
NoSecondRefusalAfterOneReleaseWitness ==
    ~(phase = "sleep" /\ twoRefused /\ residue = 1 /\ slots = 0)

\* A lane scalar (the reload's page) refused by the full lane, asleep.
NoScalarBlockedSleepWitness == ~(phase = "sleep" /\ blocked # {})

\* Asleep with D the past token of a core deadline left for want of room.
NoRoomLeftoverSleepWitness ==
    ~(phase = "sleep" /\ armed <= passClock /\ \E o \in unfired : timers[o] = armed)

\* Two connection deadlines deferred by one pass, both still owed.
NoTwoDeferredWitness ==
    ~(\E o1, o2 \in Peers :
         /\ o1 # o2 /\ deferredAt[o1] # -1 /\ deferredAt[o1] = deferredAt[o2]
         /\ life[o1] = "live" /\ life[o2] = "live")

\* A connection deadline that slid later is popped and pushed back to its
\* deadline without firing, and the thread sleeps until that deadline.
NoRevalidatedSleepWitness ==
    ~(phase = "sleep" /\ \E o \in pushedBack : timers[o] = armed)

\* The antecedents of Progress, each reached.
NoLiveCoreWitness == ~(\E o \in CoreTimers : life[o] = "live")
NoLivePeerWitness == ~(\E o \in Peers : life[o] = "live")
NoWorkOwedWitness == ~(inbox + residue > 0)
NoReloadOwedWitness == ~(scalarDue["PolicyReload"] # NoDue \/ "PolicyReload" \in blocked)
NoDroppedOwedWitness == ~(scalarDue["QueueDropped"] # NoDue)

=============================================================================
