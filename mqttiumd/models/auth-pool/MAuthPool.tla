------------------------------ MODULE MAuthPool ------------------------------
(***************************************************************************)
(* MAuthPool: the password check of a CONNECT, made off the coordinator's  *)
(* thread (crates/mqttiumd/src/auth/pool.rs, auth/gate.rs, runtime.rs).    *)
(*                                                                         *)
(* The coordinator takes a CONNECT whose listener has a password file and  *)
(* submits its check (`AuthState::submit`): one slot of its source         *)
(* (`SourceCounts::try_take`, at most PerSource), one job in the bounded   *)
(* queue (`Pool::submit`, refused Full at Depth once the jobs of gone      *)
(* connections are removed), then the entry of `AuthState::waiting`. The   *)
(* job carries the table generation and the CONNECT's deadline: the take   *)
(* plus the CONNECT budget (`Runtime::wait_for_credentials`); the take     *)
(* reads the clock afresh (`Runtime::take_connect`).                       *)
(*                                                                         *)
(* A CONNECT whose source is at its bound, or that finds the queue full    *)
(* while a check is in the pool, waits for a place there (`Place::Room`):  *)
(* in the order of the takes within its source, the sources in rotation,   *)
(* at most PerSourceWait of one source and MaxDeferred of all. Past those  *)
(* bounds, or when the pool takes nothing, it is answered busy. The places *)
(* given back are filled by a loop (`Runtime::promote_checks`,             *)
(* `AuthState::promote`) that gives each source one turn: after the        *)
(* expiries, after the drain, after the reload, before a submission while  *)
(* others wait, and at the end of the pass when a place was given back     *)
(* since. The loop stops when no source below its bound waits, or at a     *)
(* full pool, and the source whose turn it was keeps it.                   *)
(*                                                                         *)
(* A worker (`work`) pops a job, then reads its cancel flag and the clock: *)
(* a job whose connection has gone or whose deadline has passed is dropped *)
(* unhashed, and NOTHING is sent for it. Otherwise it hashes; a cancel     *)
(* during or after the hash drops the verdict; else `ResultSender::send`   *)
(* pushes the verdict on the lane, waiting while the lane is full, and     *)
(* then wakes the coordinator (`Wake::wake`).                              *)
(*                                                                         *)
(* A coordinator pass (`Runtime::turn_at`) reads the clock once and runs,  *)
(* in this order: the CONNECTs past their deadline on that clock, answered *)
(* busy and closed (`Runtime::expire_overdue_connects`,                    *)
(* `AuthState::expire`: cancel set and slot released, or the place in the  *)
(* waiting room given up); the drain of the verdicts, only when a check    *)
(* was in the pool at the end of the last one or was queued since          *)
(* (`AuthState::lane_due`), its connection gone since or not:              *)
(* `AuthState::settle` reads the whole lane, discards a verdict whose      *)
(* connection no longer waits, sends again one from a table a reload       *)
(* replaced (`AuthState::retry`: decided without a hash when the reload    *)
(* removed the file, queued again under the current table, or waiting for  *)
(* a place when the queue is full), and decides the others;                *)
(* `Runtime::drain_auth_results` uses each decision at once                *)
(* (`Runtime::connect`); then the reload (`AuthState::install`); then the  *)
(* connections: the CONNECTs published to it are taken and submitted. The  *)
(* pass then ends and the coordinator sleeps:                              *)
(*                                                                         *)
(* - threaded (`served_end`, then `served_wait`): a pending signal is      *)
(*   consumed after the pass and another pass follows; otherwise the wait  *)
(*   consumes it under its lock, or blocks until a notification or the     *)
(*   wait's bound;                                                         *)
(* - single owner (`serve_single_owner`, `inline_wait`, `Shared::sleep`):  *)
(*   the owner advertises `sleeping`, reads `pending`, polls without       *)
(*   blocking when it is set, else blocks in `epoll_wait` until the        *)
(*   eventfd that `Shared::alert` writes for a sleeping owner, or the      *)
(*   bound; after the poll it consumes `pending`, then makes its pass.     *)
(*                                                                         *)
(* The coordinator may stop instead of sleeping (StopPool): the state that *)
(* holds the pool and the lane is dropped. The repaired order drops the    *)
(* lane's receiver first, so a worker waiting on a full lane gets an error *)
(* and returns, then stops the pool (`Pool::stop`: queue cleared, workers  *)
(* woken and joined). The order as shipped (Mutation "PoolDroppedFirst")   *)
(* stops and joins the pool first, while the receiver still lives.         *)
(*                                                                         *)
(* The mechanics of `Wake` (its lock, the swap of `pending`, the Dekker    *)
(* pair `sleeping` / `pending`) and of the pool's lock and condition       *)
(* variable are proved by MWake, MReactorWake and the Loom harnesses; here *)
(* each producer step is one atomic step on the same variables.            *)
(*                                                                         *)
(* Time is a logical clock. A job is late when clock >= take + Span; the   *)
(* coordinator closes the CONNECT when the pass's clock >= take + Span + 1 *)
(* (its deadline is strict: one nanosecond after the job's). The clock    *)
(* runs while a published CONNECT waits to be taken, as long as its take  *)
(* can still give it a deadline before the clock stops (the horizon).     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NumConns,     \* CONNECTs (connection generations 1..NumConns)
    NumSources,   \* source addresses; connection c comes from Src(c)
    NumWorkers,   \* hashing workers (WORKERS)
    PerSource,    \* checks one source may have in the pool (`per_source`)
    PerSourceWait,\* CONNECTs of one source that may wait for a place
    MaxDeferred,  \* CONNECTs of every source that may wait for a place
    Flood,        \* the last connection alone comes from source 2
    Closes,       \* a client may close while its CONNECT waits
    PoolStarts,   \* FALSE: the pool takes no job at all
    Depth,        \* the queue's depth (at least one job per worker)
    LaneCap,      \* the verdict lane's capacity (MAX_DEPTH + WORKERS)
    Span,         \* the CONNECT budget, in clock units
    MaxClock,     \* the clock stops there; 0: time does not run
    MaxReloads,   \* SIGHUPs in a run
    FreezeBeforeExpiry, \* time never reaches a waiting CONNECT's job deadline
    StopPool,     \* the coordinator may stop and drop the pool and the lane
    Mode,         \* "threaded" or "single"
    Mutation      \* "none" or the name of a defective variant

Mutations == {"none", "WakeBeforePush", "NoWake", "InsertLate",
              "LateDropNoBudget", "DiscardStaleVerdict",
              "AcceptStaleGeneration", "UseAfterReload",
              "LeakSourceOnRetryHashless", "LeakSourceOnRetryFull",
              "PoolDroppedFirst", "KeepCancelledOnRetry",
              "CountDeferredInHeld", "SkipPromoteOnExpire",
              "SkipPromoteOnReloadDrop", "UnfairSourceFirst",
              "DeferWithoutInPool", "RetryPushFront", "EqualBounds",
              "GateOnWaiting", "DrainBeforeExpiry"}

\* The production floors: `depth_for` keeps at least one job per worker,
\* and the lane holds MAX_DEPTH + WORKERS verdicts, MAX_DEPTH bounding the
\* depth. One source's part of the waiting room is at most half of it;
\* EqualBounds lets it be the whole.
ASSUME /\ NumConns \in Nat \ {0} /\ NumSources \in Nat \ {0}
       /\ NumWorkers \in Nat \ {0} /\ PerSource \in Nat \ {0}
       /\ Depth \in Nat /\ Depth >= NumWorkers
       /\ LaneCap \in Nat /\ LaneCap >= Depth + NumWorkers
       /\ Span \in Nat \ {0}
       /\ MaxClock \in Nat /\ (MaxClock = 0 \/ MaxClock >= Span + 1)
       /\ MaxReloads \in Nat
       /\ PerSourceWait \in Nat \ {0} /\ MaxDeferred \in Nat
       /\ (IF Mutation = "EqualBounds" THEN 1 ELSE 2) * PerSourceWait
              <= MaxDeferred
       /\ Flood \in BOOLEAN /\ (Flood => NumSources = 2)
       /\ Closes \in BOOLEAN /\ PoolStarts \in BOOLEAN
       /\ FreezeBeforeExpiry \in BOOLEAN /\ StopPool \in BOOLEAN
       /\ Mode \in {"threaded", "single"}
       /\ Mutation \in Mutations

Conns == 1..NumConns
Sources == 1..NumSources
Workers == 1..NumWorkers
Src(c) == IF Flood THEN IF c = NumConns THEN 2 ELSE 1
          ELSE ((c - 1) % NumSources) + 1
MaxGen == MaxReloads + 1
Gens == 1..MaxGen

\* What a CONNECT became. "sent": published to the coordinator, not taken;
\* "nocheck": taken while its listener had no file (decided without a
\* check); "waiting": its check is in the pool (`Place::Pool`);
\* "deferred": it waits for a place there (`Place::Room`). The rest
\* are the outcomes: decided on its verdict, decided without a hash, busy
\* because its source's part of the waiting room or the whole room was
\* full, busy because the pool takes nothing, answered busy and closed at
\* its budget, or closed by its client.
States == {"absent", "sent", "nocheck", "waiting", "deferred", "decided",
           "nohash", "busySourceWait", "busyGlobalWait", "busyPool",
           "budget", "closed"}
Outcomes == {"decided", "nohash", "busySourceWait", "busyGlobalWait",
             "busyPool", "budget", "closed"}

\* Worker steps: "popped" holds a dequeued job before its checks; "hash"
\* hashes it; "push", "wake", "notify" carry its verdict through
\* `ResultSender::send`; "exit": the thread has returned. A worker holds a
\* job, or a verdict not pushed yet, while its c is not 0.
WorkerSteps == {"idle", "popped", "hash", "push", "wake", "notify", "exit"}
Idle == [st |-> "idle", c |-> 0, g |-> 0]

\* Where the coordinator is during its stop.
StopPhases == {"dropLane", "stopPool", "join", "gone"}

VARIABLES
    clock,
    passNow,    \* the clock reading of the pass (`turn_at`'s now)
    conn,       \* per CONNECT: its state
    taken,      \* per CONNECT: the instant of its take
    waitedTick, \* CONNECTs published and not taken while the clock moved
    waiting,    \* AuthState::waiting, its keys InPool
    room,       \* the rest of AuthState, and the promotion loop:
                \* [by: per source, its deferred CONNECTs in order;
                \*  rr: the sources that have some, in rotation;
                \*  needed: AuthState::promote_needed; after: the step that
                \*  follows a promotion loop ("none": none runs); skipped:
                \*  the sources passed at their bound since the loop last
                \*  promoted; taking: the CONNECT whose submission follows
                \*  the loop; awaited: that loop stopped at a full pool;
                \*  laneDue: AuthState::lane_due, a verdict may be on the
                \*  lane;
                \*  passed: history, per source, the sources promoted since
                \*  it could have been; unfair: history, one of them was
                \*  promoted again meanwhile]
    cancel,     \* connections whose cancel flag is set
    held,       \* SourceCounts, per source
    queue,      \* the pool's jobs, [c, g]
    wk,         \* per worker: [st, c, g]
    lane,       \* the verdict lane, [c, g]
    batch,      \* the verdicts settle read and has not judged yet
    pending,    \* Wake's pending flag
    sleeping,   \* single owner: Shared::sleeping
    eventfd,    \* single owner: the waker's eventfd is readable
    cpc,        \* where the coordinator is
    tableGen,   \* AuthState::table_generation
    filePresent,\* the listener has a password file in the table in force
    sighup,     \* a reload asked and not read: "none", "keep", "drop"
    reloads,    \* SIGHUPs so far
    stopped,    \* Pool: `stopped`
    laneOpen,   \* the lane's receiver lives
    outcomes,   \* history: outcomes each CONNECT got
    staleUse,   \* history: a decision used under a table no longer in force
    owed,       \* UseAfterReload only: decisions kept for a later step
    insertOwed, \* InsertLate only: waiting entries not inserted yet, [c, aged]:
                \* aged once the pass of the take has ended
    retried,    \* history: a check was queued again after a reload
    takenVerdict, \* history: per CONNECT, the generation of the last
                  \* verdict settle received for it while it waited
    late,       \* history: a check was decided in a pass past its deadline
    hist        \* history of the witnesses: [onLane: CONNECTs closed at
                \* their budget while their verdict was on the lane;
                \* onTime: CONNECTs whose verdict was pushed before the
                \* CONNECT deadline; admitted: a retry queued by removing
                \* jobs of gone connections from a queue at depth;
                \* busyCancelled: a CONNECT answered busy for a full queue
                \* that held a job of a gone connection; liveEvicted: a
                \* submission at depth removed a job of a live connection;
                \* contended: a retry met another
                \* CONNECT's job in the queue]

vars == <<room, clock, passNow, conn, taken, waitedTick, waiting, cancel, held,
          queue, wk, lane, batch, pending, sleeping, eventfd, cpc, tableGen,
          filePresent, sighup, reloads, stopped, laneOpen, outcomes,
          staleUse, owed, insertOwed, retried, takenVerdict, late,
          hist>>

Init ==
    /\ clock = 0 /\ passNow = 0
    /\ conn = [c \in Conns |-> "absent"]
    /\ taken = [c \in Conns |-> 0]
    /\ waitedTick = {}
    /\ waiting = {} /\ cancel = {}
    /\ room = [by |-> [s \in Sources |-> <<>>], rr |-> <<>>,
               needed |-> FALSE, after |-> "none", skipped |-> 0,
               taking |-> 0, awaited |-> FALSE,
               passed |-> [s \in Sources |-> {}], unfair |-> FALSE,
               laneDue |-> FALSE]
    /\ held = [s \in Sources |-> 0]
    /\ queue = <<>> /\ wk = [w \in Workers |-> Idle]
    /\ lane = <<>> /\ batch = <<>>
    /\ pending = FALSE /\ sleeping = FALSE /\ eventfd = FALSE
    /\ cpc = "expire"
    /\ tableGen = 1 /\ filePresent = TRUE
    /\ sighup = "none" /\ reloads = 0
    /\ stopped = FALSE /\ laneOpen = TRUE
    /\ outcomes = [c \in Conns |-> 0]
    /\ staleUse = FALSE /\ owed = {} /\ insertOwed = {}
    /\ retried = FALSE
    /\ takenVerdict = [c \in Conns |-> 0]
    /\ late = FALSE
    /\ hist = [onLane |-> {}, onTime |-> {}, admitted |-> FALSE,
               busyCancelled |-> FALSE, liveEvicted |-> FALSE,
               contended |-> FALSE, retryDeferred |-> FALSE, promoted |-> FALSE,
               lockout |-> FALSE]

Deadline(c) == taken[c] + Span          \* Job::deadline
Late(c) == clock >= Deadline(c)          \* the worker's own reading
\* The pass closes a CONNECT whose deadline its clock has passed.
Due(c) == conn[c] \in {"waiting", "deferred"} /\ passNow >= Deadline(c) + 1
\* The wait's bound: the earliest CONNECT deadline of a check pending,
\* against the live clock. LateDropNoBudget leaves it out of the wait.
Fires(c) == /\ conn[c] \in {"waiting", "deferred"}
            /\ clock >= Deadline(c) + 1
            /\ Mutation # "LateDropNoBudget"
AnyFires == \E c \in Conns : Fires(c)

Release(h, s) == [h EXCEPT ![s] = IF @ > 0 THEN @ - 1 ELSE 0]

\* `AuthState::in_pool` and `Room::total`.
InPoolCount == Cardinality({c \in Conns : conn[c] = "waiting"})
TotalDeferred == Cardinality({c \in Conns : conn[c] = "deferred"})
AnyDeferred == room.rr # <<>>

\* The place of c given up in its source's queue, and the source's in the
\* rotation when it has no other.
Without(rm, c) ==
    LET s == Src(c)
        left == SelectSeq(rm.by[s], LAMBDA d : d # c)
    IN [rm EXCEPT !.by[s] = left,
                  !.rr = IF left = <<>> THEN SelectSeq(@, LAMBDA t : t # s)
                         ELSE @]

\* c put back in its source's queue: before those taken after it.
ByAge(waiters, c) ==
    IF Mutation = "RetryPushFront" THEN <<c>> \o waiters
    ELSE SelectSeq(waiters, LAMBDA d : d < c) \o <<c>>
         \o SelectSeq(waiters, LAMBDA d : d > c)

\* A source at the front that got its turn goes to the back.
Rotated(rr) == Append(Tail(rr), Head(rr))

\* A promotion loop begins; it ends in the step `after`.
Loop(rm, after) == [rm EXCEPT !.after = after, !.skipped = 0,
                              !.needed = FALSE, !.awaited = FALSE]

\* `Pool::submit`: at depth, the jobs of gone connections are removed
\* first; still at depth, the job is refused (Full).
Retained == IF Len(queue) >= Depth
            THEN SelectSeq(queue, LAMBDA j : j.c \notin cancel)
            ELSE queue
\* The queue holds a job of a gone connection.
HoldsCancelled == \E i \in 1..Len(queue) : queue[i].c \in cancel
\* A live queued job missing from what a submission keeps.
EvictsLive(kept) ==
    \E i \in 1..Len(queue) :
        /\ queue[i].c \notin cancel
        /\ \A j \in 1..Len(kept) : kept[j] # queue[i]
HasRoom == Len(Retained) < Depth
\* The same at a retry; KeepCancelledOnRetry refuses there without removing
\* the jobs of gone connections.
RetainedAtRetry == IF Mutation = "KeepCancelledOnRetry" THEN queue ELSE Retained
HasRoomAtRetry == Len(RetainedAtRetry) < Depth

\* The history of decisions made in a pass whose clock is past the
\* CONNECT's deadline.
LateAfter(c) == late \/ passNow >= Deadline(c) + 1

\* The signal of a producer that is not a worker (the reactor publishing a
\* CONNECT, the signal thread raising a reload): publish, then wake, as one
\* step (MWake).
SignalCoordinator ==
    /\ pending' = TRUE
    /\ IF Mode = "threaded"
       THEN /\ cpc' = IF cpc = "blocked" THEN "wait" ELSE cpc
            /\ UNCHANGED eventfd
       ELSE /\ eventfd' = (eventfd \/ sleeping)
            /\ UNCHANGED cpc

\* A pass begins: its clock is read once, and the CONNECTs past their
\* budget are ended first.
BeginPass == passNow' = clock /\ cpc' = "expire"

(***************************************************************************)
(* The environment: CONNECTs, SIGHUPs and time. No fairness.               *)
(***************************************************************************)

\* A CONNECT is published to the coordinator, in order of generation, at
\* any time that leaves its deadline before the clock stops.
Arrive(c) ==
    /\ conn[c] = "absent"
    /\ \A d \in Conns : d < c => conn[d] # "absent"
    \* the horizon: a clock that runs leaves room for the CONNECT's deadline
    /\ MaxClock = 0 \/ clock + Span + 1 <= MaxClock
    /\ cpc \notin StopPhases
    /\ conn' = [conn EXCEPT ![c] = "sent"]
    /\ SignalCoordinator
    /\ UNCHANGED <<room, hist, clock, passNow, taken, waitedTick, waiting, cancel, held,
                   queue, wk, lane, batch, sleeping, tableGen, filePresent,
                   sighup, reloads, stopped, laneOpen, outcomes, staleUse,
                   owed, insertOwed, retried, takenVerdict, late>>

\* A SIGHUP whose file keeps the listener's password file or removes it
\* (`ReloadRequest::raise`, then the coordinator's Wake).
Sighup(keep) ==
    /\ sighup = "none" /\ reloads < MaxReloads
    /\ cpc \notin StopPhases
    /\ sighup' = IF keep THEN "keep" ELSE "drop"
    /\ reloads' = reloads + 1
    /\ SignalCoordinator
    /\ UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, sleeping, tableGen,
                   filePresent, stopped, laneOpen, outcomes, staleUse, owed,
                   insertOwed, retried, takenVerdict, late>>

\* Time passes, also while a published CONNECT is not taken yet (a pass
\* that takes long), within the horizon: a CONNECT taken after the tick
\* still has its deadline before the clock stops. FreezeBeforeExpiry (the
\* prompt configurations only) stops time before the job deadline of any
\* waiting CONNECT: what must happen without a deadline's help.
Tick ==
    /\ clock < MaxClock
    /\ \A c \in Conns : conn[c] = "sent" => clock + Span + 2 <= MaxClock
    /\ FreezeBeforeExpiry =>
          \A c \in Conns : conn[c] \in {"waiting", "deferred"} => clock + 1 < Deadline(c)
    /\ clock' = clock + 1
    /\ waitedTick' = waitedTick \cup {c \in Conns : conn[c] = "sent"}
    /\ UNCHANGED <<room, hist, passNow, conn, taken, waiting, cancel, held, queue, wk,
                   lane, batch, pending, sleeping, eventfd, cpc, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late>>

(***************************************************************************)
(* The workers (`auth::pool::work`, `ResultSender::send`).                 *)
(***************************************************************************)

ToIdle(w) == wk' = [wk EXCEPT ![w] = Idle]

WorkerUnchanged ==
    UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                held, batch, sleeping, cpc, tableGen, filePresent, sighup,
                reloads, stopped, laneOpen, outcomes, staleUse, owed,
                insertOwed, retried, takenVerdict, late>>

\* `jobs.pop_front()` under the queue's lock (the loop's head reads
\* `stopped` first).
WorkerPop(w) ==
    /\ wk[w].st = "idle" /\ ~stopped /\ Len(queue) > 0
    /\ wk' = [wk EXCEPT ![w] = [st |-> "popped", c |-> Head(queue).c,
                                g |-> Head(queue).g]]
    /\ queue' = Tail(queue)
    /\ UNCHANGED <<lane, pending, eventfd>>
    /\ WorkerUnchanged

\* After the lock: the cancel flag, then `now >= job.deadline`; either
\* drops the job unhashed and sends nothing.
WorkerCheck(w) ==
    /\ wk[w].st = "popped"
    /\ IF wk[w].c \in cancel \/ Late(wk[w].c)
       THEN ToIdle(w)
       ELSE wk' = [wk EXCEPT ![w].st = "hash"]
    /\ UNCHANGED <<queue, lane, pending, eventfd>>
    /\ WorkerUnchanged

\* The hash ends; a cancel seen by `stop` or by the load after it drops the
\* verdict. WakeBeforePush signals before it pushes.
WorkerHash(w) ==
    /\ wk[w].st = "hash"
    /\ IF wk[w].c \in cancel
       THEN ToIdle(w)
       ELSE wk' = [wk EXCEPT ![w].st =
                     IF Mutation = "WakeBeforePush" THEN "wake" ELSE "push"]
    /\ UNCHANGED <<queue, lane, pending, eventfd>>
    /\ WorkerUnchanged

\* `sender.send(verdict)`: waits while the lane is full. Once pushed the
\* worker holds no verdict any more.
WorkerPush(w) ==
    /\ wk[w].st = "push" /\ laneOpen /\ Len(lane) < LaneCap
    /\ lane' = Append(lane, [c |-> wk[w].c, g |-> wk[w].g])
    /\ IF Mutation \in {"WakeBeforePush", "NoWake"}
       THEN ToIdle(w)
       ELSE wk' = [wk EXCEPT ![w] = [st |-> "wake", c |-> 0, g |-> 0]]
    /\ hist' = [hist EXCEPT !.onTime =
                   IF clock < Deadline(wk[w].c) + 1 THEN @ \cup {wk[w].c} ELSE @]
    /\ UNCHANGED <<room, queue, pending, eventfd>>
    /\ UNCHANGED <<clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, batch, sleeping, cpc, tableGen, filePresent, sighup,
                   reloads, stopped, laneOpen, outcomes, staleUse, owed,
                   insertOwed, retried, takenVerdict, late>>

\* `sender.send` fails once the receiver has gone: the worker returns.
WorkerPushFail(w) ==
    /\ wk[w].st = "push" /\ ~laneOpen
    /\ wk' = [wk EXCEPT ![w] = [st |-> "exit", c |-> 0, g |-> 0]]
    /\ UNCHANGED <<queue, lane, pending, eventfd>>
    /\ WorkerUnchanged

\* `wake.wake()`: `pending.swap(true)`; only the clear-to-set edge goes on
\* to notify.
WorkerSwap(w) ==
    /\ wk[w].st = "wake"
    /\ pending' = TRUE
    /\ IF ~pending
       THEN wk' = [wk EXCEPT ![w].st = "notify"]
       ELSE IF Mutation = "WakeBeforePush"
            THEN wk' = [wk EXCEPT ![w].st = "push"]
            ELSE ToIdle(w)
    /\ UNCHANGED <<queue, lane, eventfd>>
    /\ WorkerUnchanged

\* Threaded: lock, `notify_one`, unlock; a blocked waiter re-checks under
\* the lock. Single owner: `Shared::alert` writes the eventfd when the
\* owner advertises `sleeping` (both SeqCst after the swap).
WorkerNotify(w) ==
    /\ wk[w].st = "notify"
    /\ IF Mode = "threaded"
       THEN /\ cpc' = IF cpc = "blocked" THEN "wait" ELSE cpc
            /\ UNCHANGED eventfd
       ELSE /\ eventfd' = (eventfd \/ sleeping)
            /\ UNCHANGED cpc
    /\ IF Mutation = "WakeBeforePush"
       THEN wk' = [wk EXCEPT ![w].st = "push"]
       ELSE ToIdle(w)
    /\ UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, lane, batch, pending, sleeping, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late>>

\* The loop's head finds the pool stopped: the thread returns.
WorkerExit(w) ==
    /\ wk[w].st = "idle" /\ stopped
    /\ wk' = [wk EXCEPT ![w].st = "exit"]
    /\ UNCHANGED <<queue, lane, pending, eventfd>>
    /\ WorkerUnchanged

(***************************************************************************)
(* The coordinator's pass.                                                 *)
(***************************************************************************)

\* A CONNECT lets go of what it holds (`AuthState::expire`, `forget`): in
\* the pool, its check is cancelled and its slot given back, which owes a
\* promotion loop; waiting for a place, it leaves its queue and the
\* rotation, and holds nothing else.
LetGo(c, owes) ==
    IF conn[c] = "deferred"
    THEN room' = Without(room, c) /\ UNCHANGED cancel
    ELSE /\ cancel' = cancel \cup {c}
         /\ room' = [room EXCEPT !.needed = @ \/ (owes /\ AnyDeferred)]

\* The CONNECT deadline judged on the pass's clock, before anything else is
\* read (`Runtime::expire_overdue_connects`, `AuthState::expire`, the busy
\* answer and the close). DrainBeforeExpiry: judged after the drain and the
\* reload, among the connections.
Expire(c) ==
    /\ cpc = (IF Mutation = "DrainBeforeExpiry" THEN "conns" ELSE "expire")
    /\ room.taking = 0 /\ Due(c)
    /\ conn' = [conn EXCEPT ![c] = "budget"]
    /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
    /\ LetGo(c, Mutation # "SkipPromoteOnExpire")
    /\ waiting' = waiting \ {c}
    /\ held' = IF c \in waiting \cup {e.c : e \in insertOwed}
               THEN Release(held, Src(c)) ELSE held
    /\ insertOwed' = {e \in insertOwed : e.c # c}
    /\ hist' = [hist EXCEPT !.onLane =
                   IF \E i \in 1..Len(lane) : lane[i].c = c THEN @ \cup {c} ELSE @]
    /\ UNCHANGED <<clock, passNow, taken, waitedTick, queue, wk, lane, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, stopped, laneOpen, staleUse, owed,
                   retried, takenVerdict, late>>

\* Every CONNECT due is ended; the places it freed are filled at once.
ExpireDone ==
    /\ cpc = "expire"
    /\ Mutation # "DrainBeforeExpiry" => \A c \in Conns : ~Due(c)
    /\ IF room.needed /\ AnyDeferred
       THEN cpc' = "promote" /\ room' = Loop(room, "drain")
       ELSE cpc' = "drain" /\ UNCHANGED room
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting,
                   cancel, held, queue, wk, lane, batch, pending, sleeping,
                   eventfd, tableGen, filePresent, sighup, reloads, stopped,
                   laneOpen, outcomes, staleUse, owed, insertOwed, retried,
                   takenVerdict, late>>

\* The lane is read, by `settle`, only when a check was queued since it was
\* last read or was in the pool then (`AuthState::lane_due`): the verdict of
\* a connection that has gone since holds a place on it like any other.
\* GateOnWaiting, as shipped: only while a CONNECT waits for its verdict.
DrainGate ==
    /\ cpc = "drain"
    /\ cpc' = IF (IF Mutation = "GateOnWaiting" THEN waiting # {}
                  ELSE room.laneDue)
              THEN "read" ELSE "reload"
    /\ UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick,
                   waiting, cancel, held, queue, wk, lane, batch, pending,
                   sleeping, eventfd, tableGen, filePresent, sighup, reloads,
                   stopped, laneOpen, outcomes, staleUse, owed, insertOwed,
                   retried, takenVerdict, late>>

\* `settle`'s `try_next` loop reads one verdict at a time until the lane is
\* empty: a worker waiting on a full lane pushes as soon as a verdict is
\* read, and its verdict joins the same batch.
ReadVerdict ==
    /\ cpc = "read" /\ lane # <<>>
    /\ batch' = Append(batch, Head(lane))
    /\ lane' = Tail(lane)
    /\ UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick, waiting,
                   cancel, held, queue, wk, pending, sleeping, eventfd, cpc,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, insertOwed, retried,
                   takenVerdict, late>>

\* `try_next` finds the lane empty: the verdicts read are judged.
ReadDone ==
    /\ cpc = "read" /\ lane = <<>>
    /\ cpc' = "settle"
    /\ UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick,
                   waiting, cancel, held, queue, wk, lane, batch, pending,
                   sleeping, eventfd, tableGen, filePresent, sighup, reloads,
                   stopped, laneOpen, outcomes, staleUse, owed, insertOwed,
                   retried, takenVerdict, late>>

\* One verdict judged by `settle` and acted on by `drain_auth_results`, in
\* the code's order of tests: the connection no longer waits; the verdict
\* is of a replaced table (`retry`: no file, queued again, or busy); else
\* decided.
Settle ==
    /\ cpc = "settle" /\ batch # <<>>
    /\ LET v == Head(batch)
           c == v.c
           stale == v.g # tableGen /\ Mutation # "AcceptStaleGeneration"
       IN
       /\ batch' = Tail(batch)
       \* `retry` under the current table, at a queue at depth
       /\ LET retrying == c \in waiting /\ stale /\ filePresent
                          /\ Mutation # "DiscardStaleVerdict"
          IN hist' = [hist EXCEPT
                 !.admitted = @ \/ (retrying /\ HasRoomAtRetry /\ Len(queue) >= Depth),
                 !.busyCancelled = @ \/ (retrying /\ ~HasRoomAtRetry /\ HoldsCancelled),
                 !.liveEvicted = @ \/ (retrying /\ EvictsLive(RetainedAtRetry)),
                 !.retryDeferred = @ \/ (retrying /\ ~HasRoomAtRetry /\ InPoolCount > 1),
                 !.contended = @ \/ (retrying /\ \E i \in 1..Len(queue) : queue[i].c # c)]
       /\ IF c \notin waiting
          THEN \* The connection has gone since: discarded.
               UNCHANGED <<room, conn, waiting, held, queue, outcomes, staleUse,
                           owed, retried, takenVerdict, late>>
          ELSE
            /\ takenVerdict' = [takenVerdict EXCEPT ![c] = v.g]
            /\ IF stale
               THEN IF Mutation = "DiscardStaleVerdict"
                    THEN \* Defect: discarded as stale, the CONNECT waits.
                         UNCHANGED <<room, conn, waiting, held, queue, outcomes,
                                     staleUse, owed, retried, late>>
                    ELSE IF ~filePresent
                    THEN \* `retry`: decided without a hash.
                         /\ conn' = [conn EXCEPT ![c] = "nohash"]
                         /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
                         /\ waiting' = waiting \ {c}
                         /\ held' = IF Mutation = "LeakSourceOnRetryHashless"
                                    THEN held ELSE Release(held, Src(c))
                         /\ late' = LateAfter(c)
                         /\ room' = [room EXCEPT !.needed = AnyDeferred]
                         /\ UNCHANGED <<queue, staleUse, owed, retried>>
                    ELSE IF HasRoomAtRetry
                    THEN \* `retry`: queued again under the current table.
                         /\ queue' = Append(RetainedAtRetry,
                                            [c |-> c, g |-> tableGen])
                         /\ retried' = TRUE
                         /\ UNCHANGED <<room, conn, waiting, held, outcomes,
                                        staleUse, owed, late>>
                    ELSE IF InPoolCount > 1
                    THEN \* `retry`: the queue is full; it gives back its
                         \* place and waits again, before its source's CONNECTs
                         \* taken after it, its source first in the rotation.
                         \* RetryPushFront: before all of them.
                         /\ queue' = RetainedAtRetry
                         /\ conn' = [conn EXCEPT ![c] = "deferred"]
                         /\ waiting' = waiting \ {c}
                         /\ held' = IF Mutation = "LeakSourceOnRetryFull"
                                    THEN held ELSE Release(held, Src(c))
                         /\ room' = [room EXCEPT
                                !.by[Src(c)] = ByAge(@, c),
                                !.rr = IF room.by[Src(c)] = <<>>
                                       THEN <<Src(c)>> \o @ ELSE @]
                         /\ UNCHANGED <<outcomes, staleUse, owed, retried,
                                        late>>
                    ELSE \* `retry`: the pool takes nothing and holds no other
                         \* check that would end the wait: busy.
                         /\ queue' = RetainedAtRetry
                         /\ conn' = [conn EXCEPT ![c] = "busyPool"]
                         /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
                         /\ waiting' = waiting \ {c}
                         /\ held' = Release(held, Src(c))
                         /\ room' = [room EXCEPT !.needed = AnyDeferred]
                         /\ UNCHANGED <<staleUse, owed, retried, late>>
               ELSE IF Mutation = "UseAfterReload"
               THEN \* Defect: decided now, used in a later step.
                    /\ waiting' = waiting \ {c}
                    /\ held' = Release(held, Src(c))
                    /\ owed' = owed \cup {<<c, v.g>>}
                    /\ UNCHANGED <<room, conn, queue, outcomes, staleUse, retried,
                                   late>>
               ELSE \* Decided, and used at once (`Runtime::connect`).
                    /\ conn' = [conn EXCEPT ![c] = "decided"]
                    /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
                    /\ staleUse' = (staleUse \/ v.g # tableGen)
                    /\ waiting' = waiting \ {c}
                    /\ held' = Release(held, Src(c))
                    /\ late' = LateAfter(c)
                    /\ room' = [room EXCEPT !.needed = AnyDeferred]
                    /\ UNCHANGED <<queue, owed, retried>>
    /\ UNCHANGED <<clock, passNow, taken, waitedTick, cancel, wk, lane,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, stopped, laneOpen, insertOwed>>

\* The lane was read: it is due again while a check is in the pool.
LaneRead == [room EXCEPT !.laneDue = (waiting # {})]

\* The drain ends; the CONNECTs that wait for a place are promoted into the
\* places it freed.
SettleDone ==
    /\ cpc = "settle" /\ batch = <<>>
    /\ IF AnyDeferred
       THEN cpc' = "promote" /\ room' = Loop(LaneRead, "reload")
       ELSE cpc' = "reload" /\ room' = LaneRead
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, pending, sleeping, eventfd,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, insertOwed, retried,
                   takenVerdict, late>>

\* `reload_if_asked`, `reload_begin`: `AuthState::install`; then a promotion
\* loop: a CONNECT that waits is judged under the table installed.
\* SkipPromoteOnReloadDrop leaves it out when the file was removed.
Reload ==
    /\ cpc = "reload"
    /\ IF sighup # "none"
       THEN /\ tableGen' = tableGen + 1
            /\ filePresent' = (sighup = "keep")
            /\ sighup' = "none"
       ELSE UNCHANGED <<tableGen, filePresent, sighup>>
    /\ IF AnyDeferred /\ sighup # "none"
          /\ ~(Mutation = "SkipPromoteOnReloadDrop" /\ sighup = "drop")
       THEN cpc' = "promote" /\ room' = Loop(room, "conns")
       ELSE cpc' = "conns" /\ UNCHANGED room
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, pending, sleeping, eventfd,
                   reloads, stopped, laneOpen, outcomes, staleUse, owed,
                   insertOwed, retried, takenVerdict, late>>

(***************************************************************************)
(* The promotion loop (`AuthState::promote`, `Runtime::promote_checks`),   *)
(* one source's turn per step; the workers run between two of them.        *)
(***************************************************************************)

PromoteUnchanged ==
    UNCHANGED <<clock, passNow, taken, waitedTick, cancel, wk, lane,
                batch, pending, sleeping, eventfd, tableGen, filePresent,
                sighup, reloads, stopped, laneOpen, staleUse, owed,
                insertOwed, retried, takenVerdict>>

\* The source whose turn it is. UnfairSourceFirst: always the first of the
\* sources that wait and are below their bound.
TurnOf ==
    LET below == {s \in Sources : room.by[s] # <<>> /\ held[s] < PerSource}
    IN IF Mutation = "UnfairSourceFirst" /\ below # {}
       THEN CHOOSE s \in below : \A t \in below : s <= t
       ELSE Head(room.rr)

\* The history of turns once c, of source s, got one: every other source
\* that waits below its bound has seen s pass; one that sees it pass twice is
\* overtaken. A CONNECT whose check a reload sent again had its turn: it
\* takes back the place it gave up, and nothing is counted.
Turned(rm, c) ==
    LET s == Src(c)
        kept(t) == t # s /\ room.by[t] # <<>> /\ held[t] < PerSource
    IN IF takenVerdict[c] # 0 THEN rm
       ELSE [rm EXCEPT
           !.unfair = @ \/ \E t \in Sources : kept(t) /\ s \in room.passed[t],
           !.passed = [t \in Sources |->
                          IF kept(t) THEN room.passed[t] \cup {s} ELSE {}]]

LoopOver == ~AnyDeferred \/ room.skipped >= Len(room.rr)

\* One turn: the oldest CONNECT of the source in turn is judged under the
\* settings in force: decided without a hash; or its source is at its bound
\* and the turn passes; or it is queued; or the pool takes nothing and it is
\* answered busy; or the pool is full, the source keeps its turn and the
\* loop ends.
Promote ==
    /\ cpc = "promote" /\ ~LoopOver
    /\ LET s == TurnOf
           c == Head(room.by[s])
           next == [Without(room, c) EXCEPT !.skipped = 0]
           popped == IF next.by[s] # <<>> /\ Head(room.rr) = s
                     THEN [next EXCEPT !.rr = Rotated(@)] ELSE next
       IN IF ~filePresent
          THEN /\ conn' = [conn EXCEPT ![c] = "nohash"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ room' = popped
               /\ late' = LateAfter(c)
               /\ UNCHANGED <<cpc, queue, held, waiting>>
          ELSE IF held[s] >= PerSource
          THEN /\ room' = [room EXCEPT !.rr = Rotated(@), !.skipped = @ + 1]
               /\ UNCHANGED <<conn, outcomes, late, cpc, queue, held, waiting>>
          ELSE IF ~PoolStarts \/ (~HasRoom /\ InPoolCount = 0)
          THEN /\ conn' = [conn EXCEPT ![c] = "busyPool"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ room' = popped
               /\ UNCHANGED <<cpc, late, queue, held, waiting>>
          ELSE IF HasRoom
          THEN /\ queue' = Append(Retained, [c |-> c, g |-> tableGen])
               /\ held' = [held EXCEPT ![s] = @ + 1]
               /\ waiting' = waiting \cup {c}
               /\ conn' = [conn EXCEPT ![c] = "waiting"]
               /\ room' = [Turned(popped, c) EXCEPT !.laneDue = TRUE]
               /\ UNCHANGED <<cpc, late, outcomes>>
          ELSE /\ queue' = Retained
               /\ cpc' = room.after
               /\ room' = [room EXCEPT !.after = "none", !.skipped = 0,
                                       !.awaited = (room.taking # 0)]
               /\ UNCHANGED <<conn, late, outcomes, held, waiting>>
    /\ hist' = [hist EXCEPT
                   !.promoted = @ \/ (cpc' = cpc /\ held' # held),
                   !.busyCancelled = @ \/ (cpc' # cpc /\ \E i \in 1..Len(queue') :
                                                             queue'[i].c \in cancel),
                   !.liveEvicted = @ \/ (queue' # queue /\ EvictsLive(Retained))]
    /\ PromoteUnchanged

\* The loop ends: nothing waits, or every source that has a CONNECT waiting
\* is at its bound.
PromoteDone ==
    /\ cpc = "promote" /\ LoopOver
    /\ cpc' = room.after
    /\ room' = [room EXCEPT !.after = "none", !.skipped = 0]
    /\ UNCHANGED <<hist, conn, late, outcomes, queue, held, waiting>>
    /\ PromoteUnchanged

\* The CONNECTs of one source are taken in the order of their numbers: they
\* are interchangeable until their take.
NextOfItsSource(c) ==
    \A d \in Conns : d < c /\ Src(d) = Src(c) => conn[d] # "sent"

\* A CONNECT to check is taken while others wait for a place: they are
\* promoted first (`Runtime::wait_for_credentials`).
TakeBegin(c) ==
    /\ cpc = "conns" /\ conn[c] = "sent" /\ NextOfItsSource(c)
    /\ filePresent /\ AnyDeferred /\ room.taking = 0
    /\ taken' = [taken EXCEPT ![c] = clock]
    /\ waitedTick' = waitedTick \ {c}
    /\ cpc' = "promote"
    /\ room' = [Loop(room, "conns") EXCEPT !.taking = c]
    /\ UNCHANGED <<hist, clock, passNow, conn, waiting, cancel, held, queue,
                   wk, lane, batch, pending, sleeping, eventfd, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late>>

\* `AuthState::admit`, in the code's order of tests.
Admission(s) ==
    IF held[s] >= PerSource THEN "source"
    ELSE IF ~PoolStarts THEN "unavailable"
    ELSE IF HasRoom THEN "ok"
    ELSE IF InPoolCount > 0 THEN "full" ELSE "unavailable"

\* `admit_connect`, `wait_for_credentials` (`take_connect` reads the clock
\* afresh), `AuthState::submit`, in the code's order of tests: no file;
\* behind the CONNECTs that wait already (its source's own, or, when the
\* loop just run stopped at a full pool, any); the source at its bound; the
\* pool; else a place in the waiting room, or busy.
Take(c) ==
    /\ cpc = "conns" /\ conn[c] = "sent" /\ NextOfItsSource(c)
    /\ room.taking = c \/ (room.taking = 0 /\ (~AnyDeferred \/ ~filePresent))
    /\ taken' = [taken EXCEPT ![c] = IF room.taking = c THEN @ ELSE clock]
    /\ waitedTick' = waitedTick \ {c}
    /\ LET s == Src(c)
           behind == room.by[s] # <<>> \/ room.awaited
           admission == IF behind THEN "behind" ELSE Admission(s)
           submits == filePresent /\ admission \in {"ok", "full"}
           defers == \/ admission \in {"behind", "source", "full"}
                     \/ Mutation = "DeferWithoutInPool" /\ admission = "unavailable"
           rm == [room EXCEPT !.taking = 0, !.awaited = FALSE]
       IN
       /\ queue' = IF ~submits THEN queue
                   ELSE IF admission = "ok"
                   THEN Append(Retained, [c |-> c, g |-> tableGen])
                   ELSE Retained
       /\ IF ~filePresent
          THEN /\ conn' = [conn EXCEPT ![c] = "nocheck"]
               /\ room' = rm
               /\ UNCHANGED <<waiting, held, outcomes, insertOwed>>
          ELSE IF admission = "ok"
          THEN /\ held' = [held EXCEPT ![s] = @ + 1]
               /\ conn' = [conn EXCEPT ![c] = "waiting"]
               /\ IF Mutation = "InsertLate"
                  THEN /\ insertOwed' = insertOwed \cup {[c |-> c, aged |-> FALSE]}
                       /\ UNCHANGED waiting
                  ELSE waiting' = waiting \cup {c} /\ UNCHANGED insertOwed
               /\ room' = [Turned(rm, c) EXCEPT
                              !.laneDue = @ \/ Mutation # "InsertLate"]
               /\ UNCHANGED outcomes
          ELSE IF ~defers
          THEN /\ conn' = [conn EXCEPT ![c] = "busyPool"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ room' = rm
               /\ UNCHANGED <<waiting, held, insertOwed>>
          ELSE IF Len(room.by[s]) >= PerSourceWait \/ TotalDeferred >= MaxDeferred
          THEN /\ conn' = [conn EXCEPT ![c] =
                              IF Len(room.by[s]) >= PerSourceWait
                              THEN "busySourceWait" ELSE "busyGlobalWait"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ room' = rm
               /\ UNCHANGED <<waiting, held, insertOwed>>
          ELSE /\ conn' = [conn EXCEPT ![c] = "deferred"]
               /\ room' = [rm EXCEPT
                              !.by[s] = Append(@, c),
                              !.rr = IF room.by[s] = <<>> THEN Append(@, s) ELSE @]
               /\ held' = IF Mutation = "CountDeferredInHeld"
                          THEN [held EXCEPT ![s] = @ + 1] ELSE held
               /\ UNCHANGED <<waiting, outcomes, insertOwed>>
       /\ hist' = [hist EXCEPT
                      !.lockout = @ \/ (/\ conn'[c] = "busyGlobalWait"
                                      /\ \E t \in Sources \ {s} : \A d \in Conns :
                                            conn[d] \in {"waiting", "deferred"} => Src(d) = t),
                      !.busyCancelled = @ \/ (submits /\ ~HasRoom /\ HoldsCancelled),
                      !.liveEvicted = @ \/ (submits /\ EvictsLive(Retained))]
    /\ UNCHANGED <<clock, passNow, cancel, wk, lane, batch, pending,
                   sleeping, eventfd, cpc, tableGen, filePresent, sighup,
                   reloads, stopped, laneOpen, staleUse, owed, retried,
                   takenVerdict, late>>

\* The client closes while its CONNECT waits (`AuthState::forget`).
Forget(c) ==
    /\ Closes /\ cpc = "conns" /\ room.taking = 0
    /\ conn[c] \in {"waiting", "deferred"} /\ ~Due(c)
    /\ conn' = [conn EXCEPT ![c] = "closed"]
    /\ LetGo(c, TRUE)
    /\ waiting' = waiting \ {c}
    /\ held' = IF c \in waiting THEN Release(held, Src(c)) ELSE held
    /\ UNCHANGED <<hist, clock, passNow, taken, waitedTick, queue, wk, lane,
                   batch, pending, sleeping, eventfd, cpc, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late>>

\* InsertLate only: the entry of `waiting`, and the lane due with it, in the
\* pass after its job's, after that pass's gate and before it ends (ConnsDone waits for
\* it): the reorder alone, not an entry never inserted.
InsertWaiting(c) ==
    /\ cpc = "conns" /\ [c |-> c, aged |-> TRUE] \in insertOwed
    /\ insertOwed' = insertOwed \ {[c |-> c, aged |-> TRUE]}
    /\ waiting' = waiting \cup {c}
    /\ room' = [room EXCEPT !.laneDue = TRUE]
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, cancel, held,
                   queue, wk, lane, batch, pending, sleeping, eventfd, cpc,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, retried, takenVerdict, late>>

\* UseAfterReload only: a decision kept by the drain used after the
\* reload of the same pass.
UseDecision(d) ==
    /\ cpc = "conns" /\ d \in owed
    /\ owed' = owed \ {d}
    /\ conn' = [conn EXCEPT ![d[1]] = "decided"]
    /\ outcomes' = [outcomes EXCEPT ![d[1]] = @ + 1]
    /\ staleUse' = (staleUse \/ d[2] # tableGen)
    /\ UNCHANGED <<room, hist, clock, passNow, taken, waitedTick, waiting, cancel, held,
                   queue, wk, lane, batch, pending, sleeping, eventfd, cpc,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   insertOwed, retried, takenVerdict, late>>

\* The pass ends once every published CONNECT is taken, every CONNECT due
\* is closed and every kept decision used, and after a last promotion loop
\* when a place was given back since the one before.
ConnsDone ==
    /\ cpc = "conns" /\ room.taking = 0
    /\ \A c \in Conns : conn[c] # "sent"
    /\ Mutation = "DrainBeforeExpiry" => \A c \in Conns : ~Due(c)
    /\ owed = {}
    /\ \A e \in insertOwed : ~e.aged
    /\ insertOwed' = {[c |-> e.c, aged |-> TRUE] : e \in insertOwed}
    /\ IF room.needed /\ AnyDeferred
       THEN cpc' = "promote" /\ room' = Loop(room, "end")
       ELSE cpc' = "end" /\ room' = [room EXCEPT !.needed = FALSE]
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, pending, sleeping, eventfd,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, retried,
                   takenVerdict, late>>

(***************************************************************************)
(* The sleep, in both serving modes.                                       *)
(***************************************************************************)

SleepUnchanged ==
    UNCHANGED <<room, hist, clock, conn, taken, waitedTick, waiting, cancel, held, queue,
                wk, lane, batch, tableGen, filePresent, sighup, reloads,
                stopped, laneOpen, outcomes, staleUse, owed, insertOwed,
                retried, takenVerdict, late>>

\* Threaded: `served_end` consumes a signal raised during the pass and
\* passes again. Single owner: the step ends (`OwnerStepEnd::Wait`).
EndPass ==
    /\ cpc = "end"
    /\ IF Mode = "threaded"
       THEN IF pending
            THEN pending' = FALSE /\ BeginPass
            ELSE cpc' = "wait" /\ UNCHANGED <<pending, passNow>>
       ELSE cpc' = "sleep" /\ UNCHANGED <<pending, passNow>>
    /\ UNCHANGED <<sleeping, eventfd>>
    /\ SleepUnchanged

\* Threaded: `Wake::wait_until`: `pending.swap(false)` under the lock; the
\* time left read before it blocks (the bound reached: no block); block,
\* releasing the lock.
Wait ==
    /\ cpc = "wait"
    /\ IF pending
       THEN pending' = FALSE /\ BeginPass
       ELSE IF AnyFires
       THEN BeginPass /\ UNCHANGED pending
       ELSE cpc' = "blocked" /\ UNCHANGED <<pending, passNow>>
    /\ UNCHANGED <<sleeping, eventfd>>
    /\ SleepUnchanged

\* Single owner: `Shared::sleep` stores `sleeping` (SeqCst) ...
OwnerSleep ==
    /\ cpc = "sleep"
    /\ sleeping' = TRUE
    /\ cpc' = "check"
    /\ UNCHANGED <<passNow, pending, eventfd>>
    /\ SleepUnchanged

\* ... then reads `pending` (`also`, SeqCst): set, the poll does not block;
\* the eventfd readable or the bound reached, `epoll_wait` returns at once.
OwnerCheck ==
    /\ cpc = "check"
    /\ cpc' = IF pending \/ eventfd \/ AnyFires THEN "polled" ELSE "blocked"
    /\ UNCHANGED <<passNow, pending, sleeping, eventfd>>
    /\ SleepUnchanged

\* Single owner: the eventfd ends a blocked `epoll_wait`.
OwnerWoken ==
    /\ cpc = "blocked" /\ Mode = "single" /\ eventfd
    /\ cpc' = "polled"
    /\ UNCHANGED <<passNow, pending, sleeping, eventfd>>
    /\ SleepUnchanged

\* Single owner, after the poll: `sleeping` cleared, the eventfd read,
\* `take_pending` (`inline_wait`); the pass follows.
OwnerPolled ==
    /\ cpc = "polled"
    /\ sleeping' = FALSE /\ eventfd' = FALSE /\ pending' = FALSE
    /\ BeginPass
    /\ SleepUnchanged

\* The bound of the wait: the earliest CONNECT deadline of a check
\* pending.
TimerFire ==
    /\ cpc = "blocked" /\ AnyFires
    /\ IF Mode = "threaded"
       THEN BeginPass
       ELSE cpc' = "polled" /\ UNCHANGED passNow
    /\ UNCHANGED <<pending, sleeping, eventfd>>
    /\ SleepUnchanged

(***************************************************************************)
(* The stop: the state that holds the pool and the lane is dropped.        *)
(***************************************************************************)

StopUnchanged ==
    UNCHANGED <<room, hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                held, wk, lane, batch, pending, sleeping, eventfd, tableGen,
                filePresent, sighup, reloads, outcomes, staleUse, owed,
                insertOwed, retried, takenVerdict, late>>

\* The broker stops after a pass instead of sleeping (not forced: no
\* fairness).
Shutdown ==
    /\ StopPool /\ cpc = "end"
    /\ cpc' = IF Mutation = "PoolDroppedFirst" THEN "stopPool" ELSE "dropLane"
    /\ UNCHANGED <<queue, stopped, laneOpen>>
    /\ StopUnchanged

\* The lane's receiver dropped: a sender waiting on it gets an error.
DropLane ==
    /\ cpc = "dropLane"
    /\ laneOpen' = FALSE
    /\ cpc' = IF Mutation = "PoolDroppedFirst" THEN "gone" ELSE "stopPool"
    /\ UNCHANGED <<queue, stopped>>
    /\ StopUnchanged

\* `Pool::stop`: `stopped` set and the queue cleared under the lock, every
\* worker woken.
PoolStop ==
    /\ cpc = "stopPool"
    /\ stopped' = TRUE /\ queue' = <<>>
    /\ cpc' = "join"
    /\ UNCHANGED laneOpen
    /\ StopUnchanged

\* `Pool::stop`: `handle.join()` of every worker.
Join ==
    /\ cpc = "join" /\ \A w \in Workers : wk[w].st = "exit"
    /\ cpc' = IF Mutation = "PoolDroppedFirst" THEN "dropLane" ELSE "gone"
    /\ UNCHANGED <<queue, stopped, laneOpen>>
    /\ StopUnchanged

(***************************************************************************)
(* The end of a run.                                                       *)
(***************************************************************************)

\* Either the broker has stopped and every worker returned, or: no CONNECT
\* left to take or waiting, no job left, every worker idle, no reload asked,
\* the coordinator asleep with no signal and the clock stopped. Any other
\* state without a step is a deadlock TLC reports: a worker left waiting on
\* a full lane that nothing will read among them.
Terminal ==
    \/ /\ cpc = "gone" /\ \A w \in Workers : wk[w].st = "exit"
    \/ /\ clock = MaxClock
       /\ \A c \in Conns : conn[c] \notin {"sent", "waiting", "deferred"}
       /\ queue = <<>> /\ \A w \in Workers : wk[w] = Idle
       /\ sighup = "none" /\ ~pending /\ ~eventfd
       /\ cpc = "blocked"

Quiescent == Terminal /\ UNCHANGED vars

Next ==
    \/ \E c \in Conns : Arrive(c)
    \/ \E keep \in BOOLEAN : Sighup(keep)
    \/ Tick
    \/ \E w \in Workers : WorkerPop(w)
    \/ \E w \in Workers : WorkerCheck(w)
    \/ \E w \in Workers : WorkerHash(w)
    \/ \E w \in Workers : WorkerPush(w)
    \/ \E w \in Workers : WorkerPushFail(w)
    \/ \E w \in Workers : WorkerSwap(w)
    \/ \E w \in Workers : WorkerNotify(w)
    \/ \E w \in Workers : WorkerExit(w)
    \/ ExpireDone
    \/ DrainGate
    \/ ReadVerdict
    \/ ReadDone
    \/ Settle
    \/ SettleDone
    \/ Reload
    \/ Promote
    \/ PromoteDone
    \/ \E c \in Conns : TakeBegin(c)
    \/ \E c \in Conns : Take(c)
    \/ \E c \in Conns : Expire(c)
    \/ \E c \in Conns : Forget(c)
    \/ \E c \in Conns : InsertWaiting(c)
    \/ \E c \in Conns, g \in Gens : UseDecision(<<c, g>>)
    \/ ConnsDone
    \/ EndPass
    \/ Wait
    \/ OwnerSleep
    \/ OwnerCheck
    \/ OwnerWoken
    \/ OwnerPolled
    \/ TimerFire
    \/ Shutdown
    \/ DropLane
    \/ PoolStop
    \/ Join
    \/ Quiescent

Spec == Init /\ [][Next]_vars

WorkerStep(w) ==
    \/ WorkerPop(w) \/ WorkerCheck(w) \/ WorkerHash(w) \/ WorkerPush(w)
    \/ WorkerPushFail(w) \/ WorkerSwap(w) \/ WorkerNotify(w) \/ WorkerExit(w)

CoordinatorStep ==
    \/ ExpireDone \/ DrainGate \/ ReadVerdict \/ ReadDone \/ Settle \/ SettleDone \/ Reload
    \/ Promote \/ PromoteDone
    \/ \E c \in Conns : TakeBegin(c) \/ Take(c) \/ Expire(c)
    \/ \E c \in Conns, g \in Gens : UseDecision(<<c, g>>)
    \/ \E c \in Conns : InsertWaiting(c)
    \/ ConnsDone \/ EndPass \/ Wait
    \/ OwnerSleep \/ OwnerCheck \/ OwnerWoken \/ OwnerPolled
    \/ DropLane \/ PoolStop \/ Join

\* A quiet system: a thread with a step takes it, the wait's bound fires
\* and time passes. Nothing is assumed of new CONNECTs, SIGHUPs or a stop.
\* A worker's fairness holds only while its thread is scheduled.
FairSpec ==
    /\ Spec
    /\ \A w \in Workers : WF_vars(WorkerStep(w))
    /\ WF_vars(CoordinatorStep)
    /\ WF_vars(TimerFire)
    /\ WF_vars(Tick)

\* The same, without assuming that time passes: what must happen without
\* any deadline's help.
FairNoTime ==
    /\ Spec
    /\ \A w \in Workers : WF_vars(WorkerStep(w))
    /\ WF_vars(CoordinatorStep)
    /\ WF_vars(TimerFire)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

Verdict == [c : Conns, g : Gens]

TypeOK ==
    /\ clock \in 0..MaxClock /\ passNow \in 0..MaxClock /\ passNow <= clock
    /\ conn \in [Conns -> States]
    /\ taken \in [Conns -> 0..MaxClock]
    /\ waitedTick \subseteq Conns
    /\ waiting \subseteq Conns /\ cancel \subseteq Conns
    /\ held \in [Sources -> 0..NumConns]
    /\ queue \in Seq(Verdict) /\ Len(queue) <= Depth
    /\ wk \in [Workers -> [st : WorkerSteps, c : 0..NumConns, g : 0..MaxGen]]
    /\ lane \in Seq(Verdict) /\ Len(lane) <= LaneCap /\ batch \in Seq(Verdict)
    /\ pending \in BOOLEAN /\ sleeping \in BOOLEAN /\ eventfd \in BOOLEAN
    /\ cpc \in {"expire", "drain", "read", "settle", "reload", "promote",
                "conns", "end", "wait", "blocked", "sleep", "check",
                "polled"} \cup StopPhases
    /\ tableGen \in Gens /\ filePresent \in BOOLEAN
    /\ sighup \in {"none", "keep", "drop"} /\ reloads \in 0..MaxReloads
    /\ stopped \in BOOLEAN /\ laneOpen \in BOOLEAN
    /\ outcomes \in [Conns -> Nat]
    /\ staleUse \in BOOLEAN /\ retried \in BOOLEAN
    /\ takenVerdict \in [Conns -> 0..MaxGen]
    /\ late \in BOOLEAN
    /\ room \in [by : [Sources -> Seq(Conns)], rr : Seq(Sources),
                 needed : BOOLEAN,
                 after : {"none", "drain", "reload", "conns", "end"},
                 skipped : 0..NumSources, taking : 0..NumConns,
                 awaited : BOOLEAN, passed : [Sources -> SUBSET Sources],
                 unfair : BOOLEAN, laneDue : BOOLEAN]
    /\ insertOwed \subseteq [c : Conns, aged : BOOLEAN]
    /\ hist \in [onLane : SUBSET Conns, onTime : SUBSET Conns,
                 admitted : BOOLEAN, busyCancelled : BOOLEAN,
                 liveEvicted : BOOLEAN, contended : BOOLEAN,
                 retryDeferred : BOOLEAN,
                 promoted : BOOLEAN, lockout : BOOLEAN]

\* At most PerSource checks in the pool per source.
PerSourceBound == \A s \in Sources : held[s] <= PerSource

\* SourceCounts holds exactly the checks each source has in the pool: a
\* CONNECT waiting for a place holds none.
SourceCountMatchesInPool ==
    \A s \in Sources : held[s] = Cardinality({c \in waiting : Src(c) = s})

\* The waiting room is exact: a CONNECT waits for a place exactly when it is
\* once in its source's queue, and nothing of it is in the pool; the
\* rotation holds, once, exactly the sources whose queue is not empty.
Times(seq, x) == Cardinality({i \in 1..Len(seq) : seq[i] = x})
DeferredCountsExact ==
    /\ \A c \in Conns, s \in Sources :
          Times(room.by[s], c)
              = (IF conn[c] = "deferred" /\ Src(c) = s THEN 1 ELSE 0)
    /\ \A s \in Sources :
          Times(room.rr, s) = (IF room.by[s] = <<>> THEN 0 ELSE 1)
    /\ \A c \in waiting : conn[c] = "waiting"

\* The waiting room is bounded. A retry that finds the pool full waits
\* again whatever the bounds: it adds at most the places its source, and
\* the pool, had.
DeferredBounds ==
    IF hist.retryDeferred
    THEN /\ \A s \in Sources : Len(room.by[s]) <= PerSourceWait + PerSource
         /\ TotalDeferred <= MaxDeferred + NumSources * PerSource
    ELSE /\ \A s \in Sources : Len(room.by[s]) <= PerSourceWait
         /\ TotalDeferred <= MaxDeferred

\* A CONNECT waits for a place only while a check in the pool will end its
\* wait, or a promotion loop runs or is owed before the coordinator sleeps.
SleepSteps == {"end", "wait", "blocked", "sleep", "check", "polled", "drain"}
DeferredNeedsInPool ==
    (AnyDeferred /\ cpc \notin StopPhases) =>
        \/ InPoolCount > 0
        \/ cpc = "promote"
        \/ room.needed /\ cpc \notin SleepSteps

\* The CONNECTs of one source wait in the order of their takes.
FifoWithinSource ==
    \A s \in Sources : \A i, j \in 1..Len(room.by[s]) :
        i < j => room.by[s][i] < room.by[s][j]

\* No source gets two turns while another that waits below its bound gets
\* none; the turns are those of CONNECTs that had no place in the pool yet.
RoundRobinFairness == ~room.unfair

\* Once a reload has removed the file, no CONNECT waits for a check past
\* the promotion loop that follows it.
NoDeferredWithoutFile ==
    (~filePresent /\ cpc \notin {"promote"} \cup StopPhases) => ~AnyDeferred

\* A CONNECT is refused for a full waiting room only when the checks in the
\* pool and the CONNECTs that wait are not all of one other source.
NoLockoutByOneSource == ~hist.lockout

\* The pool under load: every worker holds a job and the queue holds at
\* least Depth - 1 (a retry answered busy finds it full; a retry decided
\* without a hash cannot: once the reload removed the file no check is
\* queued, and before the verdict that is retried was pushed the pool held
\* at most Depth + NumWorkers jobs, that verdict's own included).
Loaded ==
    /\ Len(queue) >= Depth - 1
    /\ \A w \in Workers : wk[w].st \in {"popped", "hash", "push"}

\* The same, judged while the pool is under load: a check whose retry
\* fails while other sources hold every worker and fill the queue.
SourceCountsUnderLoad == Loaded => SourceCountMatchesInPool

\* The same with the queue full and every worker held: the load at which
\* a retry is answered busy.
SourceCountsUnderFullLoad ==
    (Loaded /\ Len(queue) = Depth) => SourceCountMatchesInPool

\* A search constraint of the two leak configurations, not a step: TLC
\* explores only the runs in which the checks of the other connections stay
\* pending and only connection 1's verdict reaches the lane. It narrows the
\* search to the load the counterexample needs; a violation found is one of
\* the full specification.
LoadPath ==
    /\ \A c \in Conns \ {1} : conn[c] \in {"absent", "sent", "waiting"}
    /\ \A i \in 1..Len(lane) : lane[i].c = 1
    /\ \A i \in 1..Len(batch) : batch[i].c = 1

\* A CONNECT is answered busy for a full queue only when every job queued
\* is of a live connection: `Pool::submit` removes the jobs of gone
\* connections before it refuses, at the submission and at a retry.
NoBusyBesideCancelled == ~hist.busyCancelled

\* The removal at depth takes only jobs of gone connections: no live
\* queued job is removed by a submission's or a retry's eviction.
NoLiveEviction == ~hist.liveEvicted

\* No CONNECT is decided on a verdict computed under a table that is no
\* longer in force when the decision is used.
NoStaleTableDecision == ~staleUse

\* No CONNECT is decided in a pass whose clock is past its deadline.
NoLateDecision == ~late

\* Never two outcomes.
NeverTwoOutcomes == \A c \in Conns : outcomes[c] <= 1

\* What carries a CONNECT's check towards its outcome: its job queued or
\* held by a worker (dequeued, hashed, or its verdict not pushed yet), its
\* verdict on the lane or read by settle.
Carriers(c) ==
    Cardinality({i \in 1..Len(queue) : queue[i].c = c})
    + Cardinality({w \in Workers : wk[w].c = c})
    + Cardinality({i \in 1..Len(lane) : lane[i].c = c})
    + Cardinality({i \in 1..Len(batch) : batch[i].c = c})

\* Never none: before the stop, a waiting CONNECT has exactly one thing on
\* its way to its outcome, or none because its job was dropped as late, and
\* then its deadline, which closes it, has been reached by the job's.
NeverNoOutcome ==
    cpc \notin StopPhases =>
        \A c \in Conns : conn[c] = "waiting" =>
            \/ Carriers(c) = 1
            \/ Carriers(c) = 0 /\ Late(c)

\* A verdict of a waiting CONNECT on the lane while the coordinator is
\* blocked has a signal on its way: a worker about to set `pending`, or
\* one notifying, or the eventfd written. Otherwise the verdict waits for
\* the wait's bound: a lost wake-up.
VerdictReady(c) ==
    conn[c] = "waiting" /\ \E i \in 1..Len(lane) : lane[i].c = c
SignalOnItsWay ==
    \/ eventfd
    \/ \E w \in Workers : wk[w].st = "notify"
    \/ ~pending /\ \E w \in Workers : wk[w].st = "wake"
NoLostWakeup ==
    (cpc = "blocked" /\ \E c \in Conns : VerdictReady(c)) => SignalOnItsWay

(***************************************************************************)
(* Progress.                                                               *)
(***************************************************************************)

\* Under FairSpec: every check submitted ends (decided, decided without a
\* hash, busy, or closed by its budget) with no outside event.
QuietAuthProgress ==
    \A c \in Conns :
        (conn[c] \in {"waiting", "deferred"}) ~> (conn[c] \in Outcomes)

\* Under FairNoTime with FreezeBeforeExpiry: a CONNECT that waits for a place
\* gets it, or an outcome, without any deadline's help.
DeferredPromoted ==
    \A c \in Conns : (conn[c] = "deferred") ~> (conn[c] # "deferred")

\* Under FairNoTime with FreezeBeforeExpiry: every verdict of job <<c, g>>
\* on the lane while its CONNECT waits is received by settle. Neither the
\* CONNECT's expiry nor a verdict left on the lane discharges it: time
\* stops before the job's deadline, and only settle writes takenVerdict.
VerdictInLane(c, g) == \E i \in 1..Len(lane) : lane[i].c = c /\ lane[i].g = g
VerdictReceived ==
    \A c \in Conns, g \in Gens :
        (conn[c] = "waiting" /\ VerdictInLane(c, g)) ~> (takenVerdict[c] >= g)

(***************************************************************************)
(* Non-vacuity, each the negation of a state TLC must reach.               *)
(***************************************************************************)

\* A CONNECT waits for its check (QuietAuthProgress's antecedent).
NoWaitingWitness == ~\E c \in Conns : conn[c] = "waiting"

\* A verdict of a waiting CONNECT is on the lane (VerdictReceived's).
NoVerdictReadyWitness ==
    ~\E c \in Conns, g \in Gens : conn[c] = "waiting" /\ VerdictInLane(c, g)

\* A CONNECT waits for a place because its source is at its bound.
NoDeferredSourceWitness ==
    ~\E c \in Conns : conn[c] = "deferred" /\ held[Src(c)] >= PerSource

\* A CONNECT waits for a place, its source below its bound: the pool was
\* full.
NoDeferredFullWitness ==
    ~\E c \in Conns : /\ conn[c] = "deferred" /\ held[Src(c)] < PerSource
                      /\ cpc = "end"

\* A CONNECT that waited for a place is queued.
NoPromotedWitness == ~hist.promoted

\* A CONNECT reaches its budget while it waits for a place.
NoDeferredExpireWitness ==
    ~(cpc = "expire" /\ \E c \in Conns : conn[c] = "deferred" /\ Due(c))

\* A CONNECT waits for a place when a reload has just removed the file.
NoDeferredReloadHashlessWitness ==
    ~(cpc = "promote" /\ ~filePresent /\ AnyDeferred)

\* A retry finds the pool full: its CONNECT waits for a place again.
NoRetryDeferredWitness == ~hist.retryDeferred

\* Busy: its source's part of the waiting room is full.
NoBusySourceWaitWitness == ~\E c \in Conns : conn[c] = "busySourceWait"

\* Busy: the waiting room is full.
NoBusyGlobalWaitWitness == ~\E c \in Conns : conn[c] = "busyGlobalWait"

\* A verdict of a replaced table is queued again under the current one.
NoRetryWitness == ~retried

\* A CONNECT decided without a hash after a reload removed the file.
NoHashlessWitness == ~\E c \in Conns : conn[c] = "nohash"

\* A job dropped as late: its CONNECT waits with nothing on its way, for
\* its deadline.
NoLateDropWitness ==
    ~\E c \in Conns : conn[c] = "waiting" /\ Carriers(c) = 0

\* The gate leaves a verdict on the lane: nothing waits.
NoLingeringWitness ==
    ~(cpc = "blocked" /\ waiting = {} /\ lane # <<>>)

\* A CONNECT of a source is taken after another of the same source was
\* closed at its budget, and its check waits on the slot given back.
NoPostExpiryReuseWitness ==
    ~\E c, d \in Conns : /\ c < d /\ Src(c) = Src(d)
                         /\ conn[c] = "budget" /\ conn[d] = "waiting"

\* A CONNECT is published while another waits to be taken across a tick.
NoDelayedTakeWitness ==
    ~\E c, d \in Conns : /\ c # d
                         /\ conn[c] = "sent" /\ conn[d] = "sent"
                         /\ d \in waitedTick /\ c \notin waitedTick

\* A CONNECT closed at its budget while its verdict was on the lane,
\* recorded at the close: cancellation between publication and drain.
NoCancelAfterPushWitness == hist.onLane = {}

\* A retry under the current table is queued by removing the job of a gone
\* connection from a queue at depth.
NoRetainedRetryWitness == ~hist.admitted

\* A retry under the current table meets another CONNECT's job in the
\* queue: answered busy for a full queue, or queued behind it.
NoContendedRetryWitness == ~hist.contended

\* A CONNECT answered busy at its budget although its verdict was pushed
\* before its deadline: no pass read the lane in time.
NoOnTimeBudgetWitness == ~\E c \in hist.onTime : conn[c] = "budget"

\* A worker waits on a full lane.
NoFullLaneWitness ==
    ~\E w \in Workers : wk[w].st = "push" /\ Len(lane) = LaneCap

\* The broker stops while a worker waits on a full lane.
NoStopOnFullLaneWitness ==
    ~(/\ cpc \in {"dropLane", "stopPool", "join"} /\ laneOpen
      /\ \E w \in Workers : wk[w].st = "push" /\ Len(lane) = LaneCap)

=============================================================================
