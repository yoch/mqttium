------------------------------ MODULE MAuthPool ------------------------------
(***************************************************************************)
(* MAuthPool: the password check of a CONNECT, made off the coordinator's  *)
(* thread (crates/mqttiumd/src/auth/pool.rs, auth/gate.rs, runtime.rs).    *)
(*                                                                         *)
(* The coordinator takes a CONNECT whose listener has a password file and  *)
(* submits its check (`AuthState::submit`): one slot of its source         *)
(* (`SourceCounts::try_take`, at most PerSource), one job in the bounded   *)
(* queue (`Pool::submit`, refused Full at Depth once the jobs of gone      *)
(* connections are removed), then the entry of `AuthState::waiting`. A    *)
(* source at its bound or a full queue answers the CONNECT busy. The job   *)
(* carries the table generation and the CONNECT's deadline: the take plus  *)
(* the CONNECT budget (`Runtime::wait_for_credentials`); the take reads    *)
(* the clock afresh (`Runtime::take_connect`).                             *)
(*                                                                         *)
(* A worker (`work`) pops a job, then reads its cancel flag and the clock: *)
(* a job whose connection has gone or whose deadline has passed is dropped *)
(* unhashed, and NOTHING is sent for it. Otherwise it hashes; a cancel     *)
(* during or after the hash drops the verdict; else `ResultSender::send`   *)
(* pushes the verdict on the lane, waiting while the lane is full, and     *)
(* then wakes the coordinator (`Wake::wake`).                              *)
(*                                                                         *)
(* A coordinator pass (`Runtime::turn_at`) reads the clock once and runs,  *)
(* in this order: the drain of the verdicts, only when a CONNECT waits     *)
(* (`AuthState::has_waiting`): `AuthState::settle` reads the whole lane,   *)
(* discards a verdict whose connection no longer waits, sends again one    *)
(* from a table a reload replaced (`AuthState::retry`: decided without a   *)
(* hash when the reload removed the file, queued again under the current  *)
(* table, or busy), and decides the others; `Runtime::drain_auth_results` *)
(* uses each decision at once (`Runtime::connect`). Then the reload        *)
(* (`AuthState::install`). Then the connections: the CONNECTs published to *)
(* it are taken and submitted, and a CONNECT still waiting past its        *)
(* deadline, judged on the pass's clock, is answered busy and closed       *)
(* (`Runtime::peer_deadline_check`, `AuthState::expire`: cancel set, slot  *)
(* released). The pass then ends and the coordinator sleeps:               *)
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
    PerSource,    \* checks one source may have pending (PER_SOURCE)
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
              "PoolDroppedFirst", "KeepCancelledOnRetry"}

\* The production floors: `depth_for` keeps at least one job per worker,
\* and the lane holds MAX_DEPTH + WORKERS verdicts, MAX_DEPTH bounding the
\* depth.
ASSUME /\ NumConns \in Nat \ {0} /\ NumSources \in Nat \ {0}
       /\ NumWorkers \in Nat \ {0} /\ PerSource \in Nat \ {0}
       /\ Depth \in Nat /\ Depth >= NumWorkers
       /\ LaneCap \in Nat /\ LaneCap >= Depth + NumWorkers
       /\ Span \in Nat \ {0}
       /\ MaxClock \in Nat /\ (MaxClock = 0 \/ MaxClock >= Span + 1)
       /\ MaxReloads \in Nat
       /\ FreezeBeforeExpiry \in BOOLEAN /\ StopPool \in BOOLEAN
       /\ Mode \in {"threaded", "single"}
       /\ Mutation \in Mutations

Conns == 1..NumConns
Sources == 1..NumSources
Workers == 1..NumWorkers
Src(c) == ((c - 1) % NumSources) + 1
MaxGen == MaxReloads + 1
Gens == 1..MaxGen

\* What a CONNECT became. "sent": published to the coordinator, not taken;
\* "nocheck": taken while its listener had no file (decided without a
\* check); the rest are the outcomes of a check: decided on its verdict,
\* decided without a hash by a retry, busy because its source was at its
\* bound, because the queue was full at the submission, because it was
\* full at a retry, or answered busy and closed at its budget.
States == {"absent", "sent", "nocheck", "waiting", "decided", "nohash",
           "busySource", "busyFull", "busyRetry", "budget"}
Outcomes == {"decided", "nohash", "busySource", "busyFull", "busyRetry",
             "budget"}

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
    waiting,    \* AuthState::waiting (its keys)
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
    late,       \* history: "none", "late" (a check decided in a pass past
                \* its deadline), "timer" (so, in a pass the bound began)
    timerPass,  \* the pass in progress was begun by the wait's bound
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

vars == <<clock, passNow, conn, taken, waitedTick, waiting, cancel, held,
          queue, wk, lane, batch, pending, sleeping, eventfd, cpc, tableGen,
          filePresent, sighup, reloads, stopped, laneOpen, outcomes,
          staleUse, owed, insertOwed, retried, takenVerdict, late,
          timerPass, hist>>

Init ==
    /\ clock = 0 /\ passNow = 0
    /\ conn = [c \in Conns |-> "absent"]
    /\ taken = [c \in Conns |-> 0]
    /\ waitedTick = {}
    /\ waiting = {} /\ cancel = {}
    /\ held = [s \in Sources |-> 0]
    /\ queue = <<>> /\ wk = [w \in Workers |-> Idle]
    /\ lane = <<>> /\ batch = <<>>
    /\ pending = FALSE /\ sleeping = FALSE /\ eventfd = FALSE
    /\ cpc = "drain"
    /\ tableGen = 1 /\ filePresent = TRUE
    /\ sighup = "none" /\ reloads = 0
    /\ stopped = FALSE /\ laneOpen = TRUE
    /\ outcomes = [c \in Conns |-> 0]
    /\ staleUse = FALSE /\ owed = {} /\ insertOwed = {}
    /\ retried = FALSE
    /\ takenVerdict = [c \in Conns |-> 0]
    /\ late = "none" /\ timerPass = FALSE
    /\ hist = [onLane |-> {}, onTime |-> {}, admitted |-> FALSE,
               busyCancelled |-> FALSE, liveEvicted |-> FALSE,
               contended |-> FALSE]

Deadline(c) == taken[c] + Span          \* Job::deadline
Late(c) == clock >= Deadline(c)          \* the worker's own reading
\* The pass closes a CONNECT whose deadline its clock has passed.
Due(c) == conn[c] = "waiting" /\ passNow >= Deadline(c) + 1
\* The wait's bound: the earliest CONNECT deadline of a check pending,
\* against the live clock. LateDropNoBudget leaves it out of the wait.
Fires(c) == /\ conn[c] = "waiting"
            /\ clock >= Deadline(c) + 1
            /\ Mutation # "LateDropNoBudget"
AnyFires == \E c \in Conns : Fires(c)

Release(h, s) == [h EXCEPT ![s] = IF @ > 0 THEN @ - 1 ELSE 0]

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
LateAfter(c) ==
    IF passNow >= Deadline(c) + 1
    THEN IF timerPass \/ late = "timer" THEN "timer" ELSE "late"
    ELSE late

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

\* A pass begins: its clock is read once.
BeginPass(byTimer) == passNow' = clock /\ timerPass' = byTimer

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
    /\ UNCHANGED <<hist, clock, passNow, taken, waitedTick, waiting, cancel, held,
                   queue, wk, lane, batch, sleeping, tableGen, filePresent,
                   sighup, reloads, stopped, laneOpen, outcomes, staleUse,
                   owed, insertOwed, retried, takenVerdict, late, timerPass>>

\* A SIGHUP whose file keeps the listener's password file or removes it
\* (`ReloadRequest::raise`, then the coordinator's Wake).
Sighup(keep) ==
    /\ sighup = "none" /\ reloads < MaxReloads
    /\ cpc \notin StopPhases
    /\ sighup' = IF keep THEN "keep" ELSE "drop"
    /\ reloads' = reloads + 1
    /\ SignalCoordinator
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, sleeping, tableGen,
                   filePresent, stopped, laneOpen, outcomes, staleUse, owed,
                   insertOwed, retried, takenVerdict, late, timerPass>>

\* Time passes, also while a published CONNECT is not taken yet (a pass
\* that takes long), within the horizon: a CONNECT taken after the tick
\* still has its deadline before the clock stops. FreezeBeforeExpiry (the
\* prompt configurations only) stops time before the job deadline of any
\* waiting CONNECT: what must happen without a deadline's help.
Tick ==
    /\ clock < MaxClock
    /\ \A c \in Conns : conn[c] = "sent" => clock + Span + 2 <= MaxClock
    /\ FreezeBeforeExpiry =>
          \A c \in Conns : conn[c] = "waiting" => clock + 1 < Deadline(c)
    /\ clock' = clock + 1
    /\ waitedTick' = waitedTick \cup {c \in Conns : conn[c] = "sent"}
    /\ UNCHANGED <<hist, passNow, conn, taken, waiting, cancel, held, queue, wk,
                   lane, batch, pending, sleeping, eventfd, cpc, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late,
                   timerPass>>

(***************************************************************************)
(* The workers (`auth::pool::work`, `ResultSender::send`).                 *)
(***************************************************************************)

ToIdle(w) == wk' = [wk EXCEPT ![w] = Idle]

WorkerUnchanged ==
    UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                held, batch, sleeping, cpc, tableGen, filePresent, sighup,
                reloads, stopped, laneOpen, outcomes, staleUse, owed,
                insertOwed, retried, takenVerdict, late, timerPass>>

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
    /\ UNCHANGED <<queue, pending, eventfd>>
    /\ UNCHANGED <<clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, batch, sleeping, cpc, tableGen, filePresent, sighup,
                   reloads, stopped, laneOpen, outcomes, staleUse, owed,
                   insertOwed, retried, takenVerdict, late, timerPass>>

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
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, lane, batch, pending, sleeping, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late,
                   timerPass>>

\* The loop's head finds the pool stopped: the thread returns.
WorkerExit(w) ==
    /\ wk[w].st = "idle" /\ stopped
    /\ wk' = [wk EXCEPT ![w].st = "exit"]
    /\ UNCHANGED <<queue, lane, pending, eventfd>>
    /\ WorkerUnchanged

(***************************************************************************)
(* The coordinator's pass.                                                 *)
(***************************************************************************)

\* `AuthState::has_waiting`, then `settle`. Without a waiting CONNECT the
\* lane is left as it is.
DrainGate ==
    /\ cpc = "drain"
    /\ IF waiting = {}
       THEN cpc' = "reload" /\ UNCHANGED <<lane, batch>>
       ELSE cpc' = "read" /\ UNCHANGED <<lane, batch>>
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, pending, sleeping, eventfd, tableGen,
                   filePresent, sighup, reloads, stopped, laneOpen, outcomes,
                   staleUse, owed, insertOwed, retried, takenVerdict, late,
                   timerPass>>

\* `settle`'s `try_next` loop reads one verdict at a time until the lane is
\* empty: a worker waiting on a full lane pushes as soon as a verdict is
\* read, and its verdict joins the same batch.
ReadVerdict ==
    /\ cpc = "read" /\ lane # <<>>
    /\ batch' = Append(batch, Head(lane))
    /\ lane' = Tail(lane)
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting,
                   cancel, held, queue, wk, pending, sleeping, eventfd, cpc,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, insertOwed, retried,
                   takenVerdict, late, timerPass>>

\* `try_next` finds the lane empty: the verdicts read are judged.
ReadDone ==
    /\ cpc = "read" /\ lane = <<>>
    /\ cpc' = "settle"
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting,
                   cancel, held, queue, wk, lane, batch, pending, sleeping,
                   eventfd, tableGen, filePresent, sighup, reloads, stopped,
                   laneOpen, outcomes, staleUse, owed, insertOwed, retried,
                   takenVerdict, late, timerPass>>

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
                 !.contended = @ \/ (retrying /\ \E i \in 1..Len(queue) : queue[i].c # c)]
       /\ IF c \notin waiting
          THEN \* The connection has gone since: discarded.
               UNCHANGED <<conn, waiting, held, queue, outcomes, staleUse,
                           owed, retried, takenVerdict, late>>
          ELSE
            /\ takenVerdict' = [takenVerdict EXCEPT ![c] = v.g]
            /\ IF stale
               THEN IF Mutation = "DiscardStaleVerdict"
                    THEN \* Defect: discarded as stale, the CONNECT waits.
                         UNCHANGED <<conn, waiting, held, queue, outcomes,
                                     staleUse, owed, retried, late>>
                    ELSE IF ~filePresent
                    THEN \* `retry`: decided without a hash.
                         /\ conn' = [conn EXCEPT ![c] = "nohash"]
                         /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
                         /\ waiting' = waiting \ {c}
                         /\ held' = IF Mutation = "LeakSourceOnRetryHashless"
                                    THEN held ELSE Release(held, Src(c))
                         /\ late' = LateAfter(c)
                         /\ UNCHANGED <<queue, staleUse, owed, retried>>
                    ELSE IF HasRoomAtRetry
                    THEN \* `retry`: queued again under the current table.
                         /\ queue' = Append(RetainedAtRetry,
                                            [c |-> c, g |-> tableGen])
                         /\ retried' = TRUE
                         /\ UNCHANGED <<conn, waiting, held, outcomes,
                                        staleUse, owed, late>>
                    ELSE \* `retry`: the queue is full, answered busy.
                         /\ queue' = RetainedAtRetry
                         /\ conn' = [conn EXCEPT ![c] = "busyRetry"]
                         /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
                         /\ waiting' = waiting \ {c}
                         /\ held' = IF Mutation = "LeakSourceOnRetryFull"
                                    THEN held ELSE Release(held, Src(c))
                         /\ UNCHANGED <<staleUse, owed, retried, late>>
               ELSE IF Mutation = "UseAfterReload"
               THEN \* Defect: decided now, used in a later step.
                    /\ waiting' = waiting \ {c}
                    /\ held' = Release(held, Src(c))
                    /\ owed' = owed \cup {<<c, v.g>>}
                    /\ UNCHANGED <<conn, queue, outcomes, staleUse, retried,
                                   late>>
               ELSE \* Decided, and used at once (`Runtime::connect`).
                    /\ conn' = [conn EXCEPT ![c] = "decided"]
                    /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
                    /\ staleUse' = (staleUse \/ v.g # tableGen)
                    /\ waiting' = waiting \ {c}
                    /\ held' = Release(held, Src(c))
                    /\ late' = LateAfter(c)
                    /\ UNCHANGED <<queue, owed, retried>>
    /\ UNCHANGED <<clock, passNow, taken, waitedTick, cancel, wk, lane,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, stopped, laneOpen, insertOwed, timerPass>>

SettleDone ==
    /\ cpc = "settle" /\ batch = <<>>
    /\ cpc' = "reload"
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, pending, sleeping, eventfd,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, insertOwed, retried,
                   takenVerdict, late, timerPass>>

\* `reload_if_asked`, `reload_begin`: `AuthState::install`.
Reload ==
    /\ cpc = "reload"
    /\ IF sighup # "none"
       THEN /\ tableGen' = tableGen + 1
            /\ filePresent' = (sighup = "keep")
            /\ sighup' = "none"
       ELSE UNCHANGED <<tableGen, filePresent, sighup>>
    /\ cpc' = "conns"
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, pending, sleeping, eventfd,
                   reloads, stopped, laneOpen, outcomes, staleUse, owed,
                   insertOwed, retried, takenVerdict, late, timerPass>>

\* `admit_connect`, `wait_for_credentials` (`take_connect` reads the clock
\* afresh), `AuthState::submit`, in the code's order of tests: no file;
\* the source at its bound; room in the queue; else Full.
Take(c) ==
    /\ cpc = "conns" /\ conn[c] = "sent"
    /\ taken' = [taken EXCEPT ![c] = clock]
    /\ waitedTick' = waitedTick \ {c}
    /\ hist' = [hist EXCEPT
                   !.busyCancelled = @ \/ (filePresent /\ held[Src(c)] < PerSource
                                           /\ ~HasRoom /\ HoldsCancelled),
                   !.liveEvicted = @ \/ (filePresent /\ held[Src(c)] < PerSource
                                         /\ EvictsLive(Retained))]
    /\ IF ~filePresent
       THEN /\ conn' = [conn EXCEPT ![c] = "nocheck"]
            /\ UNCHANGED <<waiting, held, queue, outcomes, insertOwed>>
       ELSE IF held[Src(c)] >= PerSource
       THEN \* `try_take` refused: busy.
            /\ conn' = [conn EXCEPT ![c] = "busySource"]
            /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
            /\ UNCHANGED <<waiting, held, queue, insertOwed>>
       ELSE IF HasRoom
       THEN /\ queue' = Append(Retained, [c |-> c, g |-> tableGen])
            /\ held' = [held EXCEPT ![Src(c)] = @ + 1]
            /\ conn' = [conn EXCEPT ![c] = "waiting"]
            /\ IF Mutation = "InsertLate"
               THEN /\ insertOwed' = insertOwed \cup {[c |-> c, aged |-> FALSE]}
                    /\ UNCHANGED waiting
               ELSE waiting' = waiting \cup {c} /\ UNCHANGED insertOwed
            /\ UNCHANGED outcomes
       ELSE \* `Pool::submit` refused Full: the slot is given back, busy.
            /\ queue' = Retained
            /\ conn' = [conn EXCEPT ![c] = "busyFull"]
            /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
            /\ UNCHANGED <<waiting, held, insertOwed>>
    /\ UNCHANGED <<clock, passNow, cancel, wk, lane, batch, pending,
                   sleeping, eventfd, cpc, tableGen, filePresent, sighup,
                   reloads, stopped, laneOpen, staleUse, owed, retried,
                   takenVerdict, late, timerPass>>

\* The CONNECT deadline judged on the pass's clock (`peer_deadline_check`,
\* `AuthState::expire`, the busy answer and the close).
Expire(c) ==
    /\ cpc = "conns" /\ Due(c)
    /\ conn' = [conn EXCEPT ![c] = "budget"]
    /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
    /\ cancel' = cancel \cup {c}
    /\ waiting' = waiting \ {c}
    /\ held' = IF c \in waiting \cup {e.c : e \in insertOwed}
               THEN Release(held, Src(c)) ELSE held
    /\ insertOwed' = {e \in insertOwed : e.c # c}
    /\ hist' = [hist EXCEPT !.onLane =
                   IF \E i \in 1..Len(lane) : lane[i].c = c THEN @ \cup {c} ELSE @]
    /\ UNCHANGED <<clock, passNow, taken, waitedTick, queue, wk, lane, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, stopped, laneOpen, staleUse, owed,
                   retried, takenVerdict, late, timerPass>>

\* InsertLate only: the entry of `waiting` inserted in the pass after its
\* job's, after that pass's gate and before it ends (ConnsDone waits for
\* it): the reorder alone, not an entry never inserted.
InsertWaiting(c) ==
    /\ cpc = "conns" /\ [c |-> c, aged |-> TRUE] \in insertOwed
    /\ insertOwed' = insertOwed \ {[c |-> c, aged |-> TRUE]}
    /\ waiting' = waiting \cup {c}
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, cancel, held,
                   queue, wk, lane, batch, pending, sleeping, eventfd, cpc,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, retried, takenVerdict, late,
                   timerPass>>

\* UseAfterReload only: a decision kept by the drain used after the
\* reload of the same pass.
UseDecision(d) ==
    /\ cpc = "conns" /\ d \in owed
    /\ owed' = owed \ {d}
    /\ conn' = [conn EXCEPT ![d[1]] = "decided"]
    /\ outcomes' = [outcomes EXCEPT ![d[1]] = @ + 1]
    /\ staleUse' = (staleUse \/ d[2] # tableGen)
    /\ UNCHANGED <<hist, clock, passNow, taken, waitedTick, waiting, cancel, held,
                   queue, wk, lane, batch, pending, sleeping, eventfd, cpc,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   insertOwed, retried, takenVerdict, late, timerPass>>

\* The pass ends once every published CONNECT is taken, every CONNECT due
\* is closed and every kept decision used.
ConnsDone ==
    /\ cpc = "conns"
    /\ \A c \in Conns : conn[c] # "sent" /\ ~Due(c)
    /\ owed = {}
    /\ \A e \in insertOwed : ~e.aged
    /\ insertOwed' = {[c |-> e.c, aged |-> TRUE] : e \in insertOwed}
    /\ cpc' = "end"
    /\ UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                   held, queue, wk, lane, batch, pending, sleeping, eventfd,
                   tableGen, filePresent, sighup, reloads, stopped, laneOpen,
                   outcomes, staleUse, owed, retried,
                   takenVerdict, late, timerPass>>

(***************************************************************************)
(* The sleep, in both serving modes.                                       *)
(***************************************************************************)

SleepUnchanged ==
    UNCHANGED <<hist, clock, conn, taken, waitedTick, waiting, cancel, held, queue,
                wk, lane, batch, tableGen, filePresent, sighup, reloads,
                stopped, laneOpen, outcomes, staleUse, owed, insertOwed,
                retried, takenVerdict, late>>

\* Threaded: `served_end` consumes a signal raised during the pass and
\* passes again. Single owner: the step ends (`OwnerStepEnd::Wait`).
EndPass ==
    /\ cpc = "end"
    /\ IF Mode = "threaded"
       THEN IF pending
            THEN pending' = FALSE /\ cpc' = "drain" /\ BeginPass(FALSE)
            ELSE cpc' = "wait" /\ UNCHANGED <<pending, passNow, timerPass>>
       ELSE cpc' = "sleep" /\ UNCHANGED <<pending, passNow, timerPass>>
    /\ UNCHANGED <<sleeping, eventfd>>
    /\ SleepUnchanged

\* Threaded: `Wake::wait_until`: `pending.swap(false)` under the lock; the
\* time left read before it blocks (the bound reached: no block); block,
\* releasing the lock.
Wait ==
    /\ cpc = "wait"
    /\ IF pending
       THEN pending' = FALSE /\ cpc' = "drain" /\ BeginPass(FALSE)
       ELSE IF AnyFires
       THEN cpc' = "drain" /\ BeginPass(TRUE) /\ UNCHANGED pending
       ELSE cpc' = "blocked" /\ UNCHANGED <<pending, passNow, timerPass>>
    /\ UNCHANGED <<sleeping, eventfd>>
    /\ SleepUnchanged

\* Single owner: `Shared::sleep` stores `sleeping` (SeqCst) ...
OwnerSleep ==
    /\ cpc = "sleep"
    /\ sleeping' = TRUE
    /\ cpc' = "check"
    /\ UNCHANGED <<passNow, pending, eventfd, timerPass>>
    /\ SleepUnchanged

\* ... then reads `pending` (`also`, SeqCst): set, the poll does not block;
\* the eventfd readable or the bound reached, `epoll_wait` returns at once.
OwnerCheck ==
    /\ cpc = "check"
    /\ cpc' = IF pending \/ eventfd \/ AnyFires THEN "polled" ELSE "blocked"
    /\ timerPass' = (~pending /\ ~eventfd /\ AnyFires)
    /\ UNCHANGED <<passNow, pending, sleeping, eventfd>>
    /\ SleepUnchanged

\* Single owner: the eventfd ends a blocked `epoll_wait`.
OwnerWoken ==
    /\ cpc = "blocked" /\ Mode = "single" /\ eventfd
    /\ cpc' = "polled"
    /\ timerPass' = FALSE
    /\ UNCHANGED <<passNow, pending, sleeping, eventfd>>
    /\ SleepUnchanged

\* Single owner, after the poll: `sleeping` cleared, the eventfd read,
\* `take_pending` (`inline_wait`); the pass follows.
OwnerPolled ==
    /\ cpc = "polled"
    /\ sleeping' = FALSE /\ eventfd' = FALSE /\ pending' = FALSE
    /\ cpc' = "drain"
    /\ passNow' = clock
    /\ UNCHANGED timerPass
    /\ SleepUnchanged

\* The bound of the wait: the earliest CONNECT deadline of a check
\* pending.
TimerFire ==
    /\ cpc = "blocked" /\ AnyFires
    /\ IF Mode = "threaded"
       THEN cpc' = "drain" /\ BeginPass(TRUE)
       ELSE cpc' = "polled" /\ timerPass' = TRUE /\ UNCHANGED passNow
    /\ UNCHANGED <<pending, sleeping, eventfd>>
    /\ SleepUnchanged

(***************************************************************************)
(* The stop: the state that holds the pool and the lane is dropped.        *)
(***************************************************************************)

StopUnchanged ==
    UNCHANGED <<hist, clock, passNow, conn, taken, waitedTick, waiting, cancel,
                held, wk, lane, batch, pending, sleeping, eventfd, tableGen,
                filePresent, sighup, reloads, outcomes, staleUse, owed,
                insertOwed, retried, takenVerdict, late, timerPass>>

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
\* left to take or waiting, no job of a waiting CONNECT, every worker idle
\* or waiting on a full lane of verdicts of gone connections (the gate
\* does not read the lane while nothing waits), no reload asked, the
\* coordinator asleep with no signal and the clock stopped. Any other
\* state without a step is a deadlock TLC reports.
Terminal ==
    \/ /\ cpc = "gone" /\ \A w \in Workers : wk[w].st = "exit"
    \/ /\ clock = MaxClock
       /\ \A c \in Conns : conn[c] \notin {"sent", "waiting"}
       /\ \A w \in Workers :
             \/ wk[w] = Idle /\ queue = <<>>
             \/ wk[w].st = "push" /\ Len(lane) = LaneCap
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
    \/ DrainGate
    \/ ReadVerdict
    \/ ReadDone
    \/ Settle
    \/ SettleDone
    \/ Reload
    \/ \E c \in Conns : Take(c)
    \/ \E c \in Conns : Expire(c)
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
    \/ DrainGate \/ ReadVerdict \/ ReadDone \/ Settle \/ SettleDone \/ Reload
    \/ \E c \in Conns : Take(c) \/ Expire(c)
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
    /\ cpc \in {"drain", "read", "settle", "reload", "conns", "end", "wait",
                "blocked", "sleep", "check", "polled"} \cup StopPhases
    /\ tableGen \in Gens /\ filePresent \in BOOLEAN
    /\ sighup \in {"none", "keep", "drop"} /\ reloads \in 0..MaxReloads
    /\ stopped \in BOOLEAN /\ laneOpen \in BOOLEAN
    /\ outcomes \in [Conns -> Nat]
    /\ staleUse \in BOOLEAN /\ retried \in BOOLEAN
    /\ takenVerdict \in [Conns -> 0..MaxGen]
    /\ late \in {"none", "late", "timer"} /\ timerPass \in BOOLEAN
    /\ insertOwed \subseteq [c : Conns, aged : BOOLEAN]
    /\ hist \in [onLane : SUBSET Conns, onTime : SUBSET Conns,
                 admitted : BOOLEAN, busyCancelled : BOOLEAN,
                 liveEvicted : BOOLEAN, contended : BOOLEAN]

\* At most PerSource checks pending per source.
PerSourceBound == \A s \in Sources : held[s] <= PerSource

\* SourceCounts holds exactly the checks waiting from each source.
SourceCountMatchesWaiting ==
    \A s \in Sources : held[s] = Cardinality({c \in waiting : Src(c) = s})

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
SourceCountsUnderLoad == Loaded => SourceCountMatchesWaiting

\* The same with the queue full and every worker held: the load at which
\* a retry is answered busy.
SourceCountsUnderFullLoad ==
    (Loaded /\ Len(queue) = Depth) => SourceCountMatchesWaiting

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
    \A c \in Conns : (conn[c] = "waiting") ~> (conn[c] \in Outcomes)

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

\* A source at its bound answered busy at the submission.
NoSourceRefusalWitness == ~\E c \in Conns : conn[c] = "busySource"

\* The queue full at the submission: busy.
NoSubmitFullWitness == ~\E c \in Conns : conn[c] = "busyFull"

\* A verdict of a replaced table is queued again under the current one.
NoRetryWitness == ~retried

\* A retry finds the queue full: busy.
NoRetryFullWitness == ~\E c \in Conns : conn[c] = "busyRetry"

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

\* A check decided in a pass whose clock is past its CONNECT deadline: the
\* drain runs before the deadline check.
NoLateDecisionWitness == late = "none"

\* The same in a pass the wait's bound began: a verdict already on the
\* lane when the timer fires is drained first and decided late.
NoTimerLateDecisionWitness == late # "timer"

\* A CONNECT decided late in a pass the wait's bound began, on a verdict
\* pushed before its CONNECT deadline: the delay is the wake's, not the
\* worker's.
NoOnTimeTimerLateDecisionWitness ==
    ~(late = "timer" /\ \E c \in hist.onTime : conn[c] = "decided")

\* A worker waits on a full lane.
NoFullLaneWitness ==
    ~\E w \in Workers : wk[w].st = "push" /\ Len(lane) = LaneCap

\* The broker stops while a worker waits on a full lane.
NoStopOnFullLaneWitness ==
    ~(/\ cpc \in {"dropLane", "stopPool", "join"} /\ laneOpen
      /\ \E w \in Workers : wk[w].st = "push" /\ Len(lane) = LaneCap)

=============================================================================
