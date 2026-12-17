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
(* the CONNECT budget (`Runtime::wait_for_credentials`).                   *)
(*                                                                         *)
(* A worker (`work`) pops a job; a job whose connection has gone (its      *)
(* cancel flag) or whose deadline has passed is dropped unhashed, and      *)
(* NOTHING is sent for it. Otherwise it hashes; a cancel during or after   *)
(* the hash drops the verdict; else `ResultSender::send` pushes the        *)
(* verdict on the lane and then wakes the coordinator (`Wake::wake`).      *)
(*                                                                         *)
(* A coordinator pass (`Runtime::turn_from`) runs, in this order: the      *)
(* drain of the verdicts, only when a CONNECT waits                        *)
(* (`AuthState::has_waiting`): `AuthState::settle` reads the whole lane,   *)
(* discards a verdict whose connection no longer waits, sends again one    *)
(* from a table a reload replaced (`AuthState::retry`: decided without a   *)
(* hash when the reload removed the file, queued again under the current  *)
(* table, or busy), and decides the others; `Runtime::drain_auth_results` *)
(* uses each decision at once (`Runtime::connect`). Then the reload        *)
(* (`AuthState::install`: a new table generation, the file kept or         *)
(* removed). Then the connections: the CONNECTs published to it are taken *)
(* and submitted, and a CONNECT still waiting past its deadline is closed *)
(* (`Runtime::peer_deadline_check`, `AuthState::forget`: cancel set, slot *)
(* released). The pass then ends and the coordinator sleeps:               *)
(*                                                                         *)
(* - threaded (the served loop of `run_inner_with`: `served_end`, then     *)
(*   `served_wait`): a pending signal is consumed after the pass and       *)
(*   another pass follows; otherwise the wait consumes it under its lock,  *)
(*   or blocks until a notification or the wait's bound;                   *)
(* - single owner (`serve_single_owner`, `inline_wait`, `Shared::sleep`):  *)
(*   the owner advertises `sleeping`, reads `pending`, polls without       *)
(*   blocking when it is set, else blocks in `epoll_wait` until the        *)
(*   eventfd that `Shared::alert` writes for a sleeping owner, or the      *)
(*   bound; after the poll it consumes `pending`, then makes its pass.     *)
(*                                                                         *)
(* The wait's bound is the earliest CONNECT deadline of a connection whose *)
(* check is pending (the peer-deadline index, settled again by the take:   *)
(* `PeerDeadlines::touch`). The mechanics of `Wake` (its lock, the swap    *)
(* of `pending`, the Dekker pair `sleeping` / `pending`) are proved by     *)
(* MWake and MReactorWake; here each producer step is one atomic step on   *)
(* the same variables.                                                     *)
(*                                                                         *)
(* Time is a logical clock. A job is late when clock >= take + Span; the   *)
(* coordinator closes the CONNECT when clock >= take + Span + 1 (its       *)
(* deadline is strict: one nanosecond after the job's). Time does not      *)
(* pass while a published CONNECT waits to be taken, so every take         *)
(* happens at most MaxClock - Span - 1 and every deadline is reachable.    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NumConns,     \* CONNECTs (connection generations 1..NumConns)
    NumSources,   \* source addresses; connection c comes from Src(c)
    NumWorkers,   \* hashing workers (WORKERS)
    PerSource,    \* checks one source may have pending (PER_SOURCE)
    Depth,        \* the queue's depth
    Span,         \* the CONNECT budget, in clock units
    MaxClock,     \* the clock stops there
    MaxReloads,   \* SIGHUPs in a run
    Mode,         \* "threaded" or "single"
    Mutation      \* "none" or the name of a defective variant

Mutations == {"none", "WakeBeforePush", "NoWake", "InsertLate",
              "LateDropNoBudget", "DiscardStaleVerdict",
              "AcceptStaleGeneration", "UseAfterReload",
              "LeakSourceOnRetryFail"}

ASSUME /\ NumConns \in Nat \ {0} /\ NumSources \in Nat \ {0}
       /\ NumWorkers \in Nat \ {0} /\ PerSource \in Nat \ {0}
       /\ Depth \in Nat \ {0} /\ Span \in Nat \ {0}
       /\ MaxClock \in Nat /\ MaxClock >= Span + 1
       /\ MaxReloads \in Nat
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
\* check); the rest are the outcomes of a check.
States == {"absent", "sent", "nocheck", "waiting",
           "decided", "nohash", "busy", "budget"}
Outcomes == {"decided", "nohash", "busy", "budget"}

\* Worker steps: "hash" holds a job; "push", "wake", "notify" carry its
\* verdict through `ResultSender::send`.
WorkerSteps == {"idle", "hash", "push", "wake", "notify"}
Idle == [st |-> "idle", c |-> 0, g |-> 0]

VARIABLES
    clock,
    conn,       \* per CONNECT: its state
    taken,      \* per CONNECT: the instant of its take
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
    outcomes,   \* history: outcomes each CONNECT got
    staleUse,   \* history: a decision used under a table no longer in force
    owed,       \* UseAfterReload only: decisions kept for a later step
    insertOwed, \* InsertLate only: waiting entries not inserted yet
    retried     \* history: a check was queued again after a reload

vars == <<clock, conn, taken, waiting, cancel, held, queue, wk, lane, batch,
          pending, sleeping, eventfd, cpc, tableGen, filePresent, sighup,
          reloads, outcomes, staleUse, owed, insertOwed, retried>>

Init ==
    /\ clock = 0
    /\ conn = [c \in Conns |-> "absent"]
    /\ taken = [c \in Conns |-> 0]
    /\ waiting = {} /\ cancel = {}
    /\ held = [s \in Sources |-> 0]
    /\ queue = <<>> /\ wk = [w \in Workers |-> Idle]
    /\ lane = <<>> /\ batch = <<>>
    /\ pending = FALSE /\ sleeping = FALSE /\ eventfd = FALSE
    /\ cpc = "drain"
    /\ tableGen = 1 /\ filePresent = TRUE
    /\ sighup = "none" /\ reloads = 0
    /\ outcomes = [c \in Conns |-> 0]
    /\ staleUse = FALSE /\ owed = {} /\ insertOwed = {}
    /\ retried = FALSE

Deadline(c) == taken[c] + Span          \* Job::deadline
Late(c) == clock >= Deadline(c)          \* a worker drops the job
Due(c) == /\ conn[c] = "waiting"         \* the coordinator closes it
          /\ clock >= Deadline(c) + 1
          /\ Mutation # "LateDropNoBudget"
AnyDue == \E c \in Conns : Due(c)

Release(h, s) == [h EXCEPT ![s] = IF @ > 0 THEN @ - 1 ELSE 0]

\* `Pool::submit`: at depth, the jobs of gone connections are removed
\* first; still at depth, the job is refused (Full).
Retained == IF Len(queue) >= Depth
            THEN SelectSeq(queue, LAMBDA j : j.c \notin cancel)
            ELSE queue
HasRoom == Len(Retained) < Depth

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

(***************************************************************************)
(* The environment: CONNECTs, SIGHUPs and time. No fairness.               *)
(***************************************************************************)

\* A CONNECT is published to the coordinator. They come in order of
\* generation; time does not pass while one is not taken.
Arrive(c) ==
    /\ conn[c] = "absent"
    /\ \A d \in Conns : d < c => conn[d] # "absent"
    /\ clock + Span + 1 <= MaxClock
    /\ conn' = [conn EXCEPT ![c] = "sent"]
    /\ SignalCoordinator
    /\ UNCHANGED <<clock, taken, waiting, cancel, held, queue, wk, lane, batch,
                   sleeping, tableGen, filePresent, sighup, reloads, outcomes,
                   staleUse, owed, insertOwed, retried>>

\* A SIGHUP whose file keeps the listener's password file or removes it
\* (`ReloadRequest::raise`, then the coordinator's Wake).
Sighup(keep) ==
    /\ sighup = "none" /\ reloads < MaxReloads
    /\ sighup' = IF keep THEN "keep" ELSE "drop"
    /\ reloads' = reloads + 1
    /\ SignalCoordinator
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, sleeping, tableGen, filePresent, outcomes, staleUse,
                   owed, insertOwed, retried>>

Tick ==
    /\ clock < MaxClock
    /\ \A c \in Conns : conn[c] # "sent"
    /\ clock' = clock + 1
    /\ UNCHANGED <<conn, taken, waiting, cancel, held, queue, wk, lane, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

(***************************************************************************)
(* The workers (`auth::pool::work`, `ResultSender::send`).                 *)
(***************************************************************************)

ToIdle(w) == wk' = [wk EXCEPT ![w] = Idle]

WorkerTake(w) ==
    /\ wk[w].st = "idle" /\ Len(queue) > 0
    /\ LET j == Head(queue) IN
       wk' = IF j.c \in cancel \/ Late(j.c)
             THEN wk                                   \* dropped unhashed
             ELSE [wk EXCEPT ![w] = [st |-> "hash", c |-> j.c, g |-> j.g]]
    /\ queue' = Tail(queue)
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, lane, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* The hash ends; a cancel seen by `stop` or by the load after it drops the
\* verdict. WakeBeforePush signals before it pushes.
WorkerHash(w) ==
    /\ wk[w].st = "hash"
    /\ IF wk[w].c \in cancel
       THEN ToIdle(w)
       ELSE wk' = [wk EXCEPT ![w].st =
                     IF Mutation = "WakeBeforePush" THEN "wake" ELSE "push"]
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, lane,
                   batch, pending, sleeping, eventfd, cpc, tableGen,
                   filePresent, sighup, reloads, outcomes, staleUse, owed,
                   insertOwed, retried>>

\* `sender.send(verdict)`.
WorkerPush(w) ==
    /\ wk[w].st = "push"
    /\ lane' = Append(lane, [c |-> wk[w].c, g |-> wk[w].g])
    /\ IF Mutation \in {"WakeBeforePush", "NoWake"}
       THEN ToIdle(w)
       ELSE wk' = [wk EXCEPT ![w].st = "wake"]
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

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
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, lane,
                   batch, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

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
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, lane,
                   batch, pending, sleeping, tableGen, filePresent, sighup,
                   reloads, outcomes, staleUse, owed, insertOwed, retried>>

(***************************************************************************)
(* The coordinator's pass.                                                 *)
(***************************************************************************)

\* `AuthState::has_waiting`, then `settle` reads every verdict of the lane
\* (its `try_next` loop; a verdict pushed meanwhile is read or left for the
\* next drain). Without a waiting CONNECT the lane is left as it is.
DrainGate ==
    /\ cpc = "drain"
    /\ IF waiting = {}
       THEN cpc' = "reload" /\ UNCHANGED <<lane, batch>>
       ELSE cpc' = "settle" /\ batch' = lane /\ lane' = <<>>
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk,
                   pending, sleeping, eventfd, tableGen, filePresent, sighup,
                   reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* One verdict judged by `settle` and acted on by `drain_auth_results`.
Settle ==
    /\ cpc = "settle" /\ batch # <<>>
    /\ LET v == Head(batch)
           c == v.c
           stale == v.g # tableGen /\ Mutation # "AcceptStaleGeneration"
           leak == Mutation = "LeakSourceOnRetryFail"
       IN
       /\ batch' = Tail(batch)
       /\ retried' = (retried \/ (c \in waiting /\ stale /\ filePresent
                                  /\ HasRoom
                                  /\ Mutation # "DiscardStaleVerdict"))
       /\ CASE c \notin waiting ->
               \* The connection has gone since: discarded.
               UNCHANGED <<conn, waiting, held, queue, outcomes, staleUse,
                           owed>>
            [] stale /\ Mutation = "DiscardStaleVerdict" ->
               \* Defect: discarded as stale, the CONNECT left waiting.
               UNCHANGED <<conn, waiting, held, queue, outcomes, staleUse,
                           owed>>
            [] stale /\ ~filePresent ->
               \* `retry`: decided without a hash under the new settings.
               /\ conn' = [conn EXCEPT ![c] = "nohash"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ waiting' = waiting \ {c}
               /\ held' = IF leak THEN held ELSE Release(held, Src(c))
               /\ UNCHANGED <<queue, staleUse, owed>>
            [] stale /\ HasRoom ->
               \* `retry`: queued again under the current table.
               /\ queue' = Append(Retained, [c |-> c, g |-> tableGen])
               /\ UNCHANGED <<conn, waiting, held, outcomes, staleUse, owed>>
            [] stale ->
               \* `retry`: the queue is full, answered busy.
               /\ queue' = Retained
               /\ conn' = [conn EXCEPT ![c] = "busy"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ waiting' = waiting \ {c}
               /\ held' = IF leak THEN held ELSE Release(held, Src(c))
               /\ UNCHANGED <<staleUse, owed>>
            [] Mutation = "UseAfterReload" ->
               \* Defect: decided now, used in a later step.
               /\ waiting' = waiting \ {c}
               /\ held' = Release(held, Src(c))
               /\ owed' = owed \cup {<<c, v.g>>}
               /\ UNCHANGED <<conn, queue, outcomes, staleUse>>
            [] OTHER ->
               \* Decided, and used at once (`Runtime::connect`).
               /\ conn' = [conn EXCEPT ![c] = "decided"]
               /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
               /\ staleUse' = (staleUse \/ v.g # tableGen)
               /\ waiting' = waiting \ {c}
               /\ held' = Release(held, Src(c))
               /\ UNCHANGED <<queue, owed>>
    /\ UNCHANGED <<clock, taken, cancel, wk, lane, pending, sleeping, eventfd,
                   cpc, tableGen, filePresent, sighup, reloads, insertOwed>>

SettleDone ==
    /\ cpc = "settle" /\ batch = <<>>
    /\ cpc' = "reload"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, sleeping, eventfd, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* `reload_if_asked`, `reload_begin`: `AuthState::install`.
Reload ==
    /\ cpc = "reload"
    /\ IF sighup # "none"
       THEN /\ tableGen' = tableGen + 1
            /\ filePresent' = (sighup = "keep")
            /\ sighup' = "none"
       ELSE UNCHANGED <<tableGen, filePresent, sighup>>
    /\ cpc' = "conns"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, sleeping, eventfd, reloads, outcomes,
                   staleUse, owed, insertOwed, retried>>

\* `admit_connect`, `wait_for_credentials`, `AuthState::submit`.
Take(c) ==
    /\ cpc = "conns" /\ conn[c] = "sent"
    /\ taken' = [taken EXCEPT ![c] = clock]
    /\ CASE ~filePresent ->
            /\ conn' = [conn EXCEPT ![c] = "nocheck"]
            /\ UNCHANGED <<waiting, held, queue, outcomes, insertOwed>>
         [] held[Src(c)] >= PerSource ->
            \* `try_take` refused: busy.
            /\ conn' = [conn EXCEPT ![c] = "busy"]
            /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
            /\ UNCHANGED <<waiting, held, queue, insertOwed>>
         [] HasRoom ->
            /\ queue' = Append(Retained, [c |-> c, g |-> tableGen])
            /\ held' = [held EXCEPT ![Src(c)] = @ + 1]
            /\ conn' = [conn EXCEPT ![c] = "waiting"]
            /\ IF Mutation = "InsertLate"
               THEN insertOwed' = insertOwed \cup {c} /\ UNCHANGED waiting
               ELSE waiting' = waiting \cup {c} /\ UNCHANGED insertOwed
            /\ UNCHANGED outcomes
         [] OTHER ->
            \* `Pool::submit` refused Full: the slot is given back, busy.
            /\ queue' = Retained
            /\ conn' = [conn EXCEPT ![c] = "busy"]
            /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
            /\ UNCHANGED <<waiting, held, insertOwed>>
    /\ UNCHANGED <<clock, cancel, wk, lane, batch, pending, sleeping, eventfd,
                   cpc, tableGen, filePresent, sighup, reloads, staleUse,
                   owed, retried>>

\* The CONNECT deadline (`peer_deadline_check`, `close`, `forget`).
Expire(c) ==
    /\ cpc = "conns" /\ Due(c)
    /\ conn' = [conn EXCEPT ![c] = "budget"]
    /\ outcomes' = [outcomes EXCEPT ![c] = @ + 1]
    /\ cancel' = cancel \cup {c}
    /\ waiting' = waiting \ {c}
    /\ held' = IF c \in waiting \cup insertOwed
               THEN Release(held, Src(c)) ELSE held
    /\ insertOwed' = insertOwed \ {c}
    /\ UNCHANGED <<clock, taken, queue, wk, lane, batch, pending, sleeping,
                   eventfd, cpc, tableGen, filePresent, sighup, reloads,
                   staleUse, owed, retried>>

\* InsertLate only: the entry of `waiting` inserted in a later pass.
InsertWaiting(c) ==
    /\ cpc = "conns" /\ c \in insertOwed
    /\ insertOwed' = insertOwed \ {c}
    /\ waiting' = waiting \cup {c}
    /\ UNCHANGED <<clock, conn, taken, cancel, held, queue, wk, lane, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, retried>>

\* UseAfterReload only: a decision kept by the drain used after the
\* reload of the same pass.
UseDecision(d) ==
    /\ cpc = "conns" /\ d \in owed
    /\ owed' = owed \ {d}
    /\ conn' = [conn EXCEPT ![d[1]] = "decided"]
    /\ outcomes' = [outcomes EXCEPT ![d[1]] = @ + 1]
    /\ staleUse' = (staleUse \/ d[2] # tableGen)
    /\ UNCHANGED <<clock, taken, waiting, cancel, held, queue, wk, lane, batch,
                   pending, sleeping, eventfd, cpc, tableGen, filePresent,
                   sighup, reloads, insertOwed, retried>>

\* The pass ends once every published CONNECT is taken, every CONNECT due
\* is closed and every kept decision used.
ConnsDone ==
    /\ cpc = "conns"
    /\ \A c \in Conns : conn[c] # "sent" /\ ~Due(c)
    /\ owed = {}
    /\ cpc' = "end"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, sleeping, eventfd, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

(***************************************************************************)
(* The sleep, in both serving modes.                                       *)
(***************************************************************************)

\* Threaded: `served_end` consumes a signal raised during the pass and
\* passes again. Single owner: the step ends (`OwnerStepEnd::Wait`).
EndPass ==
    /\ cpc = "end"
    /\ IF Mode = "threaded"
       THEN IF pending
            THEN pending' = FALSE /\ cpc' = "drain"
            ELSE cpc' = "wait" /\ UNCHANGED pending
       ELSE cpc' = "sleep" /\ UNCHANGED pending
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, sleeping, eventfd, tableGen, filePresent, sighup,
                   reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* Threaded: `Wake::wait_until`: `pending.swap(false)` under the lock; the
\* time left read before it blocks; block, releasing the lock.
Wait ==
    /\ cpc = "wait"
    /\ IF pending
       THEN pending' = FALSE /\ cpc' = "drain"
       ELSE /\ cpc' = IF AnyDue THEN "drain" ELSE "blocked"
            /\ UNCHANGED pending
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, sleeping, eventfd, tableGen, filePresent, sighup,
                   reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* Single owner: `Shared::sleep` stores `sleeping` (SeqCst) ...
OwnerSleep ==
    /\ cpc = "sleep"
    /\ sleeping' = TRUE
    /\ cpc' = "check"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, eventfd, tableGen, filePresent, sighup,
                   reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* ... then reads `pending` (`also`, SeqCst): set, the poll does not block;
\* the eventfd readable or the bound reached, `epoll_wait` returns at once.
OwnerCheck ==
    /\ cpc = "check"
    /\ cpc' = IF pending \/ eventfd \/ AnyDue THEN "polled" ELSE "blocked"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, sleeping, eventfd, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* Single owner: the eventfd ends a blocked `epoll_wait`.
OwnerWoken ==
    /\ cpc = "blocked" /\ Mode = "single" /\ eventfd
    /\ cpc' = "polled"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, sleeping, eventfd, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* Single owner, after the poll: `sleeping` cleared, the eventfd read,
\* `take_pending` (`inline_wait`); the pass follows.
OwnerPolled ==
    /\ cpc = "polled"
    /\ sleeping' = FALSE /\ eventfd' = FALSE /\ pending' = FALSE
    /\ cpc' = "drain"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, tableGen, filePresent, sighup, reloads, outcomes,
                   staleUse, owed, insertOwed, retried>>

\* The bound of the wait: the earliest CONNECT deadline of a check
\* pending. LateDropNoBudget leaves it out.
TimerFire ==
    /\ cpc = "blocked" /\ AnyDue
    /\ cpc' = IF Mode = "threaded" THEN "drain" ELSE "polled"
    /\ UNCHANGED <<clock, conn, taken, waiting, cancel, held, queue, wk, lane,
                   batch, pending, sleeping, eventfd, tableGen, filePresent,
                   sighup, reloads, outcomes, staleUse, owed, insertOwed, retried>>

\* The end of a run: no CONNECT left to take or waiting, no job, no worker
\* busy, no reload asked, the coordinator asleep with no signal and the
\* clock stopped. Verdicts of gone connections may stay on the lane: the
\* gate does not read it while nothing waits. Any other state without a
\* step is a deadlock TLC reports.
Terminal ==
    /\ clock = MaxClock
    /\ \A c \in Conns : conn[c] \notin {"sent", "waiting"}
    /\ queue = <<>> /\ \A w \in Workers : wk[w] = Idle
    /\ sighup = "none" /\ ~pending /\ ~eventfd
    /\ cpc = "blocked"
    /\ \A i \in 1..Len(lane) : lane[i].c \notin waiting

Quiescent == Terminal /\ UNCHANGED vars

Next ==
    \/ \E c \in Conns : Arrive(c)
    \/ \E keep \in BOOLEAN : Sighup(keep)
    \/ Tick
    \/ \E w \in Workers : WorkerTake(w)
    \/ \E w \in Workers : WorkerHash(w)
    \/ \E w \in Workers : WorkerPush(w)
    \/ \E w \in Workers : WorkerSwap(w)
    \/ \E w \in Workers : WorkerNotify(w)
    \/ DrainGate
    \/ Settle
    \/ SettleDone
    \/ Reload
    \/ \E c \in Conns : Take(c)
    \/ \E c \in Conns : Expire(c)
    \/ \E c \in Conns : InsertWaiting(c)
    \/ \E d \in owed : UseDecision(d)
    \/ ConnsDone
    \/ EndPass
    \/ Wait
    \/ OwnerSleep
    \/ OwnerCheck
    \/ OwnerWoken
    \/ OwnerPolled
    \/ TimerFire
    \/ Quiescent

Spec == Init /\ [][Next]_vars

WorkerStep(w) ==
    WorkerTake(w) \/ WorkerHash(w) \/ WorkerPush(w) \/ WorkerSwap(w)
    \/ WorkerNotify(w)

CoordinatorStep ==
    \/ DrainGate \/ Settle \/ SettleDone \/ Reload
    \/ \E c \in Conns : Take(c) \/ Expire(c)
    \/ \E d \in owed : UseDecision(d)
    \/ \E c \in Conns : InsertWaiting(c)
    \/ ConnsDone \/ EndPass \/ Wait
    \/ OwnerSleep \/ OwnerCheck \/ OwnerWoken \/ OwnerPolled

\* A quiet system: a thread with a step takes it, the wait's bound fires
\* and time passes. Nothing is assumed of new CONNECTs or SIGHUPs.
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
    /\ clock \in 0..MaxClock
    /\ conn \in [Conns -> States]
    /\ taken \in [Conns -> 0..MaxClock]
    /\ waiting \subseteq Conns /\ cancel \subseteq Conns
    /\ held \in [Sources -> 0..NumConns]
    /\ queue \in Seq(Verdict) /\ Len(queue) <= Depth
    /\ wk \in [Workers -> [st : WorkerSteps, c : 0..NumConns, g : 0..MaxGen]]
    /\ lane \in Seq(Verdict) /\ batch \in Seq(Verdict)
    /\ pending \in BOOLEAN /\ sleeping \in BOOLEAN /\ eventfd \in BOOLEAN
    /\ cpc \in {"drain", "settle", "reload", "conns", "end", "wait",
                "blocked", "sleep", "check", "polled"}
    /\ tableGen \in Gens /\ filePresent \in BOOLEAN
    /\ sighup \in {"none", "keep", "drop"} /\ reloads \in 0..MaxReloads
    /\ outcomes \in [Conns -> Nat]
    /\ staleUse \in BOOLEAN /\ retried \in BOOLEAN
    /\ owed \subseteq Conns \X Gens /\ insertOwed \subseteq Conns

\* At most PerSource checks pending per source.
PerSourceBound == \A s \in Sources : held[s] <= PerSource

\* SourceCounts holds exactly the checks waiting from each source.
SourceCountMatchesWaiting ==
    \A s \in Sources : held[s] = Cardinality({c \in waiting : Src(c) = s})

\* No CONNECT is decided on a verdict computed under a table that is no
\* longer in force when the decision is used.
NoStaleTableDecision == ~staleUse

\* Never two outcomes.
NeverTwoOutcomes == \A c \in Conns : outcomes[c] <= 1

\* What carries a CONNECT's check towards its outcome: its job queued or
\* hashed, its verdict not yet pushed, on the lane, read by settle, or
\* decided and kept for later.
Unpushed(w) ==
    \/ wk[w].st \in {"hash", "push"}
    \/ Mutation = "WakeBeforePush" /\ wk[w].st \in {"wake", "notify"}
Carriers(c) ==
    Cardinality({i \in 1..Len(queue) : queue[i].c = c})
    + Cardinality({w \in Workers : Unpushed(w) /\ wk[w].c = c})
    + Cardinality({i \in 1..Len(lane) : lane[i].c = c})
    + Cardinality({i \in 1..Len(batch) : batch[i].c = c})
    + Cardinality({d \in owed : d[1] = c})

\* Never none: a waiting CONNECT has exactly one thing on its way to its
\* outcome, or none because its job was dropped as late, and then its
\* deadline, which closes it, has been reached by the job's.
NeverNoOutcome ==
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

\* Under FairNoTime: a verdict of a waiting CONNECT on the lane is taken
\* without the help of any deadline.
VerdictTaken ==
    \A c \in Conns : VerdictReady(c) ~> ~VerdictReady(c)

(***************************************************************************)
(* Non-vacuity, each the negation of a state TLC must reach.               *)
(***************************************************************************)

\* A verdict of a replaced table is queued again under the current one.
NoRetryWitness == ~retried

\* A job dropped as late: its CONNECT waits with nothing on its way, for
\* its deadline.
NoLateDropWitness ==
    ~\E c \in Conns : conn[c] = "waiting" /\ Carriers(c) = 0

\* The gate leaves a verdict on the lane: nothing waits.
NoLingeringWitness ==
    ~(cpc = "blocked" /\ waiting = {} /\ lane # <<>>)

\* A CONNECT decided without a hash after a reload removed the file.
NoHashlessWitness == ~\E c \in Conns : conn[c] = "nohash"

=============================================================================
