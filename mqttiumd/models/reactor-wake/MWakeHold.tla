----------------------------- MODULE MWakeHold -----------------------------
(***************************************************************************)
(* MWakeHold: the reactor threads hold, then flush, what their tasks       *)
(* publish to the coordinator during one pass. Code: `Loop::run_ready` and *)
(* `retire` in crates/mqttiumd/src/net/reactor.rs; `ConnCore::mark_active`, *)
(* `ConnCore::buffer_core_wake`, `hold_core_wakes`, `flush_core_wakes`,     *)
(* `ReadyQueue::push_batch` in crates/mqttiumd/src/net.rs; the coordinator  *)
(* side in `Runtime::connections_at` (runtime.rs) and `Wake` (wake.rs).    *)
(*                                                                         *)
(* A task turn publishes a fact into its lane, then `mark_active`:         *)
(*                                                                         *)
(*   lane.push(fact)                        ReactorTurn                    *)
(*   fresh = !activity.swap(true)           ReactorMark                    *)
(*   if HOLDING_CORE_WAKES {                ReactorPush                    *)
(*       held ids += id if fresh; owed wake                                *)
(*   } else {                                                              *)
(*       if fresh { ready.push(id) }                                       *)
(*       wake.wake()                        ReactorSwap, ReactorNotify     *)
(*   }                                                                     *)
(*                                                                         *)
(* `flush_core_wakes` pushes every held id into its ReadyQueue under the   *)
(* queue's lock, then wakes each owed Wake once:                           *)
(*                                                                         *)
(*   ready.push_batch(held ids)             FlushIds                       *)
(*   wake.wake()                            FlushSwap, FlushNotify         *)
(*                                                                         *)
(* A pass of a reactor holds from its first task that may hold with        *)
(* another task behind it; it flushes before a task that may not hold      *)
(* (TLS, custom clock: `Unholding`), before the second turn of a task that *)
(* did not settle on its first, before a task that ended is retired, and   *)
(* at the end of the pass, which precedes the reactor's sleep. The         *)
(* retirement then publishes the terminal fact unheld (`finish`), and only *)
(* after that stores `finished`.                                           *)
(*                                                                         *)
(* The coordinator drains the ReadyQueue, takes the activity of each peer  *)
(* it found, drains the lane of an active one, and waits on its Wake. The  *)
(* Wake is the one of MWake: `pending.swap(true)`, and only when it was    *)
(* clear, lock + notify; the waiter tests `pending` under the lock and     *)
(* blocks in the same step. MWake checks that protocol on its own; here    *)
(* the lock is folded into the check and the notification, which are each *)
(* one step. The timeout of the wait is absent: a fact that would need it  *)
(* is a violation here.                                                    *)
(*                                                                         *)
(* A lane is the count published - consumed. Arrivals on a socket and the *)
(* end of a stream are the environment. `flushedIds` and `flushDrained`    *)
(* are observations for a reachability check; no guard reads them.         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Reactors,        \* reactor threads (model values)
    Locals,          \* the connections of one reactor thread (model values)
    MaxPublish,      \* values that arrive on one socket in a run
    ClosingLocals,   \* of each reactor, the places whose stream may end,
                     \* and whose task then retires
    UnholdingLocals, \* of each reactor, the tasks that may not hold (TLS,
                     \* custom clock)
    Mutation         \* "none" or the name of a model mutation

Mutations == {"none", "WakeBeforeIdFlush", "SleepUnflushed"}

ASSUME /\ Reactors # {} /\ Locals # {} /\ UnholdingLocals \subseteq Locals
       /\ MaxPublish \in Nat \ {0} /\ ClosingLocals \subseteq Locals
       /\ Mutation \in Mutations

\* A peer is a pair: its reactor thread and its place there.
Peers == Reactors \X Locals
Owner(p) == p[1]
PeersOf(r) == {r} \X Locals
Unholding == Reactors \X UnholdingLocals
Closing == Reactors \X ClosingLocals
MaxFacts == MaxPublish
NoPeer == <<>>

\* The symmetry of the safety and reachability configurations: reactors
\* are interchangeable, and so are the places of a reactor when all may
\* hold or none.
ReactorSymmetry == Permutations(Reactors)
PeerSymmetry == Permutations(Reactors) \cup Permutations(Locals)

VARIABLES
    arrived,      \* per peer: values that arrived on its socket
    closed,       \* per peer: its stream ended
    read,         \* per peer: values its task read
    published,    \* per peer: facts published into its lanes
    consumed,     \* per peer: facts the coordinator took out of them
    activity,     \* per peer: `ConnCore::activity`
    retired,      \* per peer: `Link::finished`
    ready,        \* the ids visible in the coordinator's ReadyQueue
    held,         \* per reactor: ids held in `CORE_WAKES`
    owed,         \* per reactor: a wake held in `CORE_WAKES`
    holding,      \* per reactor: `HOLDING_CORE_WAKES`
    pass,         \* per reactor: the tasks of the pass not yet run
    rpc,          \* per reactor: where it is in its steps
    cur,          \* per reactor: the task it runs
    ret,          \* per reactor: where a flush or a mark returns
    first,        \* per reactor: the task is in its first turn
    fresh,        \* per reactor: the swap of `activity` found it clear
    pending,      \* the coordinator's `Wake`: `Inner::pending`
    cpc,          \* where the coordinator is in its loop
    todo,         \* ids the coordinator drained and has not visited
    cvis,         \* the peer whose lane it drains
    flushedIds,   \* observation: ids in `ready` that a flush pushed
    flushDrained  \* observation: reactors whose flushed ids were drained

peerVars == <<arrived, closed, read, published, consumed, activity, retired>>
reactorVars == <<held, owed, holding, pass, rpc, cur, ret, first, fresh>>
coordVars == <<pending, cpc, todo, cvis>>
obsVars == <<flushedIds, flushDrained>>
vars == <<peerVars, ready, reactorVars, coordVars, obsVars>>

\* The state without the observations, for the configurations that do
\* not read them.
NoObsView == <<peerVars, ready, reactorVars, coordVars>>

Early == Mutation = "WakeBeforeIdFlush"

Runnable(p) == ~retired[p] /\ (read[p] < arrived[p] \/ closed[p])
RunnableOf(r) == {p \in PeersOf(r) : Runnable(p)}
Debt(r) == held[r] # {} \/ owed[r]

Init ==
    /\ arrived = [p \in Peers |-> 0] /\ closed = [p \in Peers |-> FALSE]
    /\ read = [p \in Peers |-> 0] /\ published = [p \in Peers |-> 0]
    /\ consumed = [p \in Peers |-> 0] /\ activity = [p \in Peers |-> FALSE]
    /\ retired = [p \in Peers |-> FALSE]
    /\ ready = {}
    /\ held = [r \in Reactors |-> {}] /\ owed = [r \in Reactors |-> FALSE]
    /\ holding = [r \in Reactors |-> FALSE]
    /\ pass = [r \in Reactors |-> {}]
    /\ rpc = [r \in Reactors |-> "idle"]
    /\ cur = [r \in Reactors |-> NoPeer]
    /\ ret = [r \in Reactors |-> "idle"]
    /\ first = [r \in Reactors |-> FALSE]
    /\ fresh = [r \in Reactors |-> FALSE]
    /\ pending = FALSE /\ cpc = "drain" /\ todo = {} /\ cvis = NoPeer
    /\ flushedIds = {} /\ flushDrained = {}

(***************************************************************************)
(* The environment: a value arrives on a socket, or its stream ends.       *)
(* Nothing is assumed about either. A place whose stream may end receives *)
(* no value: its one fact is the terminal one of its retirement.           *)
(***************************************************************************)

PeerArrive(p) ==
    /\ p \notin Closing /\ arrived[p] < MaxPublish
    /\ arrived' = [arrived EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<closed, read, published, consumed, activity, retired, ready,
                   reactorVars, coordVars, obsVars>>

PeerClose(p) ==
    /\ p \in Closing /\ ~closed[p]
    /\ closed' = [closed EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<arrived, read, published, consumed, activity, retired, ready,
                   reactorVars, coordVars, obsVars>>

(***************************************************************************)
(* A reactor thread.                                                       *)
(***************************************************************************)

\* The entry of `flush_core_wakes`; `back` is where it returns.
\* WakeBeforeIdFlush signals the owed wake before it pushes the ids.
CallFlush(r, back) ==
    /\ rpc' = [rpc EXCEPT ![r] = IF Early THEN "fswap" ELSE "fids"]
    /\ ret' = [ret EXCEPT ![r] = back]

\* Where the flush goes after its wake.
AfterFlushWake(r) == IF Early THEN "fids" ELSE ret[r]

\* Go to `to`; a return to the caller forgets the return point, so that
\* states differing only in a stale local are one state.
GoTo(r, to) ==
    /\ rpc' = [rpc EXCEPT ![r] = to]
    /\ ret' = [ret EXCEPT ![r] = IF to = ret[r] THEN "idle" ELSE @]

\* `Loop::wait_with`, entered with nothing ready: the reactor blocks in
\* epoll until readiness. Test builds assert `!has_held_core_wakes()` here.
ReactorIdleSleep(r) ==
    /\ rpc[r] = "idle" /\ RunnableOf(r) = {}
    /\ rpc' = [rpc EXCEPT ![r] = "asleep"]
    /\ UNCHANGED <<peerVars, ready, held, owed, holding, pass, cur, ret, first,
                   fresh, coordVars, obsVars>>

\* One turn of task p, `Driven::turn`, under the hold flag h: a value read
\* is published into the lane, then marked. A stream that ended ends the
\* task (`Err`): the hold is dropped, which flushes, before the task is
\* retired. A turn with nothing goes back to the pass.
TurnBody(r, p, h) ==
    IF read[p] < arrived[p]
    THEN /\ read' = [read EXCEPT ![p] = @ + 1]
         /\ published' = [published EXCEPT ![p] = @ + 1]
         /\ rpc' = [rpc EXCEPT ![r] = "mark"]
         /\ ret' = [ret EXCEPT ![r] = "after"]
         /\ holding' = [holding EXCEPT ![r] = h]
    ELSE IF closed[p]
    THEN /\ holding' = [holding EXCEPT ![r] = FALSE]
         /\ IF h THEN CallFlush(r, "retire")
            ELSE /\ rpc' = [rpc EXCEPT ![r] = "retire"]
                 /\ UNCHANGED ret
         /\ UNCHANGED <<read, published>>
    ELSE /\ rpc' = [rpc EXCEPT ![r] = "pick"]
         /\ holding' = [holding EXCEPT ![r] = h]
         /\ UNCHANGED <<read, published, ret>>

\* `run(..)` (from its wait, or between passes) starts a pass of
\* `run_ready` over the ready tasks, and `pop_next` takes the next one. A
\* task that may not hold drops the pass's hold first (a flush); one that
\* may hold enters the hold when another task follows it in the pass. The
\* steps up to the first turn touch only the reactor's own state and are
\* one step with that turn.
ReactorPick(r) ==
    /\ \/ rpc[r] \in {"idle", "asleep"} /\ RunnableOf(r) # {}
       \/ rpc[r] = "pick" /\ pass[r] # {}
    /\ LET cand == IF rpc[r] = "pick" THEN pass[r] ELSE RunnableOf(r) IN
       \E p \in cand :
        LET rest == cand \ {p}
            h == IF p \in Unholding THEN FALSE ELSE holding[r] \/ rest # {}
        IN
        /\ pass' = [pass EXCEPT ![r] = rest]
        /\ cur' = [cur EXCEPT ![r] = p]
        /\ first' = [first EXCEPT ![r] = TRUE]
        /\ IF p \in Unholding /\ holding[r]
           THEN /\ holding' = [holding EXCEPT ![r] = FALSE]
                /\ CallFlush(r, "turn")
                /\ UNCHANGED <<read, published>>
           ELSE TurnBody(r, p, h)
    /\ UNCHANGED <<arrived, closed, consumed, activity, retired, ready, held,
                   owed, fresh, coordVars, obsVars>>

\* The end of `run_ready`: `drop(core_hold)` restores the hold flag and
\* flushes. SleepUnflushed clears the flag and flushes nothing.
ReactorEndPass(r) ==
    /\ rpc[r] = "pick" /\ pass[r] = {}
    /\ holding' = [holding EXCEPT ![r] = FALSE]
    /\ IF holding[r] /\ Mutation # "SleepUnflushed"
       THEN CallFlush(r, "idle")
       ELSE /\ rpc' = [rpc EXCEPT ![r] = "idle"]
            /\ UNCHANGED ret
    /\ cur' = [cur EXCEPT ![r] = NoPeer]
    /\ first' = [first EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<peerVars, ready, held, owed, pass, fresh,
                   coordVars, obsVars>>

\* A further turn of the current task, or its first after a flush.
ReactorTurn(r) ==
    /\ rpc[r] = "turn"
    /\ TurnBody(r, cur[r], holding[r])
    /\ UNCHANGED <<arrived, closed, consumed, activity, retired, ready, held,
                   owed, pass, cur, first, fresh, coordVars, obsVars>>

\* After a turn that made progress: a task with more to do takes another
\* turn, and a held task flushes before its second turn.
ReactorAfterTurn(r) ==
    /\ rpc[r] = "after"
    /\ LET p == cur[r] IN
       IF Runnable(p)
       THEN /\ first' = [first EXCEPT ![r] = FALSE]
            /\ IF first[r] /\ holding[r] THEN CallFlush(r, "turn")
               ELSE /\ rpc' = [rpc EXCEPT ![r] = "turn"]
                    /\ UNCHANGED ret
       ELSE /\ rpc' = [rpc EXCEPT ![r] = "pick"]
            /\ first' = [first EXCEPT ![r] = FALSE]
            /\ UNCHANGED ret
    /\ UNCHANGED <<peerVars, ready, held, owed, holding, pass, cur, fresh,
                   coordVars, obsVars>>

\* `mark_active`: `activity.swap(true)`, guarded by a load.
ReactorMark(r) ==
    /\ rpc[r] = "mark"
    /\ LET p == cur[r] IN
       /\ fresh' = [fresh EXCEPT ![r] = ~activity[p]]
       /\ activity' = [activity EXCEPT ![p] = TRUE]
    /\ rpc' = [rpc EXCEPT ![r] = "push"]
    /\ UNCHANGED <<arrived, closed, read, published, consumed, retired, ready,
                   held, owed, holding, pass, cur, ret, first, coordVars,
                   obsVars>>

\* Held: `buffer_core_wake` keeps the id (on a fresh activity) and the
\* wake. Unheld: `ReadyQueue::push`, then `Wake::wake`.
ReactorPush(r) ==
    /\ rpc[r] = "push"
    /\ LET p == cur[r] IN
       IF holding[r]
       THEN /\ held' = [held EXCEPT ![r] = IF fresh[r] THEN @ \cup {p} ELSE @]
            /\ owed' = [owed EXCEPT ![r] = TRUE]
            /\ GoTo(r, ret[r])
            /\ UNCHANGED ready
       ELSE /\ ready' = IF fresh[r] THEN ready \cup {p} ELSE ready
            /\ rpc' = [rpc EXCEPT ![r] = "swap"]
            /\ UNCHANGED <<held, owed, ret>>
    /\ fresh' = [fresh EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<peerVars, holding, pass, cur, first, coordVars, obsVars>>

\* `Wake::wake` of an unheld mark: `pending.swap(true)`; only a clear flag
\* goes on to the lock.
ReactorSwap(r) ==
    /\ rpc[r] = "swap"
    /\ pending' = TRUE
    /\ GoTo(r, IF ~pending THEN "notify" ELSE ret[r])
    /\ UNCHANGED <<peerVars, ready, held, owed, holding, pass, cur, first,
                   fresh, cpc, todo, cvis, obsVars>>

\* lock; notify_one; unlock, as one step.
ReactorNotify(r) ==
    /\ rpc[r] = "notify"
    /\ cpc' = IF cpc = "waiting" THEN "woken" ELSE cpc
    /\ GoTo(r, ret[r])
    /\ UNCHANGED <<peerVars, ready, held, owed, holding, pass, cur, first,
                   fresh, pending, todo, cvis, obsVars>>

\* `flush_core_wakes`: every held id into the ReadyQueue, under its lock
\* (`ReadyQueue::push_batch`). Correct order: then the wake.
FlushIds(r) ==
    /\ rpc[r] = "fids"
    /\ ready' = ready \cup held[r]
    /\ held' = [held EXCEPT ![r] = {}]
    /\ flushedIds' = flushedIds \cup held[r]
    /\ GoTo(r, IF Early THEN ret[r] ELSE "fswap")
    /\ UNCHANGED <<peerVars, owed, holding, pass, cur, first, fresh,
                   coordVars, flushDrained>>

\* The deduplicated wake of the flush: `pending.swap(true)`.
FlushSwap(r) ==
    /\ rpc[r] = "fswap"
    /\ IF owed[r]
       THEN /\ owed' = [owed EXCEPT ![r] = FALSE]
            /\ pending' = TRUE
            /\ GoTo(r, IF ~pending THEN "fnotify" ELSE AfterFlushWake(r))
       ELSE /\ GoTo(r, AfterFlushWake(r))
            /\ UNCHANGED <<owed, pending>>
    /\ UNCHANGED <<peerVars, ready, held, holding, pass, cur, first, fresh,
                   cpc, todo, cvis, obsVars>>

\* lock; notify_one; unlock, as one step.
FlushNotify(r) ==
    /\ rpc[r] = "fnotify"
    /\ cpc' = IF cpc = "waiting" THEN "woken" ELSE cpc
    /\ GoTo(r, AfterFlushWake(r))
    /\ UNCHANGED <<peerVars, ready, held, owed, holding, pass, cur, first,
                   fresh, pending, todo, cvis, obsVars>>

\* `retire`: `task.finish` publishes the terminal fact, unheld, and marks.
ReactorRetire(r) ==
    /\ rpc[r] = "retire"
    /\ published' = [published EXCEPT ![cur[r]] = @ + 1]
    /\ rpc' = [rpc EXCEPT ![r] = "mark"]
    /\ ret' = [ret EXCEPT ![r] = "fin"]
    /\ UNCHANGED <<arrived, closed, read, consumed, activity, retired, ready,
                   held, owed, holding, pass, cur, first, fresh, coordVars,
                   obsVars>>

\* `entry.link.finished.store(true)`: the retirement completes.
ReactorFinished(r) ==
    /\ rpc[r] = "fin"
    /\ retired' = [retired EXCEPT ![cur[r]] = TRUE]
    /\ rpc' = [rpc EXCEPT ![r] = "pick"]
    /\ UNCHANGED <<arrived, closed, read, published, consumed, activity, ready,
                   held, owed, holding, pass, cur, ret, first, fresh,
                   coordVars, obsVars>>

(***************************************************************************)
(* The coordinator, `Runtime::connections_at` and its wait.                *)
(***************************************************************************)

\* `ready_peers.drain_into`: every id visible in the queue, under its lock.
CoordDrainQueue ==
    /\ cpc = "drain"
    /\ todo' = ready
    /\ ready' = {}
    /\ flushDrained' = flushDrained \cup {Owner(p) : p \in ready \cap flushedIds}
    /\ flushedIds' = {}
    /\ cpc' = "visit"
    /\ UNCHANGED <<peerVars, reactorVars, pending, cvis>>

\* `take_activity` of one listed peer; an inactive one is skipped.
CoordTakeActivity ==
    /\ cpc = "visit" /\ todo # {}
    /\ \E p \in todo :
        /\ todo' = todo \ {p}
        /\ IF activity[p]
           THEN /\ activity' = [activity EXCEPT ![p] = FALSE]
                /\ cvis' = p
                /\ cpc' = "lane"
           ELSE UNCHANGED <<activity, cvis, cpc>>
    /\ UNCHANGED <<arrived, closed, read, published, consumed, retired, ready,
                   reactorVars, pending, obsVars>>

\* The drain of the active peer's lanes: every fact published so far.
CoordDrainLane ==
    /\ cpc = "lane"
    /\ consumed' = [consumed EXCEPT ![cvis] = published[cvis]]
    /\ cpc' = "visit"
    /\ cvis' = NoPeer
    /\ UNCHANGED <<arrived, closed, read, published, activity, retired, ready,
                   reactorVars, pending, todo, obsVars>>

\* `Wake::wait` after the pass: under the lock, `pending.swap(false)` ends
\* the wait at once; otherwise the condvar releases the lock and blocks.
CoordCheck ==
    /\ \/ cpc = "check"
       \/ cpc = "visit" /\ todo = {}
    /\ IF pending
       THEN pending' = FALSE /\ cpc' = "drain"
       ELSE cpc' = "waiting" /\ UNCHANGED pending
    /\ UNCHANGED <<peerVars, ready, reactorVars, todo, cvis, obsVars>>

\* A notified coordinator takes the lock again and loops to the check.
CoordRelock ==
    /\ cpc = "woken"
    /\ cpc' = "check"
    /\ UNCHANGED <<peerVars, ready, reactorVars, pending, todo, cvis, obsVars>>

(***************************************************************************)
(* The end of a run: every stream done and read, every task at rest with   *)
(* no debt, every fact consumed, the coordinator waiting with no signal.   *)
(***************************************************************************)
Terminal ==
    /\ \A p \in Peers :
        IF p \in Closing THEN retired[p]
        ELSE arrived[p] = MaxPublish /\ read[p] = arrived[p]
    /\ \A r \in Reactors : rpc[r] = "asleep" /\ ~Debt(r)
    /\ cpc = "waiting" /\ ~pending /\ ready = {}
    /\ \A p \in Peers : consumed[p] = published[p]

Quiescent == Terminal /\ UNCHANGED vars

ReactorStep(r) ==
    \/ ReactorIdleSleep(r) \/ ReactorPick(r) \/ ReactorEndPass(r) \/ ReactorTurn(r)
    \/ ReactorAfterTurn(r) \/ ReactorMark(r) \/ ReactorPush(r)
    \/ ReactorSwap(r) \/ ReactorNotify(r)
    \/ FlushIds(r) \/ FlushSwap(r) \/ FlushNotify(r)
    \/ ReactorRetire(r) \/ ReactorFinished(r)

CoordStep ==
    CoordDrainQueue \/ CoordTakeActivity \/ CoordDrainLane \/ CoordCheck
    \/ CoordRelock

Next ==
    \/ \E p \in Peers : PeerArrive(p)
    \/ \E p \in Peers : PeerClose(p)
    \/ \E r \in Reactors : ReactorIdleSleep(r)
    \/ \E r \in Reactors : ReactorPick(r)
    \/ \E r \in Reactors : ReactorEndPass(r)
    \/ \E r \in Reactors : ReactorTurn(r)
    \/ \E r \in Reactors : ReactorAfterTurn(r)
    \/ \E r \in Reactors : ReactorMark(r)
    \/ \E r \in Reactors : ReactorPush(r)
    \/ \E r \in Reactors : ReactorSwap(r)
    \/ \E r \in Reactors : ReactorNotify(r)
    \/ \E r \in Reactors : FlushIds(r)
    \/ \E r \in Reactors : FlushSwap(r)
    \/ \E r \in Reactors : FlushNotify(r)
    \/ \E r \in Reactors : ReactorRetire(r)
    \/ \E r \in Reactors : ReactorFinished(r)
    \/ CoordDrainQueue
    \/ CoordTakeActivity
    \/ CoordDrainLane
    \/ CoordCheck
    \/ CoordRelock
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* A reactor or the coordinator that has a step takes it. Nothing is
\* assumed of the environment: a socket may never receive another value.
FairSpec ==
    /\ Spec
    /\ \A r \in Reactors : WF_vars(ReactorStep(r))
    /\ WF_vars(CoordStep)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

ReactorPcs == {"idle", "asleep", "pick", "turn", "after", "mark", "push",
               "swap", "notify", "fids", "fswap", "fnotify", "retire", "fin"}

TypeOK ==
    /\ arrived \in [Peers -> 0..MaxPublish] /\ closed \in [Peers -> BOOLEAN]
    /\ read \in [Peers -> 0..MaxPublish]
    /\ published \in [Peers -> 0..MaxFacts]
    /\ consumed \in [Peers -> 0..MaxFacts]
    /\ activity \in [Peers -> BOOLEAN] /\ retired \in [Peers -> BOOLEAN]
    /\ ready \subseteq Peers
    /\ held \in [Reactors -> SUBSET Peers] /\ owed \in [Reactors -> BOOLEAN]
    /\ holding \in [Reactors -> BOOLEAN]
    /\ pass \in [Reactors -> SUBSET Peers]
    /\ rpc \in [Reactors -> ReactorPcs]
    /\ cur \in [Reactors -> Peers \cup {NoPeer}]
    /\ ret \in [Reactors -> ReactorPcs]
    /\ first \in [Reactors -> BOOLEAN] /\ fresh \in [Reactors -> BOOLEAN]
    /\ pending \in BOOLEAN
    /\ cpc \in {"drain", "visit", "lane", "check", "waiting", "woken"}
    /\ todo \subseteq Peers /\ cvis \in Peers \cup {NoPeer}

\* A reactor thread neither sleeps nor completes a retirement with a held
\* id or a held wake.
NoSleepOrRetireWithDebt ==
    \A r \in Reactors : rpc[r] \in {"asleep", "fin"} => ~Debt(r)

\* No wake is given for an id still held: while a reactor holds an id, the
\* wake that announces it is still owed.
NoWakeAheadOfIds ==
    \A r \in Reactors : held[r] # {} => owed[r]

\* Every fact published and not consumed is announced: its id visible,
\* held, listed by the coordinator, or its peer under visit or under mark.
NoStrandedFact ==
    \A p \in Peers : published[p] > consumed[p] =>
        \/ p \in ready \/ p \in held[Owner(p)] \/ p \in todo
        \/ cpc = "lane" /\ cvis = p
        \/ cur[Owner(p)] = p /\ rpc[Owner(p)] \in {"mark", "push"}

\* A wake on its way to the coordinator from reactor r.
WakeOnWay(r) ==
    \/ owed[r] /\ rpc[r] # "asleep"
    \/ rpc[r] \in {"notify", "fnotify"}
    \/ rpc[r] = "swap" /\ ~pending

\* A coordinator blocked in the condvar with an id visible or held has a
\* wake on its way.
NoLostWakeup ==
    (cpc = "waiting" /\ (ready # {} \/ \E r \in Reactors : held[r] # {}))
        => \E r \in Reactors : WakeOnWay(r)

\* A blocked coordinator never sits on a signal it did not consume, unless
\* its notifier is still on its way to the lock.
NoSleepOnSignal ==
    (cpc = "waiting" /\ pending) =>
        \E r \in Reactors : rpc[r] \in {"notify", "fnotify"}

(***************************************************************************)
(* Progress, under FairSpec: every published fact is consumed, with no    *)
(* timeout in the model.                                                   *)
(***************************************************************************)
EveryFactConsumed ==
    \A p \in Peers : \A n \in 1..MaxFacts :
        (published[p] >= n) ~> (consumed[p] >= n)

(***************************************************************************)
(* Non-vacuity, each the negation of an invariant TLC must report.         *)
(***************************************************************************)

\* Two reactors flush: the coordinator drains the ids of the first flush
\* and blocks again, and only then does the second reactor push its own
\* held ids, whose wake must end that wait.
NoDrainBetweenFlushesWitness ==
    ~\E r1, r2 \in Reactors :
        /\ r1 # r2 /\ r1 \in flushDrained
        /\ rpc[r2] = "fids" /\ held[r2] # {}
        /\ cpc = "waiting" /\ ~pending

\* A hold buffers two ids of one pass, which one flush pushes.
NoCoalescedFlushWitness ==
    ~\E r \in Reactors : rpc[r] = "fids" /\ Cardinality(held[r]) >= 2

\* A task that may not hold drops the hold of the pass it runs in.
NoUnholdingFlushWitness ==
    ~\E r \in Reactors : rpc[r] = "fids" /\ ret[r] = "turn" /\ cur[r] \in Unholding

\* A held task flushes before its second turn.
NoSecondTurnFlushWitness ==
    ~\E r \in Reactors : rpc[r] = "fids" /\ ret[r] = "turn" /\ cur[r] \notin Unholding
                         /\ held[r] # {}

\* A task that ended under a hold flushes before it is retired.
NoRetireFlushWitness ==
    ~\E r \in Reactors : rpc[r] = "fids" /\ ret[r] = "retire" /\ held[r] # {}

=============================================================================
