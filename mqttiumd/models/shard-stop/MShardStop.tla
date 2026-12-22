----------------------------- MODULE MShardStop -----------------------------
(***************************************************************************)
(* Ordered delivery-shard shutdown, its deadline, and panic reporting      *)
(* (delivery_shard.rs: ShardPool::shutdown_reporting, atomic               *)
(* ShardClient::stop, DeliveryShardWorker::drain_coord_messages / run_loop,*)
(* catch_unwind -> Notices::publish(ShardToCoord::Fatal);                  *)
(* runtime/start.rs: finish_threaded, StopSteps, Writer::close_shard_lanes).*)
(*                                                                         *)
(* Guarantees:                                                             *)
(* 1. Shutdown uses an atomic stop flag outside the bounded CoordToShard   *)
(*    lane, so a saturated lane never loses the stop request.              *)
(* 2. On clean exit, a shard drained every message queued before `stop`    *)
(*    (re-checking the lane after observing `stop`, even if `Empty` was    *)
(*    observed earlier) and finished every in-flight store command.        *)
(* 3. A shard panic is caught and published to the dedicated Notices fatal *)
(*    slot even if the close lane is saturated.                            *)
(* 4. The coordinator asks the writer to stop only once its join phase is  *)
(*    over: every shard joined, or the deadline passed with some left      *)
(*    running. The writer's stop goes through requested, accepted,         *)
(*    consumed and joined, each journalled (`shutdown_step`).              *)
(* 5. Once the stop is requested (journalled first), the shard lanes to   *)
(*    the writer are closed one at a time, each close its own step, and    *)
(*    Stop is offered only after the last: a shard left running submits    *)
(*    nothing the writer takes after it accepted Stop.                     *)
(* 6. The outcome is clean only when every shard was joined and the writer *)
(*    consumed Stop and was joined; a shard left running makes it          *)
(*    incomplete, whatever the writer did.                                 *)
(* 7. The shards and the writer are stopped after the clients' phase, over,*)
(*    given up without a step or ended by a failure                        *)
(*    (Runtime::shutdown_sessions, StopWait). One not over makes the       *)
(*    outcome incomplete, whatever they did.                               *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    Shards,     \* Delivery shards (e.g. {1, 2})
    LaneCap,    \* Bounded CoordToShard channel capacity (e.g. 2)
    MaxSent,    \* Coordinator messages sent to each shard before shutdown
    AllowPanic, \* Whether a shard may panic mid-run
    Mutation    \* "None", "LaneStop", "DropInflight", "SilentPanic",
                \* "EmptyBeforeStop", "CleanOnWriterSuccess", "OpenLanes",
                \* "StopBeforeLastClose", "CleanAfterClientsGivenUp"

VARIABLES
    clients,         \* "closing", "closed" or "given_up": the phase of the
                     \* stop before the shards'
    sent,
    laneLen,
    stopAsked,       \* Shards whose `stop` the coordinator stored
    stopFlag,
    stopLost,
    drainPhase,
    shardStopping,
    inflight,
    shardState,
    fatalPublished,
    joined,          \* Shards whose thread the coordinator joined
    joinsDone,       \* The join phase is over (all joined, or the deadline)
    writer,          \* "running", "requested", "accepted", "consumed", "joined"
    closed,          \* The shard lanes to the writer that refuse every send
    lateSubmit,      \* The writer took a shard submission after accepting Stop
    outcome          \* "none", "clean", "incomplete"

vars == << clients, sent, laneLen, stopAsked, stopFlag, stopLost, drainPhase,
           shardStopping, inflight, shardState, fatalPublished, joined,
           joinsDone, writer, closed, lateSubmit, outcome >>

shardVars == << sent, laneLen, stopFlag, stopLost, drainPhase, shardStopping,
                inflight, shardState, fatalPublished >>

coordVars == << clients, stopAsked, joined, joinsDone, writer, closed,
                lateSubmit, outcome >>

Exited == {"exited_ok", "exited_err", "failed"}

\* Each shard submits on two lanes to the writer, closed one by one
\* (Writer::close_shard_lanes: requests, then controls, shard by shard).
Kinds == {"request", "control"}
Lanes == Shards \X Kinds

\* A run whose clients' phase is at `phase`: a recorded one starts after it.
InitAt(phase) ==
    /\ clients = phase
    /\ sent = [s \in Shards |-> 0]
    /\ laneLen = [s \in Shards |-> 0]
    /\ stopAsked = {}
    /\ stopFlag = [s \in Shards |-> FALSE]
    /\ stopLost = [s \in Shards |-> FALSE]
    /\ drainPhase = [s \in Shards |-> "idle"]
    /\ shardStopping = [s \in Shards |-> FALSE]
    /\ inflight = [s \in Shards |-> 0]
    /\ shardState = [s \in Shards |-> "running"]
    /\ fatalPublished = [s \in Shards |-> FALSE]
    /\ joined = {}
    /\ joinsDone = FALSE
    /\ writer = "running"
    /\ closed = {}
    /\ lateSubmit = FALSE
    /\ outcome = "none"

Init == InitAt("closing")

\* The clients' phase ends: complete, or given up, at any moment (the model
\* does not count time) because a whole bound passed without a step, or
\* because it failed. Then the shards and the writer are stopped all the
\* same, whether or not the store completes anything meanwhile.
ClientsPhaseEnds ==
    /\ clients = "closing"
    /\ clients' \in {"closed", "given_up"}
    /\ UNCHANGED shardVars
    /\ UNCHANGED << stopAsked, joined, joinsDone, writer, closed, lateSubmit,
                    outcome >>

\* Coordinator sends a CoordToShard message into the bounded lane of `s`.
CoordSend(s) ==
    /\ stopAsked = {}
    /\ sent[s] < MaxSent
    /\ laneLen[s] < LaneCap
    /\ sent' = [sent EXCEPT ![s] = @ + 1]
    /\ laneLen' = [laneLen EXCEPT ![s] = @ + 1]
    /\ UNCHANGED << clients, stopAsked, stopFlag, stopLost, drainPhase, shardStopping,
                    inflight, shardState, fatalPublished >>
    /\ UNCHANGED << joined, joinsDone, writer, closed, lateSubmit, outcome >>

\* ShardPool::shutdown_reporting (request_stop) stores each shard's atomic
\* `stop`, outside the lanes, one shard after the other: a shard may observe
\* its own stop before the next shard's is stored. The coordinator sends
\* nothing once it began.
CoordRequestStop(s) ==
    /\ clients # "closing"
    /\ s \notin stopAsked
    /\ stopAsked' = stopAsked \cup {s}
    /\ IF Mutation = "LaneStop" THEN
           /\ stopFlag' = [stopFlag EXCEPT ![s] = laneLen[s] < LaneCap]
           /\ stopLost' = [stopLost EXCEPT ![s] = laneLen[s] >= LaneCap]
       ELSE
           /\ stopFlag' = [stopFlag EXCEPT ![s] = TRUE]
           /\ UNCHANGED stopLost
    /\ UNCHANGED << clients, sent, laneLen, drainPhase, shardStopping, inflight,
                    shardState, fatalPublished >>
    /\ UNCHANGED << joined, joinsDone, writer, closed, lateSubmit, outcome >>

\* DeliveryShardWorker::drain_coord_messages consumes a queued message. It
\* may submit nothing (most messages, and the test marker of replay R2), or
\* submit a store command on one of its lanes to the writer (request or
\* control). A closed lane, or the lane of a writer that is gone, refuses
\* it: the shard fails (`shard_writer_disconnected`). Otherwise the writer
\* takes it; after Stop was accepted that is a late submission.
ShardRecvMsg(s) ==
    /\ shardState[s] = "running"
    /\ drainPhase[s] \in {"idle", "saw_stop"}
    /\ laneLen[s] > 0
    /\ laneLen' = [laneLen EXCEPT ![s] = @ - 1]
    /\ \/ UNCHANGED << inflight, lateSubmit, shardState >>
       \/ \E k \in Kinds :
          IF <<s, k>> \in closed \/ writer = "joined" THEN
              /\ shardState' = [shardState EXCEPT ![s] = "failed"]
              /\ UNCHANGED << inflight, lateSubmit >>
          ELSE
              /\ inflight' = [inflight EXCEPT ![s] = @ + 1]
              /\ lateSubmit' = (lateSubmit \/ writer \in {"accepted", "consumed"})
              /\ UNCHANGED shardState
    /\ UNCHANGED << sent, stopFlag, stopLost, drainPhase, shardStopping,
                    fatalPublished >>
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, writer, closed, outcome >>

\* Non-atomic step 1: try_recv() returns Empty before the worker checks `stop`.
ShardObserveEmpty(s) ==
    /\ shardState[s] = "running"
    /\ ~shardStopping[s]
    /\ drainPhase[s] = "idle"
    /\ laneLen[s] = 0
    /\ drainPhase' = [drainPhase EXCEPT ![s] = "saw_empty"]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, shardStopping, inflight,
                    shardState, fatalPublished >>
    /\ UNCHANGED coordVars

\* Non-atomic step 2: after Empty, the worker loads atomic `stop`.
\* Under "EmptyBeforeStop" (the buggy order), seeing stop sets stopping at
\* once without re-draining messages enqueued since Empty. Under the fixed
\* order, it records stop_observed ("saw_stop") and loops back to try_recv().
ShardCheckStop(s) ==
    /\ shardState[s] = "running"
    /\ ~shardStopping[s]
    /\ drainPhase[s] = "saw_empty"
    /\ IF stopFlag[s] THEN
           IF Mutation = "EmptyBeforeStop" THEN
               /\ shardStopping' = [shardStopping EXCEPT ![s] = TRUE]
               /\ drainPhase' = [drainPhase EXCEPT ![s] = "idle"]
           ELSE
               /\ UNCHANGED shardStopping
               /\ drainPhase' = [drainPhase EXCEPT ![s] = "saw_stop"]
       ELSE
           /\ UNCHANGED shardStopping
           /\ drainPhase' = [drainPhase EXCEPT ![s] = "idle"]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, inflight, shardState,
                    fatalPublished >>
    /\ UNCHANGED coordVars

\* The worker enters drain_coord_messages and observes `stop` already TRUE.
ShardObserveStopDirect(s) ==
    /\ shardState[s] = "running"
    /\ ~shardStopping[s]
    /\ drainPhase[s] = "idle"
    /\ stopFlag[s]
    /\ drainPhase' = [drainPhase EXCEPT ![s] = "saw_stop"]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, shardStopping, inflight,
                    shardState, fatalPublished >>
    /\ UNCHANGED coordVars

\* After observing `stop` TRUE, try_recv() returns Empty: safe to mark stopping.
ShardConfirmEmptyAfterStop(s) ==
    /\ shardState[s] = "running"
    /\ ~shardStopping[s]
    /\ drainPhase[s] = "saw_stop"
    /\ (laneLen[s] = 0 \/ Mutation = "DropInflight")
    /\ shardStopping' = [shardStopping EXCEPT ![s] = TRUE]
    /\ drainPhase' = [drainPhase EXCEPT ![s] = "idle"]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, inflight, shardState,
                    fatalPublished >>
    /\ UNCHANGED coordVars

\* The writer finishes one in-flight store command of `s`. It serves shard
\* lanes until it has consumed Stop.
StoreFinishOne(s) ==
    /\ shardState[s] = "running"
    /\ inflight[s] > 0
    /\ writer \in {"running", "requested", "accepted"}
    /\ inflight' = [inflight EXCEPT ![s] = @ - 1]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, drainPhase, shardStopping,
                    shardState, fatalPublished >>
    /\ UNCHANGED coordVars

\* run_loop exits cleanly once stopping and all in-flight store work drained
\* (run_loop does not inspect the channel again once `stopping` is set).
ShardExitOk(s) ==
    /\ shardState[s] = "running"
    /\ shardStopping[s]
    /\ (inflight[s] = 0 \/ Mutation = "DropInflight")
    /\ shardState' = [shardState EXCEPT ![s] = "exited_ok"]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, drainPhase, shardStopping,
                    inflight, fatalPublished >>
    /\ UNCHANGED coordVars

\* catch_unwind catches a shard panic and publishes ShardToCoord::Fatal.
ShardPanic(s) ==
    /\ AllowPanic
    /\ shardState[s] = "running"
    /\ shardState' = [shardState EXCEPT ![s] = "exited_err"]
    /\ fatalPublished' = [fatalPublished EXCEPT ![s] = Mutation # "SilentPanic"]
    /\ UNCHANGED << sent, laneLen, stopFlag, stopLost, drainPhase, shardStopping,
                    inflight >>
    /\ UNCHANGED coordVars

\* ShardPool::shutdown_reporting joins a shard whose thread has finished.
CoordJoin(s) ==
    /\ stopAsked = Shards
    /\ ~joinsDone
    /\ s \notin joined
    /\ shardState[s] \in Exited
    /\ joined' = joined \cup {s}
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joinsDone, writer, closed, lateSubmit,
                    outcome >>

\* The join phase ends: every shard joined, or the deadline passed (at any
\* moment: the model does not count time) and the handles of the shards
\* still running are dropped (`shard_shutdown_deadline`).
CoordJoinsDone ==
    /\ stopAsked = Shards
    /\ ~joinsDone
    /\ joinsDone' = TRUE
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, writer, closed, lateSubmit,
                    outcome >>

\* finish_threaded journals `writer_stop_requested`; no lane is closed by
\* this step (review 2, A3: the journal record comes first).
WriterRequestStop ==
    /\ joinsDone
    /\ writer = "running"
    /\ writer' = "requested"
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, closed, lateSubmit,
                    outcome >>

\* Writer::close_shard_lanes closes one lane (LaneCloser::close, under the
\* lane's lock): a step of its own, shards may run between two closes.
\* Any order, an over-approximation of the code's fixed order. Under
\* "OpenLanes" no lane is closed, as before Lot 14; under
\* "StopBeforeLastClose" closes may still follow the acceptance of Stop.
CloseLane(l) ==
    /\ Mutation # "OpenLanes"
    /\ IF Mutation = "StopBeforeLastClose"
       THEN writer \in {"requested", "accepted", "consumed"}
       ELSE writer = "requested"
    /\ l \notin closed
    /\ closed' = closed \cup {l}
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, writer, lateSubmit,
                    outcome >>

\* The writer's request lane takes Request::Stop (`writer_stop_accepted`),
\* offered once close_shard_lanes returned: every lane is closed.
WriterAcceptStop ==
    /\ writer = "requested"
    /\ (closed = Lanes \/ Mutation \in {"OpenLanes", "StopBeforeLastClose"})
    /\ writer' = "accepted"
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, closed, lateSubmit,
                    outcome >>

\* The writer reads Stop and answers Stopped (`writer_stop_consumed`).
WriterConsumeStop ==
    /\ writer = "accepted"
    /\ writer' = "consumed"
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, closed, lateSubmit,
                    outcome >>

\* The writer thread ends and is joined (`writer_joined`).
WriterJoin ==
    /\ writer = "consumed"
    /\ writer' = "joined"
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, closed, lateSubmit,
                    outcome >>

\* The writer missed its own deadline, or ended without answering Stop:
\* `shutdown_incomplete` (`writer_deadline`, `writer_stop_unconsumed`).
CoordWriterIncomplete ==
    /\ writer \in {"requested", "accepted", "consumed"}
    /\ outcome = "none"
    /\ outcome' = "incomplete"
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, writer, closed,
                    lateSubmit >>

\* The end of finish_threaded after the writer was joined: `stopped` when
\* the clients' phase was complete (StopWait::is_clean) and every step was
\* reached (StopSteps::clean), otherwise no clean stop (`shutdown_incomplete`
\* of the phase given up). Under "CleanOnWriterSuccess" the writer's success
\* is reported clean although a shard was left, under
\* "CleanAfterClientsGivenUp" although the clients' phase was given up.
CoordReport ==
    /\ writer = "joined"
    /\ outcome = "none"
    /\ outcome' = IF /\ joined = Shards \/ Mutation = "CleanOnWriterSuccess"
                     /\ \/ clients = "closed"
                        \/ Mutation = "CleanAfterClientsGivenUp"
                  THEN "clean" ELSE "incomplete"
    /\ UNCHANGED shardVars
    /\ UNCHANGED << clients, stopAsked, joined, joinsDone, writer, closed,
                    lateSubmit >>

\* A run with an outcome; a shard left running may still take steps.
Done == outcome # "none" /\ UNCHANGED vars

Next ==
    \/ ClientsPhaseEnds
    \/ \E s \in Shards : CoordSend(s)
    \/ \E s \in Shards : CoordRequestStop(s)
    \/ \E s \in Shards : ShardRecvMsg(s)
    \/ \E s \in Shards : ShardObserveEmpty(s)
    \/ \E s \in Shards : ShardCheckStop(s)
    \/ \E s \in Shards : ShardObserveStopDirect(s)
    \/ \E s \in Shards : ShardConfirmEmptyAfterStop(s)
    \/ \E s \in Shards : StoreFinishOne(s)
    \/ \E s \in Shards : ShardExitOk(s)
    \/ \E s \in Shards : ShardPanic(s)
    \/ \E s \in Shards : CoordJoin(s)
    \/ CoordJoinsDone
    \/ WriterRequestStop
    \/ \E l \in Lanes : CloseLane(l)
    \/ WriterAcceptStop
    \/ WriterConsumeStop
    \/ WriterJoin
    \/ CoordWriterIncomplete
    \/ CoordReport
    \/ Done

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ clients \in {"closing", "closed", "given_up"}
    /\ sent \in [Shards -> 0..MaxSent]
    /\ laneLen \in [Shards -> 0..LaneCap]
    /\ stopAsked \subseteq Shards
    /\ stopFlag \in [Shards -> BOOLEAN]
    /\ stopLost \in [Shards -> BOOLEAN]
    /\ drainPhase \in [Shards -> {"idle", "saw_empty", "saw_stop"}]
    /\ shardStopping \in [Shards -> BOOLEAN]
    /\ inflight \in [Shards -> 0..MaxSent]
    /\ shardState \in [Shards -> {"running"} \cup Exited]
    /\ fatalPublished \in [Shards -> BOOLEAN]
    /\ joined \subseteq Shards
    /\ joinsDone \in BOOLEAN
    /\ writer \in {"running", "requested", "accepted", "consumed", "joined"}
    /\ closed \subseteq Lanes
    /\ lateSubmit \in BOOLEAN
    /\ outcome \in {"none", "clean", "incomplete"}

StopNeverLost == \A s \in Shards : ~stopLost[s]

CleanExitDrainedAll ==
    \A s \in Shards :
        (shardState[s] = "exited_ok") => (laneLen[s] = 0 /\ inflight[s] = 0 /\ stopFlag[s])

PanicAlwaysReported ==
    \A s \in Shards : (shardState[s] = "exited_err") => fatalPublished[s]

\* The writer is asked to stop only after the join phase: all joined, or
\* the deadline passed. (Lot 12's `WriterStopsAfterShard`, which required
\* the shard to have exited, is false of the deadline path.)
WriterStopsAfterJoins ==
    writer # "running" => joinsDone

\* No shard submission is taken by the writer once it accepted Stop.
NoSubmitAfterStopAccepted == ~lateSubmit

\* Stop is accepted only once every shard lane is closed.
LanesClosedBeforeStopAccepted ==
    writer \in {"accepted", "consumed", "joined"} => closed = Lanes

\* A clean outcome: every shard joined, and the writer consumed Stop and
\* was joined. A shard left running is incomplete, never clean.
CleanOnlyWhenAllJoined ==
    outcome = "clean" => (joined = Shards /\ writer = "joined")

\* A clean outcome: nothing of the clients was given up.
CleanOnlyWhenClientsClosed ==
    outcome = "clean" => clients = "closed"

\* Reachability: the writer is stopped while a shard still runs (the
\* deadline path is in the model). Expected violated.
NeverWriterStopWithShardRunning ==
    writer # "running" => \A s \in Shards : shardState[s] # "running"

\* Reachability: a running shard sees one of its lanes closed and another
\* open (between two closes). Expected violated.
NeverPartlyClosedWhileShardRuns ==
    ~(\E s \in Shards : shardState[s] = "running" /\ laneLen[s] > 0
                        /\ \E a, b \in Lanes : a \in closed /\ b \notin closed)

=============================================================================
