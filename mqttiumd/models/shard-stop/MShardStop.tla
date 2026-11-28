----------------------------- MODULE MShardStop -----------------------------
(***************************************************************************)
(* Ordered delivery-shard shutdown and panic reporting                     *)
(* (delivery_shard.rs: ShardPool::shutdown, atomic ShardClient::stop,      *)
(* DeliveryShardWorker::drain_coord_messages / run_loop, catch_unwind ->   *)
(* Notices::publish(ShardToCoord::Fatal), and Writer::Stop ordering).      *)
(*                                                                         *)
(* Guarantees:                                                             *)
(* 1. Shutdown uses an atomic stop flag outside the bounded CoordToShard   *)
(*    lane, so a saturated lane never loses the stop request.              *)
(* 2. On clean stop, the shard drains every message queued before `stop`   *)
(*    (re-checking the lane after observing `stop`, even if `Empty` was    *)
(*    observed earlier) and finishes every in-flight store command before  *)
(*    exiting.                                                             *)
(* 3. A shard panic is caught and published to the dedicated Notices fatal *)
(*    slot even if the close lane is saturated.                            *)
(* 4. The coordinator sends Writer::Stop only after every shard exits.     *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    LaneCap,    \* Bounded CoordToShard channel capacity (e.g. 2)
    MaxSent,    \* Coordinator messages sent before shutdown (e.g. 2)
    AllowPanic, \* Whether shard may panic mid-run
    Mutation    \* "None", "LaneStop", "DropInflight", "SilentPanic", "EmptyBeforeStop"

VARIABLES
    sent,
    laneLen,
    stopRequested,
    stopFlag,
    stopLost,
    drainPhase,
    shardStopping,
    inflight,
    shardState,
    fatalPublished,
    writerStopped

vars == << sent, laneLen, stopRequested, stopFlag, stopLost, drainPhase,
           shardStopping, inflight, shardState, fatalPublished,
           writerStopped >>

Init ==
    /\ sent = 0
    /\ laneLen = 0
    /\ stopRequested = FALSE
    /\ stopFlag = FALSE
    /\ stopLost = FALSE
    /\ drainPhase = "idle"
    /\ shardStopping = FALSE
    /\ inflight = 0
    /\ shardState = "running"
    /\ fatalPublished = FALSE
    /\ writerStopped = FALSE

\* Coordinator sends a CoordToShard message into the bounded lane.
CoordSend ==
    /\ ~stopRequested
    /\ sent < MaxSent
    /\ laneLen < LaneCap
    /\ sent' = sent + 1
    /\ laneLen' = laneLen + 1
    /\ UNCHANGED << stopRequested, stopFlag, stopLost, drainPhase, shardStopping,
                    inflight, shardState, fatalPublished, writerStopped >>

\* ShardPool::shutdown sets atomic `stop` outside the bounded lane.
CoordRequestStop ==
    /\ ~stopRequested
    /\ stopRequested' = TRUE
    /\ IF Mutation = "LaneStop" THEN
           IF laneLen < LaneCap THEN
               /\ stopFlag' = TRUE
               /\ UNCHANGED stopLost
           ELSE
               /\ stopLost' = TRUE
               /\ UNCHANGED stopFlag
       ELSE
           /\ stopFlag' = TRUE
           /\ UNCHANGED stopLost
    /\ UNCHANGED << sent, laneLen, drainPhase, shardStopping, inflight,
                    shardState, fatalPublished, writerStopped >>

\* DeliveryShardWorker::drain_coord_messages consumes a queued message.
ShardRecvMsg ==
    /\ shardState = "running"
    /\ drainPhase \in {"idle", "saw_stop"}
    /\ laneLen > 0
    /\ laneLen' = laneLen - 1
    /\ inflight' = inflight + 1
    /\ UNCHANGED << sent, stopRequested, stopFlag, stopLost, drainPhase,
                    shardStopping, shardState, fatalPublished, writerStopped >>

\* Non-atomic step 1: try_recv() returns Empty before the worker checks `stop`.
ShardObserveEmpty ==
    /\ shardState = "running"
    /\ ~shardStopping
    /\ drainPhase = "idle"
    /\ laneLen = 0
    /\ drainPhase' = "saw_empty"
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    shardStopping, inflight, shardState, fatalPublished,
                    writerStopped >>

\* Non-atomic step 2: after Empty, the worker loads atomic `stop`.
\* Under "EmptyBeforeStop" (the buggy order), seeing stopFlag=TRUE sets
\* shardStopping immediately without re-draining messages enqueued since Empty.
\* Under the fixed order, it records stop_observed ("saw_stop") and loops back
\* to try_recv() to drain any message enqueued before stop was stored.
ShardCheckStop ==
    /\ shardState = "running"
    /\ ~shardStopping
    /\ drainPhase = "saw_empty"
    /\ IF stopFlag THEN
           IF Mutation = "EmptyBeforeStop" THEN
               /\ shardStopping' = TRUE
               /\ drainPhase' = "idle"
           ELSE
               /\ UNCHANGED shardStopping
               /\ drainPhase' = "saw_stop"
       ELSE
           /\ UNCHANGED shardStopping
           /\ drainPhase' = "idle"
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    inflight, shardState, fatalPublished, writerStopped >>

\* Worker enters drain_coord_messages and observes `stop` already TRUE up front.
ShardObserveStopDirect ==
    /\ shardState = "running"
    /\ ~shardStopping
    /\ drainPhase = "idle"
    /\ stopFlag
    /\ drainPhase' = "saw_stop"
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    shardStopping, inflight, shardState, fatalPublished,
                    writerStopped >>

\* After observing `stop` TRUE, try_recv() returns Empty: safe to mark stopping.
ShardConfirmEmptyAfterStop ==
    /\ shardState = "running"
    /\ ~shardStopping
    /\ drainPhase = "saw_stop"
    /\ (laneLen = 0 \/ Mutation = "DropInflight")
    /\ shardStopping' = TRUE
    /\ drainPhase' = "idle"
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    inflight, shardState, fatalPublished, writerStopped >>

\* Writer finishes one in-flight store command for the shard.
StoreFinishOne ==
    /\ shardState = "running"
    /\ inflight > 0
    /\ inflight' = inflight - 1
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    drainPhase, shardStopping, shardState, fatalPublished,
                    writerStopped >>

\* run_loop exits cleanly once stopping and all in-flight store work drained
\* (run_loop does not inspect the channel again once `stopping` is set).
ShardExitOk ==
    /\ shardState = "running"
    /\ shardStopping
    /\ (inflight = 0 \/ Mutation = "DropInflight")
    /\ shardState' = "exited_ok"
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    drainPhase, shardStopping, inflight, fatalPublished,
                    writerStopped >>

\* catch_unwind catches a shard panic and publishes ShardToCoord::Fatal to Notices.
ShardPanic ==
    /\ AllowPanic
    /\ shardState = "running"
    /\ shardState' = "exited_err"
    /\ fatalPublished' = IF Mutation = "SilentPanic" THEN FALSE ELSE TRUE
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    drainPhase, shardStopping, inflight, writerStopped >>

\* Coordinator stops the Writer only after ShardPool::shutdown joins all shards.
CoordStopWriter ==
    /\ stopRequested
    /\ shardState \in {"exited_ok", "exited_err"}
    /\ ~writerStopped
    /\ writerStopped' = TRUE
    /\ UNCHANGED << sent, laneLen, stopRequested, stopFlag, stopLost,
                    drainPhase, shardStopping, inflight, shardState,
                    fatalPublished >>

Done == writerStopped /\ UNCHANGED vars

Next ==
    \/ CoordSend
    \/ CoordRequestStop
    \/ ShardRecvMsg
    \/ ShardObserveEmpty
    \/ ShardCheckStop
    \/ ShardObserveStopDirect
    \/ ShardConfirmEmptyAfterStop
    \/ StoreFinishOne
    \/ ShardExitOk
    \/ ShardPanic
    \/ CoordStopWriter
    \/ Done

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ sent \in 0..MaxSent
    /\ laneLen \in 0..LaneCap
    /\ stopRequested \in BOOLEAN
    /\ stopFlag \in BOOLEAN
    /\ stopLost \in BOOLEAN
    /\ drainPhase \in {"idle", "saw_empty", "saw_stop"}
    /\ shardStopping \in BOOLEAN
    /\ inflight \in 0..MaxSent
    /\ shardState \in {"running", "exited_ok", "exited_err"}
    /\ fatalPublished \in BOOLEAN
    /\ writerStopped \in BOOLEAN

StopNeverLost == ~stopLost

CleanExitDrainedAll ==
    (shardState = "exited_ok") => (laneLen = 0 /\ inflight = 0 /\ stopFlag)

WriterStopsAfterShard ==
    writerStopped => shardState \in {"exited_ok", "exited_err"}

PanicAlwaysReported ==
    (shardState = "exited_err") => fatalPublished

=============================================================================
