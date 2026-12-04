---------------------------- MODULE MShardDetach ----------------------------
(***************************************************************************)
(* Generation closure, closing-connection fence, and shard detach fence    *)
(* for --delivery-shards K >= 1 (runtime.rs::close / finish_close,         *)
(* delivery_shard.rs::finish_detaches with O(1) terminal_by_conn (D9),     *)
(* ConnCore::closing (D7), and Owner::shard_ack_progress).                 *)
(*                                                                         *)
(* Guarantees:                                                             *)
(* 1. Once the coordinator marks generation 1 closing, the delivery shard  *)
(*    cannot enqueue any new frame onto generation 1 (D7).                 *)
(* 2. The shard signals detach `completed` only after the I/O task has     *)
(*    finished, zero shard ACKs/written events remain in flight, the O(1)  *)
(*    per-connection terminal index `terminal_by_conn` is 0 (D9), and all  *)
(*    FinishDelivery/PreparePubrel store commands for gen 1 have settled.  *)
(* 3. Generation 2 cannot attach until generation 1's detach completes.    *)
(* 4. The coordinator removes the peer of generation 1 only once the       *)
(*    detach is complete (`finish_close`), and attaches generation 2 only  *)
(*    once that peer has left the table (a takeover waits for it).         *)
(*                                                                         *)
(* 5. An ACK the shard took is finished before the detach completes: the  *)
(*    shard's owner keeps generation 1 bound until the detach, whatever   *)
(*    write report it steps first (MQTT-4.3.2-3, MQTT-4.4.0-1).            *)
(*                                                                         *)
(* With Unpublished, the ACK and the write report are not yet published    *)
(* at the start: the I/O task publishes each into the shard's inbox        *)
(* (IoPublishAck, IoPublishWritten) before it finishes, as                 *)
(* ConnCore::finish_task does before `retire` sets `finished`.             *)
(***************************************************************************)
EXTENDS Integers

CONSTANTS
    Mutation, \* "None", "WriteWhileClosing", "IgnoreTerminal", "IgnoreFinishInFlight",
              \* "AckWithoutFinish"
    Unpublished \* the I/O events are published by the task, after Init

VARIABLES
    coordClosing,
    ioFinished,
    detachSent,
    completed,
    gen2Attached,
    pendingIoAcks,
    pendingIoWritten,
    terminalQueue,
    terminalByConn,
    finishInFlight,
    wroteAfterClosing,
    shardGen,
    ackToPublish,
    writtenToPublish,
    peerRemoved, \* Runtime::finish_close removed generation 1's peer
    ownerBound,  \* the shard's owner binds the session to generation 1
    acksTaken,   \* ACKs the shard stepped
    acksFinished \* FinishDelivery commands of those ACKs committed

vars == << coordClosing, ioFinished, detachSent, completed, gen2Attached,
           pendingIoAcks, pendingIoWritten, terminalQueue, terminalByConn,
           finishInFlight, wroteAfterClosing, shardGen,
           ackToPublish, writtenToPublish, peerRemoved,
           ownerBound, acksTaken, acksFinished >>

\* What every action but the task's publications and the removal keeps.
toPublish == << ackToPublish, writtenToPublish, peerRemoved,
                ownerBound, acksTaken, acksFinished >>

B(x) == IF x THEN 1 ELSE 0

Init ==
    /\ coordClosing = FALSE
    /\ ioFinished = FALSE
    /\ detachSent = FALSE
    /\ completed = FALSE
    /\ gen2Attached = FALSE
    /\ pendingIoAcks = IF Unpublished THEN 0 ELSE 1
    /\ pendingIoWritten = IF Unpublished THEN 0 ELSE 1
    /\ ackToPublish = IF Unpublished THEN 1 ELSE 0
    /\ writtenToPublish = IF Unpublished THEN 1 ELSE 0
    /\ terminalQueue = 0
    /\ terminalByConn = 0
    /\ finishInFlight = 0
    /\ wroteAfterClosing = FALSE
    /\ shardGen = 1
    /\ peerRemoved = FALSE
    /\ ownerBound = TRUE
    /\ acksTaken = 0
    /\ acksFinished = 0

\* Coordinator Peer::set_closing / Runtime::close sets ConnCore::closing.
CoordMarkClosing ==
    /\ ~coordClosing
    /\ coordClosing' = TRUE
    /\ UNCHANGED << ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, wroteAfterClosing, shardGen >>
    /\ UNCHANGED toPublish

\* The I/O task publishes the ACK it read into the shard's inbox.
IoPublishAck ==
    /\ ~ioFinished
    /\ ackToPublish > 0
    /\ ackToPublish' = ackToPublish - 1
    /\ pendingIoAcks' = pendingIoAcks + 1
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoWritten, terminalQueue, terminalByConn,
                    finishInFlight, wroteAfterClosing, shardGen, writtenToPublish,
                    peerRemoved, ownerBound, acksTaken, acksFinished >>

\* The I/O task publishes the write report into the shard's inbox.
IoPublishWritten ==
    /\ ~ioFinished
    /\ writtenToPublish > 0
    /\ writtenToPublish' = writtenToPublish - 1
    /\ pendingIoWritten' = pendingIoWritten + 1
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, terminalQueue, terminalByConn,
                    finishInFlight, wroteAfterClosing, shardGen, ackToPublish,
                    peerRemoved, ownerBound, acksTaken, acksFinished >>

\* I/O task finishes after publishing final ACK and Written events.
IoFinish ==
    /\ coordClosing
    /\ ~ioFinished
    /\ ackToPublish = 0
    /\ writtenToPublish = 0
    /\ ioFinished' = TRUE
    /\ UNCHANGED << coordClosing, detachSent, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, wroteAfterClosing, shardGen >>
    /\ UNCHANGED toPublish

\* Runtime::finish_close sends CoordToShard::Detach once peer.io.is_finished().
CoordSendDetach ==
    /\ ioFinished
    /\ ~detachSent
    /\ detachSent' = TRUE
    /\ UNCHANGED << coordClosing, ioFinished, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, wroteAfterClosing, shardGen >>
    /\ UNCHANGED toPublish

\* ShardSink::try_submit checks !outgoing.is_closing() (and ConnCore::try_send).
ShardTryWrite ==
    /\ shardGen = 1
    /\ ~ioFinished
    /\ IF Mutation = "WriteWhileClosing" THEN
           /\ coordClosing
           /\ ~wroteAfterClosing
           /\ wroteAfterClosing' = TRUE
       ELSE
           /\ ~coordClosing
           /\ UNCHANGED wroteAfterClosing
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, shardGen >>
    /\ UNCHANGED toPublish

\* DeliveryShardWorker::drain_io_events processes ACK -> emits FinishDelivery.
\* Owner::plan_observed_puback plans the finish only while the owner binds
\* the session to the ACK's generation; otherwise the ACK is applied as
\* nothing and its credit given back.
ShardDrainIoAck ==
    /\ shardGen = 1
    /\ pendingIoAcks > 0
    /\ pendingIoAcks' = pendingIoAcks - 1
    /\ acksTaken' = acksTaken + 1
    /\ finishInFlight' = finishInFlight + B(ownerBound)
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoWritten, terminalQueue, terminalByConn,
                    wroteAfterClosing, shardGen >>
    /\ UNCHANGED << ackToPublish, writtenToPublish, peerRemoved, ownerBound,
                    acksFinished >>

\* DeliveryShardWorker::handle_written enqueues terminal input and updates terminal_by_conn.
ShardDrainIoWritten ==
    /\ shardGen = 1
    /\ pendingIoWritten > 0
    /\ pendingIoWritten' = pendingIoWritten - 1
    /\ terminalQueue' = terminalQueue + 1
    /\ terminalByConn' = terminalByConn + 1
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, finishInFlight, wroteAfterClosing, shardGen >>
    /\ UNCHANGED toPublish

\* DeliveryShardWorker::drain_inputs steps terminal input and decrements terminal_by_conn.
\* A failed write is terminal for its frame only (Owner::plan_frame_result);
\* AckWithoutFinish is the released behaviour, where the failure ended the
\* generation and unbound the session on the shard's owner.
ShardStepTerminal ==
    /\ terminalQueue > 0
    /\ terminalQueue' = terminalQueue - 1
    /\ terminalByConn' = terminalByConn - 1
    /\ ownerBound' = (ownerBound /\ Mutation # "AckWithoutFinish")
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, finishInFlight,
                    wroteAfterClosing, shardGen >>
    /\ UNCHANGED << ackToPublish, writtenToPublish, peerRemoved, acksTaken,
                    acksFinished >>

\* Writer commits and shard applies FinishDelivery store result.
ShardFinishCommit ==
    /\ finishInFlight > 0
    /\ finishInFlight' = finishInFlight - 1
    /\ acksFinished' = acksFinished + 1
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, wroteAfterClosing, shardGen >>
    /\ UNCHANGED << ackToPublish, writtenToPublish, peerRemoved, ownerBound,
                    acksTaken >>

\* DeliveryShardWorker::finish_detaches checks I/O, O(1) terminal_by_conn, and shard_ack_progress.
ShardFinishDetach ==
    /\ detachSent
    /\ ~completed
    /\ pendingIoAcks = 0
    /\ pendingIoWritten = 0
    /\ (Mutation = "IgnoreTerminal" \/ terminalByConn = 0)
    /\ (Mutation = "IgnoreFinishInFlight" \/ finishInFlight = 0)
    /\ completed' = TRUE
    /\ shardGen' = 0
    /\ ownerBound' = FALSE
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, wroteAfterClosing >>
    /\ UNCHANGED << ackToPublish, writtenToPublish, peerRemoved, acksTaken,
                    acksFinished >>

\* Runtime::finish_close removes generation 1's peer once its detach
\* completed (the `completed` load before the removal).
CoordRemovePeer ==
    /\ completed
    /\ ~peerRemoved
    /\ peerRemoved' = TRUE
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed, gen2Attached,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, wroteAfterClosing, shardGen,
                    ackToPublish, writtenToPublish, ownerBound, acksTaken,
                    acksFinished >>

\* Coordinator attaches replacement generation 2 after gen 1 detach completes
\* and its peer left the table.
CoordAttachGen2 ==
    /\ completed
    /\ peerRemoved
    /\ ~gen2Attached
    /\ gen2Attached' = TRUE
    /\ shardGen' = 2
    /\ UNCHANGED << coordClosing, ioFinished, detachSent, completed,
                    pendingIoAcks, pendingIoWritten, terminalQueue,
                    terminalByConn, finishInFlight, wroteAfterClosing >>
    /\ UNCHANGED toPublish

Terminal ==
    /\ completed
    /\ gen2Attached
    /\ pendingIoAcks = 0
    /\ pendingIoWritten = 0
    /\ terminalQueue = 0
    /\ finishInFlight = 0

Done == Terminal /\ UNCHANGED vars

Next ==
    \/ CoordMarkClosing
    \/ IoPublishAck
    \/ IoPublishWritten
    \/ IoFinish
    \/ CoordSendDetach
    \/ ShardTryWrite
    \/ ShardDrainIoAck
    \/ ShardDrainIoWritten
    \/ ShardStepTerminal
    \/ ShardFinishCommit
    \/ ShardFinishDetach
    \/ CoordRemovePeer
    \/ CoordAttachGen2
    \/ Done

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ coordClosing \in BOOLEAN
    /\ ioFinished \in BOOLEAN
    /\ detachSent \in BOOLEAN
    /\ completed \in BOOLEAN
    /\ gen2Attached \in BOOLEAN
    /\ pendingIoAcks \in 0..1
    /\ pendingIoWritten \in 0..1
    /\ terminalQueue \in 0..1
    /\ terminalByConn \in 0..1
    /\ finishInFlight \in 0..1
    /\ wroteAfterClosing \in BOOLEAN
    /\ shardGen \in {0, 1, 2}
    /\ ackToPublish \in 0..1
    /\ writtenToPublish \in 0..1
    /\ peerRemoved \in BOOLEAN
    /\ ownerBound \in BOOLEAN
    /\ acksTaken \in 0..1
    /\ acksFinished \in 0..1

NoWriteAfterClosing == ~wroteAfterClosing

TerminalIndexExact == terminalByConn = terminalQueue

NoDetachWithPendingWork ==
    completed =>
        /\ ioFinished
        /\ pendingIoAcks = 0
        /\ pendingIoWritten = 0
        /\ terminalQueue = 0
        /\ finishInFlight = 0

NoOverlapWithNextGen == gen2Attached => completed

\* The peer leaves the table only once its detach is complete.
NoRemovalBeforeDetach == peerRemoved => completed

TerminalConsistent == Terminal => shardGen = 2

\* Every ACK the shard took is finished once the detach completes.
AckFinishedBeforeDetach == completed => acksFinished = acksTaken

=============================================================================
