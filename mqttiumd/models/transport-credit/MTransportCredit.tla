-------------------------- MODULE MTransportCredit --------------------------
(***************************************************************************)
(* MTransportCredit: the frames the core and a delivery shard hand to the  *)
(* transport task of one connection, the receipts that come back, the      *)
(* flush of what was admitted before a close and the facts of that close,  *)
(* as written in crates/mqttiumd/src/net.rs (`ConnCore`, `OutgoingState`,  *)
(* `ToCoreState`, `StalledState`, `Task`, `ShardIoRoute`), net/tls.rs      *)
(* (`Task`, `Machine`), net/reactor.rs (`retire`), runtime/sink.rs         *)
(* (`Sink::try_submit`) and runtime.rs (`collect_written`, `close`,        *)
(* `finish_close`, the closing flush and the close facts).                 *)
(*                                                                         *)
(* Scope: one connection. The coordinator produces frames and consumes the *)
(* receipts of its own; with WithShard a delivery shard is a second        *)
(* producer (`OutgoingHandle::try_send_outgoing`) whose tracked frames     *)
(* hold a reservation (`ShardIoRoute::writes`) until their terminal        *)
(* receipt reaches its inbox (`ShardIoRoute::written_event`).              *)
(*                                                                         *)
(* There is no credit counter. What bounds the frames in flight is the     *)
(* output queue (`OutgoingState::queue`, OUTPUT_SLOTS):                    *)
(* `ConnCore::try_send_outgoing` refuses with Full and the effect stays in *)
(* the producer's outbox. What bounds the receipts is the task:            *)
(*                                                                         *)
(*   - a turn writes frames and collects their receipts, then offers the   *)
(*     receipts to the lane in order, under one lock, without blocking     *)
(*     (`ConnCore::flush_reports`); a turn offers them at the latest when  *)
(*     BURST of them wait; the receipts of a shard's frames go to its      *)
(*     inbox, whose room the reservation already holds;                    *)
(*   - the receipts the lane refused stay in `StalledState::reports`, and  *)
(*     no frame is taken while one is there; the frames already in         *)
(*     progress go on;                                                     *)
(*   - one write may carry several frames that have no expiry              *)
(*     (`ConnCore::pop_outgoing_batch`): they complete together, and when *)
(*     the task ends during the write, the frames whose every byte left    *)
(*     are Complete and the rest Failed (`Active::retire_written`);        *)
(*   - a receipt refused for RESULT_WAIT ends the task                     *)
(*     ("write_result_queue_full"), as a write that exceeds WRITE_TIMEOUT  *)
(*     does. The write's budget is judged only after an attempt that      *)
(*     leaves bytes outstanding: a write the socket takes whole is        *)
(*     complete whatever the clock reads (DeadlineAfterLastByte is the    *)
(*     released rule, which judged it after the last byte too).           *)
(*                                                                         *)
(* A frame is tracked when it asks for its receipt (a correlation and a    *)
(* report other than `WriteReport::None`): it gets Started at its first    *)
(* byte when it carries an expiry, and one terminal receipt: NotStarted    *)
(* (expired with no byte sent), Complete or Failed. An untracked frame     *)
(* (`WriteReport::None`, no correlation: a QoS 1 or 2 PUBLISH of the       *)
(* product without expiry, a PINGRESP) gets no receipt at all; its         *)
(* failure is an uncorrelated one that only says the transport ended,      *)
(* which the end of the task says too: the model emits none.               *)
(*                                                                         *)
(* A task that ends runs `ConnCore::finish_task`, in two critical          *)
(* sections. Under the output lock the queue is sealed (`accepting_frames`)*)
(* and emptied: no frame is accepted afterwards. Then the pending receipts *)
(* (those the turn held and those `Task::finish` retired from a partly     *)
(* written batch), in order, and Failed for the frames in progress and for *)
(* the frames that were in the queue, each through the one router of its  *)
(* owner: a shard's to its inbox, the coordinator's to its lane past the   *)
(* slots of a lane the core has not emptied (nothing follows them). A      *)
(* frame the task took and could not start (a bad expiry offset, a TLS     *)
(* frame that cannot be sealed) is a frame in progress. `retire` sets      *)
(* `Link::finished` after that.                                            *)
(*                                                                         *)
(* Every admitted frame has a sequence number, its order of admission (the *)
(* frame's number here). The task publishes a watermark: the highest       *)
(* number such that every frame up to it finished on the wire (Complete    *)
(* or NotStarted, tracked or not) and the task holds no receipt any more.  *)
(* With WithFlush the core may begin a closing flush (the peer ended its   *)
(* input, or the core queued a closing reply): it latches the close facts, *)
(* stops the shard's admission (`closing`) and waits until the watermark   *)
(* reaches what was admitted then, the clock's fallback, or the end of the *)
(* task.                                                                   *)
(*                                                                         *)
(* The core removes a frame from `Runtime::frames` when it reads its       *)
(* terminal receipt. `finish_close` waits for the end of the task and an   *)
(* empty lane while a tracked frame of the coordinator remains, and with a *)
(* shard for its detach, then fails every frame the connection still has   *)
(* in the table, which by then is none, and removes the peer.              *)
(*                                                                         *)
(* WireProgress, the input lane, the scheduling of the task and the time   *)
(* of the flush beyond one tick of the clock are not here: a task step may *)
(* happen at any time. The history of the verifier (prefix h) is read by   *)
(* no guard.                                                               *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    NumFrames,  \* frames admitted on this connection, all producers
    OutSlots,   \* capacity of the output queue (OUTPUT_SLOTS)
    WrittenCap, \* capacity of the receipt lane (WRITTEN_SLOTS)
    Burst,      \* receipts of a turn that force an offer (BURST)
    Coalesce,   \* frames one write may carry (MAX_COALESCE_FRAMES)
    Writable,   \* the socket: "always", "never", or "any" (it changes)
    Preserve,   \* the released close: a correlated PUBLISH above QoS 0 waits
    WithShard,  \* a delivery shard is a second producer
    WithFlush,  \* untracked frames, the closing flush and the close facts
    Mutation    \* "none" or the name of a model mutation

Mutations == {"none", "DoubleReceipt", "LostReceiptOnClose", "NoCloseSweep",
              "FinishedFirst", "TakeWhilePending", "FlushNewestFirst",
              "DropUnsealedFrame", "NoSealAtFinish", "DropAtFinish",
              "UnroutedStalledShard", "SingleChunkBeforeSweep", "CoordOnlyCutoff",
              "UnlatchedRefusalObservedAt", "TimeoutOverwritesCause",
              "SingleFrameFailedAtDeadline", "EndFactsAfterDrain",
              "CloseWaitsForPublicationsOnly", "ReplyClockAtNextVisit",
              "DeadlineAfterLastByte"}

ASSUME /\ NumFrames \in Nat \ {0} /\ OutSlots \in Nat \ {0}
       /\ WrittenCap \in Nat \ {0}
       /\ Burst \in Nat \ {0} /\ Coalesce \in Nat \ {0}
       /\ Writable \in {"always", "never", "any"}
       /\ Preserve \in BOOLEAN /\ WithShard \in BOOLEAN /\ WithFlush \in BOOLEAN
       /\ Mutation \in Mutations

Frames == 1..NumFrames
Terminals == {"NotStarted", "Complete", "Failed"}
Receipts == [frame : Frames, kind : Terminals \cup {"Started"}]
Causes == {"none", "input_end", "refusal", "write_fail", "core_close", "task_end", "fallback"}

VARIABLES
    next,       \* first frame number not admitted yet
    owner,      \* per frame: "none", "coord" or "shard"
    rmode,      \* per frame: "Complete" (tracked) or "None" (WriteReport::None)
    kind,       \* per frame: "pub" (a publication) or "ack" (PUBREL, an acknowledgement)
    pendingF,   \* Runtime::frames: tracked frames of the coordinator without a result
    result,     \* per frame: the terminal result the core queued, or "none"
    peer,       \* the connection is in Runtime::peers
    retire,     \* the core began the retirement (`retire_code` is set)
    fault,      \* the core read a terminal receipt it cannot correlate
    cancelled,  \* ConnCore::cancelled, set by the core
    closing,    \* ConnCore::closing: a shard's frame is refused
    accepting,  \* OutgoingState::accepting_frames
    out,        \* OutgoingState::queue
    written,    \* ToCoreState::written
    shardWrites, \* ShardIoRoute::writes: reserved, no terminal receipt routed
    shardInbox, \* ShardIoRoute::inbox: receipts the shard has not read
    shardResult, \* per frame: the terminal outcome the shard read, or "none"
    tpc,        \* the task: "run", "finRetire", "finSeal", "finPublish", "finFlag", "done"
    active,     \* the frames in progress: one write, in queue order
    phase,      \* of the frames in progress: "new", "started", "written"
    reports,    \* receipts not in a lane yet, oldest first
    stalledN,   \* how many of them the lane refused: StalledState::reports
    finished,   \* Link::finished
    writable,   \* the socket accepts bytes
    wireSeq,    \* the task: every frame up to it finished on the wire
    publishedSeq, \* ConnCore::published_seq, the watermark
    flushTarget, \* the frames the closing flush waits for: 1..flushTarget
    closeCause, \* the close facts: the code latched
    closeObservedAt, \* the close facts: the session clock latched, -1 none
    tick,       \* the session clock: 0, then 1 while a flush waits
    endRead,    \* on_input_ended: "no", "read" (its facts decided, inputs draining), "done"
    endTick,    \* on_input_ended: the session clock it read
    hProduced,  \* per frame: terminal outcomes the task produced
    hFact,      \* per frame: the terminal receipt published into the lane
    hShardFact, \* per frame: the terminal receipt routed to the shard
    hWireDone,  \* per frame: every byte left, or it expired before the first
    hLateStart, \* a Started was published after the terminal of its frame
    hAfterEnd,  \* a receipt was published after `finished` was set
    hRefused,   \* the full lane refused a receipt of the ending task
    hFirstCause, \* the first close decision
    hDecisionTick, \* the clock at the first close decision, -1 none
    hFlushEnd   \* a flush ended as done: "none", "done", or "short" (a frame unwritten)

coreVars == <<next, owner, rmode, kind, pendingF, result, peer, retire, fault>>
shardVars == <<shardWrites, shardInbox, shardResult>>
taskVars == <<tpc, active, phase, reports, stalledN, finished>>
flushVars == <<closing, wireSeq, publishedSeq, flushTarget, closeCause, closeObservedAt, tick,
               endRead, endTick>>
histVars == <<hProduced, hFact, hShardFact, hWireDone, hLateStart, hAfterEnd, hRefused,
              hFirstCause, hDecisionTick, hFlushEnd>>
vars == <<coreVars, cancelled, accepting, out, written, shardVars, taskVars, writable,
          flushVars, histVars>>

Accepted == 1..(next - 1)
Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b
Tracked(f) == rmode[f] = "Complete"
\* The receipts of the lane before its first Failed have been read.
FactsRead == IF written = <<>> THEN TRUE ELSE Head(written).kind = "Failed"
Free == WrittenCap - Len(written)
Receipt(f, k) == [frame |-> f, kind |-> k]
ReceiptsFor(s, k) == [i \in 1..Len(s) |-> Receipt(s[i], k)]
TrackedOf(s) == SelectSeq(s, LAMBDA f : rmode[f] = "Complete")
ToCore(s) == SelectSeq(s, LAMBDA r : owner[r.frame] = "coord")
ToShard(s) == SelectSeq(s, LAMBDA r : owner[r.frame] = "shard")
\* The released close: Runtime::close before the drain to empty.
ReleasedClose == Mutation \in {"SingleChunkBeforeSweep", "NoCloseSweep"}
\* The modes a producer may choose.
RModes == IF WithFlush THEN {"Complete", "None"} ELSE {"Complete"}
\* The frames of a set in increasing order.
InOrder(S) == CHOOSE s \in [1..Cardinality(S) -> S] :
                 \A i, j \in 1..Cardinality(S) : i < j => s[i] < s[j]

Init ==
    /\ next = 1 /\ owner = [f \in Frames |-> "none"]
    /\ rmode = [f \in Frames |-> "Complete"] /\ kind = [f \in Frames |-> "pub"]
    /\ pendingF = {} /\ result = [f \in Frames |-> "none"]
    /\ peer = TRUE /\ retire = FALSE /\ fault = FALSE
    /\ cancelled = FALSE /\ closing = FALSE /\ accepting = TRUE
    /\ out = <<>> /\ written = <<>>
    /\ shardWrites = {} /\ shardInbox = <<>> /\ shardResult = [f \in Frames |-> "none"]
    /\ tpc = "run" /\ active = <<>> /\ phase = "new"
    /\ reports = <<>> /\ stalledN = 0
    /\ finished = FALSE
    /\ writable = (Writable # "never")
    /\ wireSeq = 0 /\ publishedSeq = 0 /\ flushTarget = 0
    /\ closeCause = "none" /\ closeObservedAt = -1 /\ tick = 0
    /\ endRead = "no" /\ endTick = 0
    /\ hProduced = [f \in Frames |-> 0] /\ hFact = [f \in Frames |-> "none"]
    /\ hShardFact = [f \in Frames |-> "none"] /\ hWireDone = [f \in Frames |-> FALSE]
    /\ hLateStart = FALSE /\ hAfterEnd = FALSE /\ hRefused = FALSE
    /\ hFirstCause = "none" /\ hDecisionTick = -1 /\ hFlushEnd = "none"

\* The first terminal kind of frame f among the receipts `pub`.
FirstTerminal(pub, f, old) ==
    LET at == {i \in 1..Len(pub) : pub[i].frame = f /\ pub[i].kind \in Terminals}
    IN IF at = {} \/ old # "none" THEN old
       ELSE pub[CHOOSE i \in at : \A j \in at : i <= j].kind

\* The task puts the receipts `pub` into the lane of the coordinator and
\* `rs` into the inbox of the shard, in order, under one lock each: nothing
\* of the core or the shard happens between two of the same owner. The
\* code pushes the shard's first; one step here, since no guard reads the
\* order of the lane and the inbox: what is claimed is the order of each
\* owner's receipts, not an order between owners. The shard's router
\* (`written_event`) passes a receipt only for a frame it reserved, and a
\* terminal one ends the reservation.
Emit(pub, rs) ==
    LET sh == SelectSeq(rs, LAMBDA r : r.frame \in shardWrites)
    IN
    /\ written' = written \o pub
    /\ shardInbox' = shardInbox \o sh
    /\ shardWrites' = shardWrites \ {sh[i].frame : i \in {j \in 1..Len(sh) : sh[j].kind \in Terminals}}
    /\ hFact' = [f \in Frames |-> FirstTerminal(pub, f, hFact[f])]
    /\ hShardFact' = [f \in Frames |-> FirstTerminal(sh, f, hShardFact[f])]
    /\ hLateStart' =
          (hLateStart \/ \E i \in 1..Len(pub) :
              /\ pub[i].kind = "Started"
              /\ \/ hFact[pub[i].frame] # "none"
                 \/ \E j \in 1..(i - 1) :
                       pub[j].frame = pub[i].frame /\ pub[j].kind \in Terminals)
    /\ hAfterEnd' = (hAfterEnd \/ (finished /\ (Len(pub) > 0 \/ Len(sh) > 0)))

\* The task decided the terminal outcome of each frame of `s`.
Produced(s) ==
    hProduced' = [f \in Frames |->
                     IF \E i \in 1..Len(s) : s[i] = f THEN hProduced[f] + 1
                     ELSE hProduced[f]]

\* The close facts are latched once, at the first close decision: the
\* code and the session clock. TimeoutOverwritesCause lets the failure of
\* a write replace the code; UnlatchedRefusalObservedAt leaves the clock
\* of a closing reply unlatched until the retirement.
Latch(cause) ==
    IF ~WithFlush
    THEN UNCHANGED <<closeCause, closeObservedAt, hFirstCause, hDecisionTick>>
    ELSE /\ closeCause' =
               IF closeCause = "none"
                  \/ (Mutation = "TimeoutOverwritesCause" /\ cause = "write_fail")
               THEN cause ELSE closeCause
         /\ closeObservedAt' = IF closeObservedAt = -1 THEN tick ELSE closeObservedAt
         /\ hFirstCause' = IF hFirstCause = "none" THEN cause ELSE hFirstCause
         /\ hDecisionTick' = IF hDecisionTick = -1 THEN tick ELSE hDecisionTick

\* The core starts the retirement: `Connection::close` cancels the task;
\* `closing` refuses a shard's frame from now on.
Retire(cause) ==
    /\ retire' = TRUE /\ cancelled' = TRUE /\ closing' = TRUE
    /\ Latch(cause)

\* Whether the flush of the frames 1..target is done: the watermark, or,
\* in CoordOnlyCutoff, the coordinator's table alone.
FlushDone(target) ==
    IF Mutation = "CoordOnlyCutoff"
    THEN \A f \in pendingF : f > target
    ELSE publishedSeq >= target

\* A flush ends as done: "short" if it left a frame of 1..target unwritten.
CutShort(target) ==
    hFlushEnd' = IF hFlushEnd = "short" \/ \E f \in 1..target : ~hWireDone[f]
                 THEN "short" ELSE "done"

(***************************************************************************)
(* The producers.                                                          *)
(***************************************************************************)

\* Sink::try_submit: `try_send_outgoing`, then `frames.insert` for a
\* tracked frame. A full queue refuses with Full and the effect stays in
\* the outbox: the absence of this step. A sealed queue answers
\* Disconnected: the core then closes the connection, which is CoreClose.
\* The coordinator may queue after a closing flush began: such a frame is
\* above the flush's target and is not waited for. A tracked frame is a
\* publication or another frame (a PUBREL, an acknowledgement, a CONNACK);
\* the close treats both alike, so the kind is chosen only where the
\* released close told them apart (CloseWaitsForPublicationsOnly): the
\* choice would only duplicate states elsewhere.
Kinds(m) ==
    IF Mutation = "CloseWaitsForPublicationsOnly" /\ m = "Complete"
    THEN {"pub", "ack"} ELSE {"pub"}

CoreSubmit ==
    /\ peer /\ ~retire /\ next <= NumFrames
    /\ accepting /\ Len(out) < OutSlots
    /\ \E m \in RModes :
          /\ rmode' = [rmode EXCEPT ![next] = m]
          /\ pendingF' = IF m = "Complete" THEN pendingF \cup {next} ELSE pendingF
          /\ \E k \in Kinds(m) : kind' = [kind EXCEPT ![next] = k]
    /\ owner' = [owner EXCEPT ![next] = "coord"]
    /\ out' = Append(out, next)
    /\ next' = next + 1
    /\ UNCHANGED <<result, peer, retire, fault, cancelled, accepting, written, shardVars,
                   taskVars, writable, flushVars, histVars>>

\* OutgoingHandle::try_send_outgoing: the shard's frame, refused once the
\* connection is closing, under the lock that admits it
\* (`ConnCore::try_send`); a tracked one reserves its receipt
\* (`ShardIoRoute::reserve_write`).
ShardSubmit ==
    /\ WithShard /\ ~closing /\ next <= NumFrames
    /\ accepting /\ Len(out) < OutSlots
    /\ \E m \in RModes :
          /\ rmode' = [rmode EXCEPT ![next] = m]
          /\ shardWrites' = IF m = "Complete" THEN shardWrites \cup {next} ELSE shardWrites
    /\ owner' = [owner EXCEPT ![next] = "shard"]
    /\ out' = Append(out, next)
    /\ next' = next + 1
    /\ UNCHANGED <<kind, pendingF, result, peer, retire, fault, cancelled, accepting, written,
                   shardInbox, shardResult, taskVars, writable, flushVars, histVars>>

\* The shard reads one event of its inbox.
ShardCollect ==
    /\ WithShard /\ shardInbox # <<>>
    /\ LET r == Head(shardInbox)
       IN shardResult' = IF r.kind = "Started" THEN shardResult
                         ELSE [shardResult EXCEPT ![r.frame] =
                                  IF @ = "none" THEN r.kind ELSE "twice"]
    /\ shardInbox' = Tail(shardInbox)
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardWrites, taskVars,
                   writable, flushVars, histVars>>

(***************************************************************************)
(* The core.                                                               *)
(***************************************************************************)

\* collect_written, one receipt. A terminal receipt removes its frame
\* from the table and queues its result; Failed is queued whether or not
\* the frame is still there, and closes the connection. Complete for a
\* frame that is not in the table of a live peer is the fault
\* "uncorrelated_frame_result".
CoreCollect ==
    /\ peer /\ written # <<>>
    /\ LET r == Head(written)
           f == r.frame
           known == f \in pendingF
       IN /\ written' = Tail(written)
          /\ IF r.kind = "Started"
             THEN UNCHANGED <<pendingF, result, retire, fault, cancelled, closing,
                              closeCause, closeObservedAt, hFirstCause, hDecisionTick>>
             ELSE /\ pendingF' = pendingF \ {f}
                  /\ result' = IF known \/ r.kind = "Failed"
                               THEN [result EXCEPT ![f] = IF @ = "none" THEN r.kind ELSE "twice"]
                               ELSE result
                  /\ fault' = (fault \/ (r.kind = "Complete" /\ ~known))
                  /\ IF r.kind = "Failed"
                     THEN Retire("write_fail")
                     ELSE UNCHANGED <<retire, cancelled, closing, closeCause,
                                      closeObservedAt, hFirstCause, hDecisionTick>>
    /\ UNCHANGED <<next, owner, rmode, kind, peer, accepting, out, shardVars, taskVars,
                   writable, wireSeq, publishedSeq, flushTarget, tick, endRead, endTick,
                   hProduced, hFact, hShardFact, hWireDone, hLateStart, hAfterEnd, hRefused,
                   hFlushEnd>>

\* Runtime::close for a reason of the core's own: a deadline, a protocol
\* error, a takeover, a submission the sealed queue refused.
CoreClose ==
    /\ peer /\ ~retire
    /\ Retire("core_close")
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq,
                   flushTarget, tick, endRead, endTick, hProduced, hFact, hShardFact,
                   hWireDone, hLateStart, hAfterEnd, hRefused, hFlushEnd>>

\* The core learns that the task ended from its input lane: `finish_task`
\* left `Incoming::Closed` there, or the lane answers Disconnected.
CoreObserveEnd ==
    /\ peer /\ ~retire /\ tpc \in {"finFlag", "done"}
    /\ Retire("task_end")
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq,
                   flushTarget, tick, endRead, endTick, hProduced, hFact, hShardFact,
                   hWireDone, hLateStart, hAfterEnd, hRefused, hFlushEnd>>

\* Arms the closing flush of the frames admitted so far
\* (`ConnCore::arm_flush` sets `closing` and reads the target under the
\* lock that admits a frame, then the watermark): done already, the
\* retirement begins at once.
ArmFlush ==
    /\ closing' = TRUE
    /\ flushTarget' = next - 1
    /\ IF FlushDone(next - 1)
       THEN retire' = TRUE /\ cancelled' = TRUE /\ CutShort(next - 1)
       ELSE UNCHANGED <<retire, cancelled, hFlushEnd>>

\* The core queued a closing reply (a refusal, its own DISCONNECT, a
\* takeover: `Peer::set_closing`) and decides the close now: its code, its
\* instant and the session clock are latched, and the flush armed
\* (Runtime::begin_closing_flush). A peer whose facts are latched takes no
\* second decision: its end keeps the first.
\* UnlatchedRefusalObservedAt: the clock is latched by the retirement,
\* which follows at once when the flush is done.
\* ReplyClockAtNextVisit: `set_closing` records the code and the instant
\* and marks the connection closing; the session clock is read, and the
\* flush armed, at the next visit of the connection (CoreSettleReply).
CoreBeginFlush ==
    /\ WithFlush /\ peer /\ ~retire /\ closeCause = "none"
    /\ closeCause' = "refusal"
    /\ hFirstCause' = IF hFirstCause = "none" THEN "refusal" ELSE hFirstCause
    /\ hDecisionTick' = IF hDecisionTick = -1 THEN tick ELSE hDecisionTick
    /\ IF Mutation = "ReplyClockAtNextVisit"
       THEN /\ closing' = TRUE
            /\ UNCHANGED <<closeObservedAt, flushTarget, retire, cancelled, hFlushEnd>>
       ELSE /\ closeObservedAt' =
                  IF Mutation = "UnlatchedRefusalObservedAt" /\ ~FlushDone(next - 1)
                  THEN -1 ELSE tick
            /\ ArmFlush
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq, tick,
                   endRead, endTick, hProduced, hFact, hShardFact, hWireDone, hLateStart,
                   hAfterEnd, hRefused>>

\* ReplyClockAtNextVisit: the visit of the connection after the reply was
\* decided (`Runtime::settle_closing`) reads the session clock and arms
\* the flush.
CoreSettleReply ==
    /\ Mutation = "ReplyClockAtNextVisit"
    /\ peer /\ ~retire /\ closeCause = "refusal" /\ closeObservedAt = -1
    /\ closeObservedAt' = tick
    /\ ArmFlush
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq, closeCause,
                   tick, endRead, endTick, hProduced, hFact, hShardFact, hWireDone,
                   hLateStart, hAfterEnd, hRefused, hFirstCause, hDecisionTick>>

\* Runtime::on_input_ended, in two steps: the peer ended its input and
\* nothing was decided before, so the end is the decision, read now with
\* the session clock; then the inputs already queued are applied
\* (`drain_inputs`: a refusal among them queues its reply, a protocol
\* error closes), while the task writes; then the flush of everything
\* owed is armed (CoreInputEndLatch). The end's facts are latched at the
\* read, before the drain, so that whatever the drain decides keeps them.
\* EndFactsAfterDrain keeps them in a local variable through the drain
\* and writes them after it only if the peer did not begin its
\* retirement meanwhile.
CoreInputEndRead ==
    /\ WithFlush /\ peer /\ ~retire /\ endRead = "no" /\ closeCause = "none"
    /\ endRead' = "read" /\ endTick' = tick
    /\ hFirstCause' = IF hFirstCause = "none" THEN "input_end" ELSE hFirstCause
    /\ hDecisionTick' = IF hDecisionTick = -1 THEN tick ELSE hDecisionTick
    /\ IF Mutation = "EndFactsAfterDrain"
       THEN UNCHANGED <<closeCause, closeObservedAt>>
       ELSE closeCause' = "input_end" /\ closeObservedAt' = tick
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, taskVars, writable,
                   closing, wireSeq, publishedSeq, flushTarget, tick, hProduced, hFact,
                   hShardFact, hWireDone, hLateStart, hAfterEnd, hRefused, hFlushEnd>>

\* After the drain: begin_closing_flush for the end, unless the drain
\* began the retirement (its facts are latched then). EndFactsAfterDrain
\* writes the end's facts here, in place of a reply's, when the peer did
\* not begin its retirement.
CoreInputEndLatch ==
    /\ peer /\ endRead = "read"
    /\ endRead' = "done"
    /\ IF retire
       THEN UNCHANGED <<closing, flushTarget, closeCause, closeObservedAt, retire, cancelled,
                        hFlushEnd>>
       ELSE /\ IF Mutation = "EndFactsAfterDrain"
               THEN closeCause' = "input_end" /\ closeObservedAt' = endTick
               ELSE UNCHANGED <<closeCause, closeObservedAt>>
            /\ ArmFlush
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq, tick,
                   endTick, histVars>>

\* The watermark reached the target (`Connection::flush_complete`, read in
\* `connections_at`): the retirement begins under the latched facts.
CoreFlushComplete ==
    /\ WithFlush /\ peer /\ closing /\ ~retire /\ flushTarget > 0
    /\ FlushDone(flushTarget)
    /\ Retire("none") /\ CutShort(flushTarget)
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq,
                   flushTarget, tick, endRead, endTick, hProduced, hFact, hShardFact,
                   hWireDone, hLateStart, hAfterEnd, hRefused>>

\* The session clock moves while a connection is closing.
ClockAdvances ==
    /\ WithFlush /\ peer /\ closing /\ ~retire /\ tick = 0
    /\ tick' = 1
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, taskVars,
                   writable, closing, wireSeq, publishedSeq, flushTarget, closeCause,
                   closeObservedAt, endRead, endTick, histVars>>

\* CLOSE_FLUSH_FALLBACK, from the latched decision: the retirement begins.
CoreFlushFallback ==
    /\ WithFlush /\ peer /\ closing /\ ~retire /\ tick = 1
    /\ Retire("fallback")
    /\ UNCHANGED <<next, owner, rmode, kind, pendingF, result, peer, fault, accepting, out,
                   written, shardVars, taskVars, writable, wireSeq, publishedSeq,
                   flushTarget, tick, endRead, endTick, hProduced, hFact, hShardFact,
                   hWireDone, hLateStart, hAfterEnd, hRefused, hFlushEnd>>

\* finish_close: once the task has finished and the lane is read to empty
\* (`collect_written_to_empty`) while a tracked frame of the coordinator
\* remains, whatever its kind, and with a shard once it read every
\* receipt (its detach), every frame the connection still has in the
\* table gets Failed and the peer is removed; its lanes are not read
\* again. The released close (SingleChunkBeforeSweep, and NoCloseSweep
\* with it) waited only with Preserve, up to the lane's first Failed, and
\* otherwise swept after one chunk of the lane: here at any instant, which
\* includes that one. CloseWaitsForPublicationsOnly waits only while a
\* publication remains: a PUBREL or an acknowledgement whose receipt the
\* task still holds is swept. NoCloseSweep removes the peer and leaves the
\* frames.
CoreFinishClose ==
    /\ peer /\ retire
    /\ IF ReleasedClose
       THEN Preserve => pendingF = {} \/ (finished /\ FactsRead)
       ELSE /\ \/ IF Mutation = "CloseWaitsForPublicationsOnly"
                  THEN \A f \in pendingF : kind[f] # "pub"
                  ELSE pendingF = {}
               \/ finished /\ written = <<>>
            /\ WithShard => finished /\ shardInbox = <<>>
    /\ peer' = FALSE
    /\ IF Mutation = "NoCloseSweep"
       THEN UNCHANGED <<pendingF, result>>
       ELSE /\ pendingF' = {}
            /\ result' = [f \in Frames |->
                             IF f \in pendingF
                             THEN (IF result[f] = "none" THEN "Failed" ELSE "twice")
                             ELSE result[f]]
    /\ UNCHANGED <<next, owner, rmode, kind, retire, fault, cancelled, accepting, out, written,
                   shardVars, taskVars, writable, flushVars, histVars>>

(***************************************************************************)
(* The task, while it runs.                                                *)
(***************************************************************************)

\* pop_outgoing_batch: one frame, or the first frames of the queue for one
\* write. No frame is taken while a receipt the lane refused is pending,
\* and a turn that holds Burst receipts offers them first.
\* TakeWhilePending ignores the refused receipts.
TaskTake ==
    /\ tpc = "run" /\ active = <<>> /\ out # <<>>
    /\ stalledN = 0 \/ Mutation = "TakeWhilePending"
    /\ Len(reports) - stalledN < Burst
    /\ \E n \in 1..Min(Coalesce, Len(out)) :
          /\ active' = SubSeq(out, 1, n)
          /\ out' = SubSeq(out, n + 1, Len(out))
    /\ phase' = "new"
    /\ UNCHANGED <<coreVars, cancelled, accepting, written, shardVars, tpc, reports,
                   stalledN, finished, writable, flushVars, histVars>>

\* The watermark after a step of the task that leaves `rep` held: the
\* frames finished on the wire, once the task holds no receipt
\* (`ConnCore::advance_published_seq`, at the end of an output turn).
Advance(rep, wire) == publishedSeq' = IF rep = <<>> THEN wire ELSE publishedSeq

\* prepare_expiry before the first byte: the frame is disposed of with
\* NotStarted and the connection goes on. A frame with an expiry is a
\* tracked publication, written alone.
TaskNotStarted ==
    /\ tpc = "run" /\ Len(active) = 1 /\ phase = "new" /\ Tracked(active[1])
    /\ kind[active[1]] = "pub"
    /\ reports' = Append(reports, Receipt(active[1], "NotStarted"))
    /\ Produced(active)
    /\ hWireDone' = [hWireDone EXCEPT ![active[1]] = TRUE]
    /\ wireSeq' = active[1]
    /\ Advance(reports', active[1])
    /\ active' = <<>>
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, tpc, phase,
                   stalledN, finished, writable, closing, flushTarget, closeCause,
                   closeObservedAt, tick, endRead, endTick, hFact, hShardFact, hLateStart,
                   hAfterEnd, hRefused, hFirstCause, hDecisionTick, hFlushEnd>>

\* The first bytes leave. A tracked frame with an expiry reports Started.
TaskStart ==
    /\ tpc = "run" /\ active # <<>> /\ phase = "new" /\ writable
    /\ phase' = "started"
    /\ \E timed \in BOOLEAN :
          /\ timed => Len(active) = 1 /\ Tracked(active[1]) /\ kind[active[1]] = "pub"
          /\ reports' = IF timed THEN Append(reports, Receipt(active[1], "Started"))
                        ELSE reports
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, tpc, active,
                   stalledN, finished, writable, flushVars, histVars>>

\* The last byte left: Complete is queued for each tracked frame of the
\* write and none is in progress any more. DoubleReceipt queues Complete
\* and keeps the frames in place until TaskRelease.
TaskComplete ==
    /\ tpc = "run" /\ active # <<>> /\ phase = "started" /\ writable
    /\ reports' = reports \o ReceiptsFor(TrackedOf(active), "Complete")
    /\ Produced(active)
    /\ hWireDone' = [f \in Frames |-> hWireDone[f] \/ \E i \in 1..Len(active) : active[i] = f]
    /\ wireSeq' = active[Len(active)]
    /\ Advance(reports', active[Len(active)])
    /\ IF Mutation = "DoubleReceipt"
       THEN phase' = "written" /\ UNCHANGED active
       ELSE active' = <<>> /\ UNCHANGED phase
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, tpc, stalledN,
                   finished, writable, closing, flushTarget, closeCause, closeObservedAt,
                   tick, endRead, endTick, hFact, hShardFact, hLateStart, hAfterEnd, hRefused,
                   hFirstCause, hDecisionTick, hFlushEnd>>

\* Only DoubleReceipt reaches "written".
TaskRelease ==
    /\ tpc = "run" /\ active # <<>> /\ phase = "written"
    /\ active' = <<>>
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, tpc, phase,
                   reports, stalledN, finished, writable, flushVars, histVars>>

\* flush_reports: the receipts of the shard's frames go to its inbox; the
\* coordinator's are offered oldest first, under one lock. Those the lane
\* has room for are published; the others are now receipts the lane
\* refused. The watermark follows once no receipt is held.
\* FlushNewestFirst offers the newest first.
TaskFlush ==
    /\ tpc = "run" /\ reports # <<>>
    /\ LET co == ToCore(reports)
           sh == ToShard(reports)
           n == Len(co)
           k == Min(Free, n)
           rest == IF Mutation = "FlushNewestFirst" THEN SubSeq(co, 1, n - k)
                   ELSE SubSeq(co, k + 1, n)
       IN /\ k > 0 \/ stalledN < n \/ sh # <<>>
          /\ IF Mutation = "FlushNewestFirst"
             THEN Emit([i \in 1..k |-> co[n + 1 - i]], sh)
             ELSE Emit(SubSeq(co, 1, k), sh)
          /\ reports' = rest
          /\ stalledN' = n - k
          /\ Advance(rest, wireSeq)
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, shardResult, tpc, active, phase,
                   finished, writable, closing, wireSeq, flushTarget, closeCause,
                   closeObservedAt, tick, endRead, endTick, hProduced, hWireDone, hRefused,
                   hFirstCause, hDecisionTick, hFlushEnd>>

\* The task ends: `turn` returned an error and the reactor retires it.
\* The receipts of the turn are flushed first, and a shard's go to its
\* inbox whatever room the coordinator's lane has (`ConnCore::flush_reports`
\* routes them before it offers the others): what the task holds at its end
\* is the coordinator's. FinishedFirst sets `Link::finished` before the
\* terminal facts.
EndRoutingOf ==
    /\ Emit(<<>>, ToShard(reports))
    /\ reports' = ToCore(reports)
    /\ UNCHANGED <<shardResult, stalledN, hProduced, hRefused, hFirstCause, hDecisionTick,
                   hFlushEnd>>

EndRouting == EndRoutingOf /\ UNCHANGED hWireDone

End ==
    /\ tpc' = "finRetire"
    /\ finished' = (Mutation = "FinishedFirst")
    /\ EndRouting
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, active, phase, writable, flushVars>>

\* `is_cancelled()` at the start of a turn or before a write.
TaskCancelled == tpc = "run" /\ cancelled /\ End

\* A deadline the task holds: WRITE_TIMEOUT of the write in progress,
\* judged after an attempt that leaves bytes of it outstanding (a short
\* write, a refusal, an interruption: an attempt that changes no variable
\* here, or follows TaskStart), or RESULT_WAIT of a receipt the lane
\* refused.
TaskDeadline ==
    /\ tpc = "run"
    /\ active # <<>> \/ stalledN > 0
    /\ End

\* End of file, a read or write error, a malformed packet: at any time.
TaskTransportError == tpc = "run" /\ End

\* The released rule of the write's budget: the plain task's
\* `write_attempt` checked it after every attempt, the one that took the
\* last byte of the write included, and the deadline observed then ended
\* the task with `write_timeout`. Every frame of the write, one or
\* several, was on the wire ("wired"), and none of them had its receipt.
\* The code judges the budget only after an attempt that leaves bytes
\* outstanding (TaskDeadline): a write the socket takes whole is
\* TaskComplete whatever the clock reads, so only the mutations of the
\* released rule take this step. The TLS task reported the frames of a
\* record at the attempt that wrote its last byte, which is TaskComplete.
ReleasedDeadline == Mutation \in {"DeadlineAfterLastByte", "SingleFrameFailedAtDeadline"}

TaskDeadlineAfterLastByte ==
    /\ ReleasedDeadline
    /\ tpc = "run" /\ active # <<>> /\ phase = "started" /\ writable
    /\ hWireDone' = [f \in Frames |-> hWireDone[f] \/ \E i \in 1..Len(active) : active[i] = f]
    /\ phase' = "wired"
    /\ tpc' = "finRetire"
    /\ finished' = (Mutation = "FinishedFirst")
    /\ EndRoutingOf
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, active, writable, flushVars>>

\* The frames the task took cannot be started: `prepare_expiry` returns
\* Failed in `write_attempt`, or `next_write` of the TLS task cannot seal
\* them. The error ends the task and the frames stay in progress
\* (`Task::active`, `Machine::unsealed`), which `finish_task` fails.
\* DropUnsealedFrame forgets them, as the TLS task did when it held the
\* frame in a local variable.
TaskSealFails ==
    /\ tpc = "run" /\ active # <<>> /\ phase = "new"
    /\ active' = IF Mutation = "DropUnsealedFrame" THEN <<>> ELSE active
    /\ tpc' = "finRetire"
    /\ finished' = (Mutation = "FinishedFirst")
    /\ EndRouting
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, phase, writable, flushVars>>

(***************************************************************************)
(* Task::finish, ConnCore::finish_task and retire.                         *)
(***************************************************************************)

\* Task::finish, `Active::retire_written`: of a write that started, the
\* frames whose every byte left are reported Complete, in order, before
\* the failures of the rest; they are handed to `finish_task` with the
\* receipts the task held. Of a write of several frames, any prefix may
\* have left when the task ends; of a write whose last byte left
\* ("wired", the released rule of the budget only), every frame, a single
\* one included. SingleFrameFailedAtDeadline, on the released rule,
\* retires only the frames of a write of several: a single frame written
\* whole is failed.
Retirable ==
    IF phase = "wired"
    THEN (IF Mutation = "SingleFrameFailedAtDeadline" /\ Len(active) = 1
          THEN {0} ELSE {Len(active)})
    ELSE IF phase = "started" /\ Len(active) >= 2 THEN 0..Len(active) ELSE {0}

FinishRetire ==
    /\ tpc = "finRetire"
    /\ \E k \in Retirable :
          LET done == SubSeq(active, 1, k)
          IN /\ reports' = reports \o ReceiptsFor(TrackedOf(done), "Complete")
             /\ Produced(done)
             /\ hWireDone' = [f \in Frames |-> hWireDone[f] \/ \E i \in 1..k : done[i] = f]
             /\ active' = SubSeq(active, k + 1, Len(active))
    /\ tpc' = "finSeal"
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, phase, stalledN,
                   finished, writable, flushVars, hFact, hShardFact, hLateStart, hAfterEnd,
                   hRefused, hFirstCause, hDecisionTick, hFlushEnd>>

\* Under the output lock: the queue accepts nothing more and its frames
\* join the frames in progress, after them. NoSealAtFinish leaves the
\* queue open, as the channel of the earlier transport was until its
\* receiver was dropped. LostReceiptOnClose empties the queue and forgets
\* its frames.
FinishSeal ==
    /\ tpc = "finSeal"
    /\ accepting' = (Mutation = "NoSealAtFinish")
    /\ active' = IF Mutation = "LostReceiptOnClose" THEN active ELSE active \o out
    /\ out' = <<>>
    /\ tpc' = "finPublish"
    /\ UNCHANGED <<coreVars, cancelled, written, shardVars, phase, reports, stalledN,
                   finished, writable, flushVars, histVars>>

\* The held receipts, in order, then Failed for each tracked frame in
\* progress or taken from the queue, each through the router of its
\* owner: the shard's to its inbox, the coordinator's to its lane past
\* its slots. A reservation still held after that fails into the inbox
\* (a poisoned output lock leaves frames nobody can name).
\* DropAtFinish offers the coordinator's once and drops what the lane has
\* no room for. UnroutedStalledShard puts the held receipts into the
\* coordinator's lane whatever their owner, as the loop over
\* `StalledState::reports` did, before routing the failures.
FinishPublish ==
    /\ tpc = "finPublish"
    /\ LET failed == ReceiptsFor(TrackedOf(active), "Failed")
           held == IF Mutation = "UnroutedStalledShard" THEN reports ELSE ToCore(reports)
           heldShard == IF Mutation = "UnroutedStalledShard" THEN <<>> ELSE ToShard(reports)
           failCo == ToCore(failed)
           room == IF Mutation = "DropAtFinish" THEN Free ELSE Len(held) + Len(failCo)
           kept == Min(room, Len(held))
           failedKept == SubSeq(failCo, 1, Min(room - kept, Len(failCo)))
           routed == heldShard \o ToShard(failed)
           routedFrames == {routed[i].frame : i \in 1..Len(routed)}
       IN /\ Emit(SubSeq(held, 1, kept) \o failedKept,
                  routed \o ReceiptsFor(InOrder(shardWrites \ routedFrames), "Failed"))
          /\ hRefused' = (hRefused \/ kept < Len(held) \/ Len(failedKept) < Len(failCo))
    /\ Produced(active)
    /\ reports' = <<>> /\ stalledN' = 0 /\ active' = <<>>
    /\ tpc' = "finFlag"
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, shardResult, phase, finished,
                   writable, flushVars, hWireDone, hFirstCause, hDecisionTick, hFlushEnd>>

\* retire: `finished.store(true)` once `finish` returned.
FinishFlag ==
    /\ tpc = "finFlag"
    /\ finished' = TRUE
    /\ tpc' = "done"
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, active, phase,
                   reports, stalledN, writable, flushVars, histVars>>

\* The peer starts or stops reading.
SocketChanges ==
    /\ Writable = "any"
    /\ writable' = ~writable
    /\ UNCHANGED <<coreVars, cancelled, accepting, out, written, shardVars, taskVars,
                   flushVars, histVars>>

\* The end of a run: the task is gone, the core removed the peer and the
\* shard read its inbox. A connection that stays open always has a step
\* left: its transport may fail at any time.
Terminal == tpc = "done" /\ ~peer /\ shardInbox = <<>>

Quiescent == Terminal /\ UNCHANGED vars

Next ==
    \/ CoreSubmit
    \/ ShardSubmit
    \/ ShardCollect
    \/ CoreCollect
    \/ CoreClose
    \/ CoreObserveEnd
    \/ CoreBeginFlush
    \/ CoreSettleReply
    \/ CoreInputEndRead
    \/ CoreInputEndLatch
    \/ CoreFlushComplete
    \/ ClockAdvances
    \/ CoreFlushFallback
    \/ CoreFinishClose
    \/ TaskTake
    \/ TaskNotStarted
    \/ TaskStart
    \/ TaskComplete
    \/ TaskRelease
    \/ TaskFlush
    \/ TaskCancelled
    \/ TaskDeadline
    \/ TaskTransportError
    \/ TaskDeadlineAfterLastByte
    \/ TaskSealFails
    \/ FinishRetire
    \/ FinishSeal
    \/ FinishPublish
    \/ FinishFlag
    \/ SocketChanges
    \/ Quiescent

Spec == Init /\ [][Next]_vars

\* The reactor runs the task, the deadlines of the task fire, the core
\* reads its lanes, completes a flush, lets its clock run out and
\* finishes a close it began, and the shard reads its inbox. Nothing is
\* assumed about the submissions, CoreClose, CoreBeginFlush,
\* TaskNotStarted, TaskTransportError and SocketChanges: the producers may
\* have nothing to send or no reason to close, and the peer owns what its
\* socket does.
FairSpec ==
    /\ Spec
    /\ WF_vars(TaskTake) /\ WF_vars(TaskStart) /\ WF_vars(TaskComplete)
    /\ WF_vars(TaskRelease) /\ WF_vars(TaskFlush)
    /\ WF_vars(TaskCancelled) /\ WF_vars(TaskDeadline)
    /\ WF_vars(FinishRetire) /\ WF_vars(FinishSeal) /\ WF_vars(FinishPublish) /\ WF_vars(FinishFlag)
    /\ WF_vars(CoreCollect) /\ WF_vars(CoreObserveEnd) /\ WF_vars(CoreFinishClose)
    /\ WF_vars(CoreFlushComplete) /\ WF_vars(ClockAdvances) /\ WF_vars(CoreFlushFallback)
    /\ WF_vars(CoreSettleReply) /\ WF_vars(CoreInputEndLatch)
    /\ WF_vars(ShardCollect)

(***************************************************************************)
(* Safety.                                                                 *)
(***************************************************************************)

TypeOK ==
    /\ next \in 1..(NumFrames + 1)
    /\ owner \in [Frames -> {"none", "coord", "shard"}]
    /\ rmode \in [Frames -> {"Complete", "None"}] /\ kind \in [Frames -> {"pub", "ack"}]
    /\ pendingF \subseteq Frames
    /\ result \in [Frames -> Terminals \cup {"none", "twice"}]
    /\ peer \in BOOLEAN /\ retire \in BOOLEAN /\ fault \in BOOLEAN
    /\ cancelled \in BOOLEAN /\ closing \in BOOLEAN /\ accepting \in BOOLEAN
    /\ finished \in BOOLEAN /\ writable \in BOOLEAN
    /\ out \in Seq(Frames) /\ active \in Seq(Frames)
    /\ written \in Seq(Receipts) /\ reports \in Seq(Receipts)
    /\ shardWrites \subseteq Frames /\ shardInbox \in Seq(Receipts)
    /\ shardResult \in [Frames -> Terminals \cup {"none", "twice"}]
    /\ stalledN \in 0..Len(reports)
    /\ tpc \in {"run", "finRetire", "finSeal", "finPublish", "finFlag", "done"}
    /\ phase \in {"new", "started", "written", "wired"}
    /\ wireSeq \in 0..NumFrames /\ publishedSeq \in 0..NumFrames
    /\ flushTarget \in 0..NumFrames
    /\ closeCause \in Causes /\ closeObservedAt \in {-1, 0, 1} /\ tick \in {0, 1}
    /\ endRead \in {"no", "read", "done"} /\ endTick \in {0, 1}
    /\ hProduced \in [Frames -> 0..2]
    /\ hFact \in [Frames -> Terminals \cup {"none"}]
    /\ hShardFact \in [Frames -> Terminals \cup {"none"}]
    /\ hWireDone \in [Frames -> BOOLEAN]
    /\ hLateStart \in BOOLEAN /\ hAfterEnd \in BOOLEAN /\ hRefused \in BOOLEAN
    /\ hFirstCause \in Causes /\ hDecisionTick \in {-1, 0, 1}
    /\ hFlushEnd \in {"none", "done", "short"}

\* The queue and the lane never hold more than their capacity. The
\* receipt lane goes past its slots only with what an ending task
\* published: the receipts it held and a failure for each frame in
\* progress or left in the queue.
LanesFit ==
    /\ Len(out) <= OutSlots
    /\ Len(written) <= WrittenCap
                       + IF tpc \in {"finFlag", "done"}
                         THEN (Burst - 1) + Max(Coalesce, 2) + Coalesce + OutSlots
                         ELSE 0

\* What the task holds outside the lane is bounded: the receipts of a
\* turn below Burst, and those of one more write.
ReportsBounded == Len(reports) <= (Burst - 1) + Max(Coalesce, 2)

\* The task decides at most one terminal outcome for a frame.
AtMostOneTerminal == \A f \in Frames : hProduced[f] <= 1

\* Started is published only before the terminal receipt of its frame.
StartedBeforeTerminal == ~hLateStart

\* Nothing is published once `Link::finished` reads true: a core that
\* sees it has every terminal fact of the task in its lanes.
NothingAfterFinished == ~hAfterEnd

\* A task that ended with room in the receipt lane decided a terminal
\* outcome for every admitted frame.
TerminalWhenRoom ==
    (finished /\ ~hRefused) => \A f \in Accepted : hProduced[f] = 1

\* The core's table and its results agree: a tracked frame of the
\* coordinator is in the table until its one terminal result is queued,
\* and no result is queued twice or for a receipt that correlates with
\* nothing.
OneResultPerFrame ==
    /\ ~fault
    /\ \A f \in Frames : result[f] # "twice"
    /\ peer => \A f \in Accepted :
                  (owner[f] = "coord" /\ Tracked(f)) => ((f \in pendingF) <=> (result[f] = "none"))

\* Once the peer is removed every tracked frame of the coordinator has its
\* terminal result, whatever the task managed to publish.
RetiredFramesResolved ==
    ~peer => /\ pendingF = {}
             /\ \A f \in Accepted : (owner[f] = "coord" /\ Tracked(f)) => result[f] \in Terminals

\* A terminal fact the task published is the result of its frame: the
\* close does not replace it with Failed.
FactsPreserved ==
    \A f \in Frames :
        (hFact[f] # "none" /\ result[f] # "none") => result[f] = hFact[f]

\* I1a. Each receipt reaches the router of its frame's owner, and the
\* shard reads at most one terminal outcome per frame.
NoMisroutedShardReceipt ==
    /\ \A i \in 1..Len(written) : owner[written[i].frame] = "coord"
    /\ \A i \in 1..Len(shardInbox) : owner[shardInbox[i].frame] = "shard"
    /\ \A f \in Frames : shardResult[f] # "twice"

\* I1a. A frame whose every byte left (or that expired before its first)
\* is never told Failed, by the task or by a close, to either owner.
WireOutcomeExact ==
    \A f \in Frames :
        hWireDone[f] => /\ result[f] \in {"none", "Complete", "NotStarted"}
                        /\ shardResult[f] \in {"none", "Complete", "NotStarted"}

\* The write's budget never ends the task once every byte of the write
\* left: such a write is complete and the connection goes on. "wired" is
\* the end of the task by the budget of a write the socket took whole.
WholeWriteNotTimedOut == phase # "wired"

\* I1b. The watermark covers only frames that finished on the wire and
\* whose receipt, if they asked for one, is in its owner's lane.
WatermarkSound ==
    \A f \in 1..publishedSeq :
        /\ hWireDone[f]
        /\ Tracked(f) => (IF owner[f] = "coord" THEN hFact[f] # "none"
                          ELSE hShardFact[f] # "none")

\* I1b. A closing flush that ended as done left no admitted frame of its
\* target unwritten.
FlushCoversAdmitted == hFlushEnd # "short"

\* I2. The close facts are those of the first decision: neither the
\* failure of a write nor the length of the flush changes them.
CloseFactsImmutable ==
    ~peer => /\ closeCause = hFirstCause
             /\ closeObservedAt = hDecisionTick

\* A finished task left no reservation of the shard without its receipt.
ShardWritesCleanOnFinish == finished => shardWrites = {}

(***************************************************************************)
(* Progress, under FairSpec.                                               *)
(***************************************************************************)

\* Every tracked frame of the coordinator gets its terminal result.
EveryFrameResolved ==
    \A f \in Frames : (f \in pendingF) ~> (result[f] \in Terminals)

\* Every tracked frame of the shard gets its terminal outcome.
EveryShardFrameResolved ==
    \A f \in Frames : (f \in shardWrites) ~> (shardResult[f] \in Terminals)

\* A closing connection is removed.
ClosingEventuallyRetires == closing ~> ~peer

(***************************************************************************)
(* Non-vacuity, each the negation of an invariant TLC must report.         *)
(***************************************************************************)

\* The output queue is full while the core has another frame.
NoBackpressureWitness ==
    ~(peer /\ ~retire /\ accepting /\ next <= NumFrames /\ Len(out) = OutSlots)

\* The queue is sealed while the core has another frame for a peer it has
\* not closed: the submission is refused, not accepted and lost.
NoSealedRefusalWitness == ~(peer /\ ~retire /\ ~accepting /\ next <= NumFrames)

\* One write carries two frames.
NoCoalescedWriteWitness == Len(active) <= 1

\* The receipts of two frames wait together outside the lane.
OneFrameOutsideLaneWitness ==
    \A i, j \in 1..Len(reports) : reports[i].frame = reports[j].frame

\* The receipt lane refused a receipt of the ending task: the released
\* behaviour (DropAtFinish) reaches it, the repaired one does not.
NoRefusedAtEndWitness == ~hRefused

\* One frame was written and another failed.
NoMixedOutcomeWitness ==
    ~\E f, g \in Frames : result[f] = "Complete" /\ result[g] = "Failed"

\* A flush waited for a shard's tracked frame and an untracked frame of the
\* coordinator, and the watermark released it.
NoFlushWitness ==
    ~(~peer /\ hFlushEnd = "done"
      /\ \E f, g \in 1..flushTarget :
            /\ owner[f] = "shard" /\ Tracked(f) /\ shardResult[f] = "Complete"
            /\ owner[g] = "coord" /\ ~Tracked(g) /\ hWireDone[g])

=============================================================================
