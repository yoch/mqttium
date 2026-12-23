# Frames and receipts of one connection

`MTransportCredit` models the bounded queues between the producers and
the transport task of one connection of the runtime of ADR 0044: the
frames the core and a delivery shard submit, the receipts that come back,
the flush of what was admitted before a close and the facts of that close
(ADR 0076). It is runtime-tier evidence: its actions are the steps of
`ConnCore`, `OutgoingState`, `StalledState`, `Task` and `ShardIoRoute` in
`crates/mqttiumd/src/net.rs`, of the TLS task in `net/tls.rs`, of `retire`
in `net/reactor.rs` and of `Sink::try_submit`, `collect_written`, `close`
and `finish_close` in `runtime.rs`. It is not a proof of that code.

## Scope

One connection. Three switches select what is in a run:

- `WithShard`: a delivery shard is a second producer on another thread
  (`OutgoingHandle::try_send_outgoing`). Its tracked frames hold a
  reservation (`ShardIoRoute::reserve_write`) until their terminal receipt
  reaches its inbox (`ShardIoRoute::written_event`); it is refused once the
  connection is closing; `finish_close` waits for the task and for the
  shard's detach, here for the shard to have read its inbox. The second
  bound of a shard (its slots) is not modelled: its refusal is a
  submission that does not happen;
- `WithFlush`: a producer may submit a frame that asks for no receipt
  (`WriteReport::None`, no correlation: the product's QoS 1 or 2 PUBLISH
  without expiry, a PINGRESP), and the core may begin a closing flush (the
  peer ended its input, or the core queued a closing reply), with the
  close facts and a session clock of two instants;
- `Preserve`: kept for the released close only (`SingleChunkBeforeSweep`,
  `NoCloseSweep`): a correlated PUBLISH above QoS 0 is pending
  (`must_preserve_write_facts`).

With both switches off a run is the single-owner connection with tracked
frames only that this model described first; the trace check below runs
there.

The name of the directory comes from an earlier sketch in which a frame
held a credit until the core consumed its receipt. The runtime has no such
counter, and the model has none:

- for one connection the output queue (`OutgoingState::queue`,
  `OUTPUT_SLOTS`) is the only bound of the transport on frames in flight;
  `ConnCore::try_send_outgoing` answers Full when it is full. The runtime
  adds bounds that span every connection (`limits.frames`, the two
  terminal inputs reserved per accepted frame, `limits.outgoing_bindings`
  in `Sink::try_submit`): their refusal is also a submission that does not
  happen, and they are not modelled;
- a turn of the task writes frames and collects their receipts, then
  offers them to the lane in order, under one lock, without blocking
  (`ConnCore::flush_reports`). It offers them at the latest when `BURST`
  of them wait;
- what the lane refuses stays in `StalledState::reports`, and no frame is
  taken while a receipt is there;
- one write may carry up to `MAX_COALESCE_FRAMES` frames that have no
  expiry (`ConnCore::pop_outgoing_batch`): they complete together; when
  the plain task ends during the write, the frames whose every byte left
  are reported Complete and the rest Failed (`Active::retire_written`,
  the model's `FinishRetire`). The write's budget (`ConnCore::write_limit`:
  the write timeout without a byte taken, shorter once the connection
  closes or its room is needed) is
  judged only after an attempt that leaves bytes outstanding: a write the
  socket takes whole is complete whatever the clock reads, and the
  connection goes on. The released rule judged it after the last byte
  too, ended the task then and retired every frame of the write
  (`mut-deadline-after-last-byte`);
- a receipt refused for `RESULT_WAIT`, like a write past its limit, ends
  the task.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/transport-credit --list
python ../tools/formal/run_tlc.py --models-dir models/transport-credit
```

39 configurations, the whole directory in about twenty-five minutes on
the four-core ARM board shared with other work, one worker; the largest,
`safety-shard-flush` (three frames, a shard and the flush together),
explores 2,813,594 distinct states, and the three liveness configurations
with a shard and the flush (two frames) 181,318 states each. With three
frames the liveness configurations exceed the board's budget: their
constants stop at two, which covers one frame of each producer, not two
frames of the same one behind the target. The five mutations of the
released write budget (two), the end in two steps, the close that waits
for publications only and the reply's clock read at the next visit run
with one or two frames: each is found within a few hundred states.

## What is modelled

The producers submit frames in order; every admitted frame has a sequence
number, its order of admission, which is its number in the model. The core
reads the receipt lane one receipt at a time, may close the connection at
any time, learns that the task ended, and runs `finish_close`. The task
takes one frame, or the first frames of the queue for one write, disposes
of a single tracked frame with NotStarted before its first byte, or
writes: Started at the first byte of a tracked frame that carries an
expiry, Complete for each tracked frame at the last byte, nothing for an
untracked one. Its receipts wait in `reports`; `stalledN` counts those the
lane has refused. A turn's flush routes the receipts of the shard's frames
to its inbox and offers the coordinator's to the lane. The task ends on
cancellation, on one of its deadlines, on frames it took and cannot start,
or on a transport error at any time. The write's budget ends the task
only after an attempt that leaves bytes of the write outstanding
(`TaskDeadline`); a write the socket takes whole is `TaskComplete`
whatever the clock reads. The released rule judged the budget after the
last byte too (`TaskDeadlineAfterLastByte`, taken only by the mutations
`DeadlineAfterLastByte` and `SingleFrameFailedAtDeadline`): every frame of
that write, a single one included, was on the wire with no receipt yet,
the task ended with `write_timeout`, and `FinishRetire` reported each
Complete.

`ConnCore::finish_task` is two steps. `FinishSeal`, under the output lock:
the queue stops accepting (`OutgoingState::accepting_frames`) and its
frames are taken. `FinishPublish`: the receipts the task held and those
`Task::finish` retired from a partly written batch, in order, then Failed
for each tracked frame in progress or taken from the queue, each through
the router of its owner: the shard's to its inbox, the coordinator's to
its lane past its slots, since nothing follows them. `retire` sets
`Link::finished` after that (`FinishFlag`).

The watermark. The task records the highest frame number every frame up
to which finished on the wire (`wireSeq`), and publishes it as the
watermark (`publishedSeq`) at a step that leaves it holding no receipt:
every frame up to the watermark was written, or expired before its first
byte, and its receipt, if it asked for one, is in its owner's lane. A
failure never advances it.

The closing flush (`CoreBeginFlush`). For a closing reply the core
queued, the core latches the close facts (the cause and the session clock,
both at the decision), sets `closing`, which refuses the shard's frames
from now on, and takes as target the frames admitted so far. The end of
the peer's input is two steps, as `Runtime::on_input_ended` is: the end is
decided and its facts latched (`CoreInputEndRead`), the inputs already
queued are applied while the task keeps writing (any step of the core or
the task may come between: a refusal's reply, a write that completes, a
protocol error that closes), then the flush is armed
(`CoreInputEndLatch`), unless the retirement began meanwhile; a decision
taken during the drain keeps the end's facts. The retirement begins when the watermark reaches the target
(`CoreFlushComplete`, at once when it already has), when the clock reaches
the fallback (`CoreFlushFallback`), when a receipt reports a failure
(`CoreCollect`), or when the task ends (`CoreObserveEnd`); none of them
changes the latched facts. A coordinator's frame submitted after the
decision is above the target and is not waited for.

`finish_close` waits, while a tracked frame of the coordinator remains,
for the end of the task and for a lane read to its end; with a shard, for
the end of the task and for the shard to have read its inbox. Its sweep
then finds nothing to fail: it stays as the backstop of a lane nobody can
read (a poisoned lock), which is not modelled.

## What is abstracted away

- `WireProgress` and its lane. Product builds request no wire progress
  (`Sink::try_submit` asks for it under `cfg(test)` or `test-hooks` only).
  In those builds a progress the full lane refuses stalls the receipts
  behind it exactly as a refused receipt does, and at the end of the task
  it makes `finish_task` drop them although the receipt lane has room:
  `TerminalWhenRoom` reads "no report was refused", which this model can
  only reach through the receipt lane.
- The input lane and its `Incoming::Closed` fact. A full input lane is
  backpressure and ends no task (record 0046): a held packet is delivered
  once the core takes values or its task is cancelled, which `MLaneOwed`
  in `models/reactor-wake` states. The only wait bound a task holds on a
  lane is `RESULT_WAIT`, on its receipts.
- Uncorrelated frames that ask for their completion (a closing reply
  before the watermark replaced its count): they take a place of the
  queue and of the lane and belong to no entry of `Runtime::frames`; the
  model's untracked frames ask for nothing. The failure the task reports
  for an untracked frame carries no correlation and only says that the
  transport ended, which the end of the task says too: the model emits
  none.
- The scheduling of the task and the limits of a turn: a task step may
  happen at any time, and the model lets the task defer any offer up to
  `Burst` receipts. The code defers only the receipts of writes that left
  whole in one call (`output_turn`), and offers at once after NotStarted,
  after a partial write and after a write that needed several calls; the
  TLS task offers after every write. `MReactorWake` covers the scheduling.
- Time: a deadline is a step that is enabled while its cause lasts.
- `collect_written` takes up to `WRITTEN_SLOTS` receipts in one call;
  before a close the core calls it until the lane is empty. The model
  reads one receipt per step, a finer interleaving. On a TLS connection a
  Failed receipt retires the peer only once the input lane has ended
  (`CoreObserveEnd`) or if the peer is already closing; the model retires
  at the receipt in both cases, which adds no admitted frame since the
  queue is sealed by then.
- The released close (`SingleChunkBeforeSweep`) took one chunk of the lane
  and swept, or swept at once when no frame of the connection was a
  PUBLISH; the model lets it sweep at any instant after the retirement
  began, a superset that contains the one chunk. The witness pins the
  chunk: a completion at `WRITTEN_SLOTS + 1`.
- `finish_close` waits for the task while a tracked frame of the
  coordinator remains, a publication or not (a PUBREL, an
  acknowledgement, a CONNACK). The kind of a frame (`kind`) is chosen
  only in `mut-close-waits-for-publications-only`, the released close that
  waited for publications alone: elsewhere the close treats both kinds
  alike and the choice would only duplicate states. Only a publication
  carries an expiry (Started, NotStarted).
- The session clock has two instants: the flush either ends before it
  moves or after; the fallback fires once it has moved. It moves while the
  connection is closing, which includes the instants between a closing
  reply's decision and the visit that armed its flush in the released
  code (`mut-reply-clock-at-next-visit`).
- The connection's cold part (`PeerCold`) and its collection
  (`Peer::gc_cold`, when `PeerCold::is_empty` holds). The end of the
  peer's input is latched at its read (`CoreInputEndRead`), atomically,
  whereas the code reserves it in the cold part (`PeerCold::input_end`)
  and latches it after the drain. The model therefore cannot lose the
  reservation to a collection during the drain (the last credit wait of a
  publication cleared there, before the emptiness predicate counted the
  reservation): expressing it needs the credit wait and the collection
  modelled. Its witness is
  `a_credit_wait_cleared_during_the_ends_drain_keeps_the_ends_session_clock`
  (`runtime_tests/input_end_flush.rs`). Nor does the model distinguish the
  paths that record a closing reply: a take-over that applies the
  incumbent's framed refused header (`apply_framed_before_takeover`) is
  one more instance of `CoreBeginFlush`, and its released form, settled
  at the incumbent's next visit, is `mut-reply-clock-at-next-visit`.
- Order between owners. A turn's receipts reach both owners in one step
  (`Emit`); the code pushes the shard's to its inbox first, then the
  coordinator's to its lane, so a shard can read the receipt of a later
  frame before the coordinator reads that of an earlier one. No guard of
  the model reads the relative order of the lane and the inbox (the shard
  reads only its inbox; the close reads the inbox only once the task has
  finished), and no consumer of the code compares receipts of different
  owners: each owner applies its receipts to its own frame table and its
  own sessions, and the closing flush reads the watermark, which the task
  publishes only once it holds no receipt. What the model and the code
  establish is FIFO wire disposition (frames leave, and the watermark
  advances, in their order of admission) and per-owner receipt order.
- The three steps of `ConnCore::stop` are in `MTakeoverInFlight`; the
  seal a DISCONNECT puts on the queue is in `MDisconnectQueue`.

## Properties

| Invariant | Meaning |
| - | - |
| `LanesFit` | The queue holds at most its capacity; the lane goes past its slots only with what an ending task published. |
| `ReportsBounded` | The task holds at most `Burst - 1` receipts of a turn plus those of one more write outside the lane: `BURST - 1 + MAX_COALESCE_FRAMES`, 95, in a product build. |
| `AtMostOneTerminal` | The task decides at most one of NotStarted, Complete, Failed for a frame. |
| `StartedBeforeTerminal` | Started is published only before the terminal receipt of its frame. |
| `NothingAfterFinished` | Nothing is published, to the lane or to the inbox, once `Link::finished` reads true. |
| `TerminalWhenRoom` | A task that ended decided a terminal outcome for every admitted frame (the lane refuses nothing any more at the end: `NoRefusedAtEndWitness` holds). |
| `OneResultPerFrame` | A tracked frame of the coordinator is in `Runtime::frames` until its one terminal result is queued; none is queued twice, none for a receipt that correlates with nothing. |
| `RetiredFramesResolved` | Once the peer is removed every tracked frame of the coordinator has its terminal result. |
| `FactsPreserved` | A terminal fact the task published is the result of its frame: the close does not replace it. |
| `NoMisroutedShardReceipt` | (I1a) Each receipt is in the lane of its frame's owner, and the shard reads at most one terminal outcome per frame. |
| `WireOutcomeExact` | (I1a) A frame that was written, or expired before its first byte, is never told Failed, to either owner. |
| `WatermarkSound` | (I1b) Every frame up to the watermark finished on the wire and its receipt, if it asked for one, is in its owner's lane. |
| `FlushCoversAdmitted` | (I1b) A flush that ended as done left no frame of its target unwritten. |
| `CloseFactsImmutable` | (I2) The close facts of a removed peer are those of the first decision: the cause and the clock it was taken at. |
| `ShardWritesCleanOnFinish` | A finished task left no reservation of the shard without its receipt. |
| `WholeWriteNotTimedOut` | The write's budget never ends the task once every byte of the write left: that write is complete and the connection goes on. |
| `EveryFrameResolved`, `EveryShardFrameResolved` | Under weak fairness of the task, its deadlines, the core's reads and the shard's, every tracked frame gets its terminal outcome at its owner. |
| `ClosingEventuallyRetires` | Under the same fairness and the fallback's, a closing connection is removed. |

"Exactly one terminal outcome per admitted frame" is these statements
together. The task decides one for every frame; a tracked frame's receipt
reaches its owner's router once, and the coordinator reads the lane to its
end before a close, so the close never decides in its place; an untracked
frame has no receipt, and what the flush owes it is the watermark.

## What the implementation does that a reader may not expect

| Configuration | Behaviour |
| - | - |
| `reach-flush` | A closing flush waits for a shard's tracked frame and for an untracked frame of the coordinator, and the watermark releases it. |
| `reach-receipts-of-two-frames`, `reach-coalesced-write` | The task holds the receipts of several frames at once, and one write carries two frames. An earlier version of this model stated the opposite of the first (at most the two receipts of one frame), which was true of the transport it described. |
| `reach-sealed-refusal` | The core has a frame for a peer it has not closed and the queue is sealed: `Sink::try_submit` gets Disconnected and closes the connection. |

`reach-backpressure` and `reach-mixed-outcome` show a full output queue
with another frame waiting, and one frame written while another failed.

## Mutants

| Configuration | Change | Violated |
| - | - | - |
| `mut-double-receipt`, `mut-double-receipt-at-core` | Complete is queued and the frames stay in progress, so the end of the task fails them as well. | `AtMostOneTerminal`; at the core, `OneResultPerFrame` |
| `mut-lost-receipt-on-close` | `finish_task` empties the queue and fails the frames in progress only. | `TerminalWhenRoom` |
| `mut-drop-unsealed-frame` | Frames the task took and cannot start are forgotten, as the TLS task did before `967e95d`, when `next_write` held the frame in a local variable. | `TerminalWhenRoom`: the frame gets no receipt although the lane has room |
| `mut-no-seal-at-finish` | `finish_task` empties the queue and leaves it open. | `TerminalWhenRoom`: a frame accepted afterwards gets no receipt |
| `mut-no-close-sweep`, `mut-no-close-sweep-liveness` | `finish_close` removes the peer and leaves its frames in the table, with the released close: the repaired close leaves the sweep nothing to fail. | `RetiredFramesResolved`; `EveryFrameResolved` |
| `mut-finished-first` | `Link::finished` is set before the terminal facts are published. | `NothingAfterFinished` |
| `mut-take-while-pending` | A frame is taken while a receipt the lane refused is pending. | `ReportsBounded` |
| `mut-flush-newest-first` | `flush_reports` offers the newest pending receipt first. | `StartedBeforeTerminal` |
| `mut-drop-at-finish` | `finish_task` offers each terminal fact once and drops what the lane has no room for, as it did before the receipts went past the slots. | `NoRefusedAtEndWitness` |
| `mut-unrouted-stalled-shard` | `finish_task` puts the receipts the task held, and those `Task::finish` retired, into the coordinator's lane whatever their owner, then fails the shard's reservations left. | `NoMisroutedShardReceipt` |
| `mut-single-chunk-before-sweep` | The released close: without a PUBLISH above QoS 0 pending it sweeps after one chunk of the lane (here at any instant), a completion past the chunk still unread. | `FactsPreserved` |
| `mut-coord-only-cutoff` | The flush is done once the coordinator's table holds nothing up to the target: untracked frames and the shard's are not seen. | `FlushCoversAdmitted` |
| `mut-unlatched-refusal-observed-at` | A closing reply latches its code and leaves the clock to the retirement. | `CloseFactsImmutable` |
| `mut-timeout-overwrites-cause` | The failure of a write during the flush replaces the latched code. | `CloseFactsImmutable` |
| `mut-single-frame-failed-at-deadline` | On the released rule of the write's budget, `Task::finish` retires only the frames of a coalesced write: a single frame whose last byte left before the budget was observed (`write_timeout`) is failed. | `WireOutcomeExact` |
| `mut-deadline-after-last-byte` | The released rule of the write's budget: it is judged after the attempt that took the last byte of the write too, and a deadline observed then ends the task with `write_timeout`, every frame on the wire. | `WholeWriteNotTimedOut` |
| `mut-end-facts-after-drain` | `on_input_ended` keeps the end's facts in a local variable while it applies the queued inputs and writes them only if the peer did not begin its retirement meanwhile: a refusal whose reply was written before its flush was armed retires under its own code. | `CloseFactsImmutable` |
| `mut-close-waits-for-publications-only` | The close waits for the transport only while a publication remains: a PUBLISH's peer, a PUBREL or an acknowledgement whose receipt the task still holds is failed by the sweep, its Complete published after the peer is removed. | `WireOutcomeExact` |
| `mut-reply-clock-at-next-visit` | A closing reply (`Peer::set_closing`) records its code and instant; the session clock is read at the connection's next visit, after the clock moved. | `CloseFactsImmutable` |

Witnesses of the mutations of the closing flush and of the routing at the
end of a task, each a deterministic test that fails on the released code:

| Mutation | Witness |
| - | - |
| `DropAtFinish` | `a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane`, `a_completion_held_behind_a_full_progress_lane_survives_the_close` (`net.rs`) |
| `UnroutedStalledShard` | `a_retired_shard_frame_reaches_its_shard_complete_and_the_rest_fails_once` (`net.rs`) |
| `SingleChunkBeforeSweep` | `a_qos0_completion_past_the_lanes_slots_is_collected_before_the_close` (`runtime_tests/input_end_flush.rs`) |
| `CoordOnlyCutoff` | `an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close`, `a_shard_pubrel_queued_before_the_peers_end_is_written_before_the_close` (`runtime_tests/input_end_flush.rs`) |
| `UnlatchedRefusalObservedAt` | `a_refusals_close_instant_is_the_decision_not_the_end_of_its_flush` (`runtime_tests/input_end_flush.rs`) |
| `TimeoutOverwritesCause` | `a_write_timeout_during_the_flush_keeps_the_latched_close_code` (`runtime_tests/input_end_flush.rs`) |
| `SingleFrameFailedAtDeadline` | None on the code: it needs the released rule of the write's budget, which the code no longer has. Its witness ran on that rule and was replaced with it |
| `DeadlineAfterLastByte` | `a_write_the_socket_takes_whole_completes_whatever_the_clock_reads` (`net.rs`): `write_attempt` with a socket stand-in, single and coalesced, the clock at, one nanosecond before and after the deadline, before and after the attempt; `a_late_complete_write_keeps_the_connection_and_reports_each_frame_once` (`net.rs`): at the task, single owner and reactor thread, each frame Complete once, no terminal reason, the next frame written |
| `EndFactsAfterDrain` | `a_refusal_written_before_its_flush_is_armed_keeps_the_ends_close_code` (`runtime_tests/input_end_flush.rs`): the transport writes the refusal before the flush is armed (`Connection::write_before_arm`, tests) |
| `CloseWaitsForPublicationsOnly` | `a_pubrel_written_before_the_close_is_complete_at_its_owner` (`runtime_tests/input_end_flush.rs`): the PUBREL's receipt held by the task (`Connection::pause_wire_progress`) across the close |
| `ReplyClockAtNextVisit` | `a_takeovers_session_clock_is_the_decision_not_the_incumbents_next_visit`, `a_header_refused_during_a_takeover_latches_the_session_clock_of_the_decision` (`runtime_tests/input_end_flush.rs`), with a fake session clock |

## Trace check

Lot 14, slice 5 (ADR 0072 §4). A run on real threads is recorded under the
test-only feature `model-trace` and judged against MTransportCredit
(Mutation `none`) by `models/check_trace.py` (the family's code is
`models/trace_transport_credit.py`) and `trace/MTransportCreditTrace.tla`.

**What it establishes, and only that.** The recorded run of
`net::tests::credit_trace::credit_records_a_trace_of_the_transport_credit_family`
has an interleaving of its two threads, within their orders and edges,
that is an execution of MTransportCredit with NumFrames 2, OutSlots 256,
WrittenCap 522, Burst 64, Coalesce 32, Writable `any` and Preserve, that
consumes every record, matches every observation below, keeps the model's
ten safety invariants and ends with the task gone and the peer removed,
witnessing a write of two frames, its first bytes, the deadline of that
write ending the task (`write_timeout`, the guard of the write in
progress, not of a refused receipt), the retirement of the whole first
frame (`FinishRetire`), exactly the frames the bytes the peer read cover
whole, the seal closing admission, the publication, the flag, the core's
reads and its close. The run's own claim, checked before TLC: it ended
with `write_timeout`, and the peer read more than the first frame's 2
bytes and fewer than the write's 16,002. The run
whose `retire` sets `finished` before the task publishes its facts
(`planted_finished_first`, `cfg(test)`, the model's FinishedFirst) is
refused by the model without coverage, at its `Flag`. Nothing is
established about TLS, delivery shards, wire progress, a receipt lane that
refuses, the runtime's own core (`Runtime::frames`, `collect_written`,
`finish_close`) or any other schedule.

**The run.** Plain TCP, the server's send buffer and the peer's receive
buffer at their minimum, the peer reading nothing. The test thread is the
core: it holds the output (`hold_output`), submits a frame of 2 bytes and
one of 16,000, releases them, so that the task takes both as one write,
then reads the receipts until the lane is closed and reads `finished`;
the peer then reads, to the end the task's shutdown left, every byte the
socket took. One deadline bounds the whole run: past it the test fails
with the receipts and the terminal state it saw. The
socket takes the write in part (every byte of the first frame, part of the
second); the write's budget (`ConnCore::write_limit`) ends the task; `Task::finish`
retires the first frame Complete and `finish_task` fails the second. The
core's frame table is the test's, not `Runtime::frames`: `CoreCollect` and
`CoreFinishClose` are recorded where the core reads the lane and where it
reads `finished`, and the table they update is the model's.

**Collection.** The core's thread installs its recorder
(`model_trace::begin_thread`). The task's reactor thread is the
product's: it installs a recorder for itself on its first record of a
recorded connection, one per run (`model_trace::emit_product`, the
connection's `trace_run`), and hands that run's buffer over at the run's
`retire`, after `finished` is set (`model_trace::hand_over(run)`; a
recorder still installed when its thread exits hands it over then). Two
recorded connections on one reactor keep apart
(`credit_hands_two_runs_of_one_reactor_over_apart`). Nothing is locked on the emission path; the
hand-over takes one lock. Edges: the sections of the output lock (`ol`,
`OutgoingState::sections`) and of the lock of the lanes towards the core
(`rl`, `ToCoreState::sections`), counted under those locks, and
`finished`, sent by the task's `Flag` and received by the core's read of
it. No order between the threads is read from anything else; the socket's
writability is a hidden step (`SocketChanges`).

**Records.** Frames are named `<epoch>:<owner>:<sequence>@<session>:<generation>`,
checked canonical and of the scope's connection, numbered by the scope's
list, which must be their order of submission.

| Record | Thread | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `Submit` | core | `ConnCore::try_send`, after the enqueue, under the output lock | `CoreSubmit` (the next frame) | the frame, the queue's length, its size (the scope's) |
| `Take` | task | `ConnCore::pop_outgoing_batch_locked`, under the output lock | `TaskTake` | the frames taken, their sizes, the queue's length |
| `Start` | task | `output_turn`: the first bytes of a single or coalesced write, or `write_attempt`'s `started` | `TaskStart` | the frames, whether Started was queued |
| `Complete` | task | `output_turn`, before the completions of a whole write | `TaskComplete` | the frames |
| `NotStarted` | task | `output_turn`, `WriteFailure::NotStarted` | `TaskNotStarted` | the frame |
| `Flush` | task | `ConnCore::flush_reports`, each holding of the lanes' lock | `TaskFlush` | the receipts published, wire progress, the receipts held back |
| `End` | task | `Task::finish`, first | by the code and its guard: `TaskCancelled`; `TaskDeadline` with a write in progress (`write_timeout`); `TaskDeadline` with a refused receipt pending, or `TaskTransportError` once the peer is removed (`write_result_queue_full`); `TaskSealFails`; else `TaskTransportError` | the code |
| `Retire` | task | `Task::finish`, after `Active::retire_written` | `FinishRetire` | the frames retired Complete; the write's offset, which must be the peer's count less the writes completed before, and whose whole frames are exactly those retired |
| `Seal` | task | `ConnCore::finish_task`, under the output lock | `FinishSeal` | the frames left in the queue, `accepting_frames` after the seal |
| `Publish` | task | `ConnCore::finish_task`, under the lanes' lock | `FinishPublish` | the receipts published, wire progress |
| `Flag` | task | `retire` (`net/reactor.rs`), after `finished` is set | `FinishFlag` | sends `finished` |
| `Collect` | core | `ConnCore::drain_written`, each receipt taken | `CoreCollect` | the receipt, how many the drain took under its guard (that many records, one section) |
| `Ended` | core | `ConnCore::drain_written`, the lane read empty and its sender gone, under the lanes' lock | `CoreObserveEnd`, or a stutter once a Failed receipt made the core close | section `rl`; required right before `FinishClose` |
| `FinishClose` | core | the test, after the lane closed, the task's buffer was handed over and the peer read to the end (terminal) | `CoreFinishClose` | `finish_close`, from `Runtime::close` and from the retiring pass of `connections_at`, once the task has finished and the lane is read to its end while a tracked frame of the connection remains (the repair of this model's mutation `SingleChunkBeforeSweep`), and with shards once the shard detached the session. The frames it answers are found from the connection (`Runtime::waiting_frames`), and none outlives its peer | `closing_qos0_without_collecting_written_retires_the_exact_attempt` (`runtime_tests.rs`); `a_qos0_completion_past_the_lanes_slots_is_collected_before_the_close` (`runtime_tests/input_end_flush.rs`) for a completion past the lane's slots |

**Fixtures and selftests.** Not the same text each time: `--record` runs
`credit_records_a_trace_of_the_transport_credit_family` and
`credit_records_the_planted_finished_flag_before_the_facts` and requires
each fresh recording, by its file name, to be of its run and to get its
verdict (`accepted`, `model-refused`), the planted one credited only if
the same recording with its `Flag` moved after the publication is
accepted; the kept `trace/credit.ndjson` and
`trace/credit-finished-first.ndjson` serve the selftests
(`models/test_trace_transport_credit.py`): every observation deleted or
corrupted, every record dropped, every step exchanged with its next, a
cut trace, every scope value, the map's three bad traces (a partial write
completing its unwritten frame, a Started after its frame's terminal
receipt, a close under Preserve before the published completion was
read), a missing edge, an edge to no record, a cycle, a record claimed by
two threads, identity edits, fixtures substituted, the planted refusal
tied to its early flag, a planted recording also wrong elsewhere not
credited, a frame retired with a byte of it short, the task's offset or
the peer's count alone changed, the core's close before it read the lane
closed, a receipt lane's timeout taken for the
write's, a seal leaving admission open, a drain split over two sections,
a write whose every byte left retiring every frame (accepted by the model,
not this run's claim), and a legal run that retires no frame refused for
coverage only.

**Not covered.** A write whose last byte leaves as its budget runs out:
the code completes it whatever the clock reads (`TaskComplete`; replayed
by `a_write_the_socket_takes_whole_completes_whatever_the_clock_reads`
and `a_late_complete_write_keeps_the_connection_and_reports_each_frame_once`),
and no recorded run gives it. The model still lets any end of the task
during a write of several frames retire every one of them
(`FinishRetire` in phase `started`), a superset of the code, in which a
write the socket took whole has completed before the task can end; the
selftest of a write whose every byte left relies on it. TLS (`net/tls.rs`), delivery shards (`MShardAckRoute`),
read-behind and the QoS 0 window (`flow-pressure`), wire progress, a
receipt lane that refuses (`Flush` with receipts held back is recorded
but no run exercises it), expiry and Started, cancellation by the core,
the runtime's frame table and close.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `CoreSubmit` | `Sink::try_submit`: `Connection::try_send_outgoing`, which is `ConnCore::try_send_outgoing` (`accepting_frames`, then `OUTPUT_SLOTS`), then `frames.insert` (`runtime/sink.rs`) | `a_full_output_queue_refuses_a_frame_until_the_task_takes_one` (`net.rs`) for the bound of the queue. `a_temporarily_full_output_retries_the_same_durable_publish_without_closing` (`runtime_tests.rs`) keeps the refused effect in the outbox and submits it again, with a full substitute for the queue. `accepted_frames_reserve_their_terminal_fact_before_reactor_backpressure` replays the reservation of terminal inputs, which is not this bound |
| `CoreCollect` | `collect_written`; a Failed receipt begins the retirement through `Runtime::close` under the latched facts | `a_real_puback_write_receipt_returns_its_receive_credit` (`runtime_tests.rs`) |
| `CoreClose` | `Runtime::close`, `Connection::close` | `a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more` (`net.rs`); `closing_qos0_without_collecting_written_retires_the_exact_attempt` (`runtime_tests.rs`) |
| `CoreObserveEnd` | `Incoming::Closed`, or `DrainStatus::Disconnected` from the input lane, in `connections_at` | `eof_in_body_is_distinct_from_clean_eof` (`net.rs`) reads the fact from the lane; in `a_publish_retained_before_enqueue_reports_failure_and_resumes_the_same_claim` (`runtime_tests.rs`) the runtime removes a peer whose client shut its socket |
| `CoreFinishClose` | `finish_close`, from `Runtime::close` and from the retiring pass of `connections_at`. The frames it answers are found from the connection (`Runtime::waiting_frames`), and none outlives its peer | `closing_qos0_without_collecting_written_retires_the_exact_attempt` (`runtime_tests.rs`), without `Preserve`. No test pins the path with a QoS 1 PUBLISH pending |
| `ShardSubmit` | `OutgoingHandle::try_send_outgoing`, which is `ConnCore::try_send` for the shard: refused while `closing`, a tracked frame reserving its receipt (`ShardIoRoute::reserve_write`) under the output lock | `a_retired_shard_frame_reaches_its_shard_complete_and_the_rest_fails_once` (`net.rs`) |
| `ShardCollect` | `ShardInbox::drain_into`, the shard's reading of its inbox | `a_retired_shard_frame_reaches_its_shard_complete_and_the_rest_fails_once` (`net.rs`), the test reading the inbox |
| `CoreBeginFlush` | `Runtime::begin_closing_flush`, from every closing reply the core queues (a refusal, its DISCONNECT, a take-over) in the step that queued it: `Runtime::latch_close_facts`, then `ConnCore::arm_flush` under the output lock; done at once, `Runtime::close` | `an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close`, `a_refusals_close_instant_is_the_decision_not_the_end_of_its_flush` (`runtime_tests/input_end_flush.rs`) |
| `CoreSettleReply` | None: only the mutation `ReplyClockAtNextVisit` reaches it (`Runtime::settle_closing` at the visit after the decision) | No deterministic replay |
| `CoreInputEndRead` | `Runtime::on_input_ended`: the end's facts latched before `drain_inputs` | `an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close` (`runtime_tests/input_end_flush.rs`) |
| `CoreInputEndLatch` | `Runtime::on_input_ended` after `drain_inputs`: `Runtime::begin_closing_flush`, unless the retirement began | `an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close` (`runtime_tests/input_end_flush.rs`) |
| `CoreFlushComplete` | `Connection::flush_complete` against `PeerCold::flush_target` in `connections_at`, then `Runtime::close` under the latched facts; the task's `ConnCore::advance_published_seq` wakes the core | `an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close`, `a_shard_pubrel_queued_before_the_peers_end_is_written_before_the_close` (`runtime_tests/input_end_flush.rs`) |
| `ClockAdvances` | The session clock moves | `a_refusals_close_instant_is_the_decision_not_the_end_of_its_flush` (`runtime_tests/input_end_flush.rs`), with a fake clock |
| `CoreFlushFallback` | `CLOSE_FLUSH_FALLBACK` in `peer_deadline_check`, from `CloseFacts::decided` | `a_closing_flush_falls_back_two_seconds_after_its_decision` (`runtime_tests/input_end_flush.rs`), on the frozen clock of the core's thread: not at two seconds, one nanosecond after |
| `TaskTake` | `ConnCore::pop_outgoing_batch`, behind `has_stalled_reports` in `output_turn` and behind the same test in `next_write` of the TLS task | `a_turn_offers_its_receipts_together_and_takes_no_frame_while_one_is_refused` (`net.rs`): a write of two frames, two single writes, then no frame while their receipts are refused |
| `TaskNotStarted` | `WriteFailure::NotStarted` in `output_turn`; `next_write` and `output_turn` of the TLS task | `expired_queued_publication_is_disposed_without_closing_the_transport` (`net.rs`) |
| `TaskStart` | The `started` callback of `write_attempt`; `output_turn` of the TLS task at its first ciphertext bytes | `a_started_receipt_and_peer_ack_precede_the_local_completion_receipt` (`net.rs`) |
| `TaskComplete` | `Task::push_completion`, from `output_turn` of both tasks | `output_is_confirmed_only_after_all_bytes_are_written` (`net.rs`); `a_turn_offers_its_receipts_together_and_takes_no_frame_while_one_is_refused` for a write of two frames |
| `TaskRelease` | None: only the mutant `DoubleReceipt` reaches it | No deterministic replay |
| `TaskFlush` | `ConnCore::flush_reports`, the shard's receipts to its inbox first (`ConnCore::route_written`); the watermark at the end of the turn (`Watermark::advance`, `ConnCore::advance_published_seq`) | `fresh_reports_preserve_lane_capacity_and_retry_in_order` (`net.rs`): the refused receipts lead, in order; `a_turn_offers_its_receipts_together_and_takes_no_frame_while_one_is_refused` |
| `TaskCancelled` | `is_cancelled()` at the start of `turn` of both tasks, and before a write of the plain task (`output_turn`, `write_attempt`) | `a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more`, `cancellation_reports_every_accepted_output_frame` (`net.rs`) |
| `TaskDeadline` | `ConnCore::write_limit` in `write_attempt`, judged after an attempt that leaves bytes outstanding, and in `Task::unfinished` of the TLS task; `StalledState::stalled_since` against `RESULT_WAIT` in `flush_reports` | `nonreading_peer_is_closed_at_its_write_timeout` (`net.rs`) for the write; `a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane` (`net.rs`) for the receipt, with the start of the wait set by the test |
| `TaskTransportError` | Any other `Err` of `turn` | `eof_in_body_is_distinct_from_clean_eof` (`net.rs`) |
| `TaskDeadlineAfterLastByte` | None on the code: the released `write_attempt` checked the budget after the socket took the last byte of a write too (`write_timeout`); only `DeadlineAfterLastByte` and `SingleFrameFailedAtDeadline` take it | `a_write_the_socket_takes_whole_completes_whatever_the_clock_reads`, `a_late_complete_write_keeps_the_connection_and_reports_each_frame_once` (`net.rs`) fail on the released rule |
| `TaskSealFails` | `WriteFailure::Failed` of `prepare_expiry` in `write_attempt`, the frame staying in `Task::active`; `next_write` in `net/tls.rs`, which keeps the frames in `Machine::unsealed` when `seal_record` fails, and `begin`, the frame staying in `Machine::output` | `a_frame_that_cannot_start_fails_once_and_the_frame_before_it_keeps_its_completion` (`net.rs`) for the plain task; no test makes a TLS frame fail to seal |
| `FinishRetire` | `Task::finish`, `Active::retire_written`: the whole frames of a write the socket took in part (on the released rule of the budget, every frame of a write the socket took whole), before `finish_task`; the TLS task retires none (it reports a record's frames at the attempt that wrote its last byte) | `a_failed_write_after_a_partial_batch_reports_its_whole_frames_written` (`net.rs`); the trace check (`trace/`) |
| `FinishSeal`, `FinishPublish` | `ConnCore::finish_task`, called by `Driven::finish` of both tasks | `a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once`, `cancellation_reports_every_accepted_output_frame`; `a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane` for a lane with no room (`mut-drop-at-finish`); `a_retired_shard_frame_reaches_its_shard_complete_and_the_rest_fails_once` for the routing of a shard's receipts |
| `FinishFlag` | `retire` in `net/reactor.rs`: `finished.store(true)` after `task.finish(code)` | `a_link_does_not_read_finished_while_its_task_publishes_its_terminal_facts` (`net/reactor.rs`) |
| `SocketChanges` | The peer reads or does not | `nonreading_peer_is_closed_at_its_write_timeout` |
| `Quiescent` | The end of a run of the model | Not an action of the code |

The sidecar lists under `replays` the tests that drive the code through
a trace of the model. Seven mutants were checked against the test cited
for them, by applying the change to the code, seeing the test fail and
restoring the code: `mut-no-seal-at-finish` and `mut-lost-receipt-on-close`
(`a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once`),
`mut-take-while-pending`
(`a_turn_offers_its_receipts_together_and_takes_no_frame_while_one_is_refused`),
`mut-flush-newest-first` (the same test and
`fresh_reports_preserve_lane_capacity_and_retry_in_order`),
`mut-drop-unsealed-frame` on the plain task
(`a_frame_that_cannot_start_fails_once_and_the_frame_before_it_keeps_its_completion`),
`mut-finished-first`
(`a_link_does_not_read_finished_while_its_task_publishes_its_terminal_facts`)
and `mut-no-close-sweep`
(`closing_qos0_without_collecting_written_retires_the_exact_attempt`).
`a_terminal_turn_publishes_its_facts_before_the_link_reads_finished`
(`net/reactor.rs`) passes with the flag set first and is not a replay.

No test replays the path of `Preserve`, the liveness property, a TLS frame
that cannot be sealed, or `mut-double-receipt` as a change of the code:
the test of the frame that cannot start asserts one receipt for the frame
completed in the turn that ends the task, which is where the mutant gives
two.
