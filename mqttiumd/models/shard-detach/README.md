# Sharded generation closure and detach fence

`MShardDetach` models the closing-connection fence (`ConnCore::closing`, D7)
and generation detach fence (`Runtime::finish_close`,
`DeliveryShardWorker::finish_detaches` with O(1) `terminal_by_conn`, D9, and
`Owner::shard_ack_progress`) for `--delivery-shards K >= 1`.

## Questions

- Can a delivery shard enqueue any frame onto a generation after the
  coordinator marks it closing? (`NoWriteAfterClosing`)
- Does the O(1) `terminal_by_conn` index match the exact number of queued
  terminal inputs for the generation? (`TerminalIndexExact`)
- Can a generation complete detach while I/O ACKs/written receipts, terminal
  inputs, or `FinishDelivery`/`PreparePubrel` commands remain unsettled?
  (`NoDetachWithPendingWork`)
- Can a replacement generation attach before the previous generation completes
  detach? (`NoOverlapWithNextGen`, `TerminalConsistent`)

A committed QoS 0 delivery held in `Qos0Ready` for the generation is
pending work too while the shard's effect box has no room for the
`Qos0Dropped` the detach publishes for it: `Owner::shard_ack_progress`
reads `Waiting` (reserve before mutating, audit B3), and the shard's next
pass after a dispatch frees a place re-reads the fence. Several detaches
can finish in one pass: the shard reads each fence again right before its
detach, against the places the earlier detaches of the pass left, and the
core's drop path itself checks the room for every drop before it removes a
row or remembers an operation (a detach entered without it is a fault and
changes nothing, never a drop lost). The model does not represent the
effect box; this only narrows when `ShardFinishDetach` is enabled, so the
invariants above are unaffected. Replay:
`held_qos0_ready_emits_drop_and_closes_receipt_on_close_and_shard_close`
(case 2b) and
`a_second_detach_in_one_pass_never_loses_the_drop_of_a_held_qos0_delivery`
(two detaches, one pass).

## Configurations

| Configuration | Mutation | Expected |
| - | - | - |
| `safety` | `None` | all safety invariants hold |
| `safety-unpublished` | `None`, `Unpublished` | all safety invariants hold |
| `mut-write-while-closing` | `WriteWhileClosing` | `NoWriteAfterClosing` violated |
| `mut-ignore-terminal` | `IgnoreTerminal` | `NoDetachWithPendingWork` violated |
| `mut-ignore-finish-inflight` | `IgnoreFinishInFlight` | `NoDetachWithPendingWork` violated |
| `mut-ignore-finish-inflight-unpublished` | `IgnoreFinishInFlight`, `Unpublished` | `NoDetachWithPendingWork` violated |

`Unpublished` (`FALSE` in the other configurations) starts the run before
the I/O task published the ACK and the write report: it publishes each
into the shard's inbox (`IoPublishAck`, `IoPublishWritten`) before it
finishes, as `ConnCore::finish_task` does before `retire` sets
`finished`. It is the start of the recorded run of the trace check below.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/shard-detach
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `CoordMarkClosing` | `Peer::set_closing` / `Runtime::close` -> `Connection::mark_closing` | `shard_sink_refuses_writes_to_closing_connection_and_oversize_publish` |
| `IoPublishAck` | `ConnCore::push_incoming_batch` -> `ShardInbox::push_batch` (`Unpublished` only) | `runtime::tests::sharded_detach` (trace check) |
| `IoPublishWritten` | `ConnCore::flush_reports` / `finish_task` -> `ShardInbox::push_batch` (`Unpublished` only) | `runtime::tests::sharded_detach` (trace check) |
| `IoFinish` | I/O task publishes final shard events and exits | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `CoordSendDetach` | `Runtime::finish_close` -> `ShardPool::detach_session` | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `ShardTryWrite` | `ShardSink::try_submit` + `ConnCore::try_send` closing guard | `shard_sink_refuses_writes_to_closing_connection_and_oversize_publish` |
| `ShardDrainIoAck` | `DeliveryShardWorker::drain_io_events` -> `ObservedPuback` | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `ShardDrainIoWritten` | `DeliveryShardWorker::handle_written` -> `push_terminal_back` | `finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order` |
| `ShardStepTerminal` | `DeliveryShardWorker::drain_inputs` -> `pop_terminal_front` | `finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order` |
| `ShardFinishCommit` | `DeliveryShardWorker::drain_store_replies` + `Owner::step` | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `ShardFinishDetach` | `DeliveryShardWorker::finish_detaches` setting `completed` | `finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order` |
| `CoordAttachGen2` | `ShardPool::attach_session` after peer removal | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `Done` | quiescent state with gen 2 attached | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |

## Trace check

Lot 14, slice 5 (ADR 0072 §4). A run on real threads is recorded under the
test-only feature `model-trace` and judged against MShardDetach (Mutation
`None`, `Unpublished`) by `models/check_trace.py` (the family's code is
`models/trace_shard_detach.py`) and `trace/MShardDetachTrace.tla`.

**What it establishes, and only that.** The recorded run of
`runtime::tests::sharded_detach::detach_records_a_trace_of_the_shard_detach_family`
has an interleaving of its three threads, within their orders and edges,
that is an execution of MShardDetach which consumes every record, matches
every observation below, keeps the model's six safety invariants and ends
with the next generation attached and nothing pending, witnessing every
action of the model and a detach the shard took while the ACK it had not
stepped still held its credit (`DetachWhileAckPending`). The run whose
`finish_detaches` reads a finish in flight as settled
(`ShardTest::IgnoreFinishInFlight`, `cfg(test)`, the model's
IgnoreFinishInFlight) is refused by the model without coverage, at its
`Detached`. Nothing is established about another schedule, K >= 2, TLS,
QoS 2 (`PubrelPending`), a write the shard refuses, a generation taken
over while the old one is attached, or the reads of the pinned
`Runtime::finish_close` (below).

**The run.** K = 1, the SQLite store, plain TCP. Unrecorded set-up: the
subscriber `detach-sub` (MQTT 5, session kept) subscribes to `t` at QoS 1,
a publisher connects, and a message on the shard's lane answered proves
the shard applied the subscriber's attach. Then the publisher sends a QoS 1
message; the shard writes the PUBLISH; the subscriber reads it; the shard is
held on its lane (`ShardTest::Hold`, reached and released through
channels); the subscriber writes its PUBACK and a DISCONNECT in one write,
so that its task pushes the ACK into the shard's inbox before the
coordinator reads the DISCONNECT; the coordinator closes the connection,
its task ends, the coordinator sends the detach; the shard is released,
takes the detach while the ACK is still in its inbox, steps the ACK, waits
for the commit of the delivery's finish, then completes the detach; the
connection leaves the table, the client connects again and the
coordinator attaches the new connection, which the shard applies. Waits
are the coordinator's wake-up, socket reads and the channels: no sleep.

**Collection.** The test thread is the coordinator
(`model_trace::begin_thread`). The task's reactor thread and the shard's
thread are the product's: each installs a recorder for itself on its first
record of a connection recorded for this family
(`OutgoingHandle::record_family`, `ConnCore::family_run`), and hands its
buffer over: the task at `retire`, after `finished` is set, the shard
after its terminal record. A recorder of a run on real threads records
only its components' sites (`model_trace::emit_in`); a plain `emit` of a
deterministic replay records nothing there. Edges are causes, each a
release and an acquire of the product: `queued:<frame>` (the frame the
shard queued under the output lock, taken by the task under it),
`written:<frame>` and `ack:<id>` (an event the task pushed into the shard's
inbox and the shard took), `closing` (stored by the coordinator, read by
the task before it ended), `finished` (stored by `retire`, loaded where
the coordinator sends the detach), `detach` and `attach` (the shard's lane)
and `detached` (the completion flag, stored by the shard, loaded where the
coordinator sends the next attach). A cause is named only where the load
read the value it stands for.

**Records.** A connection is `<session>:<generation>` of the scope's
session, the first generation except for the attach; the frame
`<epoch>:<owner>:<sequence>` is canonical, of the shard's owner, one frame
throughout; the packet identifier is the scope's; each cause names what
its record observed.

| Record | Thread | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `MarkClosing` | coord | `ConnCore::mark_closing`, its first store | `CoordMarkClosing` | sends `closing` |
| `SendDetach` | coord | `ShardPool::detach_session`, after `send_to` | `CoordSendDetach` | the task's `finished` loaded there |
| `AttachRequest` | coord | `ShardPool::attach_session` of the next generation | stutter: `completed` | the detach's completion loaded there |
| `IoAck` | io | `ConnCore::push_incoming_batch`, after the push | `IoPublishAck` | the ACKs holding credit |
| `IoWritten` | io | `ConnCore::flush_reports` / `finish_task`, after the push | `IoPublishWritten` | the write reports in flight |
| `IoFinish` | io | `retire`, after `finished` is set | `IoFinish` | `closing` as read before the task ended |
| `Write` | shard1 | `ConnCore::try_send` (a shard's frame), after the enqueue | `ShardTryWrite` | the frame |
| `WrittenTaken` | shard1 | `drain_io_events`, after `handle_written` | `ShardDrainIoWritten` | the connection's terminal inputs, in the FIFO and in `terminal_by_conn` |
| `Terminal` | shard1 | `drain_inputs`, a terminal input applied | `ShardStepTerminal` | the same |
| `AckStep` | shard1 | `drain_inputs`, the PUBACK applied, its credit given back | `ShardDrainIoAck` | the ACKs holding credit, a finish in flight (`shard_ack_progress`) |
| `FinishCommit` | shard1 | `drain_inputs`, the DeliveryFinished result applied | `ShardFinishCommit` | a finish in flight |
| `DetachTaken` | shard1 | `handle_coord_message`, the detach | stutter: `detachSent` | the ACKs holding credit, the terminal inputs |
| `Detached` | shard1 | `finish_detaches`, after `completed` is stored | `ShardFinishDetach` | what the fence read: ACKs, write reports, terminal inputs, a finish in flight |
| `Attached` | shard1 | `handle_coord_message`, the next generation's attach applied (terminal) | `CoordAttachGen2` | the bound generation, detaches pending, terminal inputs, store commands in flight |

**Not covered.** `Runtime::finish_close` holds a certified mutant site: the
coordinator's own loads of `finished` and of the detach's completion there
are not recorded; the records load the same flags in its callee
(`detach_session`) and where the next attach is sent. The closing guard of
`ConnCore::try_send` keeps no value: a shard write is not bound to the
`closing` it read, so `WriteWhileClosing` is not refused by a trace (only
by the model configuration); `IgnoreTerminal` is not planted. The model's
`IoFinish` requires the coordinator's `closing`: a task that ends before it
(the peer's end of file) is outside the model, and the run's task ends by
the coordinator's stop. The two publications of the task are not ordered
by the model.

**Fixtures and selftests.** Not the same text each time: `--record` runs
`sharded_detach` and requires each fresh recording, by its file name, to
be of its run and to get its verdict (`accepted`, `model-refused`); the
kept `trace/detach.ndjson` and `trace/detach-ignore-finish-inflight.ndjson`
serve the selftests (`models/test_trace_shard_detach.py`): every
observation deleted or corrupted, every record dropped, every step
exchanged with its next on its thread but the two publications, a cut
trace, every scope value, the map's bad traces (a write after the task
ended, a detach while the ACK holds its credit or a terminal input is
queued, a detach of another generation, an attach before the detach
completed), the planted refusal repaired into an accepted run, a legal run
without `DetachWhileAckPending` refused for coverage, missing, foreign and
cyclic edges, identities, and one fixture substituted for another.
