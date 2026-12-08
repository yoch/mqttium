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
- Is every ACK the shard took finished before the detach completes, whatever
  write report it stepped before it? (`AckFinishedBeforeDetach`)
  `Owner::plan_observed_puback` plans the finish only while the shard's owner
  binds the session to the ACK's generation (`ownerBound`); a failed write is
  terminal for its frame only, and the detach alone unbinds the generation.
  The three fence mutants could not show the released behaviour: each removes
  a fence, while every ACK still produced a finish (`ShardDrainIoAck` always
  incremented `finishInFlight`), and no invariant related the ACKs taken to
  the finishes committed. `AckWithoutFinish` is that behaviour: the terminal
  step of a failed write unbinds the generation on the shard's owner, the
  later ACK is consumed with no finish, and the detach completes.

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
| `mut-ack-without-finish` | `AckWithoutFinish` | `AckFinishedBeforeDetach` violated |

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
| `CoordMarkClosing` | `Runtime::begin_closing_flush` -> `Connection::arm_flush`, or `Runtime::close` -> `Connection::mark_closing` | `shard_sink_refuses_writes_to_closing_connection_and_oversize_publish` |
| `IoPublishAck` | `ConnCore::push_incoming_batch` -> `ShardInbox::push_batch` (`Unpublished` only) | `runtime::tests::sharded_detach` (trace check) |
| `IoPublishWritten` | `ConnCore::flush_reports` / `finish_task` -> `ShardInbox::push_batch` (`Unpublished` only) | `runtime::tests::sharded_detach` (trace check) |
| `IoFinish` | I/O task publishes final shard events and exits | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `CoordSendDetach` | `Runtime::finish_close` -> `ShardPool::detach_session` | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `ShardTryWrite` | `ShardSink::try_submit` + `ConnCore::try_send` closing guard | `shard_sink_refuses_writes_to_closing_connection_and_oversize_publish` |
| `ShardDrainIoAck` | `DeliveryShardWorker::drain_io_events` -> `ObservedPuback` -> `Owner::plan_observed_puback` | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit`, `a_puback_routed_before_a_disconnect_survives_a_later_failed_publish` (`AckWithoutFinish`) |
| `ShardDrainIoWritten` | `DeliveryShardWorker::handle_written` -> `push_terminal_back` | `finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order` |
| `ShardStepTerminal` | `DeliveryShardWorker::drain_inputs` -> `pop_terminal_front` -> `Owner::plan_frame_result` | `finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order` |
| `ShardFinishCommit` | `DeliveryShardWorker::drain_store_replies` + `Owner::step` | `submitted_ack_precedes_detach_even_when_the_writer_withholds_credit` |
| `ShardFinishDetach` | `DeliveryShardWorker::finish_detaches` setting `completed` | `finish_detaches_tracks_terminal_inputs_per_connection_and_finishes_in_order` |
| `CoordRemovePeer` | `Runtime::finish_close`: the peer removed once its detach's `completed` loads true | `detach_records_the_planted_removal_before_the_detach_completed` (`runtime_tests/sharded_detach.rs`, trace check) |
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
action of the model, a detach the shard took while the ACK it had not
stepped still held its credit (`DetachWhileAckPending`), and the ACK
published before the task pushed the DISCONNECT the coordinator took
(`DisconnectAfterAck`), the checker requiring that push, then the
coordinator's take, then its closing store. MShardDetach has `CoordRemovePeer`: the
coordinator removes the old peer only once the detach is complete, and
attaches the next generation only once that peer left the table. Three
planted runs are refused by the model without coverage: the shard reads a
finish in flight as settled (`ShardTest::IgnoreFinishInFlight`, the
model's IgnoreFinishInFlight), at its `Detached`; the coordinator reads
the closing task finished and enqueues the detach, the task setting
`finished` right after the enqueue (`detach-before-finished`:
`ConnCore::planted_finished_early` with `retire` held before its store,
released by `ShardPool::after_detach_enqueued`), at its `SendDetach`; the
coordinator reads the detach complete at once and removes the peer
(`removed-before-detached`: `ShardPool::planted_detach_completed`), at its
`PeerRemoved`. Completion is sampled after peer removal. The planted
early-removal fixture is refused when that sample is false. All three plants are `cfg(test)`. Nothing is established
about another schedule, K >= 2, TLS, QoS 2 (`PubrelPending`), a write the
shard refuses, a generation taken over while the old one is attached, or
the guards of the pinned `Runtime::finish_close` themselves (below).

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
and `detached` (the completion flag, stored by the shard, sampled by the
coordinator after it removed the peer), and the sections `rd:<n>` of the
connection's lock of its lanes towards the coordinator, counted under it,
in which the task pushed the DISCONNECT and the coordinator took it; the
checker requires the push, then the take in a later section, then
`MarkClosing` after the take on the coordinator's thread. A
cause is named exactly where the load read the value it stands for: a
`SendDetach`, `PeerRemoved` or `IoFinish` that read its flag clear names
none, and the checker requires the name exactly when the flag is set.

**Records.** A connection is `<session>:<generation>` of the scope's
session, the first generation except for the attach; the frame
`<epoch>:<owner>:<sequence>` is canonical, of the shard's owner, one frame
throughout; the packet identifier is the scope's; each cause names what
its record observed.

| Record | Thread | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `IncomingTaken` | coord | `ConnCore::drain_incoming`, a take that holds the DISCONNECT, under the lanes' lock (`rd`) | stutter | the connection |
| `MarkClosing` | coord | `ConnCore::mark_closing`, its first store | `CoordMarkClosing` | sends `closing` |
| `SendDetach` | coord | `ShardPool::detach_session`, after `send_to`; `finished` loaded at its top, before the enqueue | `CoordSendDetach` | the task's `finished` loaded before the enqueue |
| `PeerRemoved` | coord | `Connection::terminal_observed_ns`, whose one call follows `finish_close`'s removal of the peer | `CoordRemovePeer` | the detach's completion, sampled after the peer's removal |
| `AttachRequest` | coord | `ShardPool::attach_session` of the next generation | stutter: `completed`, the peer removed | the detach's completion loaded there |
| `IoAck` | io | `ConnCore::push_incoming_batch`, after the push | `IoPublishAck` | the ACKs holding credit |
| `IoIncoming` | io | `ConnCore::push_incoming_batch`, the DISCONNECT pushed towards the coordinator, under the lanes' lock (`rd`) | stutter; `DisconnectAfterAck` if the ACK was published | the connection |
| `IoWritten` | io | `ConnCore::flush_reports` / `finish_task`, after the push | `IoPublishWritten` | the write reports in flight |
| `IoFinish` | io | `retire`, after `finished` is set | `IoFinish` | `closing` as read before the task ended |
| `Write` | shard1 | `ConnCore::try_send` (a shard's frame), after the enqueue | `ShardTryWrite` | the frame |
| `WrittenTaken` | shard1 | `drain_io_events`, after `handle_written` | `ShardDrainIoWritten` | the connection's terminal inputs, in the FIFO and in `terminal_by_conn` |
| `Terminal` | shard1 | `drain_inputs`, a terminal input applied | `ShardStepTerminal` | the same |
| `AckStep` | shard1 | `drain_inputs`, the PUBACK applied, its credit given back | `ShardDrainIoAck` | the ACKs holding credit, a finish in flight (`shard_ack_progress`) |
| `FinishCommit` | shard1 | `drain_inputs`, the DeliveryFinished result applied | `ShardFinishCommit` | a finish in flight |
| `DetachTaken` | shard1 | `handle_coord_message`, the detach | stutter: `detachSent` | the ACKs holding credit, the terminal inputs |
| `Detached` | shard1 | `finish_detaches`, after `completed` is stored | `ShardFinishDetach` | what the fence read: ACKs, write reports, terminal inputs, a finish in flight; whether the store holds no outbound row or obligation of the session (`SqliteStore::inspect` of the run's store, read on the shard's thread), which must hold exactly when the model has the ACK stepped and the finish committed |
| `Attached` | shard1 | `handle_coord_message`, the next generation's attach applied (terminal) | `CoordAttachGen2` | the bound generation, detaches pending, terminal inputs, store commands in flight |

**Not covered.** `Runtime::finish_close` holds a certified mutant site: its
own loads of `finished` and of the detach's completion (its guards) are not
recorded. The records load the same flags in its callees: `finished` at
the top of `detach_session`, before the enqueue, and the completion in
`Connection::terminal_observed_ns`, right after the peer's removal. A run
that drops the `finished` guard reads the flag clear before the enqueue
unless the task finished first, in which case its order is the one the
guard enforces. Completion is sampled after peer removal. The planted
early-removal fixture is refused when that sample is false; a removal
before the detach completed whose shard completes it before the sample is
recorded `detached: true` and not refused (the shard's flag is not sampled
before the removal). The closing guard of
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
kept `trace/detach.ndjson`, `trace/detach-ignore-finish-inflight.ndjson`,
`trace/detach-before-finished.ndjson` and
`trace/detach-removed-before-detached.ndjson` serve the selftests
(`models/test_trace_shard_detach.py`): every observation deleted or
corrupted (a flag bound to its cause also corrupted with the cause
dropped), every record dropped, every step exchanged with its next on its
thread but the two publications, a DISCONNECT taken in a section before
its push, a closing store before the DISCONNECT's take, a cut trace, every scope value, the
map's bad traces (a write after the task ended, a detach while the ACK
holds its credit or a terminal input is queued, a detach of another
generation, an attach before the detach completed, a detach enqueued
before the task finished, a peer removed before the detach completed, a
finish reply before the delivery's durable retirement), each planted run
refused and repaired into an accepted run, a legal run without
`DetachWhileAckPending` and one whose ACK follows the DISCONNECT refused
for coverage, the lanes' sections cleared, missing, foreign and cyclic
edges, identities, and one fixture substituted for another.
