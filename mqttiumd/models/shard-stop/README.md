# Sharded ordered shutdown, its deadline, and panic reporting

`MShardStop` models ordered shutdown (`ShardPool::shutdown_reporting`, atomic
`ShardClient::stop`, `DeliveryShardWorker::drain_coord_messages`,
`DeliveryShardWorker::run_loop`), panic reporting (`catch_unwind` ->
`Notices::publish(ShardToCoord::Fatal)`) and the stop of the writer that
follows (`finish_threaded` in `runtime/start.rs`, `StopSteps`,
`Writer::close_shard_lanes`) for `--delivery-shards K >= 1`, with two
shards.

Lot 14, slice 1, extended the model from one shard to a set, added the
join phase and its deadline (a shard may be left running), and split the
writer's stop into the steps the journal records (`shutdown_step`):
requested, accepted, consumed, joined. Lot 12's `WriterStopsAfterShard`
required the shard to have exited before the writer was stopped; the
runtime stops the writer after a shard missed its deadline, so the
invariant is replaced by `WriterStopsAfterJoins`, and the outcome of such
a run is checked instead (`CleanOnlyWhenAllJoined`).

Lot 14, slice 5, made the model's stop request per shard and let a
message submit nothing, as the product does, so that a recorded run can be
checked against it (see "Trace check"): `ShardPool::request_stop` stores
each shard's flag in turn, so a shard may observe its own stop before the
next shard's is stored (`CoordRequestStop(s)`; the coordinator sends
nothing once it began, and joins once every flag is stored), and most
coordinator messages lead to no store submission (`ShardRecvMsg`).

## Questions

- Can a full `CoordToShard` lane cause a shutdown stop signal to be lost?
  (`StopNeverLost`)
- When a shard exits cleanly, has it drained every message sent before `stop`
  and finished every in-flight store command? (`CleanExitDrainedAll`)
- Is the writer asked to stop only after the join phase, every shard joined
  or the deadline passed? (`WriterStopsAfterJoins`)
- Once the writer accepted Stop, can a shard left running still have a
  submission taken by it? (`NoSubmitAfterStopAccepted`)
- Is a stop reported clean only when every shard was joined and the writer
  consumed Stop and was joined? (`CleanOnlyWhenAllJoined`)
- Is every shard panic published to the coordinator's dedicated fatal slot?
  (`PanicAlwaysReported`)
- Is the deadline path, the writer stopped while a shard runs, in the
  model? (`NeverWriterStopWithShardRunning` violated in `reach-deadline`)
- Is Stop accepted only once every shard lane is closed, the lanes being
  closed one at a time after the request was journalled?
  (`LanesClosedBeforeStopAccepted`; a run between two closes is reached,
  `NeverPartlyClosedWhileShardRuns` violated in `reach-partial-close`)

## Configurations

Two shards, `LaneCap = 2`, `MaxSent = 2` per shard.

| Configuration | Mutation | Expected |
| - | - | - |
| `safety` | `None`, `AllowPanic = TRUE` | all safety invariants hold |
| `reach-deadline` | `None` | `NeverWriterStopWithShardRunning` violated (the writer stops while a shard is left running) |
| `reach-partial-close` | `None` | `NeverPartlyClosedWhileShardRuns` violated (a shard with work runs between two lane closes) |
| `mut-lane-stop` | `LaneStop` (sends stop inside bounded lane) | `StopNeverLost` violated |
| `mut-drop-inflight` | `DropInflight` (exits without draining lane/store) | `CleanExitDrainedAll` violated |
| `mut-empty-before-stop` | `EmptyBeforeStop` (sets `stopping` on stale `Empty` before `stop` without re-draining lane) | `CleanExitDrainedAll` violated |
| `mut-silent-panic` | `SilentPanic` (panic does not publish `Fatal`) | `PanicAlwaysReported` violated |
| `mut-clean-on-writer-success` | `CleanOnWriterSuccess` (a joined writer is reported clean although a shard was left) | `CleanOnlyWhenAllJoined` violated |
| `mut-open-lanes` | `OpenLanes` (the shard lanes stay open after the stop request, as before Lot 14) | `NoSubmitAfterStopAccepted` violated |
| `mut-stop-before-last-close` | `StopBeforeLastClose` (Stop offered before the last lane is closed) | `NoSubmitAfterStopAccepted` violated |

The model does not count time: the deadline may end the join phase at any
point, an over-approximation of the runtime's single deadline.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/shard-stop
python -B models/test_check_trace.py           # the trace checker's selftests
python -B models/check_trace.py --record       # record R2's trace again and check it
```

## Trace check

Lot 14, slice 5 (ADR 0072 §4). A run of the product is recorded under the
test-only feature `model-trace` (`src/model_trace.rs`) and checked against
this model by `models/check_trace.py` and the trace specification
`trace/MShardStopTrace.tla`. One run is recorded: replay R2
(`runtime_tests/replay/r2.rs`), K = 2 on SQLite, without the offers R2
makes on the shard lanes of exited shards between the closes (a shard that
exited and still submits is no behaviour of the product, and the model
refuses it). `--record` runs `r2_records_a_trace_of_the_shard_stop_family`
and `r2_records_the_trace_of_a_shard_that_skips_its_redrain`, requires the
first accepted and the second refused, and both identical to the kept
`trace/r2.ndjson` and `trace/r2-skip-redrain.ndjson` (`--update` rewrites
them).

**Scope and initial state.** Shards 1 and 2 (the owners of the shards),
from the replay's `trace-begin` (both shards registered, the coordinator
listening: `Init`, the model has no start-up) to the outcome decided by
`finish_threaded`.

**Records and their linearisation points.** Each record is one step of one
actor, emitted where the step takes effect, with what the actor observes
right after it:

| Record | Actor | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `CoordSend` | coordinator | `ShardPool::send_to`, after the send | `CoordSend(s)` | sends `lane<s>:<n>` |
| `CoordRequestStop` | coordinator | `ShardPool::request_stop`, after each store | `CoordRequestStop(s)`; a repeated store stutters | the flag read back |
| `StopLoadEntry` | shard | `drain_lane_pass`, the load of `stop` on entry | `ShardObserveStopDirect` if true; else a stutter | the value, `inflight`, `stopping` |
| `LaneEmpty` | shard | `drain_lane_pass`, `try_recv` returned `Empty` | `ShardObserveEmpty`; a stutter once stop was observed (lane empty) | `inflight`, `stopping` |
| `StopLoad` | shard | `drain_lane_pass`, the load of `stop` after `Empty` | `ShardCheckStop` | the value, `inflight`, `stopping` |
| `LaneRecv` | shard | `drain_lane_pass`, after the message was handled | `ShardRecvMsg` (the re-drain when stop was observed) | receives `lane<s>:<n>`, `inflight`, `stopping` |
| `ShardStopping` | shard | `DeliveryShardWorker::drain_coord_messages`, `stopping` set | `ShardConfirmEmptyAfterStop` | `inflight`, `stopping` |
| `ShardExitOk` | shard | `DeliveryShardWorker::pass`, returning `Exit` | `ShardExitOk` | the six terminal debts, cancelled or not; sends `exit<s>` |
| `CoordJoin` | coordinator | `ShardPool::shutdown_reporting`, the exit read or joined | `CoordJoin(s)` | the exit result; receives `exit<s>` |
| `CoordJoinsDone` | coordinator | `ShardPool::shutdown_reporting`, after the joins | `CoordJoinsDone` | a shard left running or not |
| `WriterRequestStop` | coordinator | `finish_threaded`, `writer_stop_requested` | `WriterRequestStop` | the closed shard lanes, counted on the lanes (`LaneCloser::is_closed`) |
| `CloseLane` | coordinator | `Writer::close_shard_lanes`, after each close | `CloseLane(<<s, k>>)` | the closed shard lanes |
| `WriterAcceptStop` | coordinator | `finish_threaded`, Stop taken by the lane | `WriterAcceptStop` | the closed shard lanes; sends `writer-stop` |
| `WriterConsumeStop` | writer | the writer's pass, Stop taken (`WriterStep::StopTaken`) | `WriterConsumeStop` | receives `writer-stop`, sends `writer-stopped` |
| `WriterJoin` | coordinator | `finish_threaded`, `Writer::join_finished` returned | `WriterJoin` | the result, required ok |
| `StoppedRead` | coordinator | `finish_threaded`, `Response::Stopped` read | a stutter (writer consumed or joined) | receives `writer-stopped` |
| `CoordReport` | coordinator | `finish_threaded`, the outcome decided | `CoordReport` | the outcome |
| `CoordWriterIncomplete` | coordinator | `finish_threaded`, `writer_deadline` | `CoordWriterIncomplete` | |

R2's seam at shard 1's first `Empty` stands in for the coordinator's
`request_stop` of that shard (its marker, then its flag): it emits
`CoordSend` and `CoordRequestStop` through the same functions as the
product. The four stutters named in the table are the only ones.

**Record shape.** NDJSON, header `{"schema": "mqttiumd-trace/v1", "family":
"shard-stop", "scope": {...}}` (shards, lane capacity, the bound on
messages per lane of the model's configurations, the replay, the planted
defect, from, to), then `{"actor", "seq", "action", "shard"?, "kind"?,
"obs", "send"?, "recv"?}`. `seq` is per actor; nothing records a global
order, and each thread keeps its own buffer without a lock. A lane
message is numbered by each side in order (the lane is FIFO).

**The check, fail-closed.** `check_trace.py` refuses an unknown schema or
family, another scope, an unknown label, a record with missing or extra
fields, a gap in an actor's sequence, a cause that no other actor sent or
that is sent or received twice, lane messages out of order, no record of a
shard, and no terminal record of the coordinator. TLC then explores every
interleaving of the actors' sequences that respects the causes, each
record the model step it names conjoined with its observations, checks the
model's safety invariants on each, and must report `TraceNotAccepted`
violated: every record consumed, the observed outcome and joins reached,
the joined shards' lanes empty with nothing in flight, and every mandatory
action witnessed (each model action R2 takes, and a receive after the stop
was observed). Any other result refuses the trace.
`models/test_check_trace.py` shows a dropped, a reordered, a truncated and
a corrupted record each refused, and the recorded run under the planted
missing re-drain (`SKIP_REDRAIN_ON_STOP`, R2 without its own check of the
marker) refused by the model.

**Not covered.** Store submissions and their completion: a coordinator
message that submits work, or `StoreFinishOne`, has no record yet, so a
trace in which a shard's `inflight` changes is refused, not accepted. A
shard's panic or failure, the deadline path (no stepped replay leaves a
shard running), `writer_deadline` and `writer_stop_unconsumed`, a lane
disconnected, a stopping shard that drains its lane again in a later pass
(refused, not accepted), runs on real threads (each thread's buffer would
have to be collected). An accepted trace shows that this one run refines
the model under these observations, nothing about the branches it did not
take.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `CoordSend` | `ShardPool::send_to` | `a_shard_whose_lane_is_full_still_stops` |
| `CoordRequestStop` | `ShardPool::request_stop`, called by `ShardPool::shutdown_reporting`: `shard.stop.store(true)`, one shard after the other | `a_shard_whose_lane_is_full_still_stops`, `r2_shards_stop_after_their_last_message_and_the_writer_after_its_accepted_work` (shard 1 stopped before shard 2) |
| `ShardRecvMsg` | `DeliveryShardWorker::drain_coord_messages`, then possibly the shard's submission on its `ShardStoreHandle` lane (refused `Disconnected` once closed); a message may submit nothing | `a_shard_whose_lane_is_full_still_stops`, `a_shard_left_past_its_deadline_submits_nothing_once_the_writer_accepted_stop` |
| `ShardObserveEmpty` | `DeliveryShardWorker::drain_coord_messages` (`try_recv() == Empty` before `stop.load`) | `a_shard_drains_a_message_enqueued_between_empty_and_stop` |
| `ShardCheckStop` | `DeliveryShardWorker::drain_coord_messages` (`stop.load(Acquire)` after `Empty`) | `a_shard_drains_a_message_enqueued_between_empty_and_stop` |
| `ShardObserveStopDirect` | `DeliveryShardWorker::drain_coord_messages` (`stop_observed = stop.load(Acquire)` on entry) | `a_shard_whose_lane_is_full_still_stops` |
| `ShardConfirmEmptyAfterStop` | `DeliveryShardWorker::drain_coord_messages` (`try_recv() == Empty` after `stop_observed`) | `a_shard_drains_a_message_enqueued_between_empty_and_stop` |
| `StoreFinishOne` | `DeliveryShardWorker::drain_store_replies` | `a_shard_whose_lane_is_full_still_stops` |
| `ShardExitOk` | `DeliveryShardWorker::run_loop` stopping check | `a_shard_whose_lane_is_full_still_stops` |
| `ShardPanic` | `catch_unwind` -> `Notices::publish(ShardToCoord::Fatal)` | `a_shard_that_panics_is_reported_to_the_coordinator`, `fatal_survives_saturated_close_lane` |
| `CoordJoin` | `ShardPool::shutdown_reporting` (`handle.is_finished()`, then `join`) | `a_failed_shard_does_not_mask_one_left_past_its_shutdown_deadline` |
| `CoordJoinsDone` | `ShardPool::shutdown_reporting` (all joined, or the deadline: `shard_shutdown_deadline`) | `a_shard_past_its_shutdown_deadline_leaves_no_clean_stopped` |
| `WriterRequestStop` | `finish_threaded`: `shutdown_step` `writer_stop_requested` (no lane closed yet) | `a_stop_journals_each_of_its_steps_and_never_a_held_shard_as_joined`, `a_shard_left_past_its_deadline_submits_nothing_once_the_writer_accepted_stop` |
| `CloseLane` | `Writer::close_shard_lanes`: one `LaneCloser::close` (a shard's request or control lane) | `shard_lanes_close_one_at_a_time_and_all_refuse_once_stop_is_accepted` |
| `WriterAcceptStop` | `finish_threaded`: `try_send(Request::Stop)` taken once `close_shard_lanes` returned, `writer_stop_accepted` | `a_stop_journals_each_of_its_steps_and_never_a_held_shard_as_joined` |
| `WriterConsumeStop` | the writer reads Stop and answers `Response::Stopped`; `finish_threaded` journals `writer_stop_consumed` when it reads the answer | `a_stop_journals_each_of_its_steps_and_never_a_held_shard_as_joined` |
| `WriterJoin` | `Writer::join_finished`, `writer_joined` | `a_stop_journals_each_of_its_steps_and_never_a_held_shard_as_joined` |
| `CoordWriterIncomplete` | `finish_threaded`: `shutdown_incomplete` `writer_deadline` or `writer_stop_unconsumed` | none: `writer_deadline` and `writer_stop_unconsumed` have no deterministic replay (sidecar, `not_replayed`) |
| `CoordReport` | `finish_threaded`: `stopped` only when `StopSteps::clean`; a shard left was journalled `shutdown_incomplete` `shard_deadline` | `a_shard_past_its_shutdown_deadline_leaves_no_clean_stopped`, `a_failed_shard_does_not_mask_one_left_past_its_shutdown_deadline` |
| `Done` | quiescent terminal state | `a_shard_whose_lane_is_full_still_stops` |
