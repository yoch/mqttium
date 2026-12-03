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
```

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
