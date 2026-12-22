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

The stop later came to last as long as it advances. The model has no time,
so a deadline "at any moment" already covers that rule, and with it the one
wait that all the shards share and a store found stuck that moves again
(`StoreFinishOne` after a phase given up): how long each costs is a matter of
tests. What it gained is the phase before the shards' (`clients`): complete,
given up because the store completed no step or because the phase failed, or
skipped because the run had failed before it. In the last three cases the
shards and the writer are stopped all the same and the outcome stays
incomplete.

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
- Is a stop that gave up its clients' phase never reported clean, whatever
  the shards and the writer then did? (`CleanOnlyWhenClientsClosed`)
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
| `mut-clean-after-clients-given-up` | `CleanAfterClientsGivenUp` (all joined after a clients' phase given up is reported clean) | `CleanOnlyWhenClientsClosed` violated |
| `mut-open-lanes` | `OpenLanes` (the shard lanes stay open after the stop request, as before Lot 14) | `NoSubmitAfterStopAccepted` violated |
| `mut-stop-before-last-close` | `StopBeforeLastClose` (Stop offered before the last lane is closed) | `NoSubmitAfterStopAccepted` violated |

The model does not count time: the deadline may end the join phase at any
point, an over-approximation of the runtime's rule, a whole bound without a
step.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/shard-stop
python -B models/test_check_trace.py           # the trace checker's selftests
python -B models/check_trace.py --record       # record R2's traces again and judge them
```

## Trace check

Lot 14, slice 5 (ADR 0072 §4). A run of the product is recorded under the
test-only feature `model-trace` (`src/model_trace.rs`) and judged against
this model by `models/check_trace.py` and the trace specification
`trace/MShardStopTrace.tla`.

**What it establishes, and only that.** The recorded clean stop of replay
R2 (`runtime_tests/replay/r2.rs`, K = 2 on SQLite, without the offers R2
makes on the shard lanes of exited shards between the closes), in the
order its steps were recorded, is an execution of MShardStop that consumes
every record, matches every observation listed below but the cancel flag
(recorded and type-checked, compared with nothing: the model has no
cancellation), keeps the model's
safety invariants and ends in the observed terminal state (both shards
joined, the writer joined, `stopped` written, the outcome clean), and it
witnesses every mandatory action. Two recorded wrong runs are refused by
the model itself, not for lack of coverage: R2 under the planted missing
re-drain (`SKIP_REDRAIN_ON_STOP`, without R2's own check of the marker) and
R2 whose `stopped` record fails to be written. Nothing is established
about another schedule, another run or a branch these runs did not take.

`--record` runs `r2_records_a_trace_of_the_shard_stop_family`,
`r2_records_the_trace_of_a_shard_that_skips_its_redrain` and
`r2_records_no_clean_outcome_when_the_stopped_record_fails`, requires each
fixture, by its file name, to be of its family and run (replay, planted
defect) and to get its verdict (`accepted`, `model-refused`,
`model-refused`), and the traces identical to the kept `trace/*.ndjson`;
`--update` rewrites them only once every fixture got its verdict.

**Scope and initial state.** Shards 1 and 2 (the owners of the shards),
from the replay's `trace-begin` (both shards registered, the coordinator
listening, the clients' phase complete: `InitAt("closed")`, the model has no
start-up) to the outcome decided by
`finish_threaded`. The header's scope must be exactly the family's (shards,
lane capacity, bound on messages per lane, replay, start, end, order) and
name a known planted defect.

**Records and their linearisation points.** Each record is one step of one
actor, emitted where the step takes effect, with what the actor observes
right after it:

| Record | Actor | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `CoordSend` | coordinator | `ShardPool::send_to`, after the send | `CoordSend(s)` | sends `lane<s>:<n>` |
| `CoordRequestStop` | coordinator | `ShardPool::request_stop`, after each store | `CoordRequestStop(s)`; a repeated store stutters | the flag read back |
| `StopLoadEntry` | shard | `drain_lane_pass`, the load of `stop` on entry | `ShardObserveStopDirect` if true; else a stutter | the value, `inflight`, `stopping` |
| `LaneEmpty` | shard | `drain_lane_pass`, `try_recv` returned `Empty` | `ShardObserveEmpty`; once stop was observed, a stutter (lane empty) that is the shard's final `Empty` | `inflight`, `stopping` |
| `StopLoad` | shard | `drain_lane_pass`, the load of `stop` after `Empty` | `ShardCheckStop` | the value, `inflight`, `stopping` |
| `LaneRecv` | shard | `drain_lane_pass`, after the message was handled | `ShardRecvMsg` (the re-drain when it follows, in the same pass with only receives between, the shard's load of stop reading true after an `Empty`) | receives `lane<s>:<n>`, `inflight`, `stopping` |
| `ShardStopping` | shard | `DeliveryShardWorker::drain_coord_messages`, `stopping` set | `ShardConfirmEmptyAfterStop`, only right after that shard's final `Empty` | `inflight`, `stopping` |
| `ShardExitOk` | shard | `DeliveryShardWorker::pass`, returning `Exit` | `ShardExitOk`, by the drained branch only | the exit branch (`drained` or `cancelled`), the cancel flag (diagnostic only), the six terminal debts; sends `exit<s>` |
| `CoordJoin` | coordinator | `ShardPool::shutdown_reporting`, the exit read or joined | `CoordJoin(s)` | the exit result; receives `exit<s>` |
| `CoordJoinsDone` | coordinator | `ShardPool::shutdown_reporting`, after the joins | `CoordJoinsDone` | the shards joined (collected where they are joined), a shard left running or not |
| `WriterRequestStop` | coordinator | `finish_threaded`, `writer_stop_requested` | `WriterRequestStop` | the closed shard lanes as (owner, kind), read on the lanes (`LaneCloser::is_closed`) |
| `CloseLane` | coordinator | `Writer::close_shard_lanes`, after each close | `CloseLane(<<s, k>>)` | the closed shard lanes as (owner, kind) |
| `WriterAcceptStop` | coordinator | `finish_threaded`, Stop taken by the lane | `WriterAcceptStop` | the closed shard lanes; sends `writer-stop` |
| `WriterConsumeStop` | writer | the writer's pass, Stop taken (`WriterStep::StopTaken`) | `WriterConsumeStop` | receives `writer-stop`, sends `writer-stopped` |
| `WriterJoin` | coordinator | `finish_threaded`, `Writer::join_finished` returned | `WriterJoin` | the result, required ok |
| `StoppedRead` | coordinator | `finish_threaded`, `Response::Stopped` read | a stutter (writer consumed or joined), required before a clean report | receives `writer-stopped` |
| `CoordReport` | coordinator | `finish_threaded`, after the `stopped` record was written or failed, and at its return | `CoordReport` | the outcome, whether `stopped` was written, the result returned; clean only with both, and `stopped` written only once every shard was joined and Stopped read |

`CoordWriterIncomplete` (`writer_deadline`) and `LaneDisconnected` are
emitted but refused as unsupported: their outcome is not checked yet.
R2's seam at shard 1's first `Empty` stands in for the coordinator's
`request_stop` of that shard (its marker, then its flag): it emits
`CoordSend` and `CoordRequestStop` through the same functions as the
product. The four stutters named in the table are the only ones.

**Record shape and order.** NDJSON, header `{"schema": "mqttiumd-trace/v1",
"family": "shard-stop", "scope": {...}}`, then `{"actor", "seq", "ord",
"action", "shard"?, "kind"?, "obs", "send"?, "recv"?}`. `seq` is per actor;
`ord` is the record's emission ordinal on its thread; a lane message is
numbered by each side in order (the lane is FIFO). Each thread keeps its
own buffer, without a lock. The recorded runs are replays whose actors
share one thread, so `ord` is the order their steps took, and the trace
specification follows that order only. A recording of actors on several
threads needs every thread's buffer and explicit synchronisation edges
between them (`models/reactor-wake/README.md`, "Trace check"); this check
does not apply to one.

**Verdicts.** `check_trace.py` gives one of five, and `--expect` accepts
only the one named:

- `malformed`: refused before TLC (an unknown schema or family, another
  scope, an unknown or unsupported label, missing or extra fields, an
  inconsistent observation, a gap in an actor's sequence, emission
  ordinals that are not 1..N in each actor's order and after each cause, a
  cause that no other actor sent or that is sent or received twice, lane
  messages out of order, no record of a shard, a shard named by anything
  but an integer of the scope, no final outcome record or more than one);
- `model-refused`: TLC, without coverage, finds no execution in the
  recorded order that consumes every record and ends in the observed
  outcome and joins with the joined shards' lanes empty and nothing in
  flight, or finds a safety invariant violated on the way;
- `coverage-refused`: that execution exists, but it misses a mandatory
  action (each model action R2 takes, and the re-drain: a receive in the
  pass where the shard, after an `Empty`, loaded its stop as true; a first
  drain after a stop seen on entry to a new pass is not one);
- `accepted`: both TLC runs report exactly `TraceNotAccepted` violated;
- `inconclusive`: no Java, a time-out, a TLC process that did not exit by
  itself or whose exit status does not match its report, output without
  TLC's final account. It never satisfies `--expect`.

`models/test_check_trace.py` shows dropped, reordered, truncated and
corrupted records refused, each by the stage that should refuse it, the
audit's accepted traces refused (a stopping shard without its final
`Empty`, a clean report without the read of Stopped, consumption moved
after the join, swapped lane kinds, another scope, an unsupported record),
the planted run refused by the model and the run without a message refused
for coverage only, and an interrupted, killed or timed-out TLC inconclusive
on both the accepting and the refusing side.

**Not covered.** Store submissions and their completion: a coordinator
message that submits work, or `StoreFinishOne`, has no record yet, so a
trace in which a shard's `inflight` changes is refused, not accepted
(`LaneRecv` is emitted after the handler succeeded: covering submissions
or failing handlers will need dequeue and completion told apart). A
shard's panic or failure, the deadline path (no stepped replay leaves a
shard running), `writer_deadline` and `writer_stop_unconsumed`, a lane
disconnected, a stopping shard that drains its lane again in a later pass
(refused, not accepted), recordings on several threads.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `ClientsPhaseEnds` | `Runtime::shutdown_sessions`, over, given up by `StopWait::goes_on`, failed, or skipped by a run that failed while it served; `StopWait::given_up` keeps the last three from a clean report | `a_stop_whose_clients_were_given_up_leaves_no_clean_stopped`, `a_clients_phase_that_fails_leaves_no_clean_stop`, `a_run_that_fails_while_serving_leaves_no_stopped` |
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
