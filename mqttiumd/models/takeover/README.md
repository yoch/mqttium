# Session takeover with frames in flight

`MTakeoverInFlight` models a client that connects again while frames of
its session are in flight on its previous connection. It is runtime-tier
evidence (ADR 0044): its actions are the steps of `connect`,
`start_takeover`, `pump_will_connects`, `close`, `finish_close` and
`collect_written` in `crates/mqttiumd/src/runtime.rs`, of `ConnCore::stop`
and `ConnCore::finish_task` in `net.rs`, and of `plan_frame_result` in
`crates/mqttiumd-core/src/owner.rs`. `MDisconnectQueue` models the order
of the packets the old connection writes once a DISCONNECT is queued for
it. Neither is a proof of that code.

## Scope

`MTakeoverInFlight` describes the product run with the single owner
(`--delivery-shards 0`, the default): the coordinator is the only producer
of frames and the only consumer of receipts, and `finish_close` is one
step of its thread. With `--delivery-shards K`, `K >= 1`, the following
exists in the code and is **not** in that model:

- a delivery shard writes to the old connection from its own thread
  (`OutgoingHandle::try_send_outgoing`), under a bound of its own
  (`ShardIoRoute::reserve_write`), and stops when it reads
  `OutgoingHandle::is_cancelled`;
- the receipts of the writes a shard owns and the acknowledgements of a
  subscriber go to a `ShardInbox`, not to the coordinator;
- `finish_close` is no longer one step: it returns until
  `Connection::is_finished` reads true, asks the shard to detach the
  session (`ShardPool::detach_session`) and returns again until the shard
  has done so. The peer stays in the table meanwhile, so the open of the
  new generation waits longer; the model says nothing of that wait or of
  what the shard does during it.

`MDisconnectQueue` has two producers on one output queue and covers both
modes for the one thing it states: see its section below.

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/takeover --list
python ../tools/formal/run_tlc.py --models-dir models/takeover
```

The directory contains 21 configurations of `MTakeoverInFlight` and four
of `MDisconnectQueue`; the whole directory runs in a few minutes and the
largest configuration explores 559,605 states. To check only the ordering
of outgoing MQTT packets, run
`python ../tools/formal/run_tlc.py --models-dir models/takeover MDisconnectQueue`.

## What is modelled

Two generations of one session: generation 1, to which the session is
bound, and generation 2, which takes it over. A frame belongs to the
generation it was submitted on; its receipt and its result carry that
`ConnectionKey`.

- The core submits a frame only to a peer that is not `closing` and to
  which the session is bound (`Sink::try_submit`), and only while the
  output queue of that peer accepts frames: `ConnCore::finish_task` seals
  it when the task ends.
- `NewConnect` is `connect`: the new peer enters the table. The old one is
  marked `closing` in the same step (`start_takeover`), or by
  `TakeoverDecided` if what the client sent on it was not read yet. In
  between it is a connection like any other: it takes frames, and may end by
  itself.
- A close is `ConnCore::stop` on the core thread, in its three steps:
  `cancelled` is set, the socket is shut down, and only then the terminal
  reason is recorded. The task may run between any two of them.
- With `Deferred` the connection is a TLS one. Its task owns the state
  that seals the close_notify alert, so `Connection::close` only sets
  `cancelled`: the task shuts the socket and records the reason when it
  ends (`Driven::finish` of the TLS task), and `Runtime::close` leaves the
  peer in the table until `Connection::is_finished`. The alert is not a
  frame and is not modelled.
- The plain task checks `cancelled`, then writes; a write on a socket that
  was shut down fails and ends the task. The TLS task reads `cancelled`
  at the start of a turn only: with `Deferred` a frame it took is written
  whatever the flag says, until the next turn ends the task.
- A task that ends runs `ConnCore::stop` on its own thread, then
  `ConnCore::finish_task`: `TaskSeal` under the output lock, `TaskFinish`
  under the lock of the lanes towards the core, where the receipt of the
  frame in progress and Failed for each frame that was queued are offered
  once and dropped if the lane has no room.
- `finish_close` fails every frame the generation still has in
  `Runtime::frames`, queues `Input::ConnectionClosed` and removes the
  peer. Its lanes are not read again. `Preserve` selects the path that
  reads the lane first, and waits for the task if a frame is left.
- `pump_will_connects` starts the open of generation 2 only once the peer
  of generation 1 is gone from the table.
- The owner applies a frame result to its frame; a Failed is terminal for
  that frame only. `Input::ConnectionClosed` detaches only its generation.

## What is abstracted away

- The owner's inputs sit in several lanes (`terminal_inputs`,
  `closing_inputs`, `inputs`) whose relative order the model does not
  fix: `inbox` is a set and the owner takes any input. The one order kept
  is that of `pop_closing_input`: `Input::ConnectionClosed` waits for an
  older ordinary input of its generation. The retiring pass of
  `connections_at` also waits until the owner has taken the frame results
  of the generation before it runs `finish_close`; the model does not.
- In `MTakeoverInFlight`, the MQTT 5 DISCONNECT sent to the old
  connection, the 300 ms bound of `closing`, the Will barrier and every
  store operation. A takeover close is a close that is due once `closing`
  is set.
- A frame the core gives up without submitting it: `Sink::try_submit`
  answers a frame for a peer that is closing, or for a generation the
  session is no longer bound to, with a Failed result at once
  ("unusable_generation"). The model has no such frame: its results are
  those of submitted frames.
- `StalledState::reports`, NotStarted, the receipts a turn holds
  and the writes that carry several frames, which `MTransportCredit`
  models. A frame is written in one step, one frame per write, and its
  receipt is published before the next frame is taken.
- The flag `Link::finished` is set in the step that publishes the
  terminal receipts; `mut-finished-first` of `MTransportCredit` is the
  order of the two.
- What is read on the old connection before the takeover is decided, and the
  20 ms: `models/read-deferral` has the order between a read and its record.
- More than one takeover, more than one session, and the reuse of a
  packet identifier across generations (`models/pi-reuse`).

## Properties

| Property | Meaning |
| - | - |
| `OneResultPerFrame` | A submitted frame is in exactly one place: the core's table, the owner's inputs as its one result, or applied. |
| `RetiredFramesResolved` | Once the peer of a generation is removed none of its frames is left in the table; each has its terminal result. |
| `NoForeignEnd` | A result ends only the generation it names: nothing of the old generation is applied to the new one. |
| `OldClosedBeforeNewBound` | The session is bound to the new generation only after the old peer was removed and its socket shut down. |
| `OldSilentOnceNewBound` | Nothing is written to the old socket once the session is bound to the new generation. |
| `ClosedIsShut` | A closed peer has `cancelled` set, its socket shut down and its reason recorded before the core does anything else. |
| `ClosedIsCancelled`, `RemovedIsShut` | With `Deferred`, in place of `ClosedIsShut`: a closed peer is cancelled before the core does anything else, and a peer that left the table has its socket shut down and its reason recorded. |
| `RecordedIsShut`, `NoWriteAfterRecord` | Once the terminal reason of a connection can be read its socket is shut down, and no byte leaves on it after that. |
| `EveryFrameResolved`, `TakeoverCompletes` | Under weak fairness of the core, the owner and the tasks: every accepted frame gets its result at the owner, and a takeover ends bound to the new generation unless the new connection was closed first. |

## The order of `ConnCore::stop`

`ConnCore::stop` runs `cancelled.store(true)`, then `stream.shutdown`,
then `ConnCore::record`. The flag alone would not stop a write that
already passed its check in `write_attempt`; the shutdown does, and the
reason is readable only after it. `NoWriteAfterRecord` therefore holds for
a close decided by the core as for a task that ends by itself.

`mut-record-before-shutdown` is the order the function had before
`967e95d` (record, flag, shutdown), which an earlier version of this model
reported as a reachable write after the reason:

1. core: `ConnCore::record` sets `terminal` (and `observed_ns`);
2. task: `is_cancelled()` reads false;
3. task: `stream.write` accepts the bytes of the frame;
4. core: `cancelled.store(true)`, `stream.shutdown`.

The reason kept is the first recorded. With the present order a task
that ends on the shutdown itself (its write or read fails) may record its
own code before the core records the one it closed with; the model keeps
no code, only whether one is recorded.

## Mutants

| Configuration | Change | Violated |
| - | - | - |
| `mut-no-generation-check` | The owner ends whatever generation the session is bound to on a Failed result. | `NoForeignEnd`: a Failed of generation 1, applied after the open, ends generation 2 |
| `mut-leave-frames-at-close`, `mut-leave-frames-at-close-liveness` | `finish_close` removes the peer and leaves its frames in the table. | `RetiredFramesResolved`; `EveryFrameResolved` |
| `mut-open-without-waiting`, `mut-open-without-waiting-write` | The open of the new generation does not wait for the old peer to leave the table. | `OldClosedBeforeNewBound`; `OldSilentOnceNewBound` |
| `mut-cancel-without-shutdown` | A close sets `cancelled` and leaves the socket open. | `OldSilentOnceNewBound`: the task had checked the flag before it was set |
| `mut-record-before-shutdown` | `ConnCore::stop` records the reason, then sets the flag, then shuts the socket. | `NoWriteAfterRecord`: a write that passed its check leaves after the reason |
| `mut-look-without-end` | What the client sent on the old connection is waited for without a limit. | `TakeoverCompletes`: the old connection stays, and the new one is never served |
| `mut-deferred-without-waiting`, `mut-deferred-without-waiting-write` | With `Deferred`, `finish_close` removes the peer without waiting for its task. | `OldClosedBeforeNewBound`; `OldSilentOnceNewBound`: the socket is still open when the new generation is bound |

The `reach-` configurations of `MTakeoverInFlight` show a Failed result of
the old generation applied while the session is bound to the new one and
absorbed, a frame in flight failed by the close, and one old frame written
while another failed.

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `CoreSubmit` | `Sink::try_submit`: `peer.closing().is_none()` and `bindings.get(&connection.session) == Some(&generation)`, then `Connection::try_send_outgoing` (`runtime/sink.rs`) | `a_real_puback_write_receipt_returns_its_receive_credit` (`runtime_tests.rs`) for a frame accepted on the bound generation; `a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once` (`net.rs`) for the refusal once the task has ended |
| `CoreCollect` | `collect_written` | `a_real_puback_write_receipt_returns_its_receive_credit` (`runtime_tests.rs`) |
| `NewConnect` | `connect`, `start_takeover` | `stale_puback_during_takeover_with_a_blocked_close_cannot_stop_other_connections` (`runtime_tests.rs`): the old peer is `closing` and the new one is not bound |
| `TakeoverDecided` | `ensure_takeover_closing` sets `takeover_look`; `peer_deadline_check` ends it in `take_over` | `a_disconnect_not_read_yet_cancels_the_will_before_a_takeover`, `a_takeover_does_not_wait_for_a_thread_that_stays_busy` (`runtime_tests/takeover_framed.rs`; `mut-look-without-end`) |
| `CoreCloseDue`, `CoreCloseOther` | `Runtime::close`, up to the call of `Connection::close` | `stale_puback_during_takeover_with_a_blocked_close_cannot_stop_other_connections` for the close a takeover makes due; `closing_qos0_without_collecting_written_retires_the_exact_attempt` (`runtime_tests.rs`) for another reason |
| `CoreStopCancel`, `CoreStopShut`, `CoreStopRecord` | `cancelled.store(true)`, `stream.shutdown` and `ConnCore::record` in `ConnCore::stop` | `a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more` (`net.rs`), the three steps with no task step between them; no test places a write between two of them |
| `CoreSeeFinished` | `Runtime::step_retiring` or `Runtime::close`: its load of `is_finished` returned true | `takeover_records_a_trace_of_the_takeover_family` (`runtime_tests/takeover_trace.rs`, trace check) |
| `CoreFinishClose` | `finish_close`; with `Deferred`, after the `is_tls() && !is_finished()` return of `Runtime::close` and the retiring pass of `connections_at` | `closing_qos0_without_collecting_written_retires_the_exact_attempt` (`runtime_tests.rs`); `a_tls_client_reads_close_notify_after_its_disconnect` (`runtime_tests.rs`) for `Deferred` |
| `CoreOpenNew` | `pump_will_connects`: a pending connect is ready only when its `previous` peer is no longer in `peers` | `stale_puback_during_takeover_with_a_blocked_close_cannot_stop_other_connections`; `takeover_waits_for_old_will_admission_and_old_close_cannot_publish_new_will` (`runtime_tests.rs`) |
| `OwnerFrameResult` | `plan_frame_result` (`owner.rs`) | `a_failed_frame_leaves_the_end_of_its_connection_to_the_close`: a Failed of another generation or session, or of the bound one, is absorbed; `qos1_complete_write_releases_once_partial_or_wrong_receipt_never_does` |
| `OwnerClosed` | `Input::ConnectionClosed`; `pop_closing_input` | `copied_lifecycle_effect_and_actual_old_close_cannot_rebind_a_replaced_client_id` (`runtime_tests.rs`, feature `test-hooks`) |
| `OwnerOpen` | `Input::OpenSessionWillAt` applied | `takeover_waits_for_old_will_admission_and_old_close_cannot_publish_new_will` |
| `TaskTake`, `TaskReport` | `ConnCore::pop_outgoing_batch`; `Kept::written` in `output_turn` | `output_is_confirmed_only_after_all_bytes_are_written` (`net.rs`) |
| `TaskCheck`, `TaskWrite` | `is_cancelled()` then `stream.write` in `output_turn` and `write_attempt` of the plain task; the TLS task writes without that check | No deterministic replay of the window of `mut-record-before-shutdown` |
| `TaskCancelled` | `is_cancelled()` at the start of `turn` | `a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more`, `cancellation_reports_every_accepted_output_frame` (`net.rs`) |
| `TaskError` | Any other `Err` of `turn` | `eof_in_body_is_distinct_from_clean_eof` (`net.rs`) |
| `TaskSeal`, `TaskFinish`, `TaskFlag` | `Driven::finish`: `ConnCore::stop`, then `ConnCore::finish_task` in its two critical sections; `retire` sets `Link::finished` (`TaskFlag`). A TLS task attempts close_notify first: `a_tls_client_reads_close_notify_after_its_disconnect` (`runtime_tests.rs`) | `a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once`, `cancellation_reports_every_accepted_output_frame` (`net.rs`); `a_link_does_not_read_finished_while_its_task_publishes_its_terminal_facts` (`net/reactor.rs`) |
| `Quiescent` | The end of a run of the model | Not an action of the code |
| `Admit`, `RejectSealed` | `ConnCore::try_send_outgoing`, reached by the coordinator through `Connection::try_send_outgoing` (`start_takeover`) and by a shard through `OutgoingHandle::try_send_outgoing`. Under one mutex, `OutgoingState::enqueue` places DISCONNECT and closes admission to later submissions. | `a_queued_disconnect_is_terminal_for_every_outgoing_handle` (`net.rs`) submits on both handles. |
| `TakeBatch`, `WriteOne` | `ConnCore::pop_outgoing_batch` takes one frame or the first frames of the queue. The socket task writes them in order. | `a_queued_disconnect_is_terminal_for_every_outgoing_handle` reads the admitted PUBLISH followed by DISCONNECT on a TCP socket. |
| `ReaderEnds` | `Driven::finish`: `ConnCore::stop` shuts the socket, then `ConnCore::finish_task` seals the queue and empties it under the output mutex. | `a_finished_task_seals_its_queue_and_fails_each_admitted_frame_once` (`net.rs`): the queued frames never reach the socket and a later submission is refused. |
| `Finished` | The finite scenario has exhausted both producers and drained the socket queue. | The end of the same tests. |

The sidecars list under `replays` the tests that drive the code through
the counterexample of a mutant or a trace of the model: the generation
check of the owner, the close that retires frames whose receipts were not
collected, the takeover that waits for the old peer, the close of a plain
connection and the end of a task. No test replays
`mut-record-before-shutdown`, `mut-cancel-without-shutdown`,
`mut-open-without-waiting` or `mut-deferred-without-waiting` with a frame
in flight: they need a chosen schedule of the core and reactor threads.
`a_closed_plain_connection_is_shut_when_its_reason_reads_and_writes_nothing_more`
fails when `ConnCore::stop` does not shut the socket, with no write in
flight; `cancellation_ends_idle_and_partial_socket_tasks` does not.

## MQTT 5 DISCONNECT on the old connection

`MDisconnectQueue` checks MQTT-3.14.4-1 on one connection from the moment
a DISCONNECT is submitted for it. The coordinator has the DISCONNECT; a
second producer has two PUBLISH packets in order, and the queue holds two
frames. With `--delivery-shards K`, `K >= 1`, the second producer is the
delivery shard on its own thread. With the single owner it stands for a
later submission of the coordinator: every submission takes the same
mutex. The reader can hold a batch outside the mutex while either
producer runs, and may end at any time (`ReaderEnds`).

`TerminalWire` requires DISCONNECT to be the last packet in every wire
prefix that contains it. It does not say that a queued DISCONNECT is
written: `reach-no-disconnect` reaches a run that ends without it, because
the task ended first. The `mut-no-seal` configuration keeps admission open
as in the original sharded queue. The socket can then transmit the shard's
PUBLISH after the coordinator's DISCONNECT. The `reach-drained-prefix`
configuration witnesses an earlier PUBLISH reaching the wire, DISCONNECT
being written next, and the shard's later submission being refused. On the
original implementation the deterministic test detects the late admission
at the shard handle. TLC follows that admitted frame through the socket
write to exhibit the wire-order violation.

What this model leaves out:

- the bound on the writes a shard owns (`ShardIoRoute::reserve_write`). Its
  refusal answers Full, like a full queue: a submission that does not
  happen;
- what a producer does with a refusal. A shard keeps a refused PUBLISH and
  submits it again, or drops a QoS 0 one; `start_takeover` does not submit
  a refused DISCONNECT again, it closes the connection. The model lets
  any producer submit again, which is more than the coordinator does;
- receipts, and a second DISCONNECT (the test shows it refused);
- TCP fragmentation and TLS records: the model observes whole MQTT
  packets;
- the close of the connection and the open of the new generation, which
  `MTakeoverInFlight` models without the DISCONNECT.

## Trace check

Lot 14, slice 5 (ADR 0072 §4), the family `disconnect-queue` of
`models/check_trace.py`, kept in its own module
(`models/trace_disconnect_queue.py`, selftests
`models/test_trace_disconnect_queue.py`), on `MDisconnectQueue` only;
trace specification `trace/MDisconnectQueueTrace.tla`.

**What it establishes, and only that.** The recorded run of fixture Q1
(`q1_records_a_trace_of_the_disconnect_queue_family`, `net.rs`: one plain
connection on loopback, its output held with `hold_output` while the
shard's handle submits PUBLISH 1, the coordinator DISCONNECT (0x8e) and
the shard PUBLISH 2, which is refused; then the hold is lifted, the real
socket task writes, the client reads, the core closes the connection) is,
in its recorded order, an execution of MDisconnectQueue
(`SealOnDisconnect = TRUE`) that keeps `TypeOK` and `TerminalWire`, whose
wire is the client's packets in the order read, and that ends `Finished`.
Q1 under the test mutant `NO_SEAL` (in `ConnCore::try_send`, after
`enqueue`: admission stays open after a DISCONNECT, `mut-no-seal`) is
refused by the model with coverage disabled, at the shard's admission of
PUBLISH 2, also when that packet is taken off the wire. Nothing is
established about another schedule, a producer on another thread, TLS, a
full queue or a closing connection.

`--record` runs the tests `q1_records*` and requires `q1.ndjson`
(`accepted`) and `q1-no-seal.ndjson` (`model-refused`), pinned by file
name to family, replay and planted defect, identical to the kept traces.

| Record | Actor | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `Admit`, `ShardAdmit` | coordinator, shard 1 | `ConnCore::try_send`, after `enqueue`, under the output mutex | `Admit(p)`, the frame its producer's next | frame (`DISCONNECT`, `PUBLISH:<topic>`), queue length after |
| `Refused`, `ShardRefused` | coordinator, shard 1 | `ConnCore::try_send`, the refusal of a sealed queue | `RejectSealed(p)` | frame, queue length |
| `TaskRuns` | task | the fixture lifts the hold | a stutter; from here TLC takes the task's `TakeBatch` and `WriteOne`, hidden (the task's thread records nothing) | nothing |
| `WriteReported` | coordinator | the fixture reads a `Written::Complete`, before the close or once the task finished | a stutter: the next packet whole on the wire, the frame the report's correlation names | the report, its frame |
| `ClientRead` | client | the fixture reads one whole packet on the client socket | a stutter: the next packet of the wire | frame |
| `Close` | coordinator | before `Connection::close` | a stutter; from here `ReaderEnds` may be taken, hidden | nothing |
| `TaskEnded` | task | the task's `Closed` fact read, the reactor's `finished` waited for (`finish`), every report left read, then the output state under its mutex and the client's end of stream | `Finished`: admission closed, nothing queued or taken, every packet on the wire read and reported | admission, queue length, end of stream, `finished` |

A refusal for a closing connection or a full queue is emitted and refused
as unsupported. Mandatory: both producers' `Admit`, `RejectSealed`,
`TakeBatch`, `WriteOne`, and the drained prefix (wire PUBLISH 1 then
DISCONNECT with the shard's later submission refused). `ReaderEnds` is not:
in Q1 the queue is written out before the close, and the model's
`ReaderEnds` then has nothing to change.

The selftests show every observation deleted and corrupted, every record
dropped, the refusal moved before the DISCONNECT's admission, a read
before the task ran, the wire read out of order or not read, truncations,
a frame beyond the scope, every scope value changed or of another JSON
type, unsupported refusals, another actor, a fixture installed under
another run's name, a timed-out TLC inconclusive, one frame reported
twice and another not, a surplus report, a task end not read from the
reactor, and a legal run (DISCONNECT first) refused for coverage only.

**Not covered.** `MTakeoverInFlight` by this family: it is the family
`takeover` below, recorded on real threads. In Q1 both producers run on
the test thread (the shard's handle, not a shard thread).

### The family `takeover` (MTakeoverInFlight, real threads)

The family `takeover` of `models/check_trace.py` (its code in
`models/trace_takeover.py`, selftests `models/test_trace_takeover.py`),
trace specification `trace/MTakeoverInFlightTrace.tla`, judged against
MTakeoverInFlight with NumOld and NumNew of the run (1 and 2, or 2 and 3),
OutSlots 256, WrittenCap 265, Preserve, not Deferred, Mutation `none`.
MTakeoverInFlight separates the task's publication of its terminal
receipts (`TaskFinish`) from `retire`'s store of `finished` (`TaskFlag`),
and the core's load of it that returned true (`CoreSeeFinished`, `seen`)
from the close that relies on it (`CoreFinishClose` reads `seen`).

**What it establishes, and only that.** Each recorded run of
`runtime::tests::takeover_trace` (`takeover_records_a_trace_of_the_takeover_family`,
`takeover_records_a_trace_of_a_write_in_progress`) has an interleaving of
its three threads, within their orders and edges, that is an execution of
MTakeoverInFlight which consumes every record, matches every observation
below, keeps the model's ten safety invariants of `safety-preserve` and
ends `Terminal` (both peers gone, both tasks done, nothing queued for the
owner), witnessing a frame queued on the old connection, the takeover,
the due close of the old connection (its reason `session_taken_over`) and
the other close of the new one, the three steps of the core's stop of
each, the tasks' ends on `cancelled`, their seals, their terminal
receipts and their flags, the core's take and application of them, the
core's load of a task's `finished` when it occurs (not mandatory: a close
whose lane held every receipt of its connection has no frame left and
finishes without it, ADR 0076), both closes finished, the new connection's open started once
the old peer left the table, and the owner's steps of the results, the
closes and the open, with the session's binding after each. The run
`takeover-write-in-progress` also witnesses the old task taking a frame,
reading `cancelled` false, writing it whole and reporting it Complete,
which the core applies, then taking the next frame and reading
`cancelled` false. The fixture observes bytes of the second PUBLISH by
socket peek. TLC matches cancellation after that frame's write check: the
task ends on `cancelled` with that frame checked and not written whole
(`CancelledMidWrite`, mandatory with `TaskTake`, `TaskCheck`, `TaskWrite`
and `TaskReport` for this run) and fails it. The trace distinguishes
takeover from other close causes: the checker requires each fixture's
expected close reason (`session_taken_over` for the old connection,
`client_disconnect` for the new), and the model checks which caller first
installed a terminal record (`inserted` of `StopRecord` and `End`); the
winning terminal code is not read under the lock (`StopRecord` does not
record it). Each `Drain` must be the complete batch available in the
locked lane (the drain's limit is the lane's capacity, WrittenCap, which
the lane never exceeds), and its applications are validated in FIFO order
through its first failure.
The run whose `ConnCore::stop` records the reason before it cancels the
task and shuts the socket (`ConnCore::planted_record_first`, `cfg(test)`,
the model's RecordBeforeShutdown) is refused by the model without
coverage, at the core's `StopRecord`. Nothing is established about a
write racing the close other than the one recorded (the old task's write
blocked on a full socket, not a write the shutdown fails: `TaskWrite`'s
failing branch), a write the task reports before taking the next (reports
are flushed in batches: a run that takes before it reports is refused),
coalesced or expiring writes (not recorded, refused if they occur), the
`NotStarted` receipts (not in the model, not recorded),
MQTT 5 (its DISCONNECT 0x8e is MDisconnectQueue's), TLS
(`Deferred`), delivery shards, a late result of the old connection after
the new binding, or another schedule.

**The runs.** K = 0 (the single owner, its writer threaded), plain TCP,
MQTT 3.1.1. Unrecorded set-up: `take-sub` subscribes to `t` at QoS 1, a
publisher connects, the SUBACK's receipt is read. The old connection's
output is held (`hold_output`); the publisher's QoS 1 message makes the core
queue a PUBLISH on it. A second connection, its output held too, connects
with the same client: the takeover (3.1.1) closes the old connection at
once; its task ends `cancelled`, seals the PUBLISH and fails it; the core
reads the failure, finishes the close, then starts the new connection's
open; the owner binds the session to it, and the core queues the
CONNACK and the delivery again. The client sends DISCONNECT on the new
connection; the core closes it, its task fails both frames, the core reads
them, finishes the close, the owner applies it; the test reads both
tasks' `finished` and the settled state. Waits are the core's wake-up and
socket reads: no sleep. `takeover-write-in-progress` differs before the
takeover: the old connection's socket has its send buffer and its
client's receive buffer at their minimum, and its client reads nothing
after the SUBACK; the core queues an 8-byte PUBLISH, which the task writes
whole and reports (the test peeks it on the client and waits for the
core to apply its Complete), then a PUBLISH of 60 000 bytes, whose first
byte the test peeks on the client: the task took it and wrote part of it.
The new connection then also gets both deliveries again.

**Collection.** The test thread is the core
(`model_trace::begin_thread`, component `takeover-core`, which no product
thread records). Each task's reactor thread installs its own recorder on
its first record of a connection recorded for this family
(`OutgoingHandle::record_family`, `old` or `new`) and hands it over at
`retire`, after `finished`. `start_takeover` and `finish_close` hold
certified mutant sites: their steps are recorded in their callees
(`ensure_takeover_closing`, `Runtime::close`, `ConnCore::stop`,
`Runtime::queue`, `Runtime::step_retiring`, `Connection::terminal_observed_ns`).
Edges: the sections of each connection's output lock (`ol`, `on`) and
lanes' lock (`rl`, `rn`), counted under those locks, each protected record
in exactly one section of its role's lock; `cancel:<role>`, sent by the
core's store of `cancelled` and received by a task exactly when it ended on
reading it (code `cancelled`); `finished:<role>`, sent by `retire` and
received by the retiring pass's load of `finished` that returned true.

**Records.** Frames are `<epoch>:<owner>:<sequence>@<session>:<generation>`,
canonical, of the coordinator's owner, the scope's session and the
generation of the connection the record names; each submitted once,
numbered in their order of submission, the old connection's first, as
many of each as the scope's; every other record names a submitted frame.

| Record | Thread | Emitted at | Model step | Observed |
| - | - | - | - | - |
| `Submit` | core | `ConnCore::try_send` (a correlated frame of the core), after the enqueue, under the output lock | `CoreSubmit` | the frame, the queue's length |
| `NewConnect` | core | `ensure_takeover_closing`, before `start_takeover` | `NewConnect` | the old connection |
| `BeginClose` | core | `Runtime::close`, after the retire code and `mark_closing` | `CoreCloseDue` (reason `session_taken_over`, the peer already closing) or `CoreCloseOther` | the reason, which must be the run's: `session_taken_over` for the old connection, `client_disconnect` for the new |
| `StopCancel`, `StopShut` | core | `ConnCore::stop`, the core's first, after each step | `CoreStopCancel`, `CoreStopShut` | whether the shutdown succeeded |
| `StopRecord` | core | `ConnCore::record_traced`, the core's first stop, under the lanes' lock | `CoreStopRecord` | whether this call installed the terminal reason (`get_or_insert_with`) |
| `Drain` | core | `ConnCore::drain_written`, the correlated Complete and Failed receipts taken, under the lanes' lock | a stutter: the complete content of the lane, none left taken | the receipts |
| `Collect` | core | `Runtime::collect_written`, a receipt applied (Complete or Failed), the next one of the last `Drain`, a Failed as any other: a close reads the lane to its end before it fails a frame (`Runtime::collect_written_to_empty`, ADR 0076), and a `Drain` follows only a take applied whole | `CoreCollect` | the receipt |
| `Finished` | core | `Runtime::step_retiring` or `Runtime::close`, its load of `finished` returned true, the first time per connection | `CoreSeeFinished` | receives `finished:<role>` |
| `FinishClose` | core | `Runtime::queue` of the connection's `ConnectionClosed` after `finish_close` removed its peer (`Connection::terminal_observed_ns`); a ConnectionClosed without that removal records nothing | `CoreFinishClose` | the frames the close failed: those whose Failed it queued after the removal; whether the retiring pass's load of the task's `finished` returned true before |
| `OpenNew` | core | `pump_will_connects`, the Will barrier of the new connection sent | `CoreOpenNew` | the old peer in the table |
| `OwnerFrame`, `OwnerClosed`, `OwnerOpen` | core | `Runtime::drain_inputs`, the owner's step applied (the open: the binding became the new connection) | `OwnerFrameResult`, `OwnerClosed`, `OwnerOpen` | the frame and result, the binding after (`Owner::connection_of`) |
| `End` | old, new | `ConnCore::record_traced`, the task's own stop, under the lanes' lock | `TaskCancelled` (code `cancelled`) or `TaskError` | the code, whether it installed the terminal reason; receives `cancel:<role>` exactly when the code is `cancelled` |
| `Take` | old, new | `ConnCore::pop_outgoing_batch_locked`, the correlated frames taken, under the output lock | `TaskTake` (one frame) | the frames |
| `Check` | old, new | `output_turn`, single-frame fast path, `cancelled` read false | `TaskCheck` | the frame |
| `Write` | old, new | `output_turn`, the same path, the frame written whole | `TaskWrite` | the frame |
| `Report` | old, new | `ConnCore::flush_reports`, Complete receipts published, under the lanes' lock | `TaskReport` | the receipts |
| `Seal` | old, new | `ConnCore::finish_task`, under the output lock | `TaskSeal` | the frames sealed |
| `Publish` | old, new | `ConnCore::finish_task`, under the lanes' lock | `TaskFinish` | the receipts published |
| `Flag` | old, new | `retire`, after `finished` is set | `TaskFlag` | sends `finished:<role>` |
| `Settled` | core | the test, last (terminal) | a stutter, then `Terminal` | peers of either connection, inputs of either queued, the binding; every take of the core applied |

**Not covered.** `start_takeover`, `finish_close` and `connections_at`
hold certified mutant sites: nothing is emitted in them. The close's
own guards in `finish_close` are not observed; the load it relies on is
the retiring pass's (`step_retiring`, its caller), and the removal is
observed in its callee `Connection::terminal_observed_ns`. A close that
`Runtime::close` finishes at once (its frames already collected, so it
does not load `finished`) records no `Finished`, which the model allows
only with no frame left.

**Fixtures and selftests.** Not the same text each time: `--record` runs
`takeover_trace` and requires each fresh recording, by its file name, to
be of its run and to get its verdict (`accepted`, `model-refused`); the
kept `trace/takeover.ndjson`, `trace/takeover-write-in-progress.ndjson` and
`trace/takeover-record-before-shutdown.ndjson` serve the selftests: every
observation of both accepted runs deleted or corrupted, every record
dropped, every step exchanged with its next on its thread (the exchanges
the model does not order are listed in the test), a cut trace, every scope
value, the map's bad traces (a late result of the old connection
unbinding the new one, the new binding before the old peer left the
table, a frame queued on the closing connection, a record before the
shutdown, a close with a frame outstanding before the core's load of the
task's flag, a drain repeated before its collect, a receipt taken and
skipped, the lock sections cleared, an error end naming the cancellation,
an old or a new close for another reason than the run's, a take
of several receipts split in two, a stop claiming a reason the task
installed, the write run without its writes), the planted refusal
repaired into an accepted run, a task ending on an error refused for
coverage, missing, foreign and cyclic edges, identities, and one fixture
substituted for another. A Rust test
(`takeover_records_no_close_without_the_removal_of_its_peer`) shows that a
ConnectionClosed queued without the removal of its peer records nothing.
