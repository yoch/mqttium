# 0076 — A transport whose peer ended its input stays open for output until the core closes it

Status: **Accepted** (13 December 2026, by the project owner; proposed
8 December 2026); point 5 amended 13 December 2026, again 19 December 2026
(what decides a close) and 21 December 2026 (nothing after the first valid DISCONNECT is judged), by the
project owner; the write budget and the two settable bounds stated 19 December
2026, by the project owner; point 5 (the end of the client's input takes its
turn) and the write deadline amended 26 December 2026, by the project
owner; point 5 amended 26 December 2026, by the project owner (a take-over
looks once into the old connection). Amends the first rule of
[ADR 0058](0058-client-disconnect-reasons-and-tls-close-notify.md), section
"close_notify on an orderly TLS close". Applies to `mqttiumd` (`net.rs`:
`Incoming::InputEnded`, `Parser::end`, `ConnCore::ended_input_turn`,
`ConnCore::enter_input_end`, `ConnCore::arm_flush`,
`ConnCore::advance_published_seq`, `ConnCore::finish_task_retired`,
`Connection::input_ended`, `Connection::flush_complete`, the plain
`Task::input_turn`; `net/tls.rs`: `Task::input_turn`, `Task::close_notify`,
`Machine::tls_failed`; `runtime.rs`: `Runtime::on_input_ended`,
`Runtime::begin_closing_flush`, `Runtime::latch_close_facts`,
`Runtime::settle_closing`, `Runtime::close`, `Runtime::collect_written_to_empty`,
`Peer::set_closing`, `cold_peer_prelude`).
Model: `models/transport-credit` (MTransportCredit, with `WithShard` and
`WithFlush`).

## Context

A transport retired as soon as its peer ended its input direction: a FIN,
the peer's close_notify, a packet cut short. A TCP FIN closes one direction
only. libmosquitto half-closes right after its DISCONNECT
(`shutdown(SHUT_WR)`) and reads until the broker closes; the transport read
the DISCONNECT and the FIN in one turn, ended with `tls_eof` before the
core's close, and sent no close_notify, so the client read an unexpected end
of stream (`mosquitto_sub -E` exits in error). In plain TCP and in TLS alike,
a final reply the core queued as the peer ended its stream (the DISCONNECT
0x81 that answers a refused header, a take-over's 0x8E, a refusal) was
dropped with the transport.

An earlier repair sent close_notify on a list of end codes and wrote the
replies left in the outgoing lane inside the task's end. The second part
re-implemented the output path without its guarantees (shard completion
routing, retried receipts, write budgets, the core's ordering) and is not
kept. The transport already had the half-closed shape for one case: a
refused header (`Incoming::Refused`) stops framing, tells the core in order,
and still writes.

## Decision

The end of the peer's input is no end of the transport.

1. On a clean end of the peer's input, a plain or TLS transport stops
   reading and appends `Incoming::InputEnded { code }` to the lane towards
   the core, behind every packet it decoded before; a full lane holds it in
   order like any packet. The codes are those the transport used to end
   with: `eof`, `truncated_packet`, `partial_packet_timeout`, `tls_eof`,
   `tls_close_notify`, and `packet_room_needed` (record 0022). After a refused
   header the end adds no item: the
   refusal already ended the core's reading of packets.
2. The transport then serves only its output, through the ordinary output
   turn: every reply leaves with its receipt, its write budget and its
   routing (a delivery shard's frames included). It ends at the core's close
   (`cancelled`), on a failure of its socket, or at a write budget. A
   readiness report past the end asks the socket for a pending error, which
   ends the transport (`read_io`, `tls_read_io`); the transport also asks
   once as it enters the end (`ConnCore::enter_input_end`), since the edge
   that reported the end may have reported a reset with it and raises no
   other. Without a report the task rests: it reads nothing and runs for
   nothing. The first setting of the end (`Connection::input_ended`) wakes
   the core whatever the lane took: the end may add no item (after a
   refused header) or wait behind a full lane.
3. The core takes `InputEnded` where it took the transport's own end. The
   end is the decision to close, unless one came before: its facts are
   latched then (point 5). The core applies the inputs already queued,
   which may queue a reply, then flushes (point 6): the connection closes
   once every frame admitted before is written, at once when nothing is
   owed. A closing connection is not read, so an end behind a closing reply
   waits in the lane and the reply's decision stands. A connection whose
   output waits for room is otherwise not read either; the end of its
   peer's input (`Connection::input_ended`) lifts that wait, so the end is
   taken.
4. close_notify (RFC 8446 §6.1) is sent at the core's close only
   (`cancelled`), on an active and healthy session: no fatal TLS error met,
   the peer's alert or its own, which also prevails over the input lane's
   refusal of what the turn read before (§6.2); no sealed frame partly
   written or never written; no frame left in the outgoing lane (a poisoned
   lane counts as holding some); no control record past its write budget,
   checked before each of a bounded number of non-blocking attempts. The
   peer's own close_notify is answered by that close. Otherwise the transport
   ends without the alert and the peer reads a truncated stream.

5. **Close facts, latched once.** A connection's close facts are its code,
   the monotonic instant and the session clock of the decision, and, for
   the client's DISCONNECT, its session expiry and its Will decision. They
   are latched at the first decision to close (the client's DISCONNECT, a
   closing reply the core queues, the end of the peer's input, a failure of
   the transport, a deadline, the shutdown) by one writer
   (`Runtime::latch_close_facts`; a closing reply records its code and
   instant with `Peer::set_closing` and the same step latches its clock,
   a take-over's in the step that decides it: the step of the CONNECT, or the one that ends
   the wait below) and never written again. The end of the peer's
   input is decided before the inputs the core then applies: its facts are
   reserved before they are applied (`PeerCold::input_end`), so a closing
   reply or a close one of them decides takes the end's facts, even when
   that reply was written before its flush was armed and the retirement
   began inside the drain; the reply itself is still queued. The client's
   DISCONNECT, read before the end, keeps its own facts. Neither the length of the flush, nor a write that fails during it (`write_timeout`,
   `tls_write_io`), nor the fallback that ends it changes them.
   `connection_closed` records the latched code; a finite session expiry
   runs from the latched clock.
   *Amendment (what decides a close).* Every packet that a connection's transport received
   whole before the connection's close is decided counts, in the order received; nothing
   received after that decision does. When the broker decides a close on a failure of the
   transport, or for one of these reasons of its own: a connection deadline (Keep Alive),
   the receive look-ahead bound,
   a take-over, the shutdown, a delivery or frame the client cannot accept, a fault in
   attaching a delivery shard; and no close facts are latched yet, it first judges those
   received packets once,
   in order, with the ordinary decoding and the checks that need no session or store state,
   and admits none of them. The first protocol error among them before any valid DISCONNECT decides the close, as a loss;
   otherwise the first valid DISCONNECT decides it, with its own reason, session expiry and Will
   decision; nothing after that DISCONNECT is judged; otherwise the broker's own reason
   decides. This judgement adds no second close decision, and it waits in one case only.
   What a client sent on its old connection may still be unread when its new CONNECT takes
   the session over. The broker therefore looks into the old connection once. If something
   waits there, it is read first, and the take-over is decided when nothing is left to read,
   or after 20 ms at the latest. Until then the client's own DISCONNECT, a protocol error or
   the end of its input may decide the close, as on any connection. The end of the client's
   input takes its turn, as a
   DISCONNECT does: every packet received before it is processed first, as if the client had
   stayed. They are waited for as long as something moves: one of them is taken, the client
   takes some of the answers being written, or, for a packet in the line of the core, the head
   of that line moves. After `mqttiumd_credit_timeout` (60 seconds by default; 5 at most where
   the connection ends because others wait for its room) without any of these, the
   publications, SUBSCRIBEs and UNSUBSCRIBEs left are given up, and a DISCONNECT
   behind them still counts. A publication that waits for its window when every place waits
   for a PUBREL is given up at once, with those at QoS 1 and 2 behind it: no PUBREL can come
   any more. For the other reasons, a failure of the transport included, the judgement admits
   no publication, SUBSCRIBE or UNSUBSCRIBE that still waited in the connection. What the core
   had put aside is processed before the session ends, within the same limit. A client that
   needs certainty about an unacknowledged subscription change must reconcile its desired
   subscriptions on resume, by issuing fresh requests and checking their acknowledgements.
6. **The flush, by a per-transport watermark.** Every frame admitted to a
   transport's output lane, of the coordinator or of a delivery shard,
   whether it asks for a receipt or not (`WriteReport::None`), has a
   sequence number, its order of admission (`OutgoingState::admitted`). At
   the end of an output turn that holds no receipt, the task publishes the
   watermark (`ConnCore::advance_published_seq`, its only writer): every
   frame up to it was written, or expired before its first byte, and its
   receipt, if it asked for one, is in its owner's lane. A failure never
   advances it. The core's closing flush (`Runtime::begin_closing_flush`,
   for a closing reply and for the end alike) arms a target under the lock
   that admits frames (`ConnCore::arm_flush`): the connection becomes
   closing, which refuses a shard's frames from then on, and the target is
   every frame admitted so far; frames the coordinator queues later are not
   waited for. The flush is done when the watermark reaches the target
   (`Connection::flush_complete`); the task wakes the core then. Its cost
   on the hot path is one ordered store and one ordered load per output
   turn that finished a frame, no lock, no allocation, no receipt for a
   frame that asks for none.
7. **Exactly one outcome per frame.** At a task's end
   (`ConnCore::finish_task_retired`) the receipts it held, then those of the
   frames of a partly written batch that left whole (`Active::retire_written`),
   then a failure for each frame in progress or left in the lane, each go
   through the one router of its owner: a delivery shard's to its inbox,
   ending its reservation, the coordinator's to its lanes, past their slots
   since nothing follows them. Before a close fails anything, the core
   reads the receipt lane to its end (`Runtime::collect_written_to_empty`),
   and while a tracked frame of the connection waits for its receipt (a
   publication of any QoS, a PUBREL, an acknowledgement, a CONNACK), or on
   TLS, it first waits for the transport to finish: a frame written is
   never failed by the close, its receipt possibly still in the task's
   hands when the close began. A single frame whose last byte left before
   the write's budget was observed to have passed is reported Complete,
   as the whole frames of a batch are. The order established is FIFO wire
   disposition (frames leave, and the watermark advances, in their order
   of admission) and each owner's receipts in their order; a delivery
   shard's receipts reach its inbox before the coordinator's of the same
   turn reach its lane, and no consumer compares receipts of different
   owners.

The bounds are the existing ones, and no timer of the transport retires an
ended transport the core leaves idle: what bounds it is the core's state of
the connection when the end is queued.

- The end taken, nothing owed: the close is immediate.
- The end taken, frames owed (a reply the same pass queued, a closing
  reply, an acknowledgement, a publication, a delivery shard's frame): the
  closing fallback (`CLOSE_FLUSH_FALLBACK`, 2 s) from the decision; a frame
  the peer does not read may fail sooner, 2 s after the last byte the peer
  took (`SHORT_WRITE_TIMEOUT`, judged after an attempt that leaves bytes
  outstanding; a frame the socket takes whole, however late, completes), which
  closes the connection
  under the latched facts; that final attempt neither extends the closing
  fallback nor changes the latched facts.
- The end queued behind a closing reply (the core no longer reads a closing
  connection): the closing fallback from the reply.
- The end queued behind a CONNECT the core is still opening, or on a
  connection not yet established: the CONNECT deadline (3 s by default;
  settable from 1 to 60 s by `mqttiumd_connect_timeout`).
- The end queued behind a packet that waits for capacity: the capacity
  wait (60 s by default; settable from 1 to 60 s by
  `mqttiumd_credit_timeout`).
- The end queued behind a blocked output: none is needed, the end lifts
  that wait and is taken at once.
- The end queued behind other input of an established connection that
  waits: the bounds of that wait, which this record does not change (Keep
  Alive, the wire progress deadline of a waiting publication, the receive
  look-ahead check, record 0046).

`CLOSE_FLUSH_FALLBACK` bounds when the retirement of the transport starts,
not when the Will and the session's end are published: those are queued at
the close (`finish_close`), after the transport has finished and, with
delivery shards, after the detach, and the store's pipeline follows. This
delays a Will without a Will Delay Interval by that much, and MQTT 5.0 (3.1.2.5)
allows the Will after the network connection closed. The flushing generation stays in
the core's table until that close, so a CONNECT of the same Client
Identifier takes the take-over path and cannot commit before the retiring
generation's Will and session end are queued.

## Consequences

- A client that half-closes after its DISCONNECT reads close_notify then the
  end of the stream; a reply queued as a client ended its stream reaches it,
  then the end (and, under TLS, close_notify).
- The wire order of a TLS close is the last MQTT bytes, close_notify, FIN,
  whatever ended the peer's input.
- No change to the core, the contracts or the requirement register. The
  close codes, the Will decision and the session's fate are those of the
  first decision; a finite session expiry no longer moves with the length
  of a flush.
- The handshake's ends are unchanged: an end before the session is active
  sends no alert.
- An end at a CONNECT the core is still opening closes as before, without
  waiting for its CONNACK.

Witnesses: the mutations of `models/transport-credit` and their tests
(`a_retired_shard_frame_reaches_its_shard_complete_and_the_rest_fails_once`,
`a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane`,
`a_completion_held_behind_a_full_progress_lane_survives_the_close` in
`net.rs`; in `runtime_tests/input_end_flush.rs`
`an_untracked_publish_queued_before_the_peers_end_is_written_before_the_close`,
`a_shard_pubrel_queued_before_the_peers_end_is_written_before_the_close`,
`a_qos0_completion_past_the_lanes_slots_is_collected_before_the_close`,
`a_refusals_close_instant_is_the_decision_not_the_end_of_its_flush`,
`a_write_timeout_during_the_flush_keeps_the_latched_close_code`),
`net/half_close_tests.rs`, the transport tests of `net/tls.rs`
(among them
`the_peers_end_after_its_disconnect_leaves_the_transport_open_until_the_close`,
`a_reply_queued_after_a_refused_header_and_the_end_precedes_close_notify`,
`a_reply_queued_as_the_turn_meets_the_peers_end_precedes_close_notify`,
`a_key_update_and_the_peers_end_are_answered_before_the_reply_and_close_notify`,
`a_peer_that_ends_and_reads_nothing_holds_the_transport_no_longer_than_a_write_budget`,
`a_transport_past_the_peers_end_rests_without_reading`,
`a_reset_after_the_peers_end_ends_the_transport`,
`a_reset_reported_with_the_peers_end_ends_the_transport`,
`the_peers_end_held_behind_a_full_lane_wakes_the_core`,
`the_peers_end_after_a_queued_refusal_wakes_the_core`),
`tests/half_close_wire.rs`
(both serving modes) and `tests/tls_close_wire.rs`.
