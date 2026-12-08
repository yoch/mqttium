# 0076 — A transport whose peer ended its input stays open for output until the core closes it

Status: **Proposed** (8 December 2026). Amends the first rule of
[ADR 0058](0058-client-disconnect-reasons-and-tls-close-notify.md), section
"close_notify on an orderly TLS close". Applies to `mqttiumd` (`net.rs`:
`Incoming::InputEnded`, `Parser::end`, `ConnCore::ended_input_turn`,
`ConnCore::entered_input_end`, `ConnCore::finish_task`,
`Connection::input_ended`, the plain `Task::input_turn`; `net/tls.rs`: `Task::input_turn`,
`Task::close_notify`, `Machine::tls_failed`; `runtime.rs`: the handling of
`Incoming::InputEnded` in `connections_at`, `reply_owed_past_input_end`,
`output_owed_past_input_end`, `collect_written`, `cold_peer_prelude`).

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
   `tls_close_notify`. After a refused header the end adds no item: the
   refusal already ended the core's reading of packets. A full lane that
   holds the end does not keep it from the core: the transport wakes the
   core all the same, since the end lifts a wait of its own (point 3).
2. The transport then serves only its output, through the ordinary output
   turn: every reply leaves with its receipt, its write budget and its
   routing (a delivery shard's frames included). It ends at the core's close
   (`cancelled`), on a failure of its socket, or at a write budget. Entering
   the end, and at each readiness report past it, the transport asks the
   socket for a pending error, which ends the transport (`read_io`,
   `tls_read_io`): the edge that reported the end may have reported a reset
   with it and raises no other. Without a report the task rests: it reads
   nothing and runs for nothing. The receipts a task ending for any reason
   holds, and the failures of its frames, reach the core past the slots of
   its lanes, so that a frame written whole is never failed for want of
   room (they are bounded by the receipts of one output turn and one
   failure per queued frame).
3. The core takes `InputEnded` where it took the transport's own end. With
   nothing owed it closes the connection at once. When the inputs it applies
   first leave a reply owed (the connection is closing), the connection
   stays open until that reply is written or the closing fallback expires,
   as any closing connection does. When no closing reply is owed but frames
   it queued before the end are unwritten (a PINGRESP queued by the same
   pass, an acknowledgement, a publication), the connection closes in the
   same way once every one of those frames is written, or at the closing
   fallback; frames queued after the end are not waited for. A closing connection is not read, so an
   end behind its reply waits in the lane. A connection whose output waits
   for room is otherwise not read either; the end of its peer's input
   (`Connection::input_ended`) lifts that wait, as the retired transport
   did, so the end is taken. The close records the end's code
   in every case, as before: `connection_closed`, the Will and the session's
   fate are unchanged. When the close waits for output, it is observed at
   the end (the session's expiry runs from there) and its Will decision is
   the end's; only their publication follows the write, within the closing
   fallback.
4. close_notify (RFC 8446 §6.1) is sent at the core's close only
   (`cancelled`), on an active and healthy session: no fatal TLS error met,
   the peer's alert or its own, which also prevails over the input lane's
   refusal of what the turn read before (§6.2); no sealed frame partly
   written or never written; no frame left in the outgoing lane (a poisoned
   lane counts as holding some); no control record past its write budget,
   checked before each of a bounded number of non-blocking attempts. The
   peer's own close_notify is answered by that close. Otherwise the transport
   ends without the alert and the peer reads a truncated stream.

The bounds are the existing ones, and no timer of the transport retires an
ended transport the core leaves idle: what bounds it is the core's state of
the connection when the end is queued.

- The end taken, nothing owed: the close is immediate.
- The end taken, a closing reply or earlier frames owed: the closing
  fallback (`CLOSE_FLUSH_FALLBACK`, 2 s) from the reply, or from the end for
  earlier frames; a frame the peer does not read fails sooner at its write
  budget (`WRITE_TIMEOUT`, 250 ms), which closes the connection.
- The end queued behind a closing reply (the core no longer reads a closing
  connection): the closing fallback from the reply.
- The end queued behind a CONNECT the core is still opening, or on a
  connection not yet established: the CONNECT deadline (3 s).
- The end queued behind a packet that waits for capacity: the capacity
  wait (5 s).
- The end queued behind a blocked output: none is needed, the end lifts
  that wait and is taken at once (point 3).
- The end queued behind other input of an established connection that
  waits (a publication waiting for a slot of its receive window, packets
  waiting for room in the core's lanes, SUBSCRIBE or UNSUBSCRIBE requests
  being served): the bounds of that wait, which this record does not
  change: Keep Alive (one and a half times the interval) when the client
  set one, the wire progress deadline of a waiting publication, the
  receive look-ahead check; a wait on the core's own progress (record
  0046) ends without the peer, and the end is then taken.

A peer that ends its stream and reads nothing therefore holds a transport no
longer than these.

## Consequences

- A client that half-closes after its DISCONNECT reads close_notify then the
  end of the stream; a reply queued as a client ended its stream reaches it,
  then the end (and, under TLS, close_notify).
- The wire order of a TLS close is the last MQTT bytes, close_notify, FIN,
  whatever ended the peer's input.
- No change to the core, the contracts or the requirement register.
- The handshake's ends are unchanged: an end before the session is active
  sends no alert.
- An end at a CONNECT the core is still opening closes as before, without
  waiting for its CONNACK.

Witnesses: `net/half_close_tests.rs`, the transport tests of `net/tls.rs`
(among them
`the_peers_end_after_its_disconnect_leaves_the_transport_open_until_the_close`,
`a_reply_queued_after_a_refused_header_and_the_end_precedes_close_notify`,
`a_reply_queued_as_the_turn_meets_the_peers_end_precedes_close_notify`,
`a_key_update_and_the_peers_end_are_answered_before_the_reply_and_close_notify`,
`a_peer_that_ends_and_reads_nothing_holds_the_transport_no_longer_than_a_write_budget`,
`a_transport_past_the_peers_end_rests_without_reading`,
`a_reset_after_the_peers_end_ends_the_transport`,
`a_reset_reported_with_the_peers_end_ends_the_transport`,
`the_peers_end_held_behind_a_full_lane_wakes_the_core`), the receipts of an
ending task in `net.rs`
(`a_completion_held_behind_a_full_progress_lane_survives_the_close`,
`a_receipt_refused_for_the_whole_wait_ends_the_task_and_its_facts_go_past_the_full_lane`),
the coordinator's `runtime_tests/input_end_flush.rs`, `tests/half_close_wire.rs`
(both serving modes) and `tests/tls_close_wire.rs`.
