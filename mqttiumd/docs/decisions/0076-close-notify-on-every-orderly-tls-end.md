# 0076 — close_notify on every orderly end of a healthy TLS session

Status: **Proposed** (8 December 2026). Amends the first rule of
[ADR 0058](0058-client-disconnect-reasons-and-tls-close-notify.md), section
"close_notify on an orderly TLS close". Applies to `mqttiumd`
(`net/tls.rs`: `Task::close_notify`, `orderly_end`; `net.rs`:
`ConnCore::take_outgoing`).

## Context

ADR 0058 sends close_notify for the close the core decided (`cancelled`)
and in answer to the peer's own close_notify (`tls_close_notify`). A client
may also end its write side with a TCP FIN and no alert: libmosquitto does
so after its DISCONNECT (`net__socket_shutdown`, `shutdown(SHUT_WR)`) and
then reads until the broker closes. The transport usually reads the
DISCONNECT and the end of stream in the same turn and ends with `tls_eof`
before the core's close; it then sent no alert, and the client read an
unexpected EOF (`mosquitto_sub -E`, libmosquitto 2.1.0, exits with status 4
in three runs out of four).

RFC 8446 §6.1 requires close_notify before a party closes its write side,
unless it sent an error alert; §6.2 forbids it once a fatal alert was sent or
received. The peer's FIN closes only the peer's direction: the broker's write
side and its TLS state are intact.

A clean end also asserts that nothing owed was lost. A reply the core queued
after the task's last output pass (a CONNACK refusal, a DISCONNECT queued as
the peer ended its stream) used to be dropped at the task's end; with the
alert after it, the peer would read a clean end in its place.

## Decision

An active TLS transport sends close_notify at its end when all of the
following hold, and otherwise ends without it, so that the peer reads a
truncated stream rather than a clean end:

1. The end is orderly (table below).
2. The session is healthy: the TLS state met no fatal error, the peer's
   alert or its own, whatever code the transport ends with (a refusal of the
   input lane read in the same turn does not hide it).
3. No control record outlived its write budget, no sealed frame was left
   partly written, and no frame was sealed and left unsent.
4. Every reply owed left whole first: the frames still in the outgoing lane
   are taken as the lane is closed to producers, sealed and written in
   order, and reported complete. A frame with a Message Expiry, or one the
   socket does not take whole at once, stops this: it and the rest are
   reported failed, and no alert follows.

Nothing waits: every write is one non-blocking attempt series, so a peer
that does not read gets the end of the transport alone. Then
`Control::stop` shuts the socket. The wire order is the last MQTT bytes,
close_notify, FIN.

| Code | Cause | Orderly |
|---|---|---|
| `cancelled` | The core's close: client or server DISCONNECT, refused CONNECT after its CONNACK, Keep Alive, take-over, shutdown | yes |
| `tls_close_notify` | The peer's close_notify | yes |
| `tls_eof` | The peer's end of stream without close_notify | yes (new) |
| `truncated_packet` | The peer's end, by FIN or close_notify, within a packet | yes (new) |
| `malformed_header`, `packet_too_large` | The peer's end behind a header the transport refused | yes (new) |
| `partial_packet_timeout` | A packet left partial for 5 s | yes (new) |
| `input_consumer_closed`, `output_producer_closed`, `write_result_queue_full`, `wire_progress_unavailable`, `reactor_poll` | The runtime no longer serves the transport; socket and TLS state intact | yes (new) |
| `tls_read_io`, `tls_write_io`, `tls_write_zero` | A socket error, a peer reset | no |
| `tls_write_timeout`, `tls_control_write_timeout` | A write budget spent | no |
| `tls_protocol_error` and the other `tls_failure` codes, `tls_plaintext_read` | A TLS error; its alert is rustls's | no |
| `tls_expired_before_ciphertext`, `tls_expiry_value_aged` | Sealed records skipped: a later record would not decrypt | no |
| `tls_application_*`, `tls_control_encode`, `allocation_failed`, `output_expiry_offset`, test hooks | A failure to seal or allocate | no |
| every handshake-phase code, `reactor_unavailable`, `reactor_registration` | Not active | no (unchanged) |

## Consequences

- A client that half-closes after its DISCONNECT reads a clean close, and a
  reply queued as it did so reaches it first.
- A code not listed is not orderly: a new end code sends no alert until it
  is classified.
- A plain TCP transport has the same window for a reply queued after its
  last output pass: the reply is dropped at the task's end. It is not
  repaired here.
- A refusal at the end of the handshake (`tls_identity_not_allowed`,
  `tls_handshake_profile`) still ends without an alert; whether it should send
  an error alert is not decided here.

Witnesses: the transport tests of `net/tls.rs` (among them
`the_peers_end_of_stream_after_a_disconnect_is_answered_with_close_notify`,
`a_reply_queued_as_the_peer_ends_leaves_before_close_notify`,
`a_reply_the_socket_does_not_take_as_the_peer_ends_is_followed_by_no_alert`,
`a_tls_error_behind_a_packet_the_closed_input_lane_refuses_ends_on_the_tls_error`,
`a_control_record_past_its_budget_is_not_flushed_at_an_orderly_end`,
`a_frame_sealed_at_a_barrier_and_closed_there_is_followed_by_no_alert`) and
`tests/tls_close_wire.rs`.
