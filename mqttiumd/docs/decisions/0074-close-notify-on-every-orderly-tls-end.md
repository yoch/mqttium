# 0074 — close_notify on every orderly end of a TLS transport

Status: **Proposed** (8 December 2026). Amends the first rule of
[ADR 0058](0058-client-disconnect-reasons-and-tls-close-notify.md), section
"close_notify on an orderly TLS close". Applies to `mqttiumd`
(`net/tls.rs`, `Task::close_notify` and `orderly_end`).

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
unless it sent an error alert. The peer's FIN closes only the peer's
direction: the broker's write side and its TLS state are intact.

## Decision

An active TLS transport sends close_notify at its end whenever the end is
orderly, that is when its write side is usable and its TLS state sealed every
record it wrote whole:

| Code | Cause | Alert |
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

The other rules of ADR 0058 are unchanged: no alert while a sealed frame has
not left whole or a frame was left unsealed; one attempt that never waits, so
a peer that does not read gets the end of the transport alone; then
`Control::stop` shuts the socket. The core closes only once the frames it
owed have left, so the wire order is the last MQTT bytes, close_notify, FIN.

## Consequences

- A client that half-closes after its DISCONNECT reads a clean close.
- A code not listed is not orderly: a new end code sends no alert until it
  is classified.
- A refusal at the end of the handshake (`tls_identity_not_allowed`,
  `tls_handshake_profile`) still ends without an alert; whether it should send
  an error alert is not decided here.

Witnesses: the transport tests of `net/tls.rs`
(`the_peers_end_of_stream_after_a_disconnect_is_answered_with_close_notify`,
`a_partial_or_refused_packet_the_peer_ends_is_answered_with_close_notify`,
`a_peer_that_reads_nothing_does_not_hold_an_orderly_close`,
`a_tls_error_ends_the_transport_with_nothing_written_after_it`,
`a_write_timeout_ends_the_transport_with_no_close_notify_after_it`) and
`tests/tls_close_wire.rs`.
