# 0082 — A TLS connection past the handshake budget waits in its listener's backlog

Status: **Accepted** (19 December 2026, by the project owner). States a behaviour of the code since `bf7d72ee`
(20 November 2026), which no record stated, with its bounds as the native settings of Lot 17 made them. Applies
to `mqttiumd` (`security.rs`: `MAX_UNAUTHENTICATED`, `HANDSHAKE_TIMEOUT`; `settings.rs`:
`mqttiumd_tls_max_handshakes`, `mqttiumd_tls_handshake_timeout`; `runtime.rs`: `Runtime::admits_handshake`,
`Runtime::handshakes`, the accept path that records `connection_refused`; the `ready` details `max_handshakes`
and `handshake_ms`).

## Decision

1. **Bound.** On each TLS listener, at most `mqttiumd_tls_max_handshakes` connections authenticate at once
   (64 by default, settable from 8 to 1,024), counted per listener so that one listener's stalled
   handshakes never hold another's. A TLS listener's `max_connections` bounds them too; a value written
   above it draws a start-up warning and the smaller bound holds.
2. **Hold-back, not refusal.** While that many are authenticating, the broker accepts no further
   connection from that listener: the next ones wait in its TCP backlog, neither refused nor answered,
   and are accepted in the order the kernel queues them as handshakes complete, fail or reach their
   deadline.
3. **Progress.** A handshake not completed `mqttiumd_tls_handshake_timeout` after its acceptance (2 s by
   default, settable from 1 to 30 s, shorter than the CONNECT timeout) is closed (`connection_closed` with
   `tls_handshake_deadline`), so every place frees within that time of the acceptance that took it.
4. **Established connections** are served while connections wait in the backlog.
5. **Other limits apply as before.** `connection_refused` with `tls_handshake_limit` remains only for a
   connection already accepted when the count is reached.

## Consequences

- A client past the bound completes its TCP connection but gets no answer to its TLS ClientHello until a
  place frees; its own TLS timeout may end the attempt first.
- Nothing is journalled for a connection while it waits in the backlog.
- The depth of the backlog is not set by this record; past it, the kernel's behaviour for a full listen
  queue applies.
- A peer that opens silent TCP connections can hold the places, each for at most the handshake timeout,
  and delay other clients' handshakes for as long as it keeps doing so: the bound limits the broker's
  work, not this delay.

Witnesses: `crates/mqttiumd/tests/limits_wire.rs` `the_tls_handshake_limit`;
`crates/mqttiumd/src/runtime_tests/native_bounds.rs` `the_tls_max_handshakes_holds_back_the_next_handshake`.
