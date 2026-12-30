# 0082 — A TLS client waits for a handshake place once it has sent its first record

Status: **Accepted** (19 December 2026, by the project owner); points 1, 2, 3 and 5 amended 21 December
2026, by the project owner (what waits inside the broker, where the timeout starts, the refusal as a
defensive check); points 1, 2, 3 and 5 and the consequences replaced 26 December 2026, by the project
owner: what a place is taken for, what waits and in which order, whose room is taken on a full broker;
points 1, 2 and 3 and the consequences amended 30 December 2026, by the project owner: ten seconds and 512
places by default, a CONNECT timeout that starts when the handshake is over.
Applies to `mqttiumd` (`security.rs`: `MAX_UNAUTHENTICATED`, `HANDSHAKE_TIMEOUT`; `settings.rs`:
`mqttiumd_tls_max_handshakes`, `mqttiumd_tls_handshake_timeout`; `runtime.rs`: `Runtime::accept` and
`Runtime::room`; `net/arrival.rs`: what a connection waits for, its clocks, the order of the places, when it
is late, and the end of one whose room is taken (`connection_closed` with `connection_limit`); the `ready`
details `max_handshakes` and `handshake_ms`).

## Decision

1. **Bound.** On each TLS listener, at most `mqttiumd_tls_max_handshakes` handshakes are in progress at once
   (512 by default, settable from 8 to 1,024), counted per listener so that one listener's stalled
   handshakes never hold another's. A connection takes a place when the first TLS record of its client is
   whole, and has no TLS state before. Five bytes that are not the header of a TLS record take one too: the TLS library
   refuses them at once. With fewer it waits, whatever they are, and the connection waits as a silent one.
   An explicit handshake limit above a TLS listener's connection limit draws a warning for TLS configured in
   the file.
2. **What waits, and how much of it.** Past the bound, the clients whose first record is whole wait for a
   place, in the order in which the broker finds these records whole. Each I/O thread looks at its own
   connections, so this order is close to that of the arrivals, not equal to it. Until its handshake
   timeout, a silent client loses its room only when a new client needs it: the broker is full, or its
   listener is at its own `max_connections`.
   - *Late.* A client that has sent no whole record 0.25 s after its accept, or an eighth of the handshake
     timeout when that is less, is late, until its connection has a place, even if it has spoken since. It
     keeps its room and is served if it speaks, but its room can be taken.
   - *Bound.* A listener accepts no more as long as its connections whose handshake is not over, the late
     ones left out, hold as much room as there is for others: the free rooms of the broker's
     `max_connections`, or of the listener's if that is less, and those of the late ones. Five newcomers at
     most for each socket wait in the broker then, and those behind them stay in the kernel's queue. What
     waits on a listener holds no other.
   - *Full.* When no room is free, a newcomer has that of the late connection accepted first, one of its own
     listener if there is one, else of all the TLS listeners when it is the broker that is full. That
     connection is closed (`connection_closed` with `connection_limit`). A newcomer closes one for itself,
     and the room is kept for it. The newcomers whose listener has room are served in the order in which
     they came, and the listeners are read in turn. When nobody is late, the newcomer waits for a handshake
     to end or for a client to be late; with no handshake under way, on its own listener if that is the one
     at its limit, it is refused. A client that spoke in time is
     never closed for another, nor one that has its place, nor a plain connection.
3. **Progress.** `mqttiumd_tls_handshake_timeout` (10 s by default, settable from 1 to 30 s) bounds two waits
   for the client: from the accept to its first whole record, then from its place to the end of the
   handshake. The CONNECT timeout of a TLS connection starts when its handshake is over: each wait has its
   own time, and neither setting bounds the other.
   The wait for a place is the broker's: nothing bounds it, and it is charged to no timeout. An unfinished
   wait expires on a check at or after its deadline (`connection_closed` with `tls_handshake_deadline`).
   Available bytes may still complete it. A place is freed when the handshake ends, whatever ends it.
4. **Established connections** are served meanwhile.
5. **No refusal for the bound.** `tls_handshake_limit` no longer exists.

## Consequences

- A client that connects and sends nothing, or a part of a record, delays a
  newcomer only where no room is free, and until it is late.
- A client that sends a whole record and stops, of six bytes at the least, holds a place for the handshake
  timeout, and can delay the others of its listener for as long as it keeps doing so: the bound limits the
  broker's work, not this delay.
- A client past the bound gets no answer to its ClientHello until a place frees; its own TLS timeout may end
  the attempt first.
- Whatever the clients of one TLS listener do before their handshake is over, the other listeners keep half
  the room, or one part in n + 1 when n listeners are flooded.
- **Known limit.** The bound can be passed by late connections that have a place: by
  `mqttiumd_tls_max_handshakes` at the most for a listener (512 by default), each for one handshake timeout
  at the most; with a small `max_connections`, by all its rooms at the most, for the same time.
- On a full broker, a client that took longer than 0.25 s to send its first record can lose its connection
  until it has a place, and has to come again.
- A newcomer on a full broker waits, instead of being refused, while TLS handshakes are under way. Each ends
  within the timeout counted from its place, and one that fails leaves its room.
- While as many sessions wait to be opened as `max_connections` allows, a newcomer that waits is refused
  (`connection_limit`), like a client that arrives then; if it had already taken the room of a late
  connection, that one was closed for nothing.
- A flood of silent connections delays the real clients of its own listener past half the rooms in each
  quarter of a second: 8,192 a second for 4,096 rooms, 20 a second for 10 (computed).
- 512 handshakes in progress take 32 MiB of incoming budget at the most on a listener.
- Near a limit, fewer handshakes are in progress at once.
- Nothing is journalled while a connection waits for its client or for a place.
- The depth of the backlog is not set by this record; past it, the kernel's behaviour for a full listen
  queue applies.

Witnesses: `crates/mqttiumd/tests/limits_wire.rs` `the_tls_handshake_limit`;
`crates/mqttiumd/tests/listeners_wire.rs`, the tests on silent clients, on a flooded listener and on what is
kept at a limit; `crates/mqttiumd/src/net/arrival_tests.rs`;
`crates/mqttiumd/src/net/arrival_loom_tests.rs`; `crates/mqttiumd/src/runtime_tests/native_bounds.rs`
`the_tls_max_handshakes_holds_back_the_next_handshake`.
