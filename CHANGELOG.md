# Changelog

All notable changes to MQTTium are documented here.

The format follows Keep a Changelog and versions follow Semantic Versioning.

## [Unreleased]

### Changed

- `maximum_packet_size` defaults to 16 MiB on MQTT 3.1.1 too, as on MQTT 5,
  instead of the protocol maximum (268,435,460 bytes). One packet from an
  untrusted or faulty broker could hold several hundred MiB while decoded. The
  MQTT 3.1.1 broker is not told this limit: a larger inbound packet ends the
  connection with `PacketTooLargeError`. Pass `maximum_packet_size=None` for
  the previous behaviour. See the migration notes.
- `max_inbound_inflight_bytes` defaults to 64 MiB, the engine's own default,
  instead of `None`. A broker that never releases QoS 2 exchanges could make
  the client retain their payloads without bound. Beyond the bound the client
  ends the connection, with DISCONNECT Quota exceeded (`0x97`) on MQTT 5. Pass
  `max_inbound_inflight_bytes=None` for the previous behaviour. See the
  migration notes.

- MQTT 5 enhanced authentication: a Server AUTH Continue authentication
  (`0x18`) challenge that arrives before the client has answered the previous
  one ends the connection with DISCONNECT Protocol Error (`0x82`). The
  exchange alternates [MQTT-4.12.0-2] [MQTT-4.12.0-3]; such challenges used
  to queue without bound behind a slow `auth_handler`.

### Fixed

- A SUBACK or UNSUBACK no longer costs memory and time per reason code before
  it is matched with its request. The codes are validated in place and the
  count compared with the pending request first, so an unsolicited or
  oversized body (up to 256 MiB under MQTT 3.1.1 defaults) is refused without
  building a tuple of it. Valid acknowledgements and every error are
  unchanged.
- A fragmented WebSocket message is refused before a continuation frame is
  appended past the message limit, so the reassembly buffer never exceeds it.
  It could reach almost twice the limit before the refusal.

## [1.3.0] - 2026-11-12

Fixes from an assurance review of the connection lifecycle, keep-alive and
lifecycle hooks, and timeouts that bound the whole call they are passed to.
A few Stable behaviours change in this minor release; each is listed, with
the code to adapt, in the [1.3 migration notes](https://mqttium.readthedocs.io/en/v1.3.0/migration/#changes-in-13).

### Added

- `SECURITY.md` documents how to verify a release against the signed
  attestation PyPI already serves for it.
- A threat model lists what the library defends against, the tests behind
  each defence, and the risks left to the application.
- `publish()`, `PublishReceipt.wait()` and `PublishBatchReceipt.wait()` accept
  an optional `timeout`. A `publish()` that times out before admission admits
  nothing; a receipt wait that times out leaves the publication active.
- TCP connections enable TCP keepalive (60 s idle, 10 s interval, 3 probes),
  a transport-level net under MQTT keepalive that also works with
  `keepalive=0`. On Linux, written data that makes no progress for about 90
  seconds, including data a live broker does not read, now ends the
  connection.

### Changed

- `subscribe(timeout=)` and `unsubscribe(timeout=)` bound the whole call,
  including the transfer of the request to the writer. They used to bound
  only the wait for SUBACK/UNSUBACK.
- `iterator_admission_timeout` defaults to 60 seconds instead of `None`. A
  `messages()` consumer that frees no space in a full queue for that long now
  ends the connection with `MessageDeliveryError` instead of leaving it
  `CONNECTED` with the reader stopped. Without a reconnect policy this also
  ends a consumer that awaits a receipt inside its loop; with one, the
  receipt is kept for replay and that consumer stays blocked across
  reconnections. Pass `None` for the previous behaviour.
- `SqliteInflightStore`: while receiving, the client reserves the write lock
  (waiting at most 0.25 s) before applying a packet that writes. A lock held
  by another connection now drops that packet unapplied and ends the
  connection as a retryable loss, instead of fail-stopping the client. Other
  store failures still fail-stop.
- `connect*(timeout=)` bounds the whole call, including the retries of a
  reconnect policy, and raises `MQTTTimeoutError` at its deadline. Without
  `timeout`, `connect_timeout` still bounds each attempt and the policy
  decides how long to keep trying. See the migration notes.

### Fixed

- Lifecycle hooks converge on the client's state. A `connect()` that replaced
  a connection and then failed, timed out, was cancelled or was overtaken by
  `disconnect()` left `on_connect` as the last hook of a disconnected client;
  it now delivers `on_disconnect`. `on_disconnect(None)` is now reserved for a
  connection that had received its CONNACK and was closed by `disconnect()`:
  a `disconnect()` that interrupts a handshake before its CONNACK reports
  `MQTTError("Connection cancelled by disconnect()")`, and a CONNACK that did
  not arrive reports `MQTTTimeoutError` instead of "Connection closed".
  A `disconnect()` made after a loss, or a second `disconnect()`, no longer
  drops the `on_disconnect` of the connection already closed before that
  hook has reached its callback.
- `disconnect()` leaves the client disconnected when it overlaps a
  `connect()`. The `connect()` used to clear the request once it held the
  lifecycle lock, and with a reconnect policy the client reconnected by itself
  after both calls had returned, from a task nothing referenced. A `connect()`
  that a later `disconnect()` overtakes before it starts its own attempt now
  raises `MQTTError` ("Connection cancelled by disconnect()") without opening
  a connection.
- An authentication handler that awaits `disconnect()` directly gets its
  return when the broker closes the connection on DISCONNECT, or when the
  handler runs during the CONNECT handshake, instead of `CancelledError`.
  Such a handler is no longer cancelled by a later `connect()` either: a
  challenge on the new connection starts a second handler call.
- PINGREQ leaves before the keep-alive interval ends (a margin of a tenth of
  the interval, at most one second) instead of a few milliseconds after it,
  as MQTT 3.1.1 requires of the interval between packets [MQTT-3.1.2-23].
  The interval counts from the last packet sent, CONNECT included, and a
  late PINGRESP no longer delays the next PINGREQ.
- A binary property of the wrong type is refused without quoting its value.
- The representation of the internal CONNECT packet and engine configuration
  no longer shows the password, the will payload and properties, or the
  CONNECT properties, which carry Authentication Data.
- A keepalive ping falling due while `disconnect()` drained its DISCONNECT
  no longer aborts the graceful shutdown.
- `disconnect()` and `connect()` called from the cleanup of an already
  cancelled task are not cancelled a second time.
- A message whose admission to the `messages()` queue timed out was dropped
  although it had already been acknowledged to the broker. It now stays at
  the head of the messages carried over to the next connection.
- The SQLite store's unsupported-schema error no longer calls itself an
  experiment.
- `disconnect()` that lands while the reader is still releasing a lost
  connection no longer leaves QoS 1/2 receipts pending for ever, and
  `on_disconnect` now runs for that loss.
- A task cancelled inside `disconnect()` or `connect()` while they stop the
  automatic reconnect now ends cancelled. The cancellation used to be
  absorbed, so `asyncio.timeout()` and `TaskGroup` cancellation were lost;
  a committed `disconnect()` still completes its shutdown first.
- A connection failure reported while the reader was already releasing a
  lost connection could leave the client `RECONNECTING` for ever with nothing
  reconnecting it. The reader now always completes its reconnect decision.
- `publish()`, `publish_many()`, `subscribe()`, `unsubscribe()`, `ack()` and
  `disconnect()` called from another event loop than the client's now raise
  `RuntimeError`, as `connect()` and `publish_nowait()` already did, instead
  of racing the owner loop.
- An unexpected failure of the keepalive loop now ends the connection with
  that failure as its cause, instead of silently ending dead-peer detection.

## [1.2.1] - 2026-10-11

Python 3.15 support. The library code is unchanged from 1.2.0, apart from its
version string; nothing to migrate.

### Added

- Python 3.15 support, including blocking unit, integration, resilience, fuzz,
  cross-platform endpoint and built-distribution checks.

- A Python 3.15 Tachyon diagnostic controller with fresh-process A/A controls,
  alternating sampling trials, CPU/async recipes and retained raw/HTML profiles.
  Scheduled captures qualify 1 kHz and 10 kHz without changing release gates.

### Fixed

- The WebSocket memory benchmark writer now implements the stream closing
  check, allowing the existing batching scenario to run on all Python versions.
- The documentation home and installation pages now list Python 3.15 as
  supported.

## [1.2.0] - 2026-10-05

Performance and observation improvements from a cross-client benchmark
campaign. No behaviour change and no migration from 1.1.

### Added

- `PublishReceipt.add_done_callback(fn)` and `PublishReceipt.exception()`.
  `fn(receipt)` is scheduled on the event loop once the publication completes
  or fails, so code can act on every PUBACK or PUBCOMP without a coroutine or
  task per message (about half the cost of a task awaiting `wait()`); it is the
  per-publication counterpart of Paho's `on_publish`. `exception()` returns the
  terminal error of a done publication, or `None`. Receipts that nobody
  observes are unchanged.

### Changed

- Receiving QoS 1/2 messages through callback delivery costs one event-loop
  iteration less per read: the reader restores the acknowledgement eager-write
  permit itself as its turn ends, instead of scheduling a callback that ran in
  a loop iteration of its own. Still at most one eager acknowledgement per loop
  turn. On a Raspberry Pi 5, fixed-rate QoS 1 receive takes 7 % less CPU at
  2,000 msgs/s and 5 % less at 5,000.
- Filtered callbacks (`message_callback_add`) resolve wildcard filters through
  a prefix tree derived from Paho's `MQTTMatcher`, walked iteratively. The cost
  of matching a message no longer grows with the number of wildcard filters:
  with 100 of them it falls from about 21 µs to under 1 µs on a desktop core,
  and a single wildcard filter is about 15 % cheaper. Matching semantics and
  registration order are unchanged and checked against the previous linear
  matcher.

## [1.1.0] - 2026-09-29

Fixes from real deployments of 1.0. Some fixes change Stable behaviour as a
documented exception to SemVer; see the 1.1 migration notes.

### Added

- A "Coming from Paho or aiomqtt" guide covering the differences that surface
  in real deployments, and an event-loop section in the compatibility matrix.
- `ClientStats.connected_since`, `last_disconnect_error` and
  `last_disconnect_reason_code`, and
  `DeliveryStats.callback_invocations`, `callback_failures` and
  `unrouted_messages`: a service can see how long it has been connected, why
  the last connection ended, and whether callbacks fail or messages match no
  route, without logging.
- `ConnectError`, raised by `connect()` when DNS, TCP, TLS or the WebSocket
  upgrade fails. It is both an `MQTTError` and an `OSError`, with the original
  error as `__cause__`, so `except MQTTError` now covers every connection
  failure.
- `PublishRejectedError` (a `ProtocolError`) with `reason_code` and
  `properties` for a PUBACK, PUBREC or PUBCOMP failure code.
- `SubscribeError` with the full `result` when the broker refuses a filter.
  `SubscribeResult` gains `granted_qos` and `properties`, and
  `UnsubscribeResult` gains `properties`; both were discarded before.
- `protocol=` accepts the wire level `4` or `5` as well as the enum.
- `ConnectionState.RECONNECTING`, reported while the reconnect policy will retry
  a lost connection; `DISCONNECTED` now means that no automatic reconnection is
  pending. The state is decided before `on_disconnect` runs, so a hook can tell
  a transient loss from the end of the client.
- `ConnectRefusedError` (a `ProtocolError`) with `reason_code` and `properties`
  for refused CONNACKs, instead of a code embedded in the message.
- `ReconnectPolicy(retry_refused=...)` to retry terminal CONNACK refusals.
- `async with AsyncClient(...) as client:` disconnects on exit.
- With a `ReconnectPolicy`, the first `connect()` retries transient failures
  according to the policy, so a service can start before its broker.

### Changed

- Reorganize the README around installation, a complete asyncio example, and
  application needs while retaining delivery, backpressure, persistence,
  monitoring, and performance guidance. Simplify the getting-started path and
  keep pre-release history in the migration documentation.
- A `message_callback_add()` route for a shared subscription
  (`$share/<group>/<filter>`) matches messages by `<filter>`, the Topic Name
  the broker actually delivers. It used to match only the literal
  `$share/...` string, so the route never fired.
- A second `messages()` iterator waiting at the same time as another raises
  `MQTTError`: each message is delivered to one iterator only, so two
  consumers silently split the stream between them.
- Delivered `Message.properties` no longer contain `topic_alias`. The alias
  is connection-local state, and forwarding it as-is made the next PUBLISH
  reference a mapping the receiving broker does not have.
- `subscribe()` raises `SubscribeError` when the broker refuses any filter;
  it used to return the failure reason code as if the subscription had
  succeeded. Accepted filters of the same request stay subscribed.
- `keepalive` must be an `int`; a float or string raises `TypeError` instead
  of failing later or being silently accepted.
- MQTT 3.1.1 no longer enforces inbound limits the broker was never told:
  `max_inbound_inflight` and `maximum_packet_size` now default to `None`,
  resolved to the protocol maximum on MQTT 3.1.1 and to the advertised 100
  exchanges and 16 MiB on MQTT 5. `max_inbound_inflight_bytes` defaults to
  `None` on both. A listener subscribed to a large retained message or a burst
  of QoS 1/2 messages used to be disconnected, and never reconnected.
- MQTT 3.1.1 keeps at most 20 outbound QoS 1/2 exchanges in flight unless
  `max_outbound_inflight` is set. Mosquitto acknowledges and then silently
  drops QoS 1/2 messages beyond its default window of 20 from a 3.1.1 client,
  so a burst of `publish()` calls completed every receipt while subscribers
  received only part of it.
- A single publication larger than `max_unacknowledged_bytes` is admitted when
  nothing else is unacknowledged, like the writer's oversized item, instead of
  being refused forever with `FlowControlError`.
- When a reconnect finds no broker session (Session Present 0), unacknowledged
  QoS 1 publications are sent again as new ones instead of failing with
  `SessionDiscardedError`; they keep their receipts. QoS 2 publications still
  fail, since restarting them could deliver them twice.
- Reconnection stops only for causes that connecting again cannot cure
  (terminal reason codes, malformed packets, unresumable sessions, local store
  failures). Broker protocol violations, local limit breaches, a slow iterator
  consumer and certificate failures are retried with backoff; they used to stop
  the client silently for good. MQTT 5 *Session taken over* is now terminal, so
  two clients sharing an identifier stop evicting each other.

### Fixed

- Connect promptly to a host whose IPv6 address is unreachable: TCP, TLS and
  WebSocket connections race address families (RFC 8305 happy eyeballs)
  instead of waiting for the first address to time out.
- WebSocket: accept a broker that echoes no subprotocol or the MQTT 3.1 name
  `mqttv3.1`, omit the default port from the `Host` header (some reverse
  proxies route on it), and refuse a URL with credentials instead of silently
  dropping them.
- Resume a durable MQTT 5 session after a process restart. A new client that
  connects with `clean_start=False` and holds no incomplete QoS exchange used
  to close the connection on Session Present, so a durable subscriber could not
  restart at all. MQTTium now accepts it; see the deviation from
  `[MQTT-3.2.2-4]` in the conformance notes.
- Refuse QoS 1/2 publications with `NotConnectedError` once the client is
  stopped. They used to be queued for a connection nothing would establish,
  and `receipt.wait()` hung until the queue filled.
- A failed `connect()` no longer ends the `messages()` stream, so a consumer
  started before connecting survives a broker that is not up yet.
- Assigning `on_message` or calling `message_callback_add()` with iterator
  delivery raises `ValueError` instead of being silently ignored while the
  unread iterator queue fills and stalls the connection.
- Event-loop shutdown without `disconnect()` no longer starts a reconnection
  task that is destroyed while pending.
- Detect a dead connection from a steady publisher. Keepalive now sends
  PINGREQ after `keepalive` seconds without receiving as well as without
  sending; a QoS 0 publisher to a half-open connection previously never pinged
  and kept completing receipts into the void.
- Stop reporting application backpressure as `PINGRESP timed out`. While the
  reader waits for iterator capacity or runs a callback batch it cannot read
  the PINGRESP, so the deadline now restarts instead of tearing down a live
  connection (and, with a clean session, losing its unacknowledged work).
- Stop writing into a closed or lost transport. After a connection loss the
  writer now fails on its next write instead of handing frames to a dead
  socket, so asyncio no longer logs bursts of `socket.send() raised
  exception`, and a terminal DISCONNECT is skipped for a transport that is
  already closing.
- Never surface the internal stale-connection fence from `publish()`: a send
  for a connection the writer has already retired is dropped for teardown to
  settle, like a deferred send.
- Never discard a message the client has already acknowledged. QoS 0 and
  automatically acknowledged QoS 1 messages decoded before a connection loss,
  `disconnect()` or an explicit reconnect were dropped when the reader's lot or
  a waiting iterator admission was retired, and an explicit reconnect emptied
  the unread iterator queue. They are now delivered in order: unread messages
  move to the new iterator generation, and interrupted lots are handed over
  once the old reader stops, past the iterator bound by at most one lot.

## [1.0.0] - 2026-09-28

### Changed

- Publish the first stable native release. The client implementation and public
  API are unchanged from RC17; the Stable surface now follows the 1.x SemVer
  and deprecation contract. Statistics and the two supplied inflight stores
  remain Provisional.
- Align installation instructions, migration guidance, support policy and
  package metadata with the stable 1.0 release line.

### Fixed

- Correct RC17 migration-table rendering, reconnect-hook ordering and renamed
  API fields in the maintained guides. Restore the published surface-review
  link, clarify the Read the Docs fallback and PyPI approval steps, and update
  examples for manual acknowledgement, publication deadlines and MQTT 5 Wills.
- Disable broker Nagle in benchmark workloads to remove the delayed final-ACK
  measurement tail. Keep overload behavior and collector costs documented
  separately from sustained-rate comparisons.
- Use fixed absolute rates in the open-loop release gate. Keep saturation lag
  diagnostic, require an eligible lower-rate comparison, and report CPU cost
  only with measured headroom. Enforce runner eligibility before each block of
  the diagnostic sweep; an ineligible probe can no longer appear as a
  successful qualification.
- Require same-code controls and confidence bounds when confirming an open-loop
  throughput suspect. A noisy median can no longer certify either a regression
  or recovery; inconclusive evidence blocks qualification.
- Confirm throughput cells whose initial confidence interval still permits a
  regression, even when their median passes the threshold.
- Retire completed receipt-observer tasks during open-loop acquisition instead
  of retaining their entire history through the timed final join. Preserve
  pending observers, completion errors and an explicit legacy diagnostic mode.

## [1.0.0rc17] - 2026-09-26

### Changed

- Build each received `Message` through its slot descriptors instead of the
  frozen dataclass constructor, which set its eight fields through
  `object.__setattr__`. Engine-level reception is about 20 % faster for QoS 0
  and QoS 1; the delivered `Message` is unchanged.
- `publish()` and the reader skip awaiting the effect pump and the delivery
  lane when neither holds work, the common case. An awaited QoS 0 `publish()`
  uses about 6 % less CPU per message; ordering is unchanged.

- `MQTTTimeoutError` also derives from `TimeoutError`, so `except TimeoutError`
  catches client deadlines.
- `PublishBatchError.receipt` is always the batch receipt, never `None`.
- `PublishReceipt.mid` and `qos` are read-only and receipts compare by
  identity; `SubscribeResult` and `UnsubscribeResult` are frozen.
- Export the nested statistics snapshots (`OutboundStats`, `InboundStats`,
  `WriterStats`, `DecoderStats`, `DeliveryStats`, `ReceiptStats`,
  `TransportStats`) from `mqttium.api`, and define `MessageDelivery` there.
- **Breaking:** `will` takes a `PublishMessage`, whose `properties` are the
  MQTT 5 Will Properties, and `will_properties` is removed. A `Message` Will
  silently dropped its `properties`, `dup` and `mid`; it is now refused with
  `TypeError`.
- Statistics (Provisional): `ClientStats.connections` counts connections
  established since construction and replaces the internal
  `connection_epoch`; `WriterStats.max_messages`/`max_bytes` become
  `message_limit`/`byte_limit`; `DecoderStats.max_packet_size` (a copy of the
  configuration) and `TransportStats.kind` (an internal class name) are removed.
- Invalid arguments raise builtin exceptions: a `Properties` value or name of
  the wrong type raises `TypeError`, and a `SubscribeOptions` QoS or
  `retain_handling` out of range raises `ValueError` (as an invalid `publish()`
  QoS already did). `ProtocolError` stays for MQTT rules and peer violations.
- Declare the store protocol methods (`put_out`, `get_out`, `complete_out`,
  `batch`, ...) Internal. Both store classes stay public (Provisional) through
  their constructors, `store=`, and `SqliteInflightStore.close()` or its
  context manager.
- Annotate `store=` with the two supported store classes instead of the
  Internal store protocol. Internal packages no longer declare `__all__`, and
  the callback type aliases of `AsyncClient` are private.

### Removed

- Remove duplicate batch fields before 1.0 (see the migration guide):
  `PublishBatchError.failures`, `failure_count`, `failure_counts` and `cause`,
  which repeated its `receipt` and `__cause__`, and
  `PublishBatchReceipt.completed`, which equals `submitted - pending_count`.
- Remove contracts with no effect or no use before 1.0 (see the migration guide):
  `MQTTProtocolVersion.MQTTv31`, which was always refused;
  `ConnectionState.RECONNECTING`, which was never reported;
  `NegotiatedSettings.effective_keepalive` and `effective_client_id()`, which
  duplicated `server_keep_alive` and `AsyncClient.effective_client_id`.
  `NegotiatedSettings.from_connack()` and the encoding and decoding methods of
  `SubscribeOptions`, `ConnAckPacket` and `AuthPacket` are Internal.

### Fixed

- With MQTT 5, a client whose store holds only inbound QoS 1 rows no longer
  refuses CONNACK Session Present=1 after a restart. The rows complete only
  when the broker resends their PUBLISH on the resumed session, so every
  reconnect was refused and the rows were stranded. Any stored inbound row now
  counts as local Session State.

- With `manual_ack=True`, acknowledging a QoS 1 message replayed on a resumed
  session no longer sends its PUBACK before the broker resends that PUBLISH.
  The resend then counted as a new message the broker had already settled: it
  held a Receive Maximum slot, so a later legal PUBLISH could be refused with
  DISCONNECT 0x93, and a new message reusing its identifier was answered with
  the old payload and lost. The PUBACK now waits for the resend.

- Never send a publication whose admission failed after its durable row was
  written, when the cleanup delete also fails. The row stayed in the store with
  its packet identifier released, so the same client replayed it on its next
  resumed session although its caller had seen the failure, and a later
  publication could overwrite it. The row is now sealed like a failed receipt:
  kept for recovery, never sent by this client, its identifier reserved.
- Keep the packet identifier of a sealed publication reserved when the
  connection closes with a SUBSCRIBE or UNSUBSCRIBE in flight. The engine reset
  the whole identifier pool once no publication counted as unacknowledged,
  which ignored sealed rows, so a later publication could reuse a sealed
  identifier and overwrite its stored row.

## [1.0.0rc16] - 2026-09-24

### Added

- Check the TLA+ models under `formal/models/` with a pinned, hash-verified
  TLC in a dedicated workflow. Every configuration declares the outcome TLC
  must report, so a released-behaviour counterexample and its repair are both
  kept under regression; see the formal models guide.

### Changed

- Record per-CPU frequency, frequency residency and the Raspberry Pi firmware
  throttling register in benchmark runner preflights, and reject samples taken
  while the firmware reports a current limit (#493).

### Fixed

- Let automatic reconnect proceed once `on_disconnect` has started instead of
  waiting for it to return. A hook awaiting a receipt that only the replacement
  connection could settle deadlocked reconnect; `on_connect` for the new
  connection still runs after the hook (#508, ported from #518).
- Retry at once when a replacement connection drops inside the `stable_after`
  window. The supervisor slept through the whole window (30 s by default)
  before noticing the loss (#542).
- Never send a publication whose receipt the client already failed. After a
  refused CONNACK, a final connection loss or `disconnect()`, a later
  `connect()` of the same client published the offline queue or replayed the
  session with no receipt left to report the outcome. The durable row now stays
  for another client or a restarted process to recover, while the failing
  client seals it and keeps its packet identifier reserved (#521).
- Release a send-quota slot only for an exchange whose PUBLISH was sent on
  the current connection. After a resumed session, settling an exchange still
  waiting behind the quota, or completing a replayed PUBREL, freed a slot that
  another exchange held, so more PUBLISHes than the broker's Receive Maximum
  could be unacknowledged at once (#545).
- Keep the Receive Maximum slot and packet identifier of a completed inbound
  QoS 2 exchange until its PUBCOMP leaves the protocol engine, as automatic
  QoS 1 PUBACKs already did. A PUBLISH that the broker sent before it could
  have received that PUBCOMP (a second exchange beyond Receive Maximum, or a
  reused packet identifier) was accepted instead of refused, and a PUBLISH
  repeated after its PUBREL was acknowledged as a retransmission (#537, #541).
- Answer every successful PUBREC with PUBREL: a repeated PUBREC for a QoS 2
  publication already waiting for PUBCOMP was silently ignored (#503). A
  successful PUBREC for an exchange still waiting behind the send quota after
  a session resume now removes it from the queue, so it no longer sends a
  second PUBREL and spends a send-quota slot later (#497).
- Retire the writer generation before a synchronous `write_nowait()` failure
  reaches the publisher, and never retry the possibly partly written frame.
  Another producer could previously keep writing into the failed transport
  while the connection stayed up (#504, ported from #515).
- End a resumed session with the new `SessionReplayError` when its CONNACK
  forbids resending an unacknowledged QoS 1/2 publication (lower Maximum QoS,
  `Retain Available` of 0 or a smaller Maximum Packet Size). The client
  previously deleted the exchange, failed its receipt and could reuse its
  packet identifier on the same broker session. The exchange and its packet
  identifier are now kept, and the reconnect policy does not retry; connect
  with `clean_start=True` to discard the session (#539).
- End an ingress lot at the first malformed, oversized or protocol-violating
  packet, and first commit, complete and deliver the packets decoded before it.
  A later bad packet no longer rolls back an observed PUBACK, PUBCOMP, SUBACK or
  UNSUBACK, fails its receipt, or drops a message already acknowledged. No
  packet after the violation is processed, however the bytes were split into
  reads (#511, #513). Bytes after a broker DISCONNECT no longer replace its
  reason, and the client no longer sends a second DISCONNECT after the one the
  protocol engine already sent.
- Keep inbound MQTT Session State separate from Receive Maximum ownership on a
  replacement Network Connection. Resumed durable rows no longer precharge the
  current connection's PUBLISH quota; a persisted exchange acquires a slot only
  when its QoS>0 PUBLISH is actually observed on that connection (#498).
- Reject an inbound QoS 2 PUBLISH for an exchange that has already advanced
  through PUBREL into manual `WAIT_USER_ACK`, instead of rewinding the phase
  and sending PUBREC again (#499).
- Complete a persisted inbound exchange only after the application owns its
  message. PUBREL for an undelivered QoS 2 message, including one that arrives
  in the same read as its PUBLISH or before a bounded replay page reaches it,
  no longer sends PUBCOMP and deletes the last durable copy. A recovered QoS 1
  row resumed by an automatically acknowledging client is likewise
  acknowledged only after replay delivers it (#519, #520).
- Take the durable delivered mark when the application commit happens and tie
  it to the exchange rather than the connection, so a committed message is not
  redelivered after a reconnect or reader cancellation (#517), and a late mark
  can no longer flag a later exchange that reuses the packet identifier
  (#534). An iterator admission waiting for capacity no longer commits into a
  replaced connection or stream (#500).
- Report a `CancelledError` raised by a dependency (transport read, write,
  `write_nowait` or close, transport factory, publication source, keepalive)
  as an `MQTTError` that keeps it as `__cause__`, instead of treating it as a
  cancellation of the client's own task. The writer now retires its
  generation, and the effect pump and reconnect supervisor keep running.
  `connect()` and `publish_many()` fail with the dependency's cause, and
  `publish_many()` keeps the prefix receipt. The reader and keepalive keep the
  original cause. A cancellation requested on the task itself still propagates
  unchanged (#509, #510, #522, #525, #529, #538).
- Retire the connection epoch and the protocol engine in one synchronous step
  when the reader observes a lost connection, so a concurrent `publish_nowait()`
  can no longer be accepted and written into the dead transport (#544).
- Keep the broker's DISCONNECT reason as the connection's cause when closing
  the transport afterwards makes a pending write fail; `on_disconnect` now
  receives `BrokerDisconnectError` rather than the secondary `OSError` (#543).
- Apply facts the client has already observed without waiting behind outgoing
  packets blocked on writer capacity. A received PUBACK or PUBCOMP settles its
  receipt, CONNACK completes `connect()`, SUBACK/UNSUBACK complete their
  request, and PINGRESP clears the keepalive deadline. An invalid CONNACK now
  fails `connect()` with its protocol error instead of a timeout. A broker
  DISCONNECT ends the connection and reaches `on_disconnect` instead of hanging
  behind a pending acknowledgement (#524, #526, #531, #532, #536, #540).
- Run `auth_handler` in its own task instead of inside protocol processing.
  The handler can now await `publish()`, `subscribe()`, `disconnect()`, an
  existing receipt, or a message from the same read without deadlocking the
  client. Its response is sent only while the broker still waits for that
  Continue authentication challenge: the return value for AUTH Success is
  ignored instead of breaking the connection, and a late response can no longer
  follow a broker DISCONNECT or replace its reason (#501, #502, #523, #527,
  #528, #535).

## [1.0.0rc15] - 2026-09-23

### Fixed

- Record local release gate commands that time out or cannot start as failures,
  and report `passed` only when the whole requested profile has completed;
  an interrupted run is `incomplete` rather than a false success.

- Close the SQLite store when rolling back a failed or rollback-only `batch()`
  also fails, keeping the original error with a note, so a later operation
  cannot commit the failed batch through the still-open transaction.

- Accept one-shot topic iterables such as generators in `subscribe()` and
  `unsubscribe()` when admission has to wait for earlier protocol effects;
  the request was re-read after the wait and rejected as empty.

- Give each local release gate run a fresh private output directory and print
  its path. An explicit `--output-dir` must be new under an existing parent;
  existing files, directories and symbolic links are refused. Logs and broker
  configurations are created exclusively with private permissions, and the
  manifest is replaced atomically, keeping the previous one if that fails (#467).

- Align local `quick` and `rc` release quality gates with unit plus project
  coverage and the configured threshold, and include strict documentation builds.
  Ruff format-check and lint now cover `tools` as in CI.

- Report unknown transport receive backlog as `None` instead of a misleading
  zero for pull streams, WebSocket and unsupported transports. Push transport
  measurements and disconnected zero remain available. The Provisional
  `transport.buffered_read_bytes` field is now `int | None` (see migration guidance).

- Type `PublishBatchError.receipt` as `PublishBatchReceipt | None` so typed
  consumers can inspect and await the committed prefix without a cast.

- Raise the WebSocket frame/message receive ceiling when the configured MQTT
  packet limit exceeds 16 MiB, so the transport can honor the advertised limit.
  The 16 MiB floor remains, and each MQTT packet is still checked separately.

- Share one connection deadline across transport setup and CONNACK, including
  WebSocket upgrade without an independent hidden 30-second timeout. Automatic
  reconnect attempts use the same single deadline.

- Reject non-finite timeouts and reconnect timing values before state changes;
  per-call timeout overrides require the same positive finite values as defaults.

- Include persisted MQTT 5 property bytes in SQLite replay pages and engine
  emission budgets, matching the memory store and preserving oversized-record progress.
  Both stores and the engine now size replay from the same persisted logical size.

- Release caller-owned subscription futures on cancellation or transfer failure
  without releasing the still-active MQTT packet identifier. Transfer errors
  keep their type; only the acknowledgement wait raises `MQTTTimeoutError`.

- Settle deferred SUBACK/UNSUBACK results before reusing their packet identifier,
  so a later request cannot receive an earlier request's acknowledgement.
  Terminal or invalid requests are still refused immediately, even while a
  failed connection's transport close is blocked.

- Create new SQLite inflight databases with mode `0600` and missing parent
  directories with mode `0700` without changing the process umask, so new
  WAL/SHM sidecars are private too. Existing stores keep their permissions.
  Refuse a dangling database symlink with `FileNotFoundError` instead of
  creating its target (#465).

- Roll back failed SQLite commits, preserve the original failure, and prevent
  store cleanup from committing a mutation already reported as failed.

- Bound native and WebSocket stream shutdown when a peer stops reading,
  aborting stalled output after the close budget. Keep the shared stream-close
  future intact under timeout and repeated caller cancellation, and collect
  the owned waiter before propagating cancellation (#466).

- Complete connection teardown when a disconnect caller is cancelled during
  terminal drainage, then propagate cancellation to the caller.
- Bound incoming MQTT 5 repeatable properties to 1024 combined values per
  table before decoding an excess value, independently of the wire-byte
  limit. Release partial collections on rejection and preserve valid order
  and outgoing encoding (#463).

- Close admission before draining a fatal DISCONNECT and fence later writer
  submissions until the next connection, preserving terminal packet order.
- Stop automatic reconnect on certificate verification failures, malformed
  MQTT packets and peer protocol violations, including setup and stability
  failures. Preserve transient backoff, validated CONNACK refusal policy and
  explicit reconnection after configuration repair (#469).

- Validate WebSocket hostnames and TLS option types before opening a socket
  or sending extra headers. Reject hostless endpoints and values that could
  silently disable TLS for a `wss://` URL (#464, #468).

- Fail pending connections promptly with their original reader termination
  cause instead of waiting for a misleading CONNACK timeout.

- Make the existing strict open-loop release gate available on the dedicated
  ARM64 runner, with exact trusted commits and retained qualification artifacts.
  Correct remaining Internal-tier packet and engine docstrings.

- Align the maintained documentation with the current source API and its
  unpublished status: installation instructions, explicit stability tiers,
  public errors, iterator byte statistics, manual QoS 2 acknowledgement,
  support boundaries and reproducible release qualification commands.
- Correct the enhanced-authentication and long-lived-service examples to return
  AUTH responses and restore subscriptions through the connection hook.
- Preserve writer ownership when a short queued write raises after possible
  wire exposure. Retire that generation through the existing writer without
  retrying ambiguous bytes, and keep `join()` pending across queue restoration.
- Reject invalid explicit connect/disconnect requests before superseding the
  active lifecycle hook or changing connection and reconnect intent.
- Preserve lifecycle ownership across overlapping connection attempts,
  cancelled takeovers, and failures of connections awaited directly by a hook.
- Charge synchronous message callback work by actual invocation count,
  including all matching topic routes within one message. Routes of one
  message run contiguously; the reader yields at the next message boundary
  once the budget is reached and carries the excess over instead of resetting
  it, so a wide fan-out cannot consume budget for free.
- Separate protocol effects from the reader-owned bounded delivery/replay lane,
  so a full application queue does not block outgoing admission or already
  decoded completion results. Unread ACKs retain bounded-ingress pressure.

- Bind message iterators to their generation at creation, including iterators
  never advanced before an explicit disconnect/reconnect.

- Bind manual acknowledgement handles to their active inbound exchange, so
  a stale or foreign message cannot acknowledge a reused packet identifier.
  Handles remain valid when a reconnect resumes the same logical session.

- Validate SQLite format in one WAL-aware read transaction without manual
  database/WAL copies or their final-close race. Normal SQLite journal recovery
  and checkpointing may change physical files on a refused open.

- Preserve replacement-connection delivery through lifecycle reentry and
  retire obsolete queued work by epoch. Report hook exceptions and manually
  raised cancellation without suppressing reconnect or terminal cleanup.

### Changed

- Freeze the native constructor and statistics vocabulary. Every bound is
  named after what it bounds: `max_inbound_inflight` (was
  `local_receive_maximum`), `max_inbound_inflight_bytes` (was
  `max_pending_inbound_bytes`), `max_unacknowledged_messages`/`_bytes` (was
  `max_pending_outbound_*`), `max_write_queue_messages`/`_bytes` (was
  `max_outbound_*`), `max_iterator_messages`/`max_iterator_bytes`/
  `iterator_admission_timeout` (was `max_pending_messages`/
  `max_pending_delivery_bytes`/`delivery_timeout`), `subscribe_timeout` (was
  `ack_timeout`). `connect_timeout` moves from `ReconnectPolicy` to the
  client and is the default for explicit and automatic attempts;
  `ReconnectPolicy.enabled` is removed (`reconnect=None` disables).
  `max_ingress_batch_bytes` is removed; the 1 MiB / 256-packet decode quantum
  is a fixed fairness constant. The constructor now refuses configuration
  without effect or without a natural use: iterator bounds with callback
  delivery raise `ValueError`, `manual_ack=True` with callback delivery raises
  `ValueError` (synchronous callbacks cannot await `ack()`; use `messages()`),
  MQTT 5 options (`connect_properties`, `will_properties`,
  `topic_alias_maximum`, `auth_handler`) with MQTT 3.1.1 raise
  `ProtocolError` at construction rather than at `connect()`.
  `ClientStats` drops runtime scheduling detail (`tasks`, `effects`, writer
  batching counters, `decoder.ingress_batch_limit_bytes`, WebSocket control
  frame fields) and renames its sections' fields after the constructor bounds
  (`outbound.unacknowledged_*`, `awaiting_slot`, `inflight`, `inflight_limit`;
  `inbound.inflight_*`; `delivery.iterator_*`). See the migration guide for
  the full mapping.
- Export `MandatoryResponseTooLargeError` from `mqttium` alongside the other
  operational errors, and document it with `BrokerDisconnectError` in the
  error reference. It is the local terminal failure raised when the broker's
  Maximum Packet Size cannot carry a mandatory acknowledgement.
- Run synchronous message callbacks inline on the delivering reader instead of
  a bounded callback worker task and queue. The reader hands each decoded lot
  to the application before decoding further, so callback cost is the
  backpressure; fairness charges every invocation, counting topic-route
  fan-out, and yields at message boundaries. Removed: constructor parameters
  `max_pending_callbacks` and `callback_shutdown_timeout`,
  `DeliveryStats.callback_queued`/`callback_limit` and
  `TaskStats.callback_worker`, without a public replacement: `DeliveryStats`
  describes retained iterator state only, and callback delivery retains
  nothing. Immediate iterator admission and QoS 1/2 delivery marks no longer
  create a coroutine per message. See the migration guide.
- Construct the internal decoded-frame container without frozen-dataclass
  field assignment. The decoder still hands the engine owned bytes; the
  container is never mutated or hashed, and every inbound packet paid the
  tripled construction cost.
- Hand a ready QoS 0 `publish_nowait()` to the writer before the generic
  capacity preflight, as `publish()` and `publish_many()` already did. The
  direct path validates and encodes the frame once and the writer admits its
  exact size; the preflight previously sized the same PUBLISH a second time
  whenever the writer held a frame, the steady state of a saturated producer.
  Writer refusal of a QoS 0 frame now follows its validation, so an invalid
  request raises `ProtocolError`/`PacketTooLargeError` rather than
  `FlowControlError` when the write queue is also full.
- Decode an empty MQTT 5 property table to one shared immutable `Properties`
  value instead of a fresh instance per packet. Every MQTT 5 PUBLISH and ACK
  carries the table and it is usually empty; since `Properties` became frozen
  with a read-only proxy, building it cost about 0.6 µs per inbound packet,
  which made MQTT 5 reception measurably slower than MQTT 3.1.1 on the same
  pipeline. The frozen contract is what makes the shared value safe; no
  mutable state is attached to it.
- Amortize ready QoS 0 `publish_many()` orchestration over bounded private
  prefixes. Each item still commits independently and transfers to the writer
  before the source iterator advances; pressure and QoS 1/2 use the existing
  admission path.
- Remove unused private atomic writer admission, synthetic inline-batch
  accounting and borrowed QoS 0 decoders. Active writer bounds, segmented
  ordering and owned specialized decoding remain covered by regression tests.

- Share ready QoS 0 writer handoff between unit and aggregate publication,
  registering aggregate ownership before wire without per-item receipts.
  Clean writer refusal rolls back only the tentative batch registration;
  ambiguous write exceptions keep the committed prefix and are never retried.

- Remove `ReconnectPolicy.follow_server_reference`, which retried the original
  endpoint instead of following the advertised reference. MQTT 5 redirect
  reasons are terminal. Expose nonzero broker DISCONNECT details through
  `BrokerDisconnectError` when no more specific failure is available.

- Transfer ready deliveries without timeout contexts, validate synchronous
  message callbacks before registration, and hand ready unit QoS 0 publishes
  to the existing writer without general publication effects. Byte/count bounds,
  receipt ordering, durable delivery marks and serial callbacks remain intact.
- Breaking pre-v1 native API: explicit iterator/callback delivery;
  message routes freeze permanently at the first connection attempt.
- Message and topic callbacks are synchronous-only. Async message processing
  uses `messages()`; delivery byte accounting and a whole-admission timeout
  remain independent of lifecycle notifications.
- Keep sync/async connection hooks outside their triggering protocol path.
  Network operations do not await hook completion; incoming delivery does not
  await `on_connect`. Hooks retain the latest pending lifecycle state, cancel
  obsolete active hooks on external transitions, and preserve direct self-reentry.
  Automatic retry waits for `on_disconnect` and then rechecks explicit intent.
- Progressive `publish_many()` retains a bounded receipt for the committed
  prefix; cancellation seals it without rolling back admitted publications.
- `Properties` and reconnect configuration are immutable, retry state belongs
  to each client, authentication is configured at construction, and CONNECT
  limits have one source.
- SQLite schema 5 accepts fresh/current databases only, preserving committed
  schema and data in rejected databases. Individual admission rollback and
  durable transitions remain; generic cross-backend batch atomicity is not
  promised.
- Widen the `FlowControlError` and `MessageDeliveryError` docstrings, which feed
  the error reference, to the conditions they actually cover: any refused
  immediate operation against bounded client capacity, and iterator delivery
  that fits neither its configured bounds nor its deadline.

### Removed

- Remove `SubscribeResult.from_packet()` and `UnsubscribeResult.from_packet()`,
  Stable in 1.0.0rc14, whose signatures required Internal SUBACK/UNSUBACK packet
  types. This is an incompatible pre-v1 change: use the results returned by
  `subscribe()`/`unsubscribe()` or construct them from `mid` and `reason_codes`
  (see the migration guide).

- `on_publish`; publication completion and failure use individual or aggregate
  receipts without consuming message-callback capacity.
- Async message/topic callbacks and their per-message classification/invocation
  branches; lifecycle hooks and protocol authentication remain async-capable.
- Paho façade, one-shot helpers, root `PacketType`, public extension guarantees,
  legacy private client views, SQLite migrations and historical size backfill.
- Delivery `auto`/`both`, `publish_backpressure`, `publish(nowait=...)`, batch
  `chunk_size`/`nowait`/`failure_sink`, property mutators and `set_auth_handler()`.

See the [migration guide](docs/migration.md) for the breaking changes since
`1.0.0rc14`.

## [1.0.0rc14] - 2026-09-11

### Fixed

- Keep replacement-connection callbacks alive when a callback disconnects and
  reconnects before its own worker job returns (#455). Reopening retires the old
  queued work and its reservations before admitting the new connection, without
  replacing the active worker or changing steady-state callback dispatch.

- Preserve delivery across live sync-to-async topic-callback reconfiguration
  without disabling eligible synchronous inline dispatch (#453). A captured sync
  router checks its current execution mode before invoking user callbacks. Only
  unstarted work whose route became asynchronous transfers to the bounded worker,
  retaining FIFO ahead of reentrant admissions and the callback queue bound.
  Queued work redirects within its existing worker job. User synchronous callbacks
  returning awaitables remain contract violations.

### Changed

- Receive cleartext TCP straight into the decoder's own storage on CPython selector event loops. `asyncio.BufferedProtocol.get_buffer()` returns a window carved out of `IncrementalDecoder`'s own slab, so received bytes are no longer copied through an intermediate receive buffer before reaching the parser. Storage is adaptive: it starts at 16 KiB, the receive window starts at 64 KiB and is promoted toward 256 KiB only under sustained full windows, a known large frame caps progressive growth at its exact extent without reserving the entire announced body, and an enlarged slab is retired once large frames stop arriving. TLS, WebSocket, Proactor, non-CPython runtimes and third-party event loops keep the `read()` + `feed()` path.

- **Provisional API change.** Receiving is now a transport capability rather than part of the common contract. `AsyncTransport` no longer declares `read()`; a transport offers exactly one of `PullTransport` (`read()`) or `DecoderPushTransport` (`attach_decoder()` + `receive()`), both exported from `mqttium.transport` and both runtime-checkable. On CPython selector event loops with cleartext TCP, `TcpTransport.connect()` returns a push-capable transport rather than an instance of the calling class, and that transport has no `read()` at all, so it cannot be misclassified as pull-capable. Custom transports should declare the capability they implement; the supported extension point remains the transport factory seam, not subclassing `TcpTransport`. TLS, WebSocket, Unix sockets, Proactor, non-CPython runtimes and third-party loops keep the pull capability unchanged.

- Fail MQTT 5 connection negotiation locally when the Server advertises `Maximum Packet Size` below 4 bytes. Such a limit is legal, but MQTTium cannot both respect it and guarantee the mandatory 4-byte PUBACK/PUBREC/PUBCOMP QoS responses. The client now raises `PacketTooLargeError` before entering `CONNECTED` instead of carrying connection-scoped tiny-peer branches until an acknowledgement is required. A limit of 4 remains supported.

- Stop executing MQTT 3.1 as a client protocol. `MQTTProtocolVersion.MQTTv31` remains a Stable enum member with value `3`, but selecting it now fails during configuration before runtime state is created. The dedicated MQTT 3.1 CONNECT encoder and inbound PUBLISH path are removed; MQTT 3.1.1 and MQTT 5 remain the supported protocols.

- Unify the Provisional persistence API around one complete `InflightStore`
  contract. Bounded replay, payload-free metadata paging, and conditional state
  transitions/completion are now required instead of runtime-detected optional
  capabilities. Remove `PagedInflightStore`, `BoundedInboundReplayStore`, and
  `TransitionInflightStore`, together with the eager/whole-object fallback paths.
  `MemoryInflightStore` and `SqliteInflightStore` also drop the retired helpers
  `update_out`, `out_items`, `out_pages`, `pop_in`, `update_in`, `in_items`,
  `in_pages`, and `contains_in`. Third-party stores must implement the modern
  `InflightStore` contract; see the migration and persistence guides.

- Simplify callback scheduling around an explicit callable-form contract: `def`
  callbacks are synchronous and `async def` callbacks are asynchronous. A
  synchronous callback that returns an awaitable is now reported as a callback
  `TypeError` instead of creating a hidden continuation. This removes the
  continuation parking/resume state from callback delivery. Idle callback-only
  pairs of small messages may now execute synchronously in one effect-drain turn;
  larger bursts, async callbacks, queued/reentrant delivery, and iterator/both
  delivery keep the bounded worker path. No new constructor setting is added.

- `PublishReceipt.wait()` no longer routes waiters through `asyncio.shield()`
  over one shared future. Each active waiter now parks on its own future held
  in a lazily created list, which isolates cancellation by construction instead
  of by wrapping. Observable semantics are unchanged: a publication nobody
  awaits still allocates no completion primitive, cancelling one `wait()`
  cancels only that waiter, a waiter created after another was cancelled still
  completes, and every waiter still receives the same terminal error instance.
  Settlement now releases the waiter collection, so no future is retained past
  completion or cancellation. The private `_future` field is replaced by
  `_waiters`.

## [1.0.0rc13] - 2026-09-04

### Fixed

- Avoid payload-sized temporary allocations when compacting or copying decoder storage. `feed()` now handles typed, multidimensional and strided memoryviews as wire bytes, and fragmented pull ingress shares the direct path's bounded large-frame sizing. A length announcement alone no longer reserves the complete packet.
- Reject custom transports offering neither or both receive capabilities before sending CONNECT, preserving the local error rather than reporting a misleading CONNACK timeout.

- Local store/persistence failures during ingress processing now propagate
  with their original exception instead of being converted into a
  peer-attributed `PROTOCOL_ERROR`. An already-observed terminal broker
  outcome (PUBACK / PUBCOMP success, MQTT 5 reason codes at or above `0x80`,
  negative MQTT 5 PUBREC) still settles its receipt; a failed ingress lot
  keeps only terminal publish outcomes and drops anything else it produced;
  a local-terminal failure fail-stops the client (no automatic reconnect or
  replay, explicit `connect()` refused, no new publish admission — create a
  new `AsyncClient`). A replacement client built on the same ambiguous or
  known-stale store is not automatically repaired: reconcile persistence and
  broker-session state explicitly. Direct `ProtocolEngine` consumers: `handle_raw()` may
  now raise local store exceptions that previously surfaced as
  `PROTOCOL_ERROR` effects; handle them around `handle_raw()` instead of
  matching on `"Internal handler error"`.

### Changed

- Clarify that only MQTT 3.1.1 and MQTT 5 are supported and tested. MQTT 3.1
  (`MQTTProtocolVersion.MQTTv31`) is explicitly out of the support matrix; the
  Stable enum member is retained for backwards compatibility.
- Restore the ordinary QoS 0 publication hot path, removing the generic
  prepared-publish carrier overhead while preserving validation and
  backpressure semantics.
- Reduce QoS 1/2 publication preparation overhead and remove success-ACK byte
  reclassification from ordinary writer admission by carrying ACK provenance
  internally; no Stable API or ordering/backpressure semantics changed.
- Document `InflightStore.batch()` atomicity and the `take_effects()`
  ownership-transfer boundary; third-party stores must not report backend
  failures with `MQTTError`.

## [1.0.0rc12] - 2026-09-02

### Changed

- Reuse one mutation-free QoS 1/2 publication preparation between synchronous
  writer-capacity preflight and protocol admission. Resident-writer
  `publish_nowait()` and `publish(..., nowait=True)` calls no longer size the
  topic or encode MQTT 5 properties twice; packet identifiers, receipts,
  rollback, wire ordering, and queue bounds are unchanged.
- Give fixed success PUBACK, PUBREC, and PUBCOMP frames one bounded eager-write
  permit independent from application data. A synchronous `on_message` reply
  can therefore reach the transport in the callback turn, while ACK and data
  bursts remain limited to one eager write of each kind per event-loop turn.

### Fixed

- Keep inline message delivery stable when a synchronous `on_message` callback
  publishes reentrantly. The nested publication may append SEND effects to the
  active effect deque; those effects now remain ordered behind the message
  prefix instead of invalidating its iterator and failing the connection.

## [1.0.0rc11] - 2026-08-30

### Added

- Add Stable `AsyncClient.message_callback_add` / `message_callback_remove` for
  topic-filtered inbound callbacks. Matching filters run instead of `on_message`,
  in registration order, using the existing `TopicMatcher`. The matcher exists
  only while filters are registered; otherwise inbound delivery reads the direct
  installed `on_message` pointer with no topic-routing branch. Protocol engine
  and the Paho façade remain independent: the façade keeps its own matcher and
  VERSION2 callback wrapping.

### Changed

- Stabilize the manual ARM64 network release gate by fixing the measured process
  address layout, using six-cycle same-code controls, and checking historical
  host load only before the first block. Later blocks retain instantaneous CPU,
  temperature, and governor checks without waiting for their own one-minute load
  average to decay.
- Correct the Paho compatibility design notes to state the normative MQTT 5
  Receive Maximum behavior for QoS 2: successful PUBREC keeps the sender's
  quota slot until PUBCOMP, failed PUBREC releases it, and PUBREL does not
  acquire a slot.
- Keep the Paho compatibility façade callback-only for inbound delivery and
  install its message dispatcher and topic matcher only while `on_message` or a
  filtered callback is registered. Idle façade clients therefore allocate no
  inbound wrapper and do not accumulate messages in an unused iterator queue.

### Fixed

- Enforce the MQTT 5 Receive Maximum, Maximum Packet Size, and Topic Alias
  Maximum values actually advertised in CONNECT when explicit
  `connect_properties` override their dedicated constructor settings.
- Invoke idle synchronous `on_publish` and eligible `on_message` callbacks in
  the reader/effect-drain turn after receipt or delivery settlement. Async
  callbacks, callback bursts, reentrant delivery, and occupied/full callback
  queues retain the bounded callback-worker path and its existing backpressure.
- Reuse an MQTT 5 broker-assigned Client Identifier when reconnecting the same
  durable Session, and fail before CONNECT when persisted resumable QoS state
  has no stable ClientID after a process restart.
- Preserve malformed-packet and packet-too-large classifications across the
  protocol engine/runtime boundary so MQTT 5 fatal DISCONNECT responses use the
  normative reason code instead of falling back to generic Protocol Error.
- Reject MQTT 5 PUBLISH and Will payloads that are not well-formed UTF-8 when
  their Payload Format Indicator is 1. QoS 1/2 validation happens before
  admission or persistence; binary payloads remain valid when the indicator is
  absent or zero.

## [1.0.0rc10] - 2026-08-26

### Removed

- `IncrementalDecoder.process_packets_bounded` (Provisional). The client's
  ingress loops carry their own count/byte bounds and the auto-acknowledgement
  handoff boundary, so the method had no caller left. Use `next_packet()` in a
  bounded loop, exactly as the client does.

### Added

- Add the V3 pressure/interleaving runtime fuzz target: transport
  `write_nowait`/`write_many` capability composition with deterministic eager
  refusal, one-turn producer bursts reaching 4- and 16-frame writer residency, tiny /
  batching-scale / segmented payload classes, a seeded 0/1/2/4-turn settlement
  budget, separate pressure overlaps with reader teardown, reconnect, callback,
  and EffectPump ownership, and coverage-gated campaigns with eight
  mutation-qualified oracles. Parked application
  publishers are now observed in the parked state during execution and every
  exit (acknowledgement, cancellation, terminal teardown, reconnect ownership
  transition) is qualified.
- Raise the PR-gate stateful fuzz budget to 6 seeds × 200 steps (~4 s); the
  previous 2 × 50 budget provably could not reach the replay-parked
  settlement defect fixed earlier at seed 1, step 188.
- Complete stateful outbound MQTT 5 Topic Alias support for explicit
  application mappings, including empty Topic Name reuse, replacement,
  connection-scoped reset, and canonical-topic persistence/replay for QoS 1/2.
- Add the Stable `auth_timeout` constructor setting for bounding each enhanced
  authentication handler invocation.
- Extend deterministic fuzzing across enhanced AUTH, outbound Topic Alias
  state, and payload-free replay interleavings with Memory/SQLite equivalence.
- Add a deterministic `AsyncClient` runtime schedule fuzzer with test-only
  writer/callback gates, exact owner oracles, replayable JSON failure artifacts,
  and qualification against four mechanically injected concurrency bugs.
- Extend the runtime target with a state-aware step grammar for automatic
  reconnect, callback/lifecycle, and EffectPump failure windows; whole-schedule
  liveness and task/loop-error oracles; campaign diversity/coverage reporting;
  and two interleaving-dependent mutations.
- Install the qualified V1 runtime schedule fuzzer as a non-required ARM64
  nightly with monotonic 50,000-seed rotation, recorded shards, compact coverage
  and performance manifests, and 30-day failure-artifact retention.
- Add a separate V2 runtime-composition target that overlaps at most two
  callback, writer, EffectPump, reconnect, or reader-teardown ownership windows,
  measures pair and release-order coverage, and qualifies four
  composition-dependent behavioral mutations without changing V1.

### Fixed

- Remove a replay-parked outbound QoS 1/2 queue entry when the broker settles
  its exchange before a send-quota slot frees up. The stale entry made the
  next queue drain resurrect the completed durable record and retransmit a
  settled publication. Found by the stateful invariant fuzzer (seed 1).
- Let an explicit callback `connect()` replace a connection whose transport is
  already closing under keepalive ownership but whose reader has not yet
  retired the engine's connected state.
- Stop and clear the connection-scoped keepalive task when broker EOF or a
  reader-side failure ends the connection, preventing a terminal task leak or
  an unowned old task after reconnect replaces its reference.
- Avoid a keepalive/reader teardown ownership cycle when MQTT 5 Maximum Packet
  Size makes PINGREQ impossible by letting the keepalive close only its
  transport and leaving connection-visible teardown to the reader.
- Let an explicit `connect()` already waiting behind an automatic reconnect
  factory replace the automatically established generation, including any
  successor reconnect task created while the old reader is joined.
- Reject client-initiated re-authentication when no runtime authentication
  handler can service the broker's response, instead of enabling an exchange
  that could not be completed.
- Wake writer admission waiters and invalidate the dead writer generation when
  a transport write fails, including a reader blocked while sending an ACK.
- Settle effects collected while a deferred-effect failure is closing its
  connection, so later drains cannot wait on abandoned work.
- Keep the callback worker alive when user callbacks raise `CancelledError`,
  and allow lifecycle callbacks to disconnect or reconnect without self-join,
  lifecycle-lock, or stale automatic-reconnect races.
- Revalidate payload-free inbound metadata before each replay emission and
  discard replay cursors on transport close, preventing completed or already
  delivered records from leaking out of stale replay pages.
- Strip connection-scoped Topic Alias properties and retained alias frames from
  QoS 1/2 replay, so a resumed session is independent of the new broker's Topic
  Alias Maximum while retaining the canonical durable topic.
- Hydrate built-in inbound replay at effect-batch boundaries, preserving stale
  replay protection without a metadata lookup for every redelivered message.

### Changed

- Let V1/V2/V3 runtime-fuzzer campaigns configure their wall-clock schedule
  watchdog and connection timeout. Strict CI defaults remain unchanged, while
  low-priority campaigns on shared runners can avoid classifying OS
  descheduling as MQTTium liveness failures.
- Screen open-loop loop-lag confirmation candidates with relative and additive
  confidence bounds, so sub-millisecond point-ratio noise cannot exhaust the
  bounded confirmation budget, and allow the superseded overflow result to be
  reevaluated reproducibly from its retained ABBA pairs without overwriting the
  original artifact. Expected local release-gate failures now exit with concise
  log and manifest paths instead of a Python traceback.
- Keep unsupported inbound AUTH handling and its protocol DISCONNECT in the
  protocol engine; the asyncio runtime no longer carries a second DISCONNECT
  construction path.
- Strengthen soak quiescence checks to include packet identifiers, replay and
  inbound bytes, all pump/delivery waiters, and every receipt class.

### Documentation

- Record lifecycle-generation invariants and the exact correctness, bounded
  replay, and metadata-transition capabilities of legacy and built-in stores.
- Record the reproduction, standards/specification review, and disposition of
  the five pre-refactor fuzz and concurrency draft PRs.
- Record paired Memory/SQLite inbound replay timings and allocation evidence for
  the effect-batch hydration decision.

## [1.0.0rc9] - 2026-08-23

### Fixed

- Wait for automatic reconnect to leave its stability window before the soak
  harness samples task counts, avoiding schedule-dependent false leak reports.
- Accept MQTT 5 Session Present when the same client instance knowingly resumes
  a durable session whose local QoS exchange state is empty, while still
  rejecting the value for a fresh client with no session evidence.
- Reject corrupted SQLite rows whose storage classes or scalar values do not
  match MQTTium's durable schema instead of coercing them into different MQTT
  topics, payloads, flags, or sizes during session replay.
- Cancel deferred effect work before awaiting reader teardown so cancelling
  `connect()` during AUTH does not wait for the AUTH callback timeout.
- Treat an AUTH callback that cancels itself as a callback failure while
  preserving true task cancellation, so teardown and reconnect still run.
- Settle remaining same-connection deferred effects after the first effect
  failure so a later `drain()` cannot wait indefinitely on abandoned work.
- Preserve an immediate writer failure while sending CONNECT, even if closing
  the transport also fails, instead of reporting a later CONNACK timeout.
- Preserve an active `messages()` iterator across automatic reconnects, while
  binding iterators to explicit connection generations so an old iterator
  cannot consume messages from a later explicit connection.
- Route writer-close and deferred-effect failures through one reader-owned
  connection teardown path, preserving the original error for active callers
  and disconnect/reconnect observability without poisoning later operations.
- Treat an empty WebSocket binary message as valid data rather than transport
  EOF.
- Validate required SQLite tables and columns even when `user_version` already
  names the current schema.
- Release connection-scoped SUBSCRIBE and UNSUBSCRIBE packet identifiers on
  broker and protocol terminal transitions.
- Snapshot `MemoryInflightStore` iterator membership so deleting records during
  replay cannot raise `RuntimeError: dictionary changed size during iteration`.

### Changed

- Reduce high-rate QoS 0 subscriber overhead by decoding eligible MQTT 3.1.1 and MQTT 5 callback deliveries directly from the bounded ingress buffer into owned `Message` values. Stateful MQTT 5 Topic Alias traffic and all mixed, QoS 1/2, control, error, and backpressure paths retain the historical protocol-engine path.
- Reframe the project documentation around the native `AsyncClient` for
  production asyncio services, gateways, and IoT systems. The Paho VERSION2
  compatibility façade remains tested and Provisional as a migration aid, but
  is no longer presented as a co-equal product surface.
- Rationalize the test and GitHub Actions architecture, including
  branch-inclusive coverage, mandatory broker integration, deterministic fuzz
  coverage, consolidated release validation, and explicit self-hosted runner
  trust boundaries.
- Publish the existing branch-inclusive coverage report to Codecov using OIDC.
  Codecov is an informational, base-relative review aid because its treatment
  of partially covered branch lines differs from coverage.py; the repository's
  local branch-inclusive 89% coverage gate remains authoritative.

### Documentation

- Complete the generated Stable API contracts for batch and non-waiting
  publication, message-stream generations, and manual acknowledgement, and
  record reader-owned connection teardown and persistence iterator snapshots.
- Correct the Provisional Paho compatibility matrix: its synchronous façade
  does not expose TLS configuration; use the native `AsyncClient` TLS surface.
- Define the persistence and transport exception boundaries without wrapping
  Python system exceptions in an artificial MQTT-specific hierarchy.
- Display the MQTTium logo prominently on the documentation home page.
- Document the test taxonomy, local release-equivalent commands, reliability
  rules, and the distinction between coverage.py and Codecov percentages.
- Add a versioned MkDocs Material / Read the Docs site, exhaustive Stable API
  reference, user-oriented guides, curated historical-evidence index, project
  support policy, and a single canonical `AGENTS.md` repository guide.
- Reconcile the active scheduler experiment statuses with their accepted,
  eligible-runner evidence and merge decisions while preserving dated report
  bodies unchanged.
- Generate canonical and AI-facing documentation links from the active Read the
  Docs build URL so `latest`, stable releases, and pull-request previews remain
  self-contained, and render the Material navigation cues on the documentation
  home page. Keep the installable documentation extra on the same bounded tool
  major versions used by hosted builds.
- Refresh the README, package metadata, community templates, and repository
  discovery metadata for the stable launch. Public comparative benchmark
  claims are deferred to the independent cross-client benchmark repository.

## [1.0.0rc8] - 2026-08-20

### Fixed

- `max_outbound_messages` now counts writer-resident admitted frames, including
  the writer's active batch, rather than only `queue.qsize()`. Extracting a
  batch no longer opens a window that could admit more resident frames than
  configured. `WriterStats.queued_messages` is still the live queue size.
- Fix the rc7 burst-latency regression for ordinary awaited QoS 1/2 publishing
  with a bounded latency microbatch: flush the entire already-admitted,
  non-segmented writer queue only when it contains 4 to 16 frames and reaches
  48 KiB or the 16-frame cap. QoS 0, `publish_nowait()`, segmented writes, FIFO
  ordering and the normal writer fallback are unchanged.

### Changed

- Writer-capacity release wakes only as many blocked enqueue waiters as a
  successfully written batch can plausibly service instead of waking every
  waiter. Lifecycle and terminal paths still wake all, and cancellation
  forwards a consumed targeted wake so another waiter can make progress.
- Publish-admission capacity now wakes blocked publishers proportionally to
  released slots instead of using one shared wake-all event. `publish_many()`
  remains one waiter for its chunk and terminal teardown still wakes all.

### Documentation

- Add writer backpressure guidance explaining `max_outbound_bytes` as a
  burst-buffer, batching and FIFO head-of-line latency trade-off, including how
  to distinguish backlogged from clear-path latency measurements.

## [1.0.0rc7] - 2026-08-18

### Fixed

- Reject non-empty MQTT 5 `Properties` on MQTT 3.1/3.1.1 CONNECT, Will,
  PUBLISH, SUBSCRIBE and UNSUBSCRIBE encodings instead of silently dropping
  fields that cannot exist on the selected wire protocol. Empty `Properties()`
  remains wire-equivalent to no properties.
- Purge flow-blocked retransmissions from the outbound queue when a CONNACK
  reports Session Present 0. `replay_session()` can leave WAIT_\* records in
  the queue when the broker's Receive Maximum window cannot admit them; after
  the server-side session expired, a stale entry made `drain()` re-materialise
  an already-failed record, double-release its byte reservation (an internal
  `AssertionError` surfaced as a protocol error) and abort the fresh
  connection. Every publication is now failed exactly once with
  `SessionDiscardedError` and the reconnect proceeds.
- Ignore packets still buffered by the transport after the engine reached a
  terminal state. A trailing packet after a broker DISCONNECT or refused
  CONNACK used to surface as a `PROTOCOL_ERROR` that replaced the real
  disconnect reason in `Client.disconnect_reason`.
- Reject `begin_connect()` while the engine is DISCONNECTING (the final
  DISCONNECT is still draining to the transport) instead of silently flipping
  the state machine to CONNECTING under a closing connection.
- Answer a PUBREC carrying a Reason Code of 0x80 or greater by ending the QoS 2
  exchange on every store, as MQTT 5 §4.3.3 requires. The check previously sat
  inside the conditional-transition branch, so a third-party `InflightStore`
  without the `TransitionInflightStore` extension reached the "no such record"
  test first and answered an unknown packet identifier with an orphan
  PUBREL 0x92. The shipped memory and SQLite stores were never affected.

### Removed

- `ClientStats.protocol` and the `ProtocolStats` type (Provisional). The
  aggregate was documented as retained for pre-stable compatibility and every
  one of its nine fields duplicated a value already present in
  `ClientStats.outbound` / `ClientStats.inbound`. Read those instead — the
  mapping is one-to-one, e.g. `stats().protocol.flow_inflight` becomes
  `stats().outbound.flow_inflight`, and `stats().protocol.inbound_inflight`
  becomes `stats().inbound.inflight`.
- `IncrementalDecoder.process_packets` (Provisional). It had no caller;
  `process_packets_bounded` is the count- and byte-bounded form the client uses.

### Changed

- `AsyncClient.messages()` returns the delivery iterator directly instead of
  being an async generator that re-yields from it, removing one generator
  resume/suspend per delivered message. `async for client.messages()` and
  `anext(client.messages())` are unaffected; only
  `inspect.isasyncgenfunction(AsyncClient.messages)` changes from `True` to
  `False`.

## [1.0.0rc6] - 2026-08-16

### Fixed

- Enforce MQTT 5 enhanced-authentication phase sequencing: require Authentication
  Method where mandated, reject AUTH Success during initial CONNECT authentication,
  and accept Server AUTH Success/Continue while CONNECTED only during an active
  client re-authentication exchange.
- Reject unsolicited CONNACK Response Information unless the CONNECT wire snapshot
  requested it.
- Allow graceful `disconnect()` while CONNECT is in flight without turning an
  intentional shutdown into a Will-triggering transport abort.
- Reject MQTT 5 `Session Present=1` when the client retains no MQTT Client Session
  State, using hydrated O(1) state rather than a second persistence scan.
- Reject the Client-only `Disconnect with Will Message` reason when it is received
  from a Server.
- Preserve manual QoS 1 PUBACK wire order when application acknowledgements arrive
  out of order, including recovered durable state across reconnect.

### Changed

- Outbound writes no longer always cost an event-loop turn. When the writer
  queue is empty, no write is in flight and no producer is waiting for queue
  space, `WritePump` buffers a non-segmented frame straight through the
  transport, instead of waking the writer task to do it. Measured by counting
  loop iterations (not timings): 1 turn between `publish_nowait()` and the
  transport write, in 50 of 50 publishes, becomes 0. The same turn was paid by
  every automatic PUBACK. Wire order and the one-write-in-flight rule are
  unchanged; segmented `(header, payload)` frames are never written this way.
  Validated on a preflight-eligible host against a live broker: median callback
  p50 latency improves by 16.7% to 27.8% across four load points (2 500, 4 000,
  4 500 and 7 500 msgs/s) with every pair favouring the change, while the
  completed rate is unchanged or slightly higher. Certified on MQTT 3.1.1 with
  an outbound window of 64, and independently on MQTT 5 with a window of 20
  (+26.6 % and +25.6 %). See
  `docs/reports/NATIVE-WRITER-HOP-2026-08-16.md`.
- `mqttium.compat.paho`: QoS 1/2 `publish()` no longer blocks the calling thread
  until the network loop has allocated a packet identifier. All QoS levels now
  return as soon as the request is accepted, matching Paho's shape. Measured with
  `benchmarks/compat_qosn_submit_ab.py` on a preflight-eligible host, the
  single-producer mean drain batch rose from 1.00 to 224.88 and the coalesced
  path went from 0.69x to 2.67x the one-callback-per-message handoff it is meant
  to beat. This is a submit-rate benchmark with no broker I/O.
- `mqttium.compat.paho`: `MQTTMessageInfo.mid` for QoS 1/2 is now a façade
  correlation identifier wrapping over `1..65535`, not the wire packet
  identifier. `on_publish` reports the same value `publish()` returned. Packet
  identifiers remain owned by the network loop (`docs/paho-compatibility.md` §8).
- `mqttium.compat.paho`: an admission refusal that happens after `publish()`
  returned is reported as `rc = MQTT_ERR_QUEUE_SIZE` on the returned handle
  rather than synchronously. `wait_for_publish()` and `is_published()` re-check
  `rc` once admission has settled, so a refused publication cannot report
  success. Cross-thread ingress saturation is still refused synchronously with
  `mid = None`. Because a producer can now outrun the loop, `MQTT_ERR_QUEUE_SIZE`
  is reachable for QoS 1/2 under sustained overload; producers must shed.
- `mqttium.compat.paho`: QoS 0 is committed through the same writer-direct path
  the native client uses, removing 2 engine effects and 2 effect-pump round
  trips per message (exact counts), with the effect path kept as the fallback.
  Ordering across QoS levels is unchanged.

### Added

- `ClientStats.writer` gains `eager_writes` and `eager_bytes`: how many frames
  bypassed the writer-task wakeup, and how many bytes they carried.
- `StreamTransport.write_nowait(data) -> bool` (TCP and Unix): buffer one frame
  without awaiting, declining when a drain is due. It is deliberately **not** on
  the `AsyncTransport` protocol — a transport may offer it, and one whose write
  is more than a buffer append must not, so `WebSocketTransport` does not.
- `mqttium.compat.paho.Client(max_outbound_inflight=...)`: cap unfinished QoS 1/2
  publications below the broker's Receive Maximum. Attach-time only, so it can no
  longer be reached only by rebuilding the inner `AsyncClient`.

### Removed

- `mqttium.compat.paho._PUBLISH_HANDOFF_TIMEOUT` (internal): `publish()` no
  longer waits for loop-side admission, so there is nothing to time out.

## [1.0.0rc5] - 2026-08-16

### Changed

- Transfer one eligible small inbound MESSAGE directly to the bounded
  callback/iterator delivery queues, avoiding an EffectPump task wake-up while
  retaining the existing capacity, persistence-mark and callback-isolation
  guards.
- Admit native QoS 0 `on_publish` callbacks directly to the bounded callback
  worker after atomic writer admission, avoiding the intermediate effect-task
  wake-up when callback capacity is immediately available. Full callback queues
  retain the existing ordered backpressure path, including atomic batch
  fallback.
- Admit QoS 1/2 `on_publish` callbacks directly to the bounded callback worker
  when capacity is immediately available, settling the receipt without an
  intermediate effect-task wake-up. Callback execution remains isolated, and
  a full callback queue retains the existing ordered backpressure path.
- Clarify that native QoS 0 receipts and `on_publish` callbacks mark writer
  admission rather than socket drain or broker receipt, including how to size
  the writer byte budget and handle immediate backpressure.
- Extend the independent paced open-loop benchmark with fixed absolute rates,
  outbound-window sweeps and automatic same-tree A/A control validation while
  preserving the existing calibrated-fraction release mode; correlate callback
  completions in FIFO order so reused MQTT packet identifiers remain measurable.

- Skip empty durable inbound-store metadata probes on the automatic QoS 1 steady-state path while retaining collision checks as soon as persisted inbound state exists.
- Reuse MQTT 5 property-table bytes already encoded during immediate QoS 1/2 admission; queued publications continue to encode their current mutable properties at launch.
- Reuse validated Topic Name bytes on immediate QoS 1/2 launch only when flow capacity is available, avoiding eager bytes that would be discarded by a saturated connected queue.
- Carry the exact wire size of fresh decoded MQTT 5 properties as ephemeral effect metadata so small and accounted delivery avoid re-encoding without storing stale size state on mutable `Properties` or in persistence.
- Decode inbound MQTT 5 QoS 0 directly into the delivered `Message`, preserve the decoded-property-size handoff, and skip Topic Alias resolution only for non-empty alias-free Topic Names; QoS 1/2 retain the generic field decoder.

## [1.0.0rc4] - 2026-08-13

### Changed

- Rationalize the protocol engine internals without behaviour change: in-flight
  SUBSCRIBE/UNSUBSCRIBE requests are tracked in one structure instead of a set
  kept in sync with a dict, the two `queue_subscribe`/`queue_unsubscribe`
  allocation/rollback paths share one helper, `InboundSession.on_pubrel` runs
  one state machine over both store shapes instead of two parallel copies, the
  outbound flow window is restarted from CONNACK in one place, and the
  unreachable broker-PINGREQ handler (already refused by the per-state packet
  gate) is removed.
- Validate offline-queued publications once per CONNACK instead of twice on the
  resumed-session branch: `replay_session` already checks every record against
  the new negotiation before retransmitting or re-queueing it, so the second
  full-queue pass — which re-encoded each message's MQTT 5 property table — is
  gone. Resuming a session with 10,000 queued QoS 1 publications handles the
  CONNACK about one third faster; failure effects and their ordering are
  unchanged.

## [1.0.0rc3] - 2026-08-13

- Replace generic packet encode/decode dispatch with direct MQTT 3.1.1 and
  MQTT 5 primitives across acknowledgements, PUBLISH, CONNECT/CONNACK,
  subscriptions and control packets. Protocol sessions bind their hot PUBLISH
  and acknowledgement paths once, avoiding per-packet version branches,
  generic helper frames and transient packet dataclasses while the Provisional
  packet views remain available as thin factories.

- Batch consecutive small non-persisted MESSAGE effects (QoS 0 and fresh automatic QoS 1) directly during the inline effect drain, and skip the absent-row delivery mark for automatic QoS 1 while retaining marks for persisted replay/manual/QoS 2 records.

- Hold the inbound Receive Maximum slot for an automatic QoS 1 PUBACK until
  the effect batch is handed off, so pipelined PUBLISH packets are admitted by
  the ordinary acquire path instead of a second decode that reconstructed the
  count from SEND bytes.

- Fast-path common success/no-properties PUBREC, PUBREL and PUBCOMP frames without transient packet objects while retaining full MQTT 5 property/RPI validation for longer acknowledgement forms.

- Avoid transient `PublishPacket` allocation when launching or re-encoding stored QoS 1/2 outbound messages; call the shared functional PUBLISH encoder directly while preserving byte output and replay semantics.

- Optimize MQTT 3.1.1 inbound QoS 2 PUBLISH decoding by reusing the specialized QoS 1/2 field parser, avoiding a transient `PublishPacket` without changing QoS 2 state semantics.

### Fixed

- Preserve the broker's terminal CONNACK refusal error when reconnect gives up,
  so pending publish receipts and admission waiters no longer receive a generic
  `Connection closed` failure during reader teardown.
- Keep Paho `loop_stop()` scoped to the network-loop generation it observed,
  so a concurrent restart cannot have its replacement loop stopped or cleared
  by an older stop operation.
- Harden MQTT-over-WebSocket teardown and handshake handling: close the TCP
  stream before any cancellable close wait, bracket IPv6 literals in the HTTP
  `Host` header, and enforce the configured handshake timeout as one total
  deadline instead of resetting it for each received chunk.
- Correct MQTT string and PUBLISH conformance: preserve legal U+FEFF text,
  reject empty MQTT 3.1.1 inbound Topic Names at the packet boundary, surface
  PUBLISH wire-limit overflow as `PacketTooLargeError`, reject semantic Will
  fields without a Will Topic, and normalize reason-only MQTT 5 ACK properties.
- Harden the Paho VERSION2 façade: serialize `loop_start()` ownership, reject
  blocking publish waits and disconnects from the network thread, propagate
  QoS 0 admission failures through `MQTTMessageInfo`, restore Paho's
  `is_connected()` method shape and `ConnectFlags`, accept `payload=None` as a
  zero-length publish, and validate per-topic callback filters.
- Keep automatic reconnect eligible after failed transport/CONNACK attempts, so
  the configured retry policy can reach later attempts and terminal exhaustion
  settles pending receipts; carry refused CONNACK reason codes structurally
  instead of recovering them from exception text.
- Tighten low-risk lifecycle and persistence edges: remove the unused opposite-
  direction `FlowControl` argument, make delivery stream reset synchronous, pin
  SQLite's existing five-second busy timeout explicitly, close SQLite handles
  on constructor failures, reject version-current databases missing required
  tables, validate `helpers.subscribe.simple(msg_count)` as positive, and refresh
  RC2 API-stability/roadmap status.
- Local MQTT protocol failures now complete teardown even when the negotiated
  Maximum Packet Size prevents sending the normative DISCONNECT, close the
  runtime transport, and surface CONNACK validation failures to `connect()`
  instead of timing out.
- MQTT 5 client-side DISCONNECT encoding enforces direction-specific reason
  codes and rejects Server Reference; CONNECT rejects Authentication Data
  without Authentication Method.
- Request Problem Information is enforced on inbound acknowledgement and AUTH
  packets before QoS/subscription state mutates.
- Automatic reconnect stops on permanent MQTT 5 connection refusals such as
  Banned and protocol/configuration errors, while transient capacity failures
  such as Connection rate exceeded remain eligible for backoff and retry.

- Refresh the retained memory benchmark contract for the current bounded
  WebSocket coalescing path and its RC2-equivalent property-heavy allocation
  baseline.
- End asynchronous ingress batches exactly when automatic QoS 1 acknowledgements
  fill the remaining local Receive Maximum window, preventing another PUBLISH
  from being admitted before those acknowledgements reach the effect pump while
  preserving full-size batches for QoS 0 and control traffic.

## [1.0.0rc2] - 2026-08-12

### Fixed

- Inbound QoS state now rejects packet-identifier reuse across unfinished QoS 1
  and QoS 2 exchanges without overwriting durable records or leaking Receive
  Maximum/byte reservations. Automatic acknowledgements remain counted until
  their runtime handoff, including mixed QoS 1/QoS 2 batches.
- MQTT 5 request/response correlation is stricter: SUBACK and UNSUBACK must match
  the outstanding request type and result count before the MID is released;
  malformed PINGRESP packets, server DISCONNECT packets carrying forbidden
  Session Expiry changes, and successful empty-client-id CONNACK packets without
  an Assigned Client Identifier are rejected.
- MQTT 5 topic/property validation is applied before connection-scoped Topic
  Alias state can mutate. Response Topic rejects empty values and wildcards for
  both PUBLISH and Will properties, invalid Will Topics are refused, and an
  outbound empty Topic Name is not accepted without established alias state.
- Directional enhanced-authentication rules are enforced: a broker cannot send
  Re-authenticate (`0x19`), a client cannot send Success (`0x00`), unsupported
  AUTH is rejected without leaving the engine connected, and handler failures
  surface against the connection attempt that caused them.
- The broker's Maximum Packet Size is enforced on publication and control-packet
  paths, including graceful/fatal DISCONNECT, PINGREQ, manual PUBACK/PUBCOMP and
  authentication fallbacks. Manual ACK validates before durable mutation; if a
  mandatory control packet cannot fit, the transport is closed rather than
  emitting an illegal packet. An intentional `disconnect()` fallback still reports
  a clean `on_disconnect(None)`, while an AUTH rejection that cannot fit closes the
  active connection instead of leaving it open.
- Graceful and fatal shutdown preserve the single-writer invariant, bound
  terminal enqueue/drain, reject new publication while disconnecting, and leave
  transport and protocol state consistently closed even when no DISCONNECT can
  legally be encoded.
- MQTT 3.1/3.1.1 connection and PUBLISH edge cases are validated explicitly,
  including empty ClientId session rules, password-without-username in 3.1.1,
  and the MQTT 3.1 regression where payload bytes were briefly interpreted as
  MQTT 5 property length.
- `EffectPump` no longer hands a stale background exception to an unrelated
  later operation, while enhanced-auth handler failures during connection are
  still delivered to the waiting `connect()`.
- Cached MQTT 5 property encoding snapshots mutable binary values, so in-place
  `bytearray` changes cannot reuse stale encoded property bytes.
- Additional conformance checks cover Clean Start/Session Present, client-side
  Subscription Identifier direction, DISCONNECT Session Expiry, Response Topic,
  Will Topic, shared-subscription No Local, and other MQTT 5 packet-direction
  constraints found during the RC1 audit.

### Changed

- MQTT 5 inbound QoS 0/1/2 PUBLISH handling decodes directly into the existing
  delivery/QoS state machines instead of constructing a short-lived
  `PublishPacket`; protocol-specific MQTT 3.1/3.1.1 fallbacks remain covered.
- Common acknowledgement and publication hot paths avoid redundant codec work:
  success PUBACK encode/decode uses the fixed form, validated QoS 0 Topic Name
  bytes are reused, and MQTT 5 property bodies are reused across sizing and wire
  encoding with mutation-safe invalidation.
- Exact callback filters retain O(1) lookup while wildcard filters use the small
  ordered scan. Filters are matched literally, including `$share/{group}/...`,
  preserving Paho callback semantics rather than rewriting shared-subscription
  filters inside the callback matcher.
- Automatic ACK effects are produced SEND-first, queued SQLite launches use
  state-only transitions instead of rewriting payload BLOBs, segmented writes
  use the measured 128 KiB threshold, and WebSocket writes coalesce bounded MQTT
  items into fewer masked frames without changing ordering or writer limits.

### Added

- `docs/spec/` vendors numbered MQTT 3.1.1 and MQTT 5.0 conformance statements
  from reproducible OASIS archives, with provenance/regeneration tooling and
  executable checks linked from `docs/conformance.md`.

### Documentation

- The cross-client QoS 1 latency claim from the 2026-08-09 external benchmark is
  retracted in the reports index. The apparent 2.95x gap came from pacing each
  client at a fraction of its own calibrated capacity rather than comparing
  matched absolute load; the dated source report remains unchanged as a
  historical record.
- `InflightStore.update_out()` / `update_in()` document their actual mutable-state
  guarantees and the built-in stores' payload-free transition/compaction
  behavior.

## [1.0.0rc1] - 2026-08-11

### Added

- A single local release runner with `quick`, `performance`, and `rc` profiles,
  durable manifests under `/tmp`, mandatory broker integration, local quality,
  performance and resource gates, short reconnect soaks, and isolated-artifact
  transport smokes. Cross-version and independent-broker validation remains a
  final GitHub matrix; multi-hour campaigns are available separately after the
  first RC.
- An open-loop A/B harness covering calibrated 50/75/90/100% load, MQTT 3.1.1
  and 5, 64-byte and 4 KiB payloads, receipt and callback completion, ABBA
  ordering, latency, CPU, loop-lag, completeness, and EffectPump counters.
- Exact call-count/allocation profiling for the retained micro-scenario
  registry and resource-aware soak snapshots.

### Changed

- Application delivery is owned by the internal `ApplicationDelivery`
  controller. `AsyncClient` delegates iterator/callback queues, byte
  reservations, callback workers, reset/shutdown, and delivery statistics while
  preserving public signatures, defaults, ordering, backpressure, and callback
  exception isolation. Mode-specialised admission removes repeated hot-path
  branches.
- Paired network evaluation now always persists eligibility, policy, thresholds,
  status, failures, and Markdown before exiting. Advisory runs remain visible
  and non-blocking; strict runs return 1 for a measured regression and 2 for an
  invalid runner or worker sample. Subscriber timestamps are collected in a
  separate process, the observer no longer adds a second PUBACK stream, and
  every cell records calibrated and actual sample duration. A final A/A control
  exceeded the noise budget, so closed-loop network results are advisory rather
  than release gates.
- Paired micro workers use a scenario registry instead of one complex dispatch
  function. Benchmark-only dependencies are available through the `benchmark`
  extra, and accidental tracked `.patch`/`.diff` files are rejected.

### Removed

- The obsolete tracked `network-hotpaths-remaining.patch` review artefact.

## [0.2.0b4] - 2026-08-11

### Changed

- `PublishReceipt` no longer builds an `asyncio.Event` per QoS 1/2
  publication. Completion is a flag, and the shared future behind `wait()` is
  created only if something actually waits, so a publication that is never
  awaited allocates no completion primitive at all. Waiters attach through
  `asyncio.shield`, so cancelling one `wait()` cancels only that waiter and
  leaves the receipt and any other waiter intact — the isolation a per-waiter
  `Event` gave implicitly. `wait()` and `is_done()` are unchanged; the private
  `_event` field is replaced by `_future`/`_settled`.
- The Paho façade now installs its inner `on_publish` dispatcher only while
  the user has set `Client.on_publish`, instead of unconditionally at
  construction. Every façade user previously paid a callback-queue hop per
  acknowledged publication to reach a dispatcher that returned immediately,
  and could never satisfy the native client's direct QoS 0 precondition.
  `Client.on_publish` is now a property; reading and assigning it are
  unchanged, including from a non-loop thread.
- Acknowledgement frames without a reason code or properties are emitted
  directly instead of being assembled through the generic encoder, the publish
  encoder no longer re-converts a `QoS` its caller has already validated, topic
  validation no longer builds an encoded form it discards, and the MQTT UTF-8
  rules are checked with string scans rather than a loop over code points. No
  behaviour changes: the same inputs are accepted and rejected, and the only
  visible difference is that a string breaking several UTF-8 rules at once may
  now cite a different one of them.
- `FlowControlError` from the bounded writer now names the bound that refused
  and its configured value, instead of reporting only that a limit was
  reached. `max_outbound_bytes` (1 MiB) and `max_outbound_messages` (10 000)
  imply about 105 bytes per queued message, so the byte bound is the one that
  binds as payloads grow; the defaults are unchanged.
- Documentation is now split by kind and indexed by `docs/README.md`: maintained
  contracts stay directly under `docs/`, while dated measurements, audits and
  campaign records moved to `docs/reports/`. Entries published before this
  reorganisation refer to those reports by their former top-level `docs/` path.

## [0.2.0b3] - 2026-08-09

### Added

- The release workflow now builds wheel and sdist once, smoke-tests those exact
  artifacts across Python 3.11–3.14 plus TCP, TLS, WebSocket, Unix, SQLite,
  Paho migration and clean shutdown, then publishes the same files.
- Installed-distribution smoke coverage now exercises MQTT 3.1.1 and MQTT 5
  over WebSocket and Unix transports, the documented Paho VERSION2 migration
  subset, cancellation, and clean process shutdown. Stable exports and the
  `AsyncClient` constructor/method signatures are locked by regression tests.
- `max_pending_inbound_bytes` now bounds persisted inbound QoS 2 and
  manually-acknowledged QoS 1 application data at 64 MiB by default. Runtime
  statistics expose current, high-water and configured byte values, and SQLite
  schema 4 preserves exact accounting across restarts.

### Fixed

- Packets already in flight while a graceful disconnect is underway no longer
  produce a spurious `ProtocolError`; terminal disconnect handling remains
  authoritative.
- MQTT 5 property encoding now rejects out-of-range Variable Byte Integers and
  oversized binary values with the public `ProtocolError` contract instead of
  leaking low-level `ValueError` exceptions.

## [0.2.0b2] - 2026-08-07

### Changed

- Native QoS 0 publishing now prepares MQTT 3.1.1 and MQTT 5 PUBLISH frames
  once and admits safe single or batched writes directly into the bounded writer.
  Callback and effect-ordering cases keep the established protocol-engine path.
- WebSocket client masking now uses lazy byte-translation tables instead of a
  Python loop per payload byte, while retaining a fresh RFC 6455 mask per frame.

## [0.2.0b1] - 2026-08-06

### Added

- The supported native entry points now expose every type needed by public
  `AsyncClient` signatures: messages, MQTT 5 properties, connection packets,
  subscribe options, negotiated settings, reconnect policy and configuration
  literals. The root package also exposes the operational exception hierarchy
  and `ConnectionState`. `docs/api-stability.md` classifies Stable, Provisional
  and Internal surfaces independently of Python importability or `__all__`.

### Changed

- Inbound delivery byte accounting is now kept outside public `Message`
  instances. One consumer carries the byte count directly; simultaneous
  callback and iterator delivery share a compact two-reference reservation.
  This removes private mutable state from the frozen model, makes each
  `Message` 16 bytes smaller and preserves exact backpressure and queue bounds.

### Fixed

- The Paho compatibility façade now hard-bounds its cross-thread publish
  handoff by request count and logical bytes. Saturation returns
  `MQTT_ERR_QUEUE_SIZE`; reservations are released on admission, cancellation,
  scheduling failure and shutdown, so publisher threads cannot bypass the
  native client's memory guarantees with an unbounded ingress queue.

## [0.1.0a4] - 2026-08-06

### Added

- `TransitionInflightStore`, an optional store extension for atomic, conditional
  and payload-free record transitions (`complete_out`, `transition_out`,
  `contains_in`, `in_meta`, `mark_in_delivered`, `transition_in`, `complete_in`,
  `in_index_pages`, `set_out_logical_size`). `MemoryInflightStore` and
  `SqliteInflightStore` implement it; a store that does not keeps working
  through the existing whole-object path. Acknowledgement handling, the inbound
  duplicate check and delivery marking no longer read a payload back, so a
  PUBACK for a multi-megabyte publication settles on metadata alone.
- Durable schema versioning through `PRAGMA user_version`
  (`SQLITE_SCHEMA_VERSION`). Schema 2 adds a persisted `outbound.logical_size`
  and declares `payload` last, so metadata reads never traverse BLOB overflow
  pages. Databases written by schema 1 are rebuilt in a single transaction on
  open — an interrupted migration reopens as schema 1 rather than as half of
  two — and a database written by a newer MQTTium is refused instead of
  reinterpreted.
- `benchmarks/persistence_index_ab.py`, a rotated A/B of the durable `seq`
  indices over a realistic mixed profile (batched acknowledgement lots,
  reconnect replay, event-loop lag percentiles).
- Decision counters on the two runtime pumps, so their strategies can be
  changed against evidence rather than intuition. `WriterStats` gains `batches`,
  `batched_items`, `batched_bytes`, `segmented_writes` and
  `enqueue_suspensions`; `EffectStats` gains `batches`, `multi_effect_batches`,
  `reordered_batches`, `inline_effects` and `apply_suspensions`.
- `AsyncTransport.stats()`, an optional method a transport may implement to
  report its own buffer occupancy. A transport that does not is reported
  through `TransportStats.unavailable()` instead of being probed attribute by
  attribute from the client.
- `benchmarks/qos1_frame_policy.py` and `docs/QOS1-FRAME-POLICY.md`, retaining
  the allocation/replay A/B that selected the outbound PUBLISH frame policy.
- Seven isolated memory scenarios for the audit's remaining risk paths, with
  exact workload assertions and versioned `tracemalloc` peak thresholds.

### Changed

- Consecutive small QoS 0 `MESSAGE` effects can now be transferred to the bounded iterator/callback queues in one `EffectPump` pass. Single messages, acknowledged QoS, exact byte accounting and full destinations retain the established path; callback execution remains isolated.
- Inbound MQTT 3.1.1 QoS 1 PUBLISH packets now decode their delivery fields directly before entering the shared acknowledgement state machine, avoiding a short-lived intermediate `PublishPacket`; MQTT 5 and QoS 2 retain the generic decoder.
- Inbound MQTT 3.1.1 QoS 0 PUBLISH packets now decode directly into the delivered `Message`, avoiding a short-lived intermediate `PublishPacket`; MQTT 5 and acknowledged QoS paths keep the generic decoder.
- `publish_nowait()` and `publish_many_nowait()` now compute the exact MQTT wire size for bounded-writer admission instead of encoding a disposable preview frame. QoS 1/2 now encode only the real publication after packet-ID allocation.
- QoS 1 and pre-PUBREC QoS 2 records no longer retain contiguous encoded
  PUBLISH frames after the initial SEND; those frames duplicated the payload
  and replay already re-encoded them. Segmented `(header, payload)` items remain
  cached because they share the payload, and replay sets DUP by replacing only
  the small header before reusing the tuple on later reconnects.
- Outbound QoS 2 records are fully compacted after PUBREC: topic, payload and
  PUBLISH properties are removed atomically while the original logical size is
  retained until PUBCOMP releases admission accounting. SQLite schema 3 also
  compacts pre-existing WAIT_PUBCOMP rows during migration.

- Inbound restart redelivery is now incremental and backpressured. Replay
  restores the Receive Maximum window from a payload-free index, then emits
  bounded batches driven by an internal `CONTINUE_INBOUND_REPLAY` effect, so
  delivery backpressure applies *between* batches. Peak allocation during a
  4,000 x 1 KiB session replay dropped from 5.9 MiB to 0.76 MiB. Stores without
  the paging and metadata extensions keep the previous eager behaviour.
- `SqliteInflightStore.batch()` is lazy: `BEGIN IMMEDIATE` is deferred to the
  first mutation, so a read-only ingress lot takes no write lock and pays no
  commit.
- `ClientStats` gains directional `outbound` and `inbound` snapshots,
  each produced by the session that owns the state. The pre-stable `protocol`
  field remains as a deprecated aggregate built from those snapshots so existing
  diagnostic consumers keep working. `AsyncClient.stats()` now only assembles
  owner-produced sections instead of reaching through private session or
  transport attributes.
- `EffectPump` partitions a multi-effect batch SEND-first in a single pass, and
  leaves the list alone when it was already ordered. The two-generator form it
  replaces walked the batch twice and always rebuilt the list. This is what pays
  for the new counters: a batch of eight effects is ~11% faster than before, and
  a QoS 0 publish — which emits SEND plus PUBLISH_COMPLETE, so it takes this
  path — is ~4-5% faster end to end.
- Ordered pagination no longer re-issues `WHERE seq>? ORDER BY seq LIMIT ?` per
  page, which re-scanned and re-sorted the table each time and made a full
  replay quadratic. One sorted metadata pass produces the ordered identifiers,
  then each page is read back by primary key. On 10,000 x 4 KiB records this is
  faster than the indexed page-per-query form while adding nothing to every
  publish: no `seq` index is created, and any left by an earlier build is
  dropped on open. `SqliteInflightStore` pages now match `MemoryInflightStore`
  exactly when records are deleted mid-iteration — the page comes back shorter,
  with insertion order preserved and no duplicate or resurrected record.

### Removed

- `InflightStore.pop_out()`. The library never called it — `get_out()` plus
  `delete_out()` cover every path — so it was surface a third-party store had
  to implement for nothing. `pop_in()` stays; the inbound acknowledgement
  fallback still uses it.
- The `outbound.extra` column, written on every insert and never read.
- The base64-text payload reader. Payloads are always stored as BLOBs, so the
  fallback only existed for a storage format no writer produces.

### Fixed

- MQTT 5 PUBLISH packets without properties decode to an empty `Properties`
  rather than `None`, so the small-message delivery fast path tested identity
  and pushed every property-less v5 message into exact byte accounting.

## [0.1.0a3] - 2026-08-05

### Added

- `AsyncClient.stats()` and immutable `ClientStats` snapshots covering protocol
  admission, effect and writer queues, decoder and transport buffers, delivery
  budgets, receipts, task state and lifetime high-water marks. Statistics are
  maintained without logging or background sampling.
- `max_ingress_batch_bytes` on `AsyncClient`. The reader now drains packets in
  batches bounded by both 256 packets and a byte target, while still allowing
  one individually oversized packet to make progress.
- A reconnect/backpressure soak harness plus pull-request Linux checks and
  manually triggered Linux, macOS, EMQX and HiveMQ campaigns with retained JSON
  measurements.
- A documented public API candidate and stable-release acceptance policy.
- `AsyncClient.publish_nowait()`, a synchronous, non-suspending publication
  method for producers already executing on the client's event loop. It performs
  immediate engine and writer-capacity checks, returns the normal
  `PublishReceipt`, and coalesces asynchronous effect completion without
  creating a publication coroutine.
- `ProtocolEngine.reconfigure()`, the validated configuration boundary used by
  runtime adapters instead of mutating the attached configuration directly.

### Fixed

- `benchmarks/paired_regression.py --scenario` is now honoured in parent mode
  instead of silently running the full scenario matrix.

### Changed

- `OutboundSession` now handles `PUBACK`, `PUBREC` and `PUBCOMP` directly, so
  the component that acquires publication budget, packet identifiers, store
  records and flow slots also releases them through terminal acknowledgement.
- The bounded transport writer has been extracted into `WritePump`, which now
  solely owns queue ordering, byte/count backpressure, batching, the writer task
  and `last_outbound`. `AsyncClient` retains transport lifecycle and writer
  failure policy, while direct-bound enqueue methods preserve the SEND hot path.
- The Paho façade now uses a narrow loop-bound `AsyncClient` adapter boundary
  rather than accessing the protocol engine, receipt registries and effect pump
  directly. Its cross-thread batching is preserved: QoS 0 uses receiptless
  batched admission, while QoS 1/2 receives the authoritative MID and registered
  receipt before releasing the calling thread.
- The native `await publish()` hot path remains inline rather than routing
  through adapter wrappers; paired measurements found the wrapper version
  2.36% slower, while the retained path is performance-neutral against `main`.

## [0.1.0a2] - 2026-08-04

### Added

- Configurable outbound admission limits on `AsyncClient`:
  `max_pending_outbound_messages`, `max_pending_outbound_bytes` and
  `publish_backpressure` (`"wait"` or `"error"`). Admission is checked before a
  packet identifier is allocated or a store record is written, so a refusal
  leaves no state behind.
- A shared inbound delivery byte budget (`max_pending_delivery_bytes`) charged
  once per message and released only when the last consumer drops it, so
  iterator and callback delivery cannot double-count the same payload.
- Bounded failure retention for `publish_many()`: `max_failure_details`
  (default 128) and `failure_sink`, plus `PublishBatchError.failure_count` and
  `PublishBatchError.failure_counts`.
- `PagedInflightStore`, an opt-in protocol extending `InflightStore` with
  `out_pages()`, `out_summary_pages()` and `in_pages()`. The engine uses it to
  hydrate a persistent session without materialising every payload at once, and
  falls back to the eager path for a store that does not implement it. Both
  shipped stores implement it.
- `EngineConfig.update()`, which validates a candidate atomically before
  changing fields and restricts derived-state changes after engine attachment.
- Removed the legacy public `EngineConfig.max_queued` field. Use
  `max_pending_outbound_messages` and `max_pending_outbound_bytes`; `None`
  disables either limit while zero rejects new QoS 1/2 publications.
- Paho façade: `max_queued_messages_set()`, `max_queued_bytes_set()` (no Paho
  equivalent) and `MQTT_ERR_QUEUE_SIZE` (15) for admission refusals.

### Changed

- **Behaviour change.** Outbound admission is bounded by default
  (`max_pending_outbound_messages=10_000`, `max_pending_outbound_bytes=64 MiB`,
  `max_pending_delivery_bytes=64 MiB`). Previously a QoS 1/2 producer could
  queue until the 65 535 packet-identifier space was exhausted. Pass `None` for
  either limit to restore unbounded queueing.
- Connection epochs are attached to every engine effect, so work in flight from
  a dead connection can no longer touch its successor.
- SQLite session hydration reads keyset-paginated pages and a payload-free
  summary projection instead of loading every row eagerly.
- WebSocket `write_many()` flushes in batches bounded by
  `max_write_batch_bytes` (1 MiB); an oversized item is written alone.
- Coalesced Paho-compatible QoS 0/1/2 cross-thread publishing onto bounded
  network-loop batches, with atomic queue-size refusal and cancellation-safe
  MID handoff semantics.
  Drains are capped at 256 requests or 1 MiB of logical topic-plus-payload bytes.
- Paho façade: `wait_for_publish()` and `is_published()` now raise on a
  non-zero return code instead of reporting a publication that never happened.

### Fixed

- `publish_many()` no longer leaks the outbound byte budget when a chunk is
  rolled back on a transactional store. `SqliteInflightStore.batch()` rolls back
  before the engine's recovery path runs, so the per-record sizes were already
  gone and the reserved bytes were never returned. Repeated failed chunks —
  from a rejected admission *or* from any mid-batch validation error — would
  eventually exhaust the 64 MiB default and refuse every QoS 1/2 publish.
- A `publish()` parked on outbound admission capacity is now failed when the
  connection is lost for good, instead of waiting forever. Capacity is only
  released by an acknowledgement, and a parked producer holds no receipt, so
  neither the receipt failure path nor the writer-capacity wake-up could reach
  it. A producer parked while a reconnect is pending still waits, as before.
- Publish/QoS completion effects are emitted before the packet identifier is
  released, and receipts are tracked FIFO per identifier, so an acknowledgement
  for a reused MID can no longer settle a stale receipt.
- Restored Paho-compatible publish throughput, which had regressed to roughly a
  third of Paho's by serialising every submission behind the network loop.

## [0.1.0a1] - 2026-08-03

### Added

- Initial async-native MQTT 3.1.1 and MQTT 5 client spin-out.
- QoS 0/1/2, reconnect, session replay and multiple transports.
- In-memory and SQLite inflight persistence.
- Aggregate `publish_many()` pipeline with bounded memory.
- Additive Paho VERSION2 compatibility façade.
- Standalone Python 3.11–3.14 CI, fuzzing and Mosquitto integration tests.
- Wheel, source-distribution and isolated-install release validation.
- PEP 561 inline typing marker.
- PyPI Trusted Publishing workflow using GitHub OIDC.

### Changed

- Replaced the original Paho-shaped topic matcher with an independent
  flat-filter implementation before publication.
- Adopted PEP 639 license metadata and explicit Apache-2.0 package files.

### Removed

- Pre-spin-out comparative analysis and generated coverage data from the
  published source tree.

[Unreleased]: https://github.com/yoch/mqttium/compare/v1.3.0...HEAD
[1.3.0]: https://github.com/yoch/mqttium/compare/v1.2.1...v1.3.0
[1.2.1]: https://github.com/yoch/mqttium/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/yoch/mqttium/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/yoch/mqttium/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/yoch/mqttium/compare/v1.0.0rc17...v1.0.0
[1.0.0rc17]: https://github.com/yoch/mqttium/compare/v1.0.0rc16...v1.0.0rc17
[1.0.0rc16]: https://github.com/yoch/mqttium/compare/v1.0.0rc15...v1.0.0rc16
[1.0.0rc15]: https://github.com/yoch/mqttium/compare/v1.0.0rc14...v1.0.0rc15
[1.0.0rc14]: https://github.com/yoch/mqttium/compare/v1.0.0rc13...v1.0.0rc14
[1.0.0rc13]: https://github.com/yoch/mqttium/compare/v1.0.0rc12...v1.0.0rc13
[1.0.0rc12]: https://github.com/yoch/mqttium/compare/v1.0.0rc11...v1.0.0rc12
[1.0.0rc11]: https://github.com/yoch/mqttium/compare/v1.0.0rc10...v1.0.0rc11
[1.0.0rc10]: https://github.com/yoch/mqttium/compare/v1.0.0rc9...v1.0.0rc10
[1.0.0rc9]: https://github.com/yoch/mqttium/compare/v1.0.0rc8...v1.0.0rc9
[1.0.0rc8]: https://github.com/yoch/mqttium/compare/v1.0.0rc7...v1.0.0rc8
[1.0.0rc7]: https://github.com/yoch/mqttium/compare/v1.0.0rc6...v1.0.0rc7
[1.0.0rc6]: https://github.com/yoch/mqttium/compare/v1.0.0rc5...v1.0.0rc6
[1.0.0rc5]: https://github.com/yoch/mqttium/compare/v1.0.0rc4...v1.0.0rc5
[1.0.0rc4]: https://github.com/yoch/mqttium/compare/v1.0.0rc3...v1.0.0rc4
[1.0.0rc3]: https://github.com/yoch/mqttium/compare/v1.0.0rc2...v1.0.0rc3
[1.0.0rc2]: https://github.com/yoch/mqttium/compare/v1.0.0rc1...v1.0.0rc2
[1.0.0rc1]: https://github.com/yoch/mqttium/compare/v0.2.0b4...v1.0.0rc1
[0.2.0b4]: https://github.com/yoch/mqttium/compare/v0.2.0b3...v0.2.0b4
[0.2.0b3]: https://github.com/yoch/mqttium/compare/v0.2.0b2...v0.2.0b3
[0.2.0b2]: https://github.com/yoch/mqttium/compare/v0.2.0b1...v0.2.0b2
[0.2.0b1]: https://github.com/yoch/mqttium/compare/v0.1.0a4...v0.2.0b1
[0.1.0a4]: https://github.com/yoch/mqttium/compare/v0.1.0a3...v0.1.0a4
[0.1.0a3]: https://github.com/yoch/mqttium/compare/v0.1.0a2...v0.1.0a3
[0.1.0a2]: https://github.com/yoch/mqttium/compare/v0.1.0a1...v0.1.0a2
[0.1.0a1]: https://github.com/yoch/mqttium/releases/tag/v0.1.0a1
