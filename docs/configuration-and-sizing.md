# Configuration and sizing

`AsyncClient` starts with bounded defaults suitable for evaluation and many
moderate workloads. Production services should choose limits from payload size,
burst rate, acknowledgement latency, reconnect duration, consumer latency, and
the process memory budget.

## Constructor reference by responsibility

### Identity, protocol, and session

| Setting | Default | Purpose |
| --- | ---: | --- |
| `client_id` | `""` | Requested client identifier; an empty value may be assigned by an MQTT 5 broker |
| `protocol` | MQTT 3.1.1 | Select MQTT 3.1.1 or MQTT 5 |
| `clean_start` | `True` | Request a new broker session rather than resuming one |
| `keepalive` | `60` | Requested keepalive interval in seconds |
| `username`, `password` | `None` | CONNECT credentials |
| `connect_properties` | `None` | MQTT 5 CONNECT properties |
| `will` | `None` | Last Will as a `PublishMessage`; its `properties` are the MQTT 5 Will Properties |
| `store` | `None` | Optional supplied memory or SQLite store |

A supplied `store` only resumes the session it holds when `clean_start=False`.
With the default `clean_start=True` the broker discards its side of the session
and the client discards the store's unfinished publications at CONNACK; the
store then only provides durability within one process lifetime. Choose the
pair deliberately: `store` + `clean_start=False` for restart recovery,
`clean_start=True` when a fresh session is intended.

### MQTT 5 options on an MQTT 3.1.1 client

`connect_properties`, `will` properties, `topic_alias_maximum` and
`auth_handler` describe MQTT 5 features. Passing any of them with the default
MQTT 3.1.1 protocol raises `ProtocolError` from the constructor: there is no
wire representation to degrade to, so the client refuses rather than ignores.
`maximum_packet_size` is protocol-agnostic; see below.

### Broker-facing protocol limits

| Setting | Default | Purpose |
| --- | ---: | --- |
| `max_inbound_inflight` | `None` (MQTT 5: `100`; MQTT 3.1.1: no limit) | Concurrent inbound QoS 1/2 exchanges accepted; advertised as Receive Maximum on MQTT 5 |
| `max_outbound_inflight` | `None` (MQTT 5: broker's Receive Maximum; MQTT 3.1.1: `20`) | Local cap on concurrent outbound QoS 1/2 exchanges |
| `maximum_packet_size` | 16 MiB | Largest inbound packet accepted by the decoder; advertised to an MQTT 5 broker. `None`: 16 MiB on MQTT 5, the protocol maximum on MQTT 3.1.1 |
| `topic_alias_maximum` | `0` | Inbound topic aliases accepted from an MQTT 5 broker |

An MQTT 3.1.1 broker is never told the client's inbound limits. The packet
limit still applies by default on both protocols, because one packet from an
untrusted or faulty broker could otherwise hold hundreds of MiB: an MQTT 3.1.1
broker that sends a packet above 16 MiB ends the connection with
`PacketTooLargeError`. Pass `maximum_packet_size=None` to accept the protocol
maximum (268,435,460-byte packets) on MQTT 3.1.1 as before, or a larger value
sized for the broker's traffic. `max_inbound_inflight` applies on MQTT 3.1.1
only when set explicitly; "no limit" there means the protocol maximum of
65,535 exchanges. MQTT 5 advertises its defaults in CONNECT and enforces them.

The outbound direction is the mirror image: an MQTT 3.1.1 broker cannot
announce its window either. Mosquitto's default is 20 QoS 1/2 messages in
flight per client, and beyond it the broker acknowledges a PUBLISH and then
drops it, so the sender sees a completed receipt for a message no subscriber
receives. MQTTium therefore keeps at most 20 outbound QoS 1/2 exchanges in
flight on MQTT 3.1.1 unless `max_outbound_inflight` says otherwise; raise it
only for a broker configured with a larger window.

`max_inbound_inflight` controls inbound work. `max_outbound_inflight` controls
outbound work. Neither changes the MQTT packet-identifier range.

Use dedicated constructor arguments for Receive Maximum, Maximum Packet Size
and Topic Alias Maximum. Supplying any of those names in `connect_properties`
raises `ProtocolError` before creating protocol state. Configuration is fixed
for the client instance.

### Outbound protocol admission

| Setting | Default | Purpose |
| --- | ---: | --- |
| `max_unacknowledged_messages` | `10_000` | Outbound QoS 1/2 publications admitted and not yet completed, including those waiting for an inflight slot |
| `max_unacknowledged_bytes` | `64 MiB` | Logical topic, payload, and property bytes of those publications |

Both bounds refuse new admissions with `FlowControlError` (or park an awaiting
`publish()` until capacity returns); they never disconnect. Like the writer,
the byte bound admits one publication larger than itself when nothing else is
unacknowledged, so a valid large message is never refused forever: an
awaiting `publish()` waits for the budget to empty, and `publish_nowait()`
raises `FlowControlError` until it has.

The message bound also sizes a pause. When a session is resumed, every
unacknowledged publication is read back and resent or re-queued in one
synchronous step, so the event loop does nothing else meanwhile. As an
indication (hosted container, not a guarantee), 10 000 records took 45 to 170
milliseconds with `SqliteInflightStore` and 17 to 52 with the memory store;
the pause grows in proportion. Lower `max_unacknowledged_messages` if a pause
of that order at reconnection matters to the application.

### Writer and inbound protocol state

| Setting | Default | Purpose |
| --- | ---: | --- |
| `max_write_queue_messages` | `10_000` | Encoded frames resident in the writer |
| `max_write_queue_bytes` | `1 MiB` | Encoded bytes resident in the writer |
| `max_inbound_inflight_bytes` | `64 MiB` | Logical bytes retained for inbound QoS 1/2 exchanges; `None` disables the bound |

The writer admits one oversized item when otherwise empty so a configured byte
limit cannot permanently block a valid large packet. No second item is admitted
until capacity returns.

The inbound bounds have a different failure mode from every outbound bound:
the client cannot refuse a PUBLISH the broker has already sent. When the
broker exceeds `max_inbound_inflight` the client sends DISCONNECT with reason
`0x93` (Receive Maximum exceeded); when a retained QoS 1/2 exchange would
exceed `max_inbound_inflight_bytes` it sends DISCONNECT with reason `0x97`
(Quota exceeded). Both end the connection and surface through
`on_disconnect`; a reconnect policy retries. No broker is ever told
`max_inbound_inflight_bytes`, and an MQTT 3.1.1 broker is not told
`max_inbound_inflight` either, so they are local safety bounds, to be sized
above what the broker may legitimately send. The 64 MiB byte default holds four
messages of the default 16 MiB packet limit. A client that raises
`maximum_packet_size` must keep `max_inbound_inflight_bytes` at least as large:
a single retained QoS 1/2 message larger than the byte bound is refused with
`0x97` every time the broker sends it, so it can never be received. Pass
`max_inbound_inflight_bytes=None` to bound these bytes only by the packet and
Receive Maximum limits, as before.

The reader decodes input in fixed lots of at most 256 packets or 1 MiB before
handing effects to the application; that quantum is a fairness constant, not
a memory bound, and is not configurable.

### Application delivery

| Setting | Default | Purpose |
| --- | ---: | --- |
| `message_delivery` | `"iterator"` | Choose iterator or callback delivery |
| `manual_ack` | `False` | Let the application control inbound QoS acknowledgement timing; iterator delivery only |
| `max_iterator_messages` | `65_536` | Iterator queue count bound |
| `max_iterator_bytes` | `64 MiB` | Topic, payload and property bytes retained in the iterator queue |
| `iterator_admission_timeout` | `60.0` | Deadline for admitting one message into a full iterator queue; on expiry the connection fails with `MessageDeliveryError`. `None` waits without deadline |

`max_iterator_bytes=None` disables both the iterator byte limit and byte
accounting: `delivery.iterator_bytes` and `iterator_high_water_bytes` remain
zero, not an estimate of retained memory. The message-count bound still
applies. A finite byte limit accounts for exact logical topic, payload and
property bytes and releases the charge when the iterator yields the message.

The iterator queue is the only place where the client retains messages on the
application's behalf, so its three bounds only exist in iterator mode. In
callback mode the reader hands each message to the synchronous callback and
retains nothing; backpressure is the callback's own duration. Passing a
non-default iterator bound with `message_delivery="callback"` raises
`ValueError` at construction, and so does `manual_ack=True`: callbacks are
synchronous and acknowledge automatically, while `ack()` is awaited from the
asynchronous `messages()` consumer.

### Connection and authentication

| Setting | Default | Purpose |
| --- | ---: | --- |
| `reconnect` | `None` | Opt-in `ReconnectPolicy`; `None` disables reconnection |
| `connect_timeout` | `30.0` | Transport and CONNACK deadline for `connect*()` when the call omits `timeout`, and for every automatic reconnect attempt |
| `ping_timeout` | derived | PINGRESP deadline; derived from keepalive when omitted |
| `subscribe_timeout` | `30.0` | Default SUBACK and UNSUBACK deadline |
| `auth_handler` | `None` | MQTT 5 enhanced-authentication callback, fixed at construction |
| `auth_timeout` | `10.0` | Deadline for each enhanced-authentication callback invocation |

Every default deadline lives on the constructor; `connect*()`, `subscribe()`
and `unsubscribe()` accept a per-call `timeout` override. `ReconnectPolicy`
only describes the retry progression.

The client sends PINGREQ shortly before `keepalive` seconds pass without
sending **or** without receiving (a tenth of the interval early, at most one
second), so a steady publisher to a half-open connection still
detects the silent peer within one keepalive interval plus `ping_timeout`
(by default `max(keepalive / 2, 5)` seconds). While the reader is handing a
lot to the application -- a full iterator queue or a long callback batch -- it
reads nothing, so the PINGRESP deadline restarts instead of blaming the
connection for application backpressure.

**Liveness bounds require `keepalive > 0`.** MQTT keepalive is the only
mechanism that detects a peer whose host is still up while its application has
stopped reading or answering. With `keepalive=0`, `publish()`, `subscribe()`,
receipts and `messages()` have no library-provided bound against such a peer,
and the state stays `CONNECTED`.

TCP connections additionally enable TCP keepalive (60 s idle, 10 s interval,
3 probes; plus the matching unacknowledged-data timeout where the platform has
one). This ends a connection to a vanished host or across a cut path after
about 90 seconds even with `keepalive=0`. It is a safety net below MQTT
keepalive, not a substitute: an idle connection to a host that still answers
TCP is never detected by it. It does not apply to Unix sockets.

On Linux the unacknowledged-data timeout also covers data the peer does not
read: a broker that applies TCP backpressure to this client for about 90
seconds loses the connection, where it previously waited without limit.

## A sizing method

1. Record the largest accepted topic, payload, and property set.
2. Estimate the publications that can accumulate during the longest expected
   acknowledgement or reconnect interval.
3. Set both message and byte limits; do not infer bytes from an average payload.
4. Bound delivery from the slowest callback or iterator service time.
5. Load test with the actual broker limits and inspect high-water marks.
6. Leave operational headroom without making overload invisible.

For an outbound burst of `rate × duration`, start with a message bound near that
count and a byte bound based on the high-percentile logical message size. Then
validate with `client.stats().outbound` and `client.stats().writer`; they cover
different queues.

## Wait, refuse, or batch

- Use the default `await client.publish(...)` to propagate pressure naturally.
- Use `publish_nowait()` only
  when the application has an explicit shed, retry, or spill policy.
- Use `publish_many()` to consume large iterables progressively and retain
  aggregate completion without one task per message.
- Avoid immediate retry loops after `FlowControlError`; they can busy-spin while
  no capacity is released.

## Reconnect policy

`ReconnectPolicy` defaults to full-jitter exponential backoff starting at one
second and capped at 60 seconds. Passing a policy enables reconnection;
`reconnect=None` disables it. Set `max_retries=None` for an unbounded retry
count only when the surrounding service is expected to remain alive. Each
attempt uses the client's `connect_timeout`.

Reconnection stops only when connecting again cannot help:

- a CONNACK refusal or broker DISCONNECT with a terminal reason code:
  MQTT 3.1.1 return codes 1, 2, 4 and 5; MQTT 5 `0x81`, `0x82`, `0x84`–`0x87`,
  `0x8A`, `0x8C`, `0x8E` (*Session taken over*), `0x90`, `0x95`, `0x99`–`0x9D`;
- a malformed packet from the broker (`MalformedPacketError`);
- a resumed session the new CONNACK forbids replaying (`SessionReplayError`) or a
  mandatory acknowledgement the broker's packet limit can never admit
  (`MandatoryResponseTooLargeError`);
- a local store or invariant failure.

Everything else is retried with backoff, including network and TLS failures (a
certificate rejected during a rotation), broker protocol violations, local
limit breaches and a slow application consumer. Set
`ReconnectPolicy(retry_refused=True)` to retry terminal CONNACK refusals too, for
brokers whose credentials or authorization can change while the client waits.
`client.state` reads `RECONNECTING` while a retry is pending and `DISCONNECTED`
once none will follow.

MQTT 5 `Use another server` and `Server moved` are terminal. The application
chooses any replacement endpoint explicitly. Broker DISCONNECT details arrive
through `on_disconnect` as `BrokerDisconnectError` when there is no more specific
failure; its properties retain the server reference.

## Validate the result

Capture snapshots during normal traffic, a burst, slow-consumer pressure, and a
forced reconnect. After traffic drains, pending counters should return to the
expected idle state. See [Operations and Observability](operations.md) for the
fields and [Writer Backpressure](backpressure.md) for encoded burst
sizing.

### Finite deadlines

Timeout values must be finite and positive, including per-call `timeout`
overrides. Invalid overrides raise `ValueError` before connection intent, routes
or request state change. `None` retains its documented default/disabled meaning.
Reconnect delays and `stable_after` must be finite and nonnegative; `multiplier`
must be finite and at least one. Zero keepalive still disables keepalive.
