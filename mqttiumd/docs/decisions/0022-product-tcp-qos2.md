# 0022 — First product TCP composition, durable incoming QoS 2

Status: **Accepted with amendments** (21 November 2026, decided under the
repository owner's delegation on the advice of the independent audit of
`8e4303d`). Experimental implementation choice, not acceptance of the
historical proposed records or permission to merge main. The sentence on the
partial-packet, CONNECT, write and Keep Alive deadlines amended 19 December
2026, by the project owner; the broker's part of the CONNECT deadline amended
21 December 2026, by the project owner; the partial-packet and write
deadlines, the start of the CONNECT deadline on TLS, and the room of the packets that arrive, amended 26
December 2026, by the project owner; Keep Alive of a client that the broker
does not read amended 26 December 2026, by the project owner.

Amendment of acceptance (21 November 2026).
The handed-back packet rule describes the first TCP profile. Proposed record
0046 changes the effect-slot case in the implementation. Its end-to-end
progress claim requires separate qualification. Record 0048 states the
capacities of the runtime and their derivation; the sixteen-connection
numbers below describe the bounded qualification profile.

Note (21 November 2026): the budgets this record states for sixteen connections are
the bounded profile of `runtime::Limits`. The connection limit is an option
since record 0046 (proposed), and the queues sized for sixteen connections
grow with it.

## Profile and authority

The product binary depends on contract/core/store-api/SQLite, never on the
lab at runtime. It starts on an absent database path without a fixture,
creates the SQLite data set once, opens one durable epoch, consumes its
grant into OwnerAuthority, creates the bounded Outbox/Owner and completes
ordered recovery before listening or reporting readiness. Existing invalid
files and refused/partial recovery stop with typed causes; they are not
replaced or reset. The epoch belongs to broker startup, not connections.

The accepted experimental profile is MQTT 5, explicit nonempty ClientID,
Clean Start 0, Session Expiry Interval 0xffffffff, incoming non-retained
QoS 2, no Will/authentication/subscriptions/outbound delivery. Keep Alive
and PINGREQ/PINGRESP are implemented. This is not full MQTT 5 conformance:
MQTT 5 requires lower QoS support too. Maximum QoS is omitted, since its
property permits only 0/1; QoS 1 is a separate next increment, not QoS 2
with a different acknowledgement.

## Confirmed session facts

The exclusive writer accepts a bounded, uniquely numbered session request.
It first reads a coherent bounded snapshot to find an existing ClientID,
otherwise applies CreateSession exactly once. Confirmed success becomes:

```rust,ignore
Input::SessionEstablished {
    connection: Some(generation), session, client_id, revision,
    session_present: false, // true for an existing durable session
}
```

The runtime correlates the request/result before constructing this trusted
fact. It is distinct from Recovery, which is never reopened. A late result
whose socket closed uses connection=None: durable knowledge is installed,
but no connection is bound and no CONNACK emitted. WriteFailed is unknown,
not certainly absent: the connection is refused without blind retry. A new
connection can perform a new serialized lookup before any creation.
Session Present reflects confirmed creation/existence. A successful CONNACK
comes from the core only after it applies the confirmed fact.

Input::ConnectionClosed reports actual transport closure; it does not forge
a FrameResult. InboundPacket::Pingreq and OutboundFrame::Pingresp keep valid
PING traffic in core transitions. Plan/apply, reservation-before-mutation,
bounded tables and the existing maximum of two effects per transition stay.

## Runtime and lifecycle

One logical owner and one exclusive writer are used. Connections have bounded
independent input/output queues and socket tasks, with absolute packet/write
deadlines, cancellation and no SQLite call in the network reactor. Store
results remain correlated after socket closure. Unaccepted effects remain
in their Outbox; transport failures resolve accepted frames explicitly.
Generations never repeat. The runtime rejects stale ingress independently
of the core's finite closed-connection window, while reconciling necessary
late writer results. A pending fresh CONNECT holds its bounded ingress until
session confirmation, including pipelined packets. A handed-back packet that
cannot reserve volatile capacity closes its own transport; nonpacket retries
make a bounded fair pass so releases/results cannot be starved. Receive
Maximum completion uses the PUBLISH ingress serial, so an old PUBCOMP write
receipt cannot free a reused Packet Identifier. No global lock is held across
socket I/O.

No publication is retained as an archive: metadata can be removed once its
last inbound marker and obligation are gone. Existing committed admission
receipts protect publication/payload identity reuse within the executable
epoch; collected epochs are closed and scope guards prohibit reusing their
identities in a newer operation. Those scans remain bounded. This requires
no new SQLite schema and does not redesign general administration.

## Evidence boundary

The new TCP reception is a finite system test with real external clients,
client bytes, durable facts, binary/source identity and process receipts.
It is not called qualifying by the fixture-based campaign oracle. Existing
oracle qualification, crash, model and proof gates remain unchanged.
Test-only explicit product hooks expose acknowledged pre-commit and
committed-before-PUBREC barriers; their code is absent by default. Controls
mutate early acknowledgement and stale-ingress admission in isolated builds.
They must be detected for their precise reason, not patch/build failure or
an unexplained timeout. Each system witness belongs to its own run.

The initial product budgets are finite and compatible with durable recovery: 16 connections, 128
sessions/exchanges, packet 65,536 bytes, ClientID/topic 1,024 bytes, payload 32,768 bytes, input/output
queues 4 per connection, writer queue 32, commands in flight 16, timers 512, receipt slots 8,192. Partial
packet deadline 60 seconds without a byte of it by default (`mqttiumd_partial_packet_timeout`, 1 to 3,600
seconds); on TLS, without a record. The packets that arrive share a part of
`mqttiumd_transit_messages_limit`: one that finds no room there waits in the socket of its client, and a
connection that keeps the others waiting has less time (`packet_room_needed`, below). A CONNECT also has
its own deadline, below, which nothing renews. Keep Alive timeout 1.5 times its value. CONNECT deadline 3
seconds by default (`mqttiumd_connect_timeout`, 1 to 60 seconds), in two parts. The peer's part: a CONNECT
that arrived on the connection within that time of the acceptance (of the start of its handshake on a TLS
listener, record 0082), and is framed once read, is never refused because the broker read it late. The
broker's part: everything the broker does for a CONNECT it has taken (password check, policy-reload hold,
Will lookup, session open, and placing the answer on the connection's output) shares one budget
(`mqttiumd_connect_timeout`), measured from the coordinator's take and extended once by the 2-second
close-flush fallback when a takeover of a live incumbent begins within that budget. On serving turns, at the
start of each turn whose clock has passed a taken CONNECT's budget — before any channel, reload, outbox
effect, or input is read — every overdue unanswered CONNECT is decided in two phases (all withdrawn or
latched before any close runs), so order inside a turn never changes its outcome: when no takeover began and
nothing reached the owner or store (password check queued, running, or verdict unapplied; reload hold; Will
lookup; or unplanned open in the lifecycle queue), it is withdrawn, answered Server busy (MQTT 5 0x89, MQTT
3.1.1 return code 3), and closed `server_busy` (without the refusal if it exceeds the client's packet limit
or cannot be queued); any other (takeover begun, or open planned, with the owner or writer, or with its
committed or refused answer still in the outbox) is closed without CONNACK (`connect_deadline`, unless a
decoded packet of its prefix decides that silent close) and reconciled (record 0071). At a connection's
first terminal decision (expiry, close, pre-CONNACK refusal, or input end on an unanswered CONNECT, record
0076's final drain being kept for work already admitted), every waiting structure releases its unsubmitted
CONNECT work at once, leaving only a bound open for reconciliation. A pre-CONNACK refusal or Server busy
already queued on the output is cancelled neither by the expiry nor by a later policy reload (a reload
judges each connection again at its own turn); its writing stays subject to the write and close-flush
deadlines and the transport. A success CONNACK already queued establishes the connection under the ordinary
write, Keep Alive, and policy-reload rules. At orderly shutdown the budget does not apply: before the first
close, every taken unanswered CONNECT is latched and closed `shutdown`, unless a decoded packet of its
prefix decides the close (record 0076); nothing is offered to it (no Server busy, no CONNACK), a committed
open is reconciled, and frames still queued on any connection are cancelled. Until the coordinator takes the
CONNECT, and for Keep Alive, the coordinator defers its judgment while what the peer sent may be unread
(bytes in the socket, a transport between its read and its record, or a CONNECT received and not yet taken),
for at most 5 seconds from the instant the first deferral is recorded, whatever the partial-packet timeout,
judging it again every 20 milliseconds. A client that the broker
has stopped reading, while its bytes wait, is judged by what the system knows of its socket (record 0046). The partial-packet deadline and the TLS handshake
deadline (2
seconds by default, `mqttiumd_tls_handshake_timeout`, 1 to 30 seconds; on a broker with a TLS listener it
must be shorter than the CONNECT deadline, or the start is refused) have no such deferral: the transport
reads the bytes available and judges at once. Write deadline 60 seconds without progress by default
(`mqttiumd_write_timeout`, 1 to 3,600 seconds), per active write (a frame, a coalesced batch, or an active
TLS control output): it counts from the activation of the write, and again from each byte the transport
accepts. It stops while the broker leaves unread what the client sends, since the client may be blocked in
its own send, and starts again when the broker reads; it runs if that waits for the client itself, which
does not read its answers or owes a PUBREL. One more attempt a second after the output stopped takes the
last room that the system had, which
would otherwise start the time again at its end. On a connection that the broker is closing, or whose peer
has ended its input, that time is 2 seconds at most, not settable. A connection whose memory others need may
be ended before that time, with a write cut short (`write_room_needed`, below). A write whose every byte the
transport accepted is complete whatever the clock reads, and the timeout is judged only immediately after a
non-blocking attempt that leaves bytes outstanding (temporary refusal, interruption or a short write), never
before an attempt. Activation is the creation of a plain active write (an immediate write that completes has
none), the start of sealing for TLS application output, and the first attempt of a TLS control output; the
handshake and terminal-alert policies are separate.

When a message has no room in memory, each connection that holds some and has something to write has 2
seconds to take or to send 1 KiB, or to take all that was to be written for it. One that has not is asked to
write once more, and is ended a tenth of a second later after one last attempt: the least advanced first,
and no more of them than the need asks for. A connection that holds nothing, or that the broker has given
nothing to write, is never ended for it. One that the broker left unread at any moment of its 2 seconds
counts as one that advances: it may read only once its own write is over. For a stored message only, when it
has waited 4 seconds and none could be read for anybody meanwhile, the connections that advance are ended
too, in the same order, until the need is covered.

The packets that arrive count in one account, a third of `mqttiumd_transit_messages_limit`, from their first
byte until the broker has taken them. The answer to a long SUBSCRIBE or UNSUBSCRIBE counts in the place of
its request until it has left. Each connection has 2 KiB of its own, which do not count. A longer packet
takes the room of its whole length once, and is then read to its end; without room it waits, and those that
wait are served in their order. A packet of 9 bytes at most neither counts nor waits, so an acknowledgement
without properties passes. A quarter of the part is for the connections that hold 64 KiB at most: a short
packet does not wait behind long ones.

The store gives most of this room back by itself, and nobody is ended while that is enough for the first
that waits. When it is not, that one goes past the part: one connection at a time, for two of the longest
packets at most, so that connections do not wait for one another for ever. And a connection that holds room
that only its client can give back (a packet or a TLS record that is not whole, packets behind a PUBREL that
it owes or behind answers that it does not read, a long answer that has not left) is ended once it has had
its time (`packet_room_needed`), and its session is kept. That time is 5 seconds, and 1 second more for each
32 KiB that it sends, counted while others wait. The time for which it waits for room itself is not in it.
The one that goes past has as much for its two packets.

A CONNECT never waits. The CONNECTs count apart, in an eighth of the part and never less than two of the
longest packets. One that finds no room there ends its connection at once (`connect_room_full`); one of 2
KiB at most never does.

No single time bounds the turn of a client that waits for room. On Linux, one that is
gone meanwhile is found without that turn (record 0046), but in two cases: its program hangs while its
system answers, its socket being full; or it ended its connection behind whole packets that the broker has
not read. Such a client, and any that is gone on another system, is found, and its Will published, one and a
half Keep Alive after its turn has come: half a minute later behind a hundred
clients that are gone in the middle of a packet of 1 MiB on a machine of 1 GiB, and two hours later at most
behind as many as the default allows (calculated). Its own next connection takes its place without that
wait.

Receipt/epoch-0 collection limits remain explicit; indefinite operation is not
promised. Exact effective settings and narrower test budgets are kept with the
system receipt.
