# 0022 — First product TCP composition, durable incoming QoS 2

Status: **Accepted with amendments** (21 November 2026, decided under the
repository owner's delegation on the advice of the independent audit of
`8e4303d`). Experimental implementation choice, not acceptance of the
historical proposed records or permission to merge main. The sentence on the
partial-packet, CONNECT, write and Keep Alive deadlines amended 19 December
2026, by the project owner; the broker's part of the CONNECT deadline amended
21 December 2026, by the project owner.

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

The initial product budgets are finite and compatible with durable recovery:
16 connections, 128 sessions/exchanges, packet 65,536 bytes, ClientID/topic
1,024 bytes, payload 32,768 bytes, input/output queues 4 per connection,
writer queue 32, commands in flight 16, timers 512, receipt slots 8,192.
Partial packet deadline 5 seconds by default (`mqttiumd_partial_packet_timeout`, 1 to 120 seconds); Keep
Alive timeout 1.5 times its value. CONNECT deadline 3 seconds by default (`mqttiumd_connect_timeout`, 1 to
60 seconds), in two parts. The peer's part: a CONNECT that arrived on the connection within that time of the
acceptance, TLS handshake included, and is framed once read, is never refused because the broker read it
late.
The broker's part: everything the broker does for a CONNECT it has taken (password check, policy-reload hold,
Will lookup, session open, and placing the answer on the connection's output) shares one budget
(`mqttiumd_connect_timeout`), measured from the coordinator's take and extended once by the 2-second
close-flush fallback when a takeover of a live incumbent begins within that budget. On serving turns, at the
start of each turn whose clock has passed a taken CONNECT's budget — before any channel, reload, outbox
effect, or input is read — every overdue unanswered CONNECT is decided in two phases (all withdrawn or latched
before any close runs), so order inside a turn never changes its outcome: when no takeover began and nothing
reached the owner or store (password check queued, running, or verdict unapplied; reload hold; Will lookup; or
unplanned open in the lifecycle queue), it is withdrawn, answered Server busy (MQTT 5 0x89, MQTT 3.1.1 return
code 3), and closed `server_busy` (without the refusal if it exceeds the client's packet limit or cannot be
queued); any other (takeover begun, or open planned, with the owner or writer, or with its committed or
refused answer still in the outbox) is closed without CONNACK (`connect_deadline`, unless a decoded packet of
its prefix decides that silent close) and reconciled (record 0071). At a connection's first terminal decision
(expiry, close, pre-CONNACK refusal, or input end on an unanswered CONNECT, record 0076's final drain being
kept for work already admitted), every waiting structure releases its unsubmitted CONNECT work at once,
leaving only a bound open for reconciliation. A pre-CONNACK refusal or Server busy already queued on the
output is cancelled neither by the expiry nor by a later policy reload (a reload judges each connection again
at its own turn); its writing stays subject to the write and close-flush deadlines and the transport. A
success CONNACK already queued establishes the connection under the ordinary write, Keep Alive, and
policy-reload rules. At orderly shutdown the budget does not apply: before the first close, every taken
unanswered CONNECT is latched and closed `shutdown`, unless a decoded packet of its prefix decides the close
(record 0076); nothing is offered to it (no Server busy, no CONNACK), a committed open is reconciled, and
frames still queued on any connection are cancelled.
Until the coordinator takes the CONNECT, and for Keep Alive, the coordinator defers its judgment while what
the peer sent may be unread (bytes in the socket, a transport between its read and its record, or a CONNECT
received and not yet taken), for at most 5 seconds from the instant the first deferral is recorded, whatever
the partial-packet timeout, judging it again every 20 milliseconds. The partial-packet deadline and the TLS
handshake deadline (2 seconds by default, `mqttiumd_tls_handshake_timeout`, 1 to 30 seconds; on a broker
with a TLS listener it must be shorter than the CONNECT deadline, or the start is refused) have no such
deferral: the transport reads the bytes available and judges at once.
Absolute write deadline 250 milliseconds, not settable:
one monotonic budget per active write (a frame, a coalesced batch, or an active TLS control output) from its
activation, never renewed by progress; a write whose every byte the transport accepted is complete whatever
the clock reads, and the timeout is judged only immediately after a non-blocking attempt that leaves bytes
outstanding (temporary refusal, interruption or a short write), never before an attempt. Activation is the
creation of a plain active write (an immediate write that completes has none), the start of sealing for TLS
application output, and the first attempt of a TLS control output; the handshake and terminal-alert
policies are separate.
Receipt/epoch-0 collection limits remain explicit; indefinite operation is
not promised. Exact effective settings and narrower test budgets are kept
with the system receipt.
