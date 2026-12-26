# 0001 — S0 drives the core through an unknown outcome without a crash

Status: **Accepted with amendments** (14 November 2026, review of PR yoch/mqttium#647).
Applied by lots L1 (transitions), L3 (registry rows, oracle) and L4
(scenario). Amends DEM-017 and DEM-024; completes DEM-015.

Amended by 0015 (record 0047): step 3 of scenario P1-02b is corrected there.

Amended 26 December 2026, by the project owner (the connection that gets
an answer; what keeps `ArmDeadline` behind its `Persist`; an identifier used
again for another message).

## Context

P1-02 as written in DEM-017 drops the commit result and crashes the broker
immediately afterwards. After the restart the admission is found through
the durable inbound slot (session, Packet Identifier 7), which is the
`AwaitPubrel` row of ARC-011. The path "result lost, process alive" is never
taken by the core:

- `ResolveAndFence` and `Deadline` have no end-to-end witness in S0;
- DEM-MU-05 (a late unknown result replacing a terminal one) has no S0
  scenario to live in;
- QABS-A, B and C exercise the store alone, not the core's reaction.

MQTT 5 forbids a client to resend a PUBLISH on a live connection: resending
happens only after a reconnect with a present session (MQTT 5, section
4.4). On a live connection nothing the client does can restart a stalled
admission, so the broker must resolve it by itself.

## Decision

### Scenario P1-02b

P1-02b joins lot L4 and the S0 reception. It runs without a crash and
delivers an old `PendingOrUnknown` after `Committed`:

1. The producer publishes QoS 2 with Packet Identifier 7. The core publishes
   `Persist` for the admission and the adapter accepts it.
2. The bench holds the command before it enters the writer.
3. The first deadline fires. The core emits `ResolveAndFence`. The fence
   cannot be established while the command is held (the QABS-C condition),
   so the store answers `PendingOrUnknown`. The bench holds that answer.
4. The bench releases the command. It commits. The bench drops its result.
5. The second deadline fires. The core emits a second `ResolveAndFence`,
   receives `Committed`, and PUBREC is observed on the same connection.
6. The bench delivers the held `PendingOrUnknown`. Knowledge stays
   `Committed`; no effect and no frame follow.
7. PUBREL, release, PUBCOMP.

The client sends nothing between its PUBLISH and the PUBREC. Assertions: one
admission for the exchange, the same obligations as P1-02, no positive
acknowledgement before the core knew of the commit, terminal knowledge
never regressed, every injection reached.

### When the delay starts

The delay of resolution starts when the adapter accepts `Persist`, not when
the core publishes it. The transition publishes `Persist` and then
`ArmDeadline` into the owner's effect box. The box dispatches in order. When
the store adapter refuses an effect, the later ones that wait for the store
stay behind it, and `ArmDeadline` is one of them; the others may leave. So
the timer adapter receives `ArmDeadline` only after the store adapter
accepted `Persist`. `ArmDeadline` carries a
delay, counted by the timer adapter from its own acceptance. A `Persist`
that is still in the box has no deadline running: nothing about it is
unknown yet.

### Guards

- A `Deadline` input is applied only when its token is the one armed for an
  operation that is still unresolved. Tokens are never reused. A deadline
  for an operation that became terminal is ignored as stale.
- A result of `ResolveAndFence` is matched to its operation through the
  `EffectId` the core issued.
- PUBREC is emitted only when the exchange generation recorded with the
  operation is still the generation of the slot, and only on the connection
  that carried the last copy of the PUBLISH, while it is the current one.
  PUBCOMP follows the last copy of the PUBREL in the same way. The commit is
  reconciled even when no answer leaves.

### Replayed PUBLISH

After a reconnect, a PUBLISH replayed for the exchange while its outcome is
unknown creates no command and no acknowledgement; the pending resolution
continues, and PUBREC goes to the new connection once it completes. The
oracle role writes this row, and the row for the same packet on a live
connection, into `contracts/v1/p1.transitions.json`.

When the outcome is known before that copy arrives, no answer leaves. The
client owes the copy (MQTT-4.4.0-1), and the copy is answered when it
arrives. An answer sent earlier would free the Packet Identifier while the
copy is on its way, and the next message under it could be taken for a copy:
acknowledged, and never stored.

### An identifier used again

A PUBLISH on a connection that has not carried the exchange of its Packet
Identifier may be a copy or another message: a client that lost its state
counts its identifiers from the start again. It is a copy only if both are
at QoS 2 and its retain flag, topic, application properties and payload
are those of the exchange. A digest of 64 bits tells them (record 0055);
it is stored with the exchange, so that a restart changes nothing. Any
other one is a new message. The DUP flag decides nothing: it does not
prove that an earlier copy was received (MQTT 5.0, 3.3.1.1). So a QoS 1
PUBLISH sent again while its first copy is being stored is stored twice,
which QoS 1 allows.

A new message never gets the answer of the old exchange. The old exchange
ends first, with no answer: at QoS 1 its command completes on its own; at
QoS 2 it is released by a durable command, and the new message is admitted
once that release is committed. While a release is under way, a PUBLISH
from another connection waits for its end and is then a new message
(MQTT-4.3.3-12).

A PUBREL from another connection does not belong to an exchange whose
admission has no answer yet: its client has no PUBREC of it. It is
answered as one whose Packet Identifier is not found (MQTT-4.3.3-11).

## Consequences

- `P1-02b` is in the requirement register with this record as its source.
- The contract type `ArmDeadline` carries a delay (`LogicalDuration`).
- The scenario format needs vocabulary it does not have yet: firing a
  deadline, releasing a held command, delivering a held result. Lot L3
  proposes it as a contract change; see the open conditions.
