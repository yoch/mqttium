# 0034 — Durable Will

Status: **Accepted with amendments** (21 November 2026, decided under the
repository owner's delegation on the advice of the independent audit of
`8e4303d`).

Amendment of acceptance (21 November 2026).
Amended by 0058 (accepted): every client DISCONNECT whose reason code is not
0x00 leads to Pending publication, not only DISCONNECT4.
Amended 23 December 2026, by the project owner (the message of a Will takes
the place its Will had; see "Capacity and progress").
Amended 26 December 2026, by the project owner (a Will goes to the store
with the publications, and one of unknown outcome holds its own client; the
Wills that are due are read together; and the
readers it was claimed for; the limits are settings; see "Capacity and
progress").
Amended 29 December 2026, by the project owner (a Will may have a delay and
properties; see "Delay and properties", which goes before what the other
sections say of a Will without them).
Amended by 0037. The Will supports both Retain values. Size
durable intentions and their payloads independently of the number of
connected transports. Record 0048 states the capacities of the runtime and
their derivation; the sixteen-connection numbers below describe the bounded
qualification profile.

Note (21 November 2026): the budgets this record states for sixteen connections are
the bounded profile of `runtime::Limits`. The connection limit is an option
since record 0046 (proposed), and the queues sized for sixteen connections
grow with it.

A successful CONNECT may install a Will. The first increment had a non-retained
QoS1 Will without a delay or properties. MQTT5 §§3.1.2.5–8, 3.1.3.2.2,
3.1.4, 3.14 and 4.1 define the network behavior.

## Authority and order

ClientID is a reusable name; SessionId, the opening OperationId and transport
generation are separate identities. The opening OperationId identifies the Will
occurrence. New kind8/action5 OpenWillAt atomically installs Armed state before
its known result can authorize CONNACK. None explicitly installs no Will.
Kind8/action6 EndWill conditionally cancels or makes that exact attachment
Pending and applies its existing session retention/cleanup. Historical action
subtags0–4 and recipe kinds1–16 keep their exact bytes and meaning.

| Event after accepted Open | Will decision |
| --- | --- |
| Normal DISCONNECT0 received | Durable cancellation |
| DISCONNECT4 | Pending publication |
| EOF, RST, transport failure, confirmed Keep Alive, protocol close | Pending publication |
| Refused or malformed CONNECT | No installed intention |
| Takeover, including Clean Start0 | Old occurrence Pending before new Open |
| Server failure or shutdown | Surviving Armed occurrences become Pending on restart |
| Late old Close/result | Exact attachment guard; no effect on its successor |

Normal cancellation is authoritative when its transaction commits. A crash
before that commit cannot recover an unrecorded packet receipt. Graceful broker
shutdown may defer Wills until restart, as permitted by §3.1.2.5. An accepted
Open whose CONNACK was not received can also survive as a Will intention.

## Delay and properties

**A Will has one time at which it is due, fixed in the commit that records the
loss of its connection:** the `observed_at` of that commit, plus the shorter of
its Will Delay Interval and of what is left of its session (MQTT 5, 3.1.3.2.2).
It is in the broker's one time (record 0030), as the end of the session is. What
this record calls Pending is a Will whose due time is fixed. That time never
moves later; the end of its session makes it due at once.

| Event | What becomes of the Will |
| --- | --- |
| A CONNECT resumes that very session before the due time | Removed, in the commit of that Open (MQTT-3.1.3-9) |
| The same at the due time or after it | The CONNECT waits until the Will is published |
| A CONNECT with Clean Start 1 before the due time | The old session ends first, so the Will is due; the CONNECT waits for it |
| A takeover | As a loss, then one of the lines above |
| The broker starts, the Will was Armed | Its connection is taken as lost at the first instant of the start: the same rule |
| The broker starts, the Will had a due time | The time stands; that of the stop counts as it does for the sessions |

The store alone decides. It gives a Will to publish only if its time has come at
the instant of the read, and an Open takes back only one whose time has not come
at its own instant. The instants reach the store in order: the reads and the
session commands share one lane, and an Open is never sent with an earlier
instant than a read before it. The publication carries its instant, leaves it in
the clock of the store as a session command does, and is refused for a Will that
is not due. The answer of a read gives the next due time, for which the owner
keeps one wake.

The message of a Will has the properties that its CONNECT gave: Payload Format
Indicator, Content Type, Response Topic, Correlation Data, and User Properties in
their order (MQTT-3.1.3-10), under the rules of record 0053. They count in the
bytes of the Will. Its Message Expiry Interval is counted from the instant of
its publication, not while it waits.

Session action 9 is the Open that carries a delay or properties; actions 0 to 8
keep their bytes. Kinds 17, 18, 22 and 28 gain the instant of the publication
after the identity of the Will.

## Admission independent of source lifetime

Pending intentions are independent of the source session. Schema10 preserves
its ClientID for No Local and its immutable bounded topic/payload. Startup and
takeover mark Armed intentions Pending before ephemeral session cleanup.
New recipe kind17 WillPublication fixes the route cut and target set, admits an
ordinary publication and references, consumes the exact Pending intention and
records WillPublished in one transaction. It has no fabricated inbound Packet
Identifier or QoS2 marker. Source cleanup cannot cancel target obligations.
An unknown command keeps the same OperationId and bytes; receipt retirement
cannot make a consumed intention executable again. A missing intention refuses
new admission. QoS1 wire retransmission is distinct from admission uniqueness.

## Capacity and progress

Existing session, message payload, reference, fanout and receipt quotas remain
unchanged. A separate reserve holds at most256 Will intentions and8MiB of Will
payload (at most32768 bytes each, topic at most1024 bytes), sufficient for128
session-associated slots plus128 pending occurrences. Product connections remain
limited to16. Full Will storage refuses a new Will CONNECT before success; no
existing intention is evicted. Temporary message-capacity or fanout failure
keeps Pending state, with observable deferral and bounded fair rediscovery.
The last free receipt is kept for a Will. A Will goes to the store as a
PUBLISH does, behind the publications that wait before it, and may share its
commit with them. The owner reads the intentions that are due in their order,
up to 32 at once and 256 KiB, at least one. It reads the next ones once the
store has said something of each of these: that it is stored, that it is
refused, or that the outcome is not known. One that the store refuses leaves
the others of its read. One that finds no receipt ends it, and the reads go on
with it once there is a receipt. One for more than 1,024 receivers waits for
its turn among the messages to as many (record 0051). A deadline that passes
is no such answer. The owner
keeps at most 64 Wills without a final answer; past that the next ones wait in
the store, and none is lost. There is no permanent row per historical client.

Canonical Will-aware Open receipts also have a separate8MiB aggregate ceiling.
Exhausting it returns Unknown before any receipt or session mutation. A small
Resolve fence can then establish nonexecution without requiring another large
canonical receipt. This reserve is separate from the8MiB intention payload
reserve and the unchanged32MiB bounded snapshot reader. Physical pages may be
reused without shrinking the database file. No general schema migration is
provided. New receptions do not qualify maximum-capacity hex snapshot documents.

Current bounded product diagnostics represent a detachment identity as four
canonical u64 decimal components separated by `/`. The event reader retains the
historical structured OperationId form. Infinite detachment omits the deadline;
legacy null is readable. Finite detachment still requires its checked deadline.
This extends diagnostic representation, not canonical command meaning, the
40-field record limit, or independent fixture qualification.

The instrumented product additionally declares `work.read.before`: a one-shot,
explicitly armed barrier outside any SQLite transaction in the exclusive writer,
used solely for the inherited live-corruption regression. The parent commits
its artificial invalid row before releasing the actual bounded Work read.
This prevents SQLITE_BUSY from being mistaken for the required InvalidData
proof. Normal builds expose neither the control option nor the hook.

**Amendment (23 December 2026): the message of a Will takes the place its Will
had.** It replaces the separate reserve of Will bytes of this section, as
raised by record 0051, and what the section says of a Will refused for message
capacity.

The stored messages have one limit in bytes (eight ninths of
`mqttiumd_stored_messages_limit`; the last ninth is set apart for the retained
messages that are replaced while a new subscriber has yet to receive them) and
one in number (`mqttiumd_max_stored_messages`), one for each receiver. Of
each, seven eighths are for the ordinary messages and an eighth
for the Wills, armed or pending. A Will counts its payload (65,535 bytes at
most), its topic, the ClientID and the user of its client, and 1,280 bytes,
and one in number.

| Command | Compared with |
| - | - |
| An ordinary message, retained ones included | the messages' seven eighths, and the whole |
| A CONNECT that installs a Will | the Wills' eighth, and the whole |
| A Will that becomes a message | the whole only |
| The opening of a store | the whole, for messages and Wills together; in bytes, the Wills' eighth too |

A limit refuses only what raises the total it bounds. The whole is never
passed by a command, except where a calculated budget opened a store already
above it; that store only goes down.

The Will of a client whose own queue fills the store is therefore published at
once: its CONNECT has nothing to wait for, and record 0037 stands unchanged.
Its message is a stored message like any other from then on.

**Amendment (26 December 2026): what a Will holds back, and in what order it
comes.** One Will at a time was with the store, and one of unknown outcome
stopped all the others.

- A Will of unknown outcome holds its own client. A reader at QoS 1 or 2 that
  its command had claimed it for gets no later message at these QoS before it.
  Nobody else waits. Its receipt is asked for one `resolution_delay` after its
  command. Its final answer frees
  the client whatever it says.
- A CONNECT waits until the store has no Will of its client and the owner holds
  none, except one that it takes back (see "Delay and properties"). What a client publishes once it is back therefore comes after its Will,
  which never replaces it.
- Between a Will and what other clients publish on its topic, their Wills
  included, no order is promised if the store refused or lost the Will: it is
  published again, after them, and a retained value is then its own. MQTT gives
  no order to the messages of two clients.
- A CONNECT for whose Will there is no room is refused with 0x97 (Quota
  exceeded), and with 0x89 (Server busy) if only a receipt is missing, which
  comes back with the next collection. MQTT 3.1.1 has return code 3 for both.

What follows from it:
- The number of Wills a store keeps, armed or pending, has a limit of its own
  (`mqttiumd_max_wills`: by default one for each client that
  `global_max_clients` allows, 4,096 at least, and never more than an eighth
  of `mqttiumd_max_stored_messages`), beside their eighth of the bytes and
  their eighth of the number of messages. The lowest of the three decides.
- While the store stays full, the messages of Wills that no receiver has
  acknowledged use the last eighth. Once it is used up, a CONNECT with a Will
  is refused as said above. A CONNECT without a Will is accepted, and the
  client that returns so empties its queue.
- A CONNECT still waits behind its Will in three cases: the retained inventory
  has no room for it; it has more receivers than `mqttiumd_max_receivers`
  allows, which only a value written lower than the number of clients makes
  possible; or it has several absent receivers and the last eighth has no room
  for the 960 bytes, and the
  one in number, of each after the first.
