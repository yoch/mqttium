# 0031 — Hierarchical subscriptions and per-destination aggregation

Status: **Accepted** (21 November 2026, by the repository owner). This implements a
bounded local MQTT 5 preview. Retained and outgoing QoS 2 are separate
increments.

Amended 29 December 2026, by the project owner (shared subscriptions and
Subscription Identifiers; see the section of that name).

## Selection and identity

A shared pure selector scans at most 128 validated filters. `+` matches one
level, including an empty level; terminal `#` includes zero further levels.
A leading wildcard does not match a topic starting with `$`. Matching preserves
UTF-8 bytes, case and empty levels and allocates no matcher state.

Each matching subscription contributes its granted QoS unless No Local excludes
that contribution because source and destination have the same durable SessionId.
At the routing cut, a source is the current session and lifecycle guards permit
one active incarnation per ClientID. Comparing SessionIds therefore implements
No Local without rebinding historical facts through the reusable name cache.
Contributions are aggregated by destination SessionId. The highest eligible
QoS, capped by published QoS and outgoing QoS 1, wins. Targets are ordered by
SessionId, independently of insertion order. A revision conflict is invalid
rather than permission to select a different incarnation.

The 16-target budget applies after aggregation and before any reservation or
output. Durable overflow refuses the complete admission. Volatile overflow
produces one explicit capacity drop before any attempt. Existing offline and
output policies then apply to each selected destination. An admitted recipe's
target set is immutable; resolution and later routing updates never recalculate it.
The historical LiveExact cause/tag 1 denotes this live routing cut for both exact
and hierarchical selection; its existing bytes and identity semantics remain.

## Durable options and ordering

UpdateSubscriptions remains the correlated durable operation. Each change now
carries granted QoS and subscription options (No Local, RAP, RH). Unsubscribe
removes the literal filter only. Replacing the same (session, filter) updates one
row. Known commit installs its prepared owner projection before positive SUBACK
or UNSUBACK. Unknown results keep their operation and exact canonical bytes.

The default-options representation retains kind 7 byte for byte. New kind 9
adds an options byte before each filter length and is used only when at least
one option is nondefault. Kind 9 with all-default options is noncanonical;
removal entries require default options. Legacy kind 3 remains unchanged.
All options and their valid domains are recovered, not inferred from a connection.

SQLite schema 7 adds the bounded route-options column. Older formats are refused
before mutation; no migration or reset is delivered. MemoryStore implements the
same contract. Invalid durable filters or options are typed InvalidData, never
absence of a route. Session termination and expiry use their existing cleanup.

RAP and RH valid values are accepted and preserved. With non-retained publication
input and no retained store, RAP cannot create a retained output and RH cannot
cause retained replay. Reserved bits/RH3 remain protocol errors. Wildcard
subscriptions, shared ones and Subscription Identifiers are advertised
available.

## Shared subscriptions and Subscription Identifiers

The clients that subscribe to one `$share/{ShareName}/{filter}` are a group,
those of MQTT 3.1.1 too. A group gets one copy of each message that its filter
matches, beside the copies that its members get for their other subscriptions.
Its member is chosen at the routing cut, with the other targets, and is frozen
with them. The members take turns, from the one after the last chosen: the first
that is connected with room in its window, else the first that is connected
with room in its queue, else the first that is away with room in its queue.
One that may not read the topic is passed over, and one that is away for a copy
at QoS 0. If there is none, the group does not get the message; if that is for a
full queue, it is counted as any other that a full queue refused.

A copy is its member's own from the commit on. Nobody else gets it: not if the
member refuses it (MQTT-4.8.2-6), nor if it unsubscribes, nor if its session
ends. For a message at QoS 1 in this last case, MQTT 5 (4.8.2) says that the
server SHOULD send it to another member: the broker departs from it. A shared
subscription is given no retained message, and it has no No Local.

A copy has the Subscription Identifier of each subscription that it stands for,
two equal ones both. They are frozen with the targets and stored with the copy:
a later change of the subscriptions does not change them. A copy has 128 at
most: a SUBSCRIBE after which one could have more is refused for the filters
that would do it (0x97), so no message is refused, or loses one, for that.
Recipe kind 31 puts the identifiers of its receivers around a publication, and
kind 32 is kind 9 with an identifier for each filter. Kinds 1 to 30 keep their
bytes, except where record 0034 says so for a Will.

## Evidence and limits

Matcher grammar and independent small tables, permutations, QoS/No Local,
16/17 destinations, durable update boundaries, six QoS combinations, public
clients, restart and mutations are system/implementation evidence. They do not
extend the qualifying oracle's scope to all routing behavior. The preview is
localhost plaintext MQTT 5, not a complete replacement for Mosquitto.
