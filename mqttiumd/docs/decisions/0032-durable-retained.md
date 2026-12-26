# 0032 — Durable retained values and frozen replay

Status: **Accepted** (21 November 2026, by the repository owner).

Amended 26 December 2026, by the project owner (a retained QoS0 message
goes to the connected sessions from memory; what the store keeps when it lacks
room; several retained QoS0 operations at once).

## Decision

A topic has at most one retained reference to an immutable publication version.
The reference owns one payload reference independently of sessions and live
recipients. It retains the bounded producer ClientID, so No Local remains valid
after session destruction. Replacing or clearing releases only that reference.
An empty retained publication clears the entry and is still distributed live.
Non-retained publications never mutate it. QoS2 mutates at admission, not PUBREL.
QoS0 retained uses a durable operation with a volatile origin and no MQTT Packet
Identifier, acknowledgement, exchange slot or Receive Maximum credit. Ordinary
QoS0 remains volatile.

A connected session receives a retained QoS0 message by the volatile queue
of every QoS0 message, in the order of reception and without waiting for the
mutation to commit: after a crash, or when a command that never ran is
dropped with the session of its publisher, it may have read a value that the
store does not hold. It waits only behind the messages of its topic that
record 0026 puts before it, those of its publisher and the older retained
ones: its own command goes to the store meanwhile, and what waits counts
with the messages being accepted, where the oldest one of the client and
topic that hold the most is dropped first when there is no room.

The store holds the value and one obligation for each session that was
absent, consumed before one QoS0 emission. When it has no room for all of
it, it keeps the value without the obligations; when it has no room for the
value, the topic has no retained value. The answer and the receipt then hold
`RetainedQos0Short`, which says which of the two, and the loss is one
`qos0_dropped`, `capacity_exceeded`. A publication with more receivers than
an admission takes is dropped for all of them and still replaces the value.
The mutation, these obligations and the receipt commit atomically, in each
of these cases; unknown outcomes retain the exact operation and canonical
bytes.

The owner gives the store at once as many retained QoS0 operations as one
commit takes (64 with `durable`, 256 with `log` and `volatile`), and holds 256
at most with the fenced ones that it keeps; at most half of the commands the
store is given at once are theirs. What they carry has one quarter of the room
of the messages being accepted; the publications at QoS 1 and 2 have the three
others, so that a fenced one, which is kept until its second issue, holds none
of them back. None waits for the answer of another, whatever its outcome.
Replay uses at most256metadata plans and existing eight-item work pages.

Inventory: 32 exact topics, 1 MiB current retained bytes; existing 4 MiB payload,
128 reference and 8192 receipt quotas remain in force. Old values still owed to
recipients remain charged. Net replacement/clear is checked transactionally.

| Ordered subscription step | Replay decision |
| --- | --- |
| RH0, new or existing filter | Replay each matching eligible retained value |
| RH1, filter absent at this step | Replay, then the filter exists |
| RH1, filter already present | No replay |
| RH2 | No replay |
| Same filter repeated | Evaluate each occurrence against prior steps |
| Overlapping filters | One replay per eligible filter occurrence and value |
| No Local | Remove that contribution when producer ClientID equals target |
| RAP on replay | Replay always has RETAIN=1 |
| RAP on overlapping live matches | One delivery/session; OR RAP across eligible contributions |

The maximum transaction examines eight filters times 32 retained values (256).
It either materializes every selected replay and route change, or refuses the
whole update; no positive SUBACK with a truncated replay. The historical 16
limit counts destinations of one publication, not values replayed to one target.
Each replay gets its own never-reused publication identity, a frozen source
version, shared immutable payload and delivery. The owner reserves 256 causal
publication identities before submission; unused identities are burned. Receipt
frontiers close the entire reserved range with the operation. Work is then
paged and drained by the existing claim/Finish or consume-before-QoS0-emission
machines. Later retained mutations cannot rewrite admitted work.

Recipe tags 10 (retained QoS1/2), 11 (retained QoS0) and 12 (subscription plus
replay) extend format1. Tags1–9 retain their exact historical semantics and
bytes. Live RETAIN decisions are frozen in the new admission's target bitmap;
work pages and outgoing effects carry the frozen flag. SQLite schema8 explicitly
refuses historical schemas before mutation; no migration/reset is supplied.
Retained rows, causes, flags, producer fields and cross references are read under
the existing typed, pre-allocation budgets plus the inventory bounds.

## Scope

No Message Expiry, Will, shared subscriptions, Subscription Identifiers or
outgoing QoS2. Replay duplicates from distinct requested filter occurrences are
intentional; live overlap remains aggregated. Local QoS0 publish completion is
not evidence of commit or subscriber receipt. New receptions are system tests,
not an extension of the oracle's historical qualifying QoS2 scope.
