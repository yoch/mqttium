# 0032 — Durable retained values and frozen replay

Status: **Accepted** (21 November 2026, by the repository owner).

Amended 26 December 2026, by the project owner (a retained QoS0 message
goes to the connected sessions from memory; what the store keeps when it lacks
room; several retained QoS0 operations at once).

Amended 29 December 2026, by the project owner (a SUBSCRIBE opens a replay, which
its client reads in pages; the values kept for it).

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

The number of retained topics and the bytes of the stored messages are settings,
100,000 topics by default. Old values still owed to a recipient or to a replay
remain charged. Net replacement/clear is checked transactionally.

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

## Replay

A SUBSCRIBE copies no retained value. Its commit writes the route changes and
opens one replay for each filter occurrence that the table selects and that
matches a topic, or it refuses the whole update. A replay gives what was
retained at that commit, its cutoff, at the QoS and with the options granted
then: each value once, in the order of the topics. No number of retained topics
refuses a SUBSCRIBE.

The owner asks for a replay page by page, 64 topics at most, once its client has
few copies left to read. A page is one operation: its copies, each with its own
never-reused publication identity, a frozen source version and a shared
immutable payload, and the place where the replay goes on commit together. The
identities that a page reserved and did not use are burned; receipt frontiers
close the entire reserved range with the operation. The copies are drained by
the existing claim/Finish or consume-before-QoS0-emission machines. Later
retained mutations cannot rewrite admitted work.

A value that is replaced or cleared stays in the store until every replay open
at that time has ended; one that has expired does not. The values kept have an
eighth of the stored messages in number and a ninth in bytes. Past it the oldest
leave: no publisher is refused, the replays pass over them, their clients get
the newer value as a live message, and the journal counts them
(`replay_overtaken`).

A replay belongs to the session: it goes on when its client comes back and after
a restart. UNSUBSCRIBE ends those of its filter, the end of the session all of
them. A session has no more replays open than it may have subscriptions; past
that its SUBSCRIBE is refused for a quota.

Recipe tags 10 (retained QoS1/2), 11 (retained QoS0) and 29 (a page of a replay)
extend format1; 12 is no longer used. Tags1–9 retain their exact historical
semantics and bytes. Live RETAIN decisions are frozen in the new admission's target
bitmap; work pages and outgoing effects carry the frozen flag. SQLite schema8 explicitly
refuses historical schemas before mutation; no migration/reset is supplied.
Retained rows, causes, flags, producer fields and cross references are read under
the existing typed, pre-allocation budgets plus the inventory bounds.

## Scope

No Message Expiry, Will or outgoing QoS2. A shared subscription is given no
retained message; a copy has the Subscription Identifier of its subscription
(record 0031). Replay duplicates from distinct requested filter occurrences are
intentional; live overlap remains aggregated. Local QoS0 publish completion is
not evidence of commit or subscriber receipt. New receptions are system tests,
not an extension of the oracle's historical qualifying QoS2 scope.
