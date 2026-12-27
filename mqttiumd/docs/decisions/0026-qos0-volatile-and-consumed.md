# 0026 — Volatile QoS 0 and consumed durable obligations

Status: **Accepted with amendments** (21 November 2026, decided under the
repository owner's delegation on the advice of the independent audit of
`8e4303d`). This bounded product increment preserves ARC-025 and does not
qualify all MQTT/P1/P2 semantics or accept historical proposals.

Amended by 0063 (accepted): the owner emits QoS 0 by a window per
connection and the next frames as their writes complete, so a burst alone
no longer meets the output saturation this record names; past what a
connection may keep waiting, the drop is the owner's. A matching retained
replay due on an accepted subscription keeps its turn on the live generation.

Amendment of acceptance (21 November 2026).
Keep the bounded 100 ms durable-work rescan until a replacement preserves or
rediscovers every outstanding obligation across a full input queue and
restart. Measure the fallback's cost and maximum detection delay. Record
0048 states the capacities of the runtime and their derivation; the sixteen-
connection numbers below describe the bounded qualification profile.

Amended 26 December 2026, by the project owner (a connected recipient
at QoS 0 is served from memory, whatever the QoS of the publication, and in
which order).

Amended 26 December 2026, by the project owner (the order holds for a
Will at QoS 1 or 2 too).

Amended by 0041 (record 0047): a QoS 2 request is granted QoS 2; "QoS 2
requests grant 1" below no longer holds.

Note (21 November 2026): the budgets this record states for sixteen connections are
the bounded profile of `runtime::Limits`. The connection limit is an option
since record 0046 (proposed), and the queues sized for sixteen connections
grow with it.

Amended by 0087 (accepted): the obligations at QoS 1 and 2 are those of the
recipients whose session outlives its connection.

Initially QoS 0, non-retained publications use VolatilePublicationId
(source ConnectionKey and ingress order), immutable shared payloads and
bounded owner fanout. No MQTT identifier, store recipe/receipt, receive
credit, durable claim or AwaitPuback is manufactured. Absent destinations
are dropped; capacity, peer packet limit, output saturation and closed/failed
transports lead to explicit owner Qos0Dropped decisions. Accepted effects
are transferred once; a failed or ambiguous write never permits replay on
another connection. An incomplete frame completes or closes that transport.

A connected session receives a publication made at QoS 0 with RETAIN by the
same queue, and a Will that it gets at QoS 0 once the command of the Will is
committed. The store holds a message published at QoS 0 for a session in two
cases only: it was published while the session was absent, or it is a copy
that its SUBSCRIBE asked for. The live messages of a session wait until
every one of these has been sent. A command that may still store one when
the session comes back holds them too, until its last answer. One case is
outside this order: a client that sends a SUBSCRIBE again while messages at
QoS 0 are on their way to it may get the retained value, with RETAIN 1,
before those that had not left yet. After an answer of the store that was
lost, it may also get, with RETAIN 1, the value that the store held before
a message that it already has; the stored value then comes to it again. The
last value it gets is still the right one, unless a message for it was
dropped for want of room.

Durable QoS 1/2 admissions atomically create every obligation whose
effective QoS min(published, granted) is 1 or 2, and one at QoS 0 for each
recipient that is absent when the command is given to the store. A recipient
that is connected then, and whose effective QoS is 0, gets the message from
memory once the commit is known, by the queue of every QoS 0 message. What
one client publishes on one topic leaves for it in the order of reception
(MQTT-4.6.0-5 in MQTT 5, MQTT-4.6.0-6 in MQTT 3.1.1): a QoS 0 message waits
for the commands of its publisher on its topic that are still open.

The retained messages of a topic, the retained Wills among them, leave from
memory in the order of reception, whoever published them and at whatever
QoS: the recipients granted QoS 0 end on the value the store holds. A
recipient granted QoS 1 or 2 gets the messages of these QoS from its session
and the others from memory, in the same two orders. This holds for a recipient
that keeps up: its session is up to date, and there is room in its window and
in its connection. It does not hold for one that is behind, nor when the store
is near its limit or its answer is lost.

QoS 0 obligations survive an absent recipient as a bounded profile choice.
Online work loads their bytes into bounded RAM, then ConsumeDelivery commits
conditional removal/reference collection and a receipt before one volatile
attempt on the original generation. Unknown outcomes retain OperationId and
resolve/fence. Consumed work never reconstructs emission from a historical
receipt after restart. Consumption may precede a crash/close and lose the
message; it never authorizes duplicate emission. No claim/PI/window is used.

Canonical format 1 preserves kinds 1–5 byte for byte, including kind 3's
legacy implicit QoS 1 mutation. New kind 6 ConsumeDelivery contains operation32,
publication32/index4, target8 and targetRevision8. Its DeliveryConsumed fact
contains publication32/index4/target8 (44 bytes; SQLite decision 7).
Kind 7 UpdateSubscriptions contains operation32/session8/sessionRevision8/
routeRevision8/count1, then action1/topicLength2/topic. Action 0 removes,
1 grants QoS 0 and 2 grants QoS 1. QoS 2 requests grant 1. Route replacement
is atomic and never changes already admitted obligations' QoS. Work and
recovery metadata explicitly carry QoS; a claim is valid only for QoS 1.
SQLite schema 3 refuses schema 2 before write-affecting pragmas; there is no
implicit reset or reinterpretation of existing recipes.

Owner bounds initially reuse 128 entries/references and 4 MiB as a separate
volatile fanout budget; effects remain in the bounded Outbox and carry exact
connection/occurrence identity. The runtime schedules a bounded deduplicated
fair ready-work continuation only after useful facts unblock it. The 100 ms
scan remains a lost-notification fallback, not per-message pacing. No live
MQTT retransmission timer is added. Typed readers validate durable domains
before filtering work; invalid data never becomes empty work.

New QoS 0 reception is system-test-only. Existing oracle qualifications,
proof/model limits and proposed decisions remain unchanged. The product
transition registry continues to declare incomplete guard partitions.
