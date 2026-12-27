# 0087 — The messages of a session that ends with its connection stay in memory

Status: **Accepted** (27 December 2026, by the project owner). Applies to
`mqttiumd-core` (`owner/lines.rs`), `mqttiumd-contract` (`window.rs`) and
`mqttiumd` (`net/window.rs`). It completes records 0023, 0025, 0026, 0040, 0041,
0046, 0048, 0055, 0056 and 0060.

## Decision

1. **A session that ends with its connection has none of its messages in the
   store,** in the three modes of persistence. These are the sessions opened with
   Clean Session 1 in MQTT 3.1.1, or with a Session Expiry Interval of 0 or none
   in MQTT 5. Their messages at QoS 1 and 2 stay in memory. The connection gives
   them their Packet Identifiers and follows their acknowledgements. Only the
   retained messages that a new subscription is owed still pass through the store,
   until the connection has them. This is decided once, when the session opens: a
   client that takes up a session that was kept has its messages in the store,
   whatever it asks of its end.

2. **A client is promised the same as before:** the same messages at the same QoS,
   those of a publisher on a topic in their order, and the PUBACK and PUBREC in the
   order of reception (record 0050). A session that outlives its connection has all
   its messages in the store, as before. So has a retained message.

3. **A PUBLISH that leaves nothing to store waits for no store.** It is
   acknowledged once it is in the memory of its receivers, if it is not retained,
   if none of its receivers has a session that outlives its connection and, at QoS
   2, if the session of its publisher does not either. Any other PUBLISH is
   acknowledged after its commit, and reaches all its receivers after it, as
   before.

   This is how the rules of chapter 1 are read. ACK-001 forbids a positive answer
   before the commit that justifies it: nothing here has a commit. ADM-004 asks that
   the obligations be committed before PUBREC: these are the obligations that a
   restart must keep. ACK-004 asks that what allows a PUBLISH or a PUBREL to be
   resumed be kept before it is sent: such a session is never resumed.

4. **These messages have a limit of their own,**
   `mqttiumd_clean_session_messages_limit`: 6 % of the memory by default. In the
   modes `log` and `volatile` the stored messages take 19 % by default instead of
   25 %, so that the two together keep to a quarter of the memory. In the mode
   `durable` the stored messages are on the disk and keep 25 % of it.

5. **When this memory is full, the publisher waits. It is not closed,** in MQTT
   3.1.1 nor in MQTT 5. Its message waits at its own connection, unanswered, in one
   line for all in the order of arrival, and holds no other client. A Will and a
   retained message for a new subscription wait for nothing: the copy of a Will is
   lost for the receivers of point 1 if there is no room.

6. **What a client acknowledges, and its PINGREQ, pass its own PUBLISH that
   waits,** for this memory, for the store or for a place in the window. A
   PUBLISH, a SUBSCRIBE, an UNSUBSCRIBE and a DISCONNECT keep their place.

7. **A receiver that takes nothing does not hold the others.** While a publisher
   waits for this memory, a receiver that has taken no byte for 2 seconds, or that
   has all it may have and has acknowledged nothing for 2 seconds, loses the
   messages that it was not sent, and those that come while the memory is full. If
   what it was sent still fills the memory, it is closed 2 seconds later
   (`write_room_needed`). A client that sends before it reads is not closed for
   that: one of its messages passes first. If nothing finds room for 4 seconds, the
   slowest receivers are treated the same. While there is room, nobody is judged.
   These times are not settings.

8. **A receiver with `max_queued_messages` waiting misses the next message,** as
   before and as with Mosquitto.

## Why

No restart could ever read these messages. Both versions of MQTT end such a session
with its connection ([MQTT-3.1.2-6] in MQTT 3.1.1, section 3.1.2.11.2 in MQTT 5),
and the broker erased them at its start before it served anybody. Each of them cost
all the same a row, a claim, an end and their commits, and its publisher waited for
the disk.

One publisher, four receivers, 16 bytes, sessions that end with their connection, on
a machine of four cores at 2.4 GHz:

| Mode, QoS | Messages received a second, before | After | Instructions for each, before | After |
| - | -: | -: | -: | -: |
| `durable`, 1 | 9,500 | 435,000 | 133,400 | 6,100 |
| `durable`, 2 | 4,200 | 230,000 | 224,300 | 9,700 |
| `log`, 1 | 16,100 | 428,000 | 35,100 | 6,100 |
| `log`, 2 | 8,300 | 230,000 | 66,900 | 9,700 |
| `volatile`, 1 | 114,000 | 423,000 | 27,700 | 5,800 |
| `volatile`, 2 | 63,700 | 219,000 | 51,000 | 9,400 |

One run of 6 seconds for each, the clients on the same machine. With sessions that
are kept nothing changes: 9,300 a second before and after in `durable`, 19,800 and
18,800 in `log`.

## Consequences

- A crash of the broker loses the messages under way of these sessions, as before:
  it ends the sessions themselves. Their publisher may have had its PUBACK.
- The losses of points 7 and 8 are counted and written in the journal
  (`session_queue_dropped`). At the level `audit`, the PUBACKs of these messages are
  counts and not one record each.
- `messages/stored` and `store/messages` under `$SYS` count these messages with the
  stored ones, each once, until it is written to its last receiver.
- What a connection does with its identifiers and the answers to them is proved
  with Kani, for every size and content of its window (`proofs/window`): an
  identifier is given to one message at a time, and an answer moves only the
  exchange that it names. The memory and its line of publishers have two
  models, and the retained copies that meet the messages in memory a third
  (`models/memory-room`, `models/held-live`). Models are not proofs of the code.
