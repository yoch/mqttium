# 0086 — The broker publishes its statistics under `$SYS`, from memory

Status: **Accepted** (26 December 2026, by the project owner). Applies to
`mqttiumd-core` (`owner/broker_topics.rs`) and `mqttiumd` (`runtime/sys_tree.rs`).

## Decision

1. **The names and the forms are Mosquitto's,** under `$SYS/broker/`, so that
   what reads a Mosquitto reads this broker. `sys_interval` is the time between
   two readings: 10 seconds by default, 0 for no topic.

2. **They are live messages at QoS 0, made from memory.** Nothing of them is
   stored. A new subscription is owed each present value, with RETAIN 1, where
   it would be owed a retained message.

3. **A figure that the broker does not have is not published.** The memory of
   the process, the packets that wait to leave and the shared subscriptions
   have no topic.

4. **Who reads them is decided as for any topic.** Without an access file, every
   client may. A filter that begins with a wildcard does not match them
   (MQTT-4.7.2-1). No client may publish there (record
   [0081](0081-access-rules.md)).

5. **A message pays nothing for them.** Each thread adds up what it does in its
   own memory and says it once a pass. While nobody subscribes, the broker does
   not wake up to read them.

## Why

Home Assistant, Telegraf and the Prometheus exporters watch a Mosquitto by these
topics. A site that moved to this broker lost them without a word: the
subscription was granted, and nothing came.

Mosquitto publishes them as retained messages at QoS 2. Done so here, each
reading would write some fifty rows in a durable store, every ten seconds, for
values that a restart makes worthless.

## Consequences

- A client that is away gets no value of that time. It gets the present ones
  when it subscribes again; a session that comes back without subscribing gets
  the next ones that change.
- The counts of the stored and of the retained messages do not include these
  topics, as Mosquitto's do.
- An access rule for `#` does not give them, one for `$SYS/#` does.
- A changed `sys_interval` waits for a restart, as the other settings do;
  Mosquitto reloads it.
