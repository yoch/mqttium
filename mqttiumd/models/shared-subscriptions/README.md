# The member of a group that gets a message

`MSharedSubscriptions` models the shared subscriptions (MQTT 5.0, 4.8.2): which
member of a group gets a message, and what becomes of the copy. It is a TLA+
model of two groups on one topic and of three clients at most. It proves nothing
of the Rust code and replaces none of its tests.

## The rule

A group gets one copy of each message. One pass over its members, which begins
after the last one chosen, takes

1. the first that is connected and has room in its window;
2. else the first that is connected and has room in its queue;
3. else the first that is away and has room in its queue.

A member is passed over if it may not read the topic, if its session ends with
the connection that it has lost, or if it is away and the message is at QoS 0.
The message is lost for the group if nobody can take it.

The copy is that of its member from then on. Nobody else gets it: neither when
its client refuses it, nor when it leaves, nor when its session ends.

Members connect, close, come back, end, answer, refuse, subscribe and
unsubscribe between two messages, in any order. The choice itself is one step:
the broker makes it for a message while nothing else changes.

## Properties

| Property | Meaning |
| - | - |
| `OneCopy` | A group gets one copy of a message at most, whoever refuses it or leaves. |
| `TheBestIsChosen` | The member chosen is one of those that do best, and the message is lost for a group only if none of its members can take it. This is read in the queues once the message is given, without the pass. |
| `EachInTurn` | A member that does as well as those chosen waits for each of the others once at most. |
| `WithinTheBound` | A queue holds no more than its bound, also when a client gets several copies of one message: one for itself, and one for each group. |

## Correspondence

| Model action | In the code | Replay |
| - | - | - |
| `Publishes` | `Owner::choose_receivers`, then `Owner::apply_draft` | `a_group_chooses_the_first_member_that_does_best` (`mut-a-full-member-ends-the-pass`, `mut-one-that-is-away-is-as-good`, `mut-a-queue-is-as-good-as-a-window`, `mut-one-that-is-away-is-chosen-at-qos-0`, `mut-a-session-that-ends-is-chosen`); `the_members_of_a_group_get_its_messages_in_turn` (`mut-the-turn-does-not-pass`); `the_copies_of_a_message_count_together_in_a_queue` (`mut-copies-of-one-message-do-not-count`) |
| `Refused` | a plan that is given up: its draft is not applied | `a_group_chooses_the_first_member_that_does_best` (`mut-a-refused-plan-passes-the-turn`) |
| `Refuses` | PUBACK or PUBREC with 0x80 or more | `a_message_refused_by_a_puback_goes_to_nobody_else`, `a_message_refused_by_a_pubrec_goes_to_nobody_else` (`mut-a-refused-copy-goes-to-another`) |
| `Closes`, `Ends` | the connection closes; the session ends, and its messages with it | `a_started_qos2_delivery_stays_with_its_member` (`mut-a-copy-moves-when-its-client-leaves`, `mut-a-copy-moves-when-its-session-ends`) |
| `Answers`, `ComesBack` | an acknowledgement; the client comes back to its session | none |
| `Changed` | `Groups::edit`, for a SUBSCRIBE or an UNSUBSCRIBE | none |
| `Done` | none: every message is published | none |

`a_group_chooses_the_first_member_that_does_best` compares the choice with the
rule, written member by member, on 400 random groups. The mutants of the choice
are among what it tells apart.

## What is not here

- The messages that a delivery thread has finished and that the broker still
  counts: the choice asks for them when a queue looks full.
- A client that takes over a connection, and the commit of a message in the
  store: the other models have them.
- The messages of a session that ends could go to other members, except those at
  QoS 2 that were sent (MQTT-4.8.2-5). They go with their session.
