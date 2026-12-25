# The connection that gets the answer to a message

`MAnswerConnection` models a client that sends a message at QoS 1 or 2, leaves
and comes back to the same session while the store works. It then owes a copy
of what has no answer yet (MQTT-4.4.0-1). The store may answer before that copy
arrives, after it, or never.

A client may use a Packet Identifier again as soon as it has read the answer.
So an answer must not reach it while a copy of the same packet is on its way.

## The rule

**An answer goes only to the connection that carried the packet it answers, and
a copy takes the answer with it.** This holds for PUBACK, PUBREC and PUBCOMP.

- An answer that has no connection to go to is not kept. At QoS 1 the exchange
  ends, and the copy is a new message for the broker: it is stored again, which
  QoS 1 allows. At QoS 2 the exchange waits for its PUBREL, and the copy gets
  the PUBREC.
- A copy that finds its command under way creates no other. It gets the answer.

## What happens without it

`released-qos1` sends every answer to the connection of the moment:

1. The client sends M1. It leaves and comes back while M1 is being stored.
2. It sends its copy of M1, as it must. M1 is stored, and the PUBACK goes to the
   new connection before the copy has arrived.
3. The client reads the PUBACK. The identifier is free, and M2 takes it.
4. The copy opens a new exchange, and M2 arrives while that one is being stored.
   M2 is taken for another copy.
5. The copy is stored, and its PUBACK goes out. The client takes it for the
   answer to M2, which nobody ever stores.

`released-qos2` shows the same confusion with a second PUBCOMP.

**To keep the client away until the store has said something is not enough**
(`mut-the-return-waits-for-the-first-answer`): the first answer may be that the
outcome is unknown, and the true one comes later.

## Two cases

- **A client that comes back twice.** The last copy takes the answer. The
  `repaired-*` configurations have three connections, and
  `reach-a-client-that-comes-back-twice` reaches the case.
- **A client that comes back and sends no copy** breaks MQTT-4.4.0-1 and gets no
  answer, as if the answer had been lost with the old connection
  (`repaired-qos1-no-copy`, `repaired-qos2-no-copy`). At QoS 1 nothing stays in
  the broker. At QoS 2 the identifier stays taken until the session ends
  (`reach-an-identifier-stays-taken-without-its-copy`), as for any PUBREC that
  is lost. A client that uses the identifier for another message meanwhile
  breaks MQTT-2.2.1-3.

## Properties

| Property | Meaning |
| - | - |
| `DoneIsStored` | What the client takes for delivered is stored. |
| `NothingIsLost` | The same, less what is still on its way to the broker. |
| `AnswerMeetsItsMessage` | Each answer that the client reads speaks of the message that it waits for. |
| `StoredOnce` | At QoS 2 a message is stored once, whatever the copies. |
| `NothingIsRefused` | A client that keeps to the protocol is not refused. |
| `NothingIsLeft` | At QoS 1 nothing stays in the broker once the store has answered. |
| `EachMessageIsDone` | A client that sends its copies gets every answer, if each outcome is known one day. |

The safety properties need no fairness: they hold while an outcome stays
unknown, for as long as it likes. Every configuration ends within seconds; the
largest has 421 distinct states.

## Correspondence

| Model action | In the broker | Replay |
| - | - | - |
| `Send`, `SendCopy`, `SkipCopy`, `ReadAnswer` | None: the client. | `a_message_sent_after_a_copy_is_not_taken_for_it` |
| `Leave`, `Return` | The end of a connection, and a CONNECT that resumes the session. What was on its way is lost. | `a_message_sent_after_a_copy_is_not_taken_for_it`, `the_copy_of_a_stored_message_gets_the_only_pubrec` |
| `ReadPacket` | `Owner::plan_packet` for a PUBLISH and for a PUBREL: a new exchange, a copy that joins its command, the PUBREC of a copy that comes late. | `the_copy_of_a_publish_takes_the_answer_with_it`, `a_pubrec_goes_only_to_the_connection_of_its_publish` |
| `Stored` | The answer of the store to an admission: `Owner::plan_answer_frame`. | `a_puback_goes_only_to_the_connection_of_its_publish`, `a_pubrec_goes_only_to_the_connection_of_its_publish` |
| `Released` | The answer of the store to a release: the PUBCOMP. | `a_pubcomp_goes_only_to_the_connection_of_the_last_pubrel` |
| `Unknown` | The store cannot tell what became of a command. | None. The outcome takes the way of the others once it is known. |
| `Over` | None: the end of the run. | none |

## What the model leaves out

- **One identifier.** The order of the answers of several exchanges, and an
  answer held for that order, are not here. A held answer follows the same rule
  (`a_held_answer_goes_only_to_the_connection_of_its_publish`).
- **An answer that refuses.** It takes the same way as one that accepts.
- **A restart of the broker.** The exchange of a message at QoS 2 then has no
  connection until a copy comes.
- **What the broker does before the rule.** There, the next connection of a
  client waits until its releases are answered. So the PUBCOMP of
  `mut-the-pubcomp-goes-to-the-current-connection` cannot leave. The rule does
  not lean on that wait.
