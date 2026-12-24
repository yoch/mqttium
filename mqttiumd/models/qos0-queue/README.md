# A message published at QoS 1 or 2 and sent at QoS 0

For a client whose subscription is granted QoS 0, a message is a QoS 0 message,
whatever the QoS at which it was published. One published at QoS 1 or 2 waits
for its commit. One published at QoS 0 does not go to the store, and has to
leave after it all the same, when both come from one client on one topic.
`MQos0Queue` states the rule that keeps them in the order of reception, and
`MQos0Room` that the room it takes comes back to those that wait for it.

`qos0-hold` has the order of the messages *published* at QoS 0, and the lane
that is closed while a stored row has to go first. That rule is taken from it
here, in one step.

## The rule

- **One queue for each client and topic**, in the coordinator, while a command
  of that client on that topic has no answer. A command is a PUBLISH at QoS 1
  or 2, or the Will of the client. It enters when it is given to the store, and
  leaves once it is first and its commit is known. A message at QoS 0 enters
  behind it, or leaves at once if there is no queue. The key is the client, not
  its connection (`mut-wait-tied-to-the-connection`), and a command known early
  waits for the one before it (`mut-second-command-before-the-first`). A
  refused command leaves the queue and nobody gets it.
- **A copy or a row is decided once**, in the step that gives the command to the
  store: a connected reader gets a copy in memory, an absent one a row. The
  connection of the reader begins and ends in other steps, before or after.
- **A connected reader never gets a row**, even if it is slow. Each row is then
  older than every message received since the reader is back, which is what the
  closed lane of `qos0-hold` needs. With rows for a reader that is late, a row
  passes the older messages of its lane (`mut-late-reader-gets-a-row`).
- **A reader that comes back** closes its lane for the commands given to the
  store while it was absent and still open
  (`mut-return-asks-for-no-command`), until their rows were sent.
- **A copy belongs to a connection** and ends with it. It does not go to the
  next one, where it would come behind newer rows
  (`mut-copy-follows-the-session`).
- **A connection is marked as soon as its end begins**, before the wait for what
  its client had sent and for its shard. From then on the reader counts as
  absent: a command has a row, which a session that stays gets
  (`mut-absent-reader-gets-a-copy`). The shard still knows the connection, and
  may read that row before it hears of the end. A marked connection takes no row
  (`mut-marked-connection-takes-a-row`), not even one that was read before the
  mark, for an earlier absence (`mut-mark-seen-with-the-rows-only`): the shard
  looks at the mark for each row. The mark is that of a connection, not of a
  session, and is set before the next command is planned. So whoever finds a row
  given to the store since sees the mark.
- **The oldest message gives its place**: in the queue the oldest at QoS 0, in
  the lane the oldest whatever it is. The last value sent is the last one
  published (`mut-newest-is-dropped`).
- **A message at QoS 1 or 2 keeps its room until it leaves its queue**, which is
  a later step than that of its answer. One that finds no room is refused, and
  its client waits. The step that takes a message out of a queue says that it
  gave room back, as an answer does: if it does not, and no other answer is to
  come, nobody tries the refused message again
  (`MQos0Room-mut-leave-wakes-nobody`).

## What it leaves out

- One reader and one topic. The queues of two clients or two topics share
  nothing but the lane of the reader and its reads: a message of another
  publisher stands for them.
- The bytes: the places are counted, not what the messages weigh. In
  `MQos0Room` a message at QoS 0 has none, since it gives way to one at QoS 1
  or 2.
- That the step that empties the queues is asked for. `MQos0Room` takes it as
  given that it comes (`FairSpec`).
- A command that is fenced. It is refused here: its client had no
  acknowledgement, and sends it again.
- That a Will is stored after the messages that its client sent before it. It
  is a command like the others here, in the order of reception. In `MQos0Room`
  there is none: no exchange holds its room, so once its commit is known it
  gives way as a message at QoS 0 does.
- A restart: the queues and the copies end with the process, and so do all the
  connections. The rows stay, as for a reader that is absent.
- The time between the loss of a transport and the mark. The reader passes for
  connected meanwhile, and what is sent to it then is lost, as any message at
  QoS 0. So is a row whose removal the store was asked for before the mark, to
  send it: here that is one step.
- A reader granted QoS 1 or 2. It gets the messages at these QoS from its
  session, and only those at QoS 0 from the queue. That a message which an
  answer lets leave goes out before the next answer is handled is tested, not
  modelled (`a_message_that_waits_leaves_between_two_answers_of_one_commit`).
- What `qos0-hold` proves of the lane and its reads: each is one step here.
- The copies that a SUBSCRIBE brings can pass live messages that have not left:
  the known gap of `qos0-hold`. A message that waits in a queue has not left.

Without shards there is no queue between the coordinator and the lane. Those
behaviours are among the ones checked: the steps in which it is empty.

## Correspondence

The queue is `owner/qos0_queue.rs`.

| Model action | Code | Replay |
| - | - | - |
| `ReceiveCommand` | A PUBLISH at QoS 1 or 2 (`Owner::plan_admission`), or a Will (`Owner::plan_will_page`), is given to the store: a copy for each connected session at QoS 0, a row for the others (`Owner::take_connected`). | `only_an_absent_reader_has_a_row`, `a_will_waits_for_the_messages_of_its_client`, `a_will_comes_between_the_messages_of_two_connections` |
| `ReceiveLive` | A PUBLISH at QoS 0 (`Owner::plan_qos0_packet`, `Owner::plan_retained_qos0`): it leaves at once, or waits in the queue of its client and topic (`Owner::plan_queue_wait`). | `a_message_at_qos0_waits_for_the_one_at_qos1_before_it`, `a_retained_message_waits_for_the_one_before_it` |
| `Reconnect` | A takeover, or a new connection of the publisher, with a Clean Start or not. | `a_message_waits_for_those_of_an_earlier_connection_of_its_publisher`, `a_message_comes_after_those_of_the_connection_before` |
| `Commit` | The store takes the commands in the order of its ordinary lane. | `a_message_at_qos0_comes_after_the_one_before_it` |
| `Answer` | The coordinator applies the answer of a command (`Owner::plan_queue_answer`): what leaves the queue goes to the lanes (`Owner::plan_queue_leave`); for a row, the hold (`Owner::stored_qos0_known`), then the request to read. | `a_message_known_early_waits_for_the_one_before_it`, `a_refused_message_leaves_its_queue` |
| `Mark` | The end of a connection begins (`Runtime::no_longer_reads`): the coordinator marks it (`Owner::connection_leaves`), and its shared state. | `a_message_sent_while_the_end_waits_is_kept` |
| `Leave` | The connection of the reader ends in the coordinator (`Owner::plan_closed_qos0`), once its shard has let it go. | `only_an_absent_reader_has_a_row` |
| `Return` | The settings of the new connection are installed (`Owner::hand_discovery_owed`): it asks whether a command that owes it a row is open (`Owner::stored_qos0_open`). | `a_reader_that_comes_back_gets_its_row_first`, `a_reader_that_comes_back_waits_for_every_open_message` |
| `Take` | The shard takes the next message of the queue (`DeliveryShardWorker::handle_coord_message`). | `a_message_at_qos0_comes_after_the_one_before_it` |
| `Drain` | The first message of the lane is sent (`Owner::plan_qos0_continue`). | `a_copy_ends_with_the_connection_of_its_reader` |
| `ReadRows` | A read of the rows starts (`Owner::plan_work`). | `a_reader_that_comes_back_gets_its_row_first` |
| `SendRow` | A row is consumed, unless the connection is marked, which a shard looks at before each turn of work, and sent (`Owner::plan_work`, `Owner::plan_qos0_consumed`). | `a_reader_that_comes_back_gets_all_in_order` |
| `Done` | Nothing is left to do. | none |

Of `MQos0Room`:

| Model action | Code | Replay |
| - | - | - |
| `Receive` | A PUBLISH at QoS 1 or 2 is tried: it is given to the store, or refused for want of room (`Owner::plan_queue_room`). | `a_message_refused_for_the_room_of_one_that_waits_goes_after_it` |
| `TryAgain` | The runtime tries the deferred packets again, from the oldest to the first that cannot be served (`Runtime::retry_deferred`). | `a_message_waits_for_the_room_of_the_one_before_it` |
| `AnswerIsApplied` | The coordinator applies the answer of the store (`Owner::queue_answered`): the lease returns its bytes (`Owner::return_payload`), and the queue counts them. | `a_committed_message_that_waits_counts_once` |
| `LeaveQueue` | A message leaves its queue in a step of the continuation (`Owner::plan_queue_leave`), which gives room back (`Owner::queued_qos0_leaves`). | `a_message_refused_for_the_room_of_one_that_waits_goes_after_it` |
| `Done` | Every message was sent. | none |

## Configurations

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-queue` | Four messages, two at QoS 0, the publisher on two connections, commands refused, an answer that comes late, a queue and a lane that fill | every invariant and no deadlock |
| `repaired-reader` | Three messages, commands refused, and a reader that leaves and comes back | the same |
| `repaired-reader-twice` | Two messages, one at QoS 0, commands refused, and a reader that leaves and comes back twice | the same |
| `repaired-reader-with-room` | Four messages, the same reader, and room for all of them | the same |
| `repaired-others` | Four messages, one at QoS 0 and one of another publisher, and the same reader | the same |
| `mut-wait-tied-to-the-connection` | A message at QoS 0 waits only for those of its own connection | `InOrder` violated |
| `mut-second-command-before-the-first` | A command leaves when its commit is known, even if it is not first | `InOrder` violated |
| `mut-copy-follows-the-session` | A copy goes to the next connection of the reader | `InOrder` violated |
| `mut-return-asks-for-no-command` | A reader that comes back does not ask for the open commands | `InOrder` violated |
| `mut-absent-reader-gets-a-copy` | A reader whose connection is marked still gets copies | `NoCommandIsLost` violated |
| `mut-marked-connection-takes-a-row` | The shard sends the rows it has read to a marked connection | `NoCommandIsLost` violated |
| `mut-mark-seen-with-the-rows-only` | The shard looks at the mark when it reads the rows, and not when it sends them | `NoCommandIsLost` violated |
| `mut-newest-is-dropped` | A full queue drops the message that arrives | `TheNewestIsSent` violated |
| `mut-late-reader-gets-a-row` | A connected reader gets a row if something waits for it | `InOrder` violated |
| `reach-wait-across-connections` | A message of the second connection waits for one of the first | reached |
| `reach-known-command-waits` | A command waits with its answer known | reached |
| `reach-row-open-at-the-return` | The reader is back before the store has its row | reached |
| `reach-row-kept-for-the-next` | The shard has read a row for a marked connection, and leaves it | reached |
| `reach-row-sent-before-its-answer` | A row is sent before the coordinator has handled its answer | reached |
| `reach-copy-without-its-connection` | A copy reaches the shard after its connection ended | reached |
| `reach-copy-is-dropped` | A full lane drops the copy of a command | reached |

Of `MQos0Room`:

| Configuration | Workload | Expected |
| - | - | - |
| `repaired` | Five messages of two clients, and two places | every invariant and no deadlock |
| `repaired-liveness` | The same | `EveryMessageIsAccepted` holds |
| `mut-leave-wakes-nobody` | A message that leaves its queue does not say that it gave room back | `EveryMessageIsAccepted` violated |
| `reach-only-a-queue-can-help` | A message is refused, and no answer is to come | reached |
