# A message published at QoS 1 or 2 and sent at QoS 0

For a client whose subscription is granted QoS 0, a message is a QoS 0 message,
whatever the QoS at which it was published. One published at QoS 1 or 2 waits
for its commit. One published at QoS 0 does not go to the store, and has to
leave after it all the same, when both come from one client on one topic.
`MQos0Queue` states the rule that keeps them in the order of reception, and
`MQos0Room` that the room it takes comes back to those that wait for it.
`MRetainedValue` adds the order of the retained messages of a topic, whoever
published them. `MStoredFirst` has the same order for a reader granted QoS 1,
which gets from its session what is published at QoS 1 or 2.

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
- **The oldest message gives its place**, in the queue as in the lane, whatever
  its QoS. The last value sent is the last one published
  (`mut-newest-is-dropped`).
- **A command gives its place only once it has its answer.** From then on it
  counts as the others that wait, and is chosen among them: it goes before a
  later message of its client (`mut-answer-drops-a-later-message`).
- **A message at QoS 1 or 2 that finds no room is refused**, and its client
  waits. What holds the room then is without its answer, or first in its queue
  and leaving. The step that takes a message out of a queue says that it gave
  room back, as an answer does: if it does not, and no other answer is to come,
  nobody tries the refused message again (`MQos0Room-mut-leave-wakes-nobody`).

## The retained messages of a topic

A topic with RETAIN holds a state, and several clients may set it. The store
has their messages in the order of reception, whatever their QoS. The connected
readers have to end on the same one, so their copies leave in that order too.
Without this rule `on` at QoS 1 waits for its commit while `off` at QoS 0 of
another client leaves at once (`mut-only-its-client-counts`): the readers end
on `on`, and the store holds `off`.

- **A retained message is open** from its reception until its last answer is
  known, if it is a command, and until its copies have left, if it has some.
- **The copies of a retained message wait** while an older retained message of
  its topic is open. This comes beside the queue of its client and topic. Both
  are the order of reception, so they never block each other.
- **One that waits counts as one without an answer.** `off` may itself wait for
  an older message of its own client, and the next retained message of another
  client waits for it (`mut-only-the-answers-count`).
- **A command without copies counts until its answer**, since its readers get
  it from their sessions then (`mut-a-command-without-copies-does-not-count`).
- **Nothing else waits**: not another topic (`mut-one-order-for-all-topics`),
  nor a message without RETAIN of another client
  (`mut-a-message-without-retain-waits-too`).
- **A message that will not leave is no longer open**, whether it was refused
  (`mut-a-refused-message-stays-open`) or gave way for want of room
  (`mut-a-message-given-up-stays-open`). It may have been the first of its
  queue, or in the middle of the order of its topic.
- **Whatever ends the wait of others asks for the step that serves them**: a
  refusal (`mut-a-refusal-asks-for-no-look`), a message that gives way to one
  that is received (`mut-a-loss-asks-for-no-look`) or to one that is stored
  (`mut-an-answer-that-drops-asks-for-no-look`), and one that leaves, for the
  queues of the other clients as well
  (`mut-a-message-that-leaves-asks-for-its-queue`).
- **What waits has a bound**, since a lost answer may hold many messages of the
  other clients. Each counts, but for the commands without their answer: these
  never give way (`mut-a-command-gives-way`), and all the others may
  (`mut-a-stored-message-keeps-its-place`).
- **The end of a publisher changes nothing** for what it had sent
  (`mut-an-end-takes-its-messages`), nor does its next connection
  (`mut-an-order-for-each-connection`).
- **A message is for the readers that were subscribed when it was received.**
  One that subscribes meanwhile gets the stored value, and none of the older
  copies (`mut-a-late-reader-gets-what-waits`). It gets the second issue of a
  message that the store did not have by then
  (`mut-a-second-issue-goes-to-nobody`), unless a later message of the same
  client came first. A second issue has its place in both orders as a message
  received then: behind the older ones that wait
  (`mut-a-second-issue-passes-what-waits`). A later command counts once it is stored, not when it is
  received: it may still be refused (`mut-a-note-ends-before-the-answer`). It
  has to be for this reader: one that subscribed after the command was received
  does not get it (`mut-an-answer-ends-every-note`).

A message on one topic is then held back by a command of that topic without an
answer, and by nothing else (`NobodyWaitsForNothing`). The core asks for each
answer that does not come, so each wait ends.

Two limits are kept as counterexamples. Both are of a reader at QoS 1, which
gets one part of the messages from its session and the other from memory:

- its session does not wait for memory. The answer to an older message is lost,
  that of a Will or of a message at QoS 1, and `off` waits for it. A later `on`
  at QoS 1 is stored and sent, and `off` comes after it
  (`known-limit-a-session-passes-what-waits`). With no lost answer it does not
  happen, since what an answer lets leave goes before the next answer
  (`mut-an-answer-does-not-wait`);
- memory waits for what its session has ready (`MStoredFirst`), and not for what
  it holds back. The session holds `on` back while an older message at QoS 1,
  not retained, has no answer, and a later `off` leaves
  (`known-limit-a-session-that-still-waits`). It is the same for a client whose
  window is full.

A reader that repeats its SUBSCRIBE gets the stored value, then the copies that
waited for it (`reach-a-value-twice`). It ends on the stored value.

## What it leaves out

- One reader and one topic. The queues of two clients or two topics share
  nothing but the lane of the reader and its reads: a message of another
  publisher stands for them.
- The bytes: the places are counted, not what the messages weigh. A message at
  QoS 1 or 2 holds its text until its answer, and counts each of its receivers
  if it waits after that. In `MQos0Room` a message at QoS 0 has no place, since
  it gives way to one at QoS 1 or 2.
- That the step that empties the queues is asked for. `MQos0Room` takes it as
  given that it comes (`FairSpec`).
- A command that is fenced. It is refused here: its client had no
  acknowledgement, and sends it again.
- That a Will is stored after the messages that its client sent before it. It
  is a command like the others here, in the order of reception. In `MQos0Room`
  there is none: no exchange holds its room.
- A restart: the queues and the copies end with the process, and so do all the
  connections. The rows stay, as for a reader that is absent.
- The time between the loss of a transport and the mark. The reader passes for
  connected meanwhile, and what is sent to it then is lost, as any message at
  QoS 0. So is a row whose removal the store was asked for before the mark, to
  send it: here that is one step.
- A reader granted QoS 1 or 2: `MStoredFirst` has it.
- What `qos0-hold` proves of the lane and its reads: each is one step here.
- The copies that a SUBSCRIBE brings can pass live messages that have not left:
  the known gap of `qos0-hold`. A message that waits in a queue has not left.

Of `MStoredFirst`:

- The connection of the reader that ends, or takes no more. A message at QoS 0
  then waits in its lane or is lost, and a stored one may come before it: that
  is as a full window.
- A second issue of a retained message at QoS 0, which `MRetainedValue` has, and
  a refusal for want of room (`MQos0Room`).
- The bound on the copies that one step sends: here any number of them may wait
  for a later step.

Of `MRetainedValue`:

- The bytes. What waits is counted in places, and the queue whose oldest gives
  way is any of them, not the one that holds the most. Without room the readers
  may end on an older value: that of the message that gave way is missing, and
  the journal has the loss.
- The room of a second issue that waits. In the code it counts as the others,
  and may give way: the journal has the loss.
- A message that ends the second issue of an older one, then gives way itself:
  the reader gets neither, as in `retained-order`.
- The readers that leave, and those that come back: `MQos0Queue` has them. The
  lanes behind the queues are one step.
- Shared groups, and QoS 2, which is a command as QoS 1 is.
- A store that never answers. What waits on such a topic waits as long as it
  does.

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

Of `MStoredFirst`:

| Model action | Code | Replay |
| - | - | - |
| `ReceiveCommand` | A PUBLISH at QoS 1 or 2 is given to the store (`Owner::plan_admission`), with a claim for each reader that can have one (`Owner::local_claims`, `Owner::delegated_claims`). | `a_reader_at_qos1_has_a_message_before_the_next_one_at_qos0` |
| `ReceiveLive` | A PUBLISH at QoS 0 leaves, or waits behind the commands of its client on its topic that have no answer (`Owner::commands_ahead`), or behind what the queues hold (`Owner::waits_in_queue`). | the same, and `a_reader_at_qos1_gets_the_messages_of_one_order_in_it` |
| `Leave` | The first message that nothing holds back leaves its queue (`Owner::plan_queue_leave`). | the same |
| `Commit` | The store takes the commands in the order of its ordinary lane. | the same |
| `Answer` | The coordinator applies the answer: a claimed copy is ready, or its shard is told. What may leave its queue leaves first (`Owner::queued_qos0_ready`). | `a_message_that_waits_leaves_between_two_answers_of_one_commit` |
| `Take` | The shard gives its core what it was told, in the order it came (`DeliveryShardWorker::drain_waiting`): a copy once the messages at QoS 0 before it have left. | `what_waits_in_a_shard_leaves_in_the_order_it_came` |
| `ReadRows` | A page of the rows that no commit claimed (`Owner::plan_work`). | `a_message_at_qos0_passes_what_a_reader_at_qos1_cannot_get_yet` |
| `SendCopy` | A stored message goes to its reader, in the step of its answer, in a turn of its session, or before a message at QoS 0 (`Owner::plan_ready_first`). | `a_reader_at_qos1_has_a_message_before_the_next_one_at_qos0` |
| `SendLive` | The first message of the lane is sent (`Owner::plan_qos0_continue`). | the same |
| `Acknowledge` | The PUBACK of the reader. | none |
| `Done` | Nothing is left to do. | none |

Of `MRetainedValue`:

| Model action | Code | Replay |
| - | - | - |
| `Receive` | A PUBLISH is received (`Owner::plan_admission`, `Owner::plan_qos0_packet`, `Owner::plan_retained_qos0`), or a Will is published (`Owner::plan_will_page`). A retained one takes its place in the order of its topic, and its copies leave at once if nothing holds them back (`Owner::waits_in_queue`). | `a_retained_message_waits_for_the_one_of_another_client`, `a_retained_message_waits_for_the_retained_will_of_another_client`, `a_retained_message_waits_for_a_command_without_copies`, `a_retained_message_waits_for_one_that_waits_itself`, `the_first_message_of_a_queue_gives_its_room_while_it_waits`, `the_next_of_a_topic_leaves_when_the_one_before_it_gives_its_room`, `a_message_that_drops_what_it_would_wait_for_leaves` |
| `Leave` | The first message that nothing holds back goes to the lanes (`Owner::plan_queue_leave`). | `a_retained_message_known_early_waits_for_the_one_of_another_client` |
| `EndsNow` | The connection of a publisher ends. | `what_waits_leaves_after_the_end_of_its_publisher` |
| `Serve` | The store commits a group of commands, or fails it whole. | `whoever_publishes_a_receiver_ends_with_the_stored_value` |
| `Answer` | The coordinator applies an answer (`Owner::plan_queue_answer`). A stored message that still waits counts from then on, and what has no room gives way. | `a_retained_message_waits_for_the_one_of_another_client`, `a_message_refused_behind_another_lets_the_next_of_its_topic_leave`, `a_stored_message_that_waits_counts_its_receivers`, `a_message_that_waits_leaves_between_two_answers_of_one_commit` |
| `Late` | The answer of a command does not come in time, or is lost. | `whoever_publishes_a_receiver_ends_with_the_stored_value` |
| `Resolve` | The store says what became of the command, and will not execute it later. | `whoever_publishes_a_receiver_ends_with_the_stored_value` |
| `Outdated` | A fenced message has a newer value after it, and ends. | `whoever_publishes_a_receiver_ends_with_the_stored_value` |
| `Reissue` | A fenced message is given to the store again (`Owner::plan_fenced_retained_reissue`), and goes to the readers noted for it (`Owner::noted_subscribers`), at once or behind what waits (`Owner::plan_retained_live`). | `a_refused_message_does_not_end_a_second_issue`, `a_later_message_ends_the_second_issue_for_its_receivers_only` |
| `LeaveSecond` | A second issue that waited leaves its queue (`Owner::plan_queue_leave`). | `a_second_issue_waits_behind_an_older_message_without_an_answer` |
| `Subscribe` | A SUBSCRIBE is given to the store. What needs the routes waits at the door. | `a_reader_that_subscribes_meanwhile_gets_no_older_copy`, `whatever_the_faults_a_subscriber_ends_with_the_stored_value` |
| `Subscribed` | Its answer: the stored value is sent, and the reader is noted for the messages that the store did not have. | `a_second_issue_reaches_the_client_that_subscribed_meanwhile`, `whatever_the_faults_a_subscriber_ends_with_the_stored_value` |
| `Done` | Nothing is left to do. | none |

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
| `mut-answer-drops-a-later-message` | A stored message that finds a full queue drops one that came after it | `TheNewestIsSent` violated |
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

Of `MStoredFirst`:

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-one-client` | Four messages of one client, commands refused, and an answer that comes late | every invariant and no deadlock |
| `repaired-two-clients` | The same of two clients, with RETAIN | the same |
| `repaired-a-slow-reader` | A window of one, and a broker that still reads for its reader | the same |
| `mut-a-command-is-not-claimed` | The commit claims no copy, as it did for a message with RETAIN or an expiry | `InOrder` violated |
| `mut-a-message-does-not-look-for-commands` | A message at QoS 0 waits only for what is in a queue, where a command that no reader gets at QoS 0 is not | `InOrder` violated |
| `mut-the-next-answer-comes-first` | An answer is handled before the message that the one before it lets leave | `InOrder` violated |
| `mut-what-is-ready-comes-later` | A message at QoS 0 does not look at what is ready | `InOrder` violated |
| `mut-a-list-for-each-way` | A shard keeps what it was told in two lists | `InOrder` violated |
| `mut-a-copy-passes-the-lane` | A shard sends a copy while a message at QoS 0 before it has not left | `InOrder` violated |
| `known-limit-a-full-window` | A window of one | `AlwaysInOrder` violated |
| `known-limit-a-reader-that-is-read-for` | The broker still reads for the reader | `AlwaysInOrder` violated |
| `known-limit-a-lost-answer` | An answer that comes after a later one | `AlwaysInOrder` violated |
| `reach-a-copy-ready-before` | A copy is ready when a message at QoS 0 is to leave | reached |
| `reach-a-copy-waits-for-the-lane` | A copy waits for the lane in a shard | reached |
| `reach-a-message-between-two-answers` | A message leaves between two answers | reached |

Of `MRetainedValue`, three messages and one lost answer or failed commit, if
nothing else is said:

| Configuration | Workload | Expected |
| - | - | - |
| `repaired-one-topic` | Two clients, with and without RETAIN, at QoS 0 and 1 | every invariant and no deadlock |
| `repaired-two-topics` | Two clients and two topics | the same |
| `repaired-a-will` | Two clients, one that ends and comes back, its Will, and a reader at QoS 1 | the same |
| `repaired-no-room` | One place for what waits | the same |
| `repaired-a-will-without-room` | The Will, and one place | the same |
| `repaired-the-readers` | The three readers | the same |
| `repaired-a-late-reader` | One client, with and without RETAIN, and a reader that subscribes meanwhile | the same |
| `repaired-two-lost-answers` | The same with two messages, and two lost answers | the same |
| `repaired-subscribes-again` | A reader that repeats its SUBSCRIBE | the same |
| `repaired-a-second-issue-waits` | The same, with and without RETAIN, two lost answers and one place for what waits | the same |
| `mut-…` | The rule named above is left out | the invariant of the sidecar is violated |
| `known-limit-a-session-passes-what-waits` | A reader at QoS 1, and a Will whose answer is lost | `NothingPassesFromASession` violated |
| `known-limit-a-session-that-still-waits` | The same, with messages without RETAIN | `NeverBack` violated |
| `reach-a-wait-for-one-that-waits` | A message waits for one of another client that waits itself | reached |
| `reach-a-lost-answer` | The answer of a stored message is lost, and that of a later one has come | reached |
| `reach-a-refusal-in-the-middle` | A refusal between two messages that wait | reached |
| `reach-the-first-gives-way` | The first of a queue gives way, and another client's waits for it | reached |
| `reach-a-stored-command-gives-way` | A stored message at QoS 1 gives way | reached |
| `reach-a-subscribe-while-copies-wait` | A reader is subscribed while older copies wait | reached |
| `reach-a-second-issue-to-the-late-reader` | It gets a second issue | reached |
| `reach-a-second-issue-waits` | A second issue waits | reached |
| `reach-a-value-twice` | A reader that repeats its SUBSCRIBE gets an older copy | reached |
