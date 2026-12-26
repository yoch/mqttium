# Retained QoS 0 messages in one ordered list

`MRetainedOrder` checks the order of the retained QoS 0 messages in flight
between the owner and the store (`RetainedList`, `Owner::plan_retained_qos0`;
record 0071, section 4). They form one list, and wait for no answer of each
other.

## The rules

1. A retained message enters at the end of the list and its command goes to
   the writer. It waits for no other.
2. Nothing closes the list. A command without a certain answer, unknown or
   fenced, holds nobody: not a message, even of its own topic, nor a
   SUBSCRIBE, nor a Will.
3. The order is that of each topic. A fenced command is issued again once the
   later ones of its topic have their answer, the oldest first. Once one of
   them is committed, it owes nothing any more: at the end of its delay it is
   dropped. Like a first submission, a second issue waits while a subscription
   change or a session command is open: a command names the revision of the
   routes, and the store refuses for good one that names a past revision. The
   second issues that wait go in their order as soon as that answer is known,
   before any further change.
4. A retained Will takes its place in the list and waits for nothing there.
   Its receivers get it once it is stored, a message at once. The messages of
   its topic do not wait for their place: their commands go to the writer
   behind that of the Will. Their copies for the connected receivers wait for
   its answer, in the queue of `models/qos0-queue`. The broker does not issue
   a Will again from the list: fenced, it leaves, and is read again at its
   retry deadline.
5. A SUBSCRIBE sent behind commands in flight marks those of its topics. If
   they are fenced, their second issues go to that client too, in their order,
   but those before a later message of the topic that was for it, at once or by
   a second issue while the older one was still unknown. The rule is the same if
   the client then lost that message at QoS 0. While a copy is still owed to it,
   a second issue is one more copy: its lane would come after.

   A known limit: a client that sends its SUBSCRIBE again while messages wait
   for it, in its lane or behind a Will, gets the stored value before them, and
   the second issues, which this SUBSCRIBE asked for too, after them. So it may
   get a message once more after a later one, and then the later one again: it
   ends on the stored value. What waits in a lane is known to its delivery
   shard, not to the coordinator, which decides the second issues.
6. The commands that may still store a copy for a session are counted, by
   session, beside the list.

## The question asked when a session returns

The lane of a session that returns stays closed while a command submitted
before may still store it a copy. With one command, one comparison for each
of its receivers answers that. With a list, a search would read 256 commands
of up to 1,024 receivers, 262,144 comparisons for one session. The same
question is asked again for each stored receiver at each answer of the store,
where the search would cost up to 1,024 times that.

The count answers it with one lookup: a `SegmentedMap<SessionId, u32>` next
to the list, of the kind of `non_inline_by_session`, with the sessions whose
count is not zero. It costs one addition for each stored receiver when the
command is submitted and one subtraction when it is decided. A fence decides
nothing, and a second issue adds nothing. A connected receiver is not
counted, so a flow to connected clients never touches it. A session
identifier is never used twice: the count of a session that ended leaves
with its last command. The Will in flight counts like a command. A fenced
command behind a newer value of its topic is counted no more: it will store
nothing, and the lane does not wait for the end of its delay.

`CountExact` states that the count and the search agree in every state.
`mut-forget-fenced` subtracts at the fence: the count is then wrong, and
`mut-forget-fenced-order` shows what the client sees, an old value after a
new one.

## What is modelled

Three places in the list (two with two failures and for the properties with a
fairness assumption) and one for the Will, two topics (one in `wanders`,
`rests` and `repeats`), groups of two commands, one failure (two in these three
and in `two-faults`). The flow never ends: a command that is decided leaves,
and its place is used again. A failure is a group that commits nothing, a group
that commits and whose answer is unknown, or a command held for unknown before
the writer has taken it.

One client reads topic 1. With `Client = "subscribes"` it is connected and
subscribes at any time. With `Client = "returns"` it is away with its
subscription and comes back at any time: with delivery shards, once its shard
is told of its connection (`AttachGoesFirst` of `models/qos0-hold`). With
`Client = "wanders"` it subscribes, then goes and comes back as often as it
likes, when nothing is on its way to it, which it would lose. With
`Client = "repeats"` it is subscribed
and sends its SUBSCRIBE again at any time, and with `Client = "rests"` only when
nothing waits in its lane or behind a Will. A connected client gets a message at
once, by the lane, before the commit, or behind the open Will of its topic; the
copies of a client that is away are written by the message's own command.

With `Client = "stays"` it is connected and subscribed, and the other
clients change the routes without a pause, one change at a time (the broker
gives several to the store together: a fenced command waits for all of them as
for one, `models/changes-together`): an UNSUBSCRIBE, which goes behind the commands in flight, a fenced command or
not; or the end of a session, which overtakes them in the writer and is
therefore sent once none is left there. Both are free to come at any time
but one: when the turn of a fenced command has come.

Values are positions in the list, so that the state stays finite under an
endless flow: 0 is the value of a command that has left, and STALE any older
one. A message of the topic that is not retained, from the publisher of the
list, has no position: PLAIN stands for it, and the commands it passes on its
way to the client keep a mark. Only the last row and the last message of the
lane are kept, since rows are read before the lane.

`LeavesFirst`, an action constraint, keeps the states fewer: a decided command
leaves before any other step. By then no rule reads it any more: it is the
oldest of its topic and nothing on its way names it. Only the values of the
client do, and it stays while its new name would hide which of them is the
older.

Not modelled: retained QoS 1 and 2 admissions, which take their place in the
same order and are never issued again by the broker; a refusal by the store for
another reason than the revision; a session command that leaves the routes as
they are, for which a second issue waits as well; a message without room, which
the store commits as its value alone, or as a clear
(`a_message_without_room_is_committed_in_its_place`); a message that the client
loses on its way, in a full queue or by a delivery shard, which ends the older
ones for it as one that it has
(`a_later_message_ends_the_older_ones_for_a_client_that_lost_it`); a message of
another publisher that is not retained, which has no order with the list; the
queue in which the copies wait, its other reasons to wait and its room
(`models/qos0-queue`); a SUBSCRIBE whose retained messages come in pages
(`a_second_issue_comes_after_the_pages_of_a_subscribe`); a later message at QoS
1 or 2, or a Will, that is not retained
(`a_will_that_is_not_retained_passes_the_older_messages_of_its_client`); two
publishers, one of which ends its session
(`a_client_that_subscribed_behind_two_messages_gets_the_one_the_store_keeps`);
the bounds of the list (256 commands and a byte budget of its own) and of the
lane, which drops the newest; the delay before a second issue; the end of the
session of a reader, an UNSUBSCRIBE of the reader and the access rules, by
which a second issue chooses its receivers again
(`a_second_issue_leaves_out_who_may_not_get_it_any_more`); the delivery shards;
a crash, after which a retained QoS 0 message that was not committed is lost.

## Properties

| Property | Statement |
| - | - |
| `LastValueStored` | once the commands of a topic are decided, the store holds the last value admitted on it |
| `ClientHasStoredValue` | once nothing is on its way to the client, the last value it read is the stored one, or a message that is not retained after it |
| `NeverBack` | after its SUBSCRIBE, the client reads no value after a later one; `known-limit-repeats` keeps the counterexample of a client that repeats it while messages wait in its lane |
| `NobodyWaits` | while the list has room, only a change of the routes makes a message wait for its place, or a SUBSCRIBE or a Will |
| `NoneRefused` | no command names a past revision of the routes when the store takes it |
| `CountExact` | the count is the number of commands that may still store the client a copy |
| `WillIsPublished` | a retained Will that is ready is published, whatever the flow does |
| `SubscribeIsAnswered` | a SUBSCRIBE is answered, whatever the flow does |
| `FailureIsDecided` | a command that is unknown or fenced is decided |
| `LaneOpens` | the count of a session that is back returns to zero |

The last four assume that the broker's own steps are fair. Nothing is
assumed of the flow, the client, the changes of the routes or the failures.

| Mutant | What it removes | Broken |
| - | - | - |
| `ignore-newer` | the drop of a fenced command behind a newer value | `LastValueStored` |
| `reissue-at-once` | the wait for the answers of the later ones before a second issue | `LastValueStored` |
| `closes` | rule 2: a failure closes the list until it is decided | `NobodyWaits` |
| `will-waits` | rule 4: the Will waits for an empty list | `WillIsPublished` |
| `ignore-will` | the drop of a fenced command behind a newer Will | `LastValueStored` |
| `pass-will` | the wait of a copy for the Will of its topic | `ClientHasStoredValue` |
| `waits-for-will` | rule 4: a message waits for its place until the Will of its topic has its answer | `NobodyWaits` |
| `subscribe-waits-for-all` | rule 2 for a SUBSCRIBE: it waits for an empty list | `SubscribeIsAnswered` |
| `forget-subscriber` | the mark of rule 5 | `ClientHasStoredValue` |
| `pass-newer` | its end by a later message that the client had at once | `ClientHasStoredValue` |
| `pass-again` | its end by the second issue of a later one | `NeverBack` |
| `pass-plain` | its end by one that is not retained | `NeverBack` |
| `pass-copy` | the copy, for a client owed one: the second issue goes by its lane | `NeverBack` |
| `pass-subscribe` | the wait of a second issue for the SUBSCRIBE in flight | `LastValueStored` |
| `pass-unsubscribe` | the wait of a second issue for the UNSUBSCRIBE of another client | `LastValueStored` |
| `pass-session` | its wait for the end of a session | `LastValueStored` |
| `changes-first` | its turn before a further change | `FailureIsDecided` |
| `forget-fenced`, `forget-fenced-order` | the count of a fenced command | `CountExact`, `ClientHasStoredValue` |

In `pass-session` a command is fenced, and the end of a session is sent
before its second issue. The store refuses the second issue, which leaves
the list: the topic keeps an older value than the one its readers had.

In `ignore-will` a device says "online", which the store fences, and its Will
says "offline": "online" comes back over it.

## Running

From `mqttiumd/`:

```bash
python -B models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/retained-order
```

42 configurations, 57 minutes in all with one worker on a 4-core ARM board that
had other work; the longest takes 503 seconds, and the largest explores 500,029
states.

## Correspondence

The tests are those of `owner/tests/retained_order.rs`,
`owner/tests/qos0_queue.rs` and `owner/will/behind_retained.rs` in the core,
and of `runtime_tests/retained_flow.rs` and `runtime_tests/fenced_retained.rs`
on the real writer and store. The sidecar names, for each mutant, the test that
fails with the same defect.

| Model action | Code | Replay |
| - | - | - |
| `AdmitAny` | `Owner::plan_retained_qos0`, `RetainedList::submitted`; refused without a place (`RetainedList::admits`); behind a Will of the topic, its copies wait (`Owner::waits_in_queue`) | `retained_messages_enter_without_waiting_for_each_other`, `a_flow_of_retained_messages_shares_its_commits`, `a_retained_message_waits_for_no_retained_will`, `a_retained_message_waits_for_the_retained_will_of_another_client` |
| `ServeAny` | `Writer::turn`: the group taken from the business lane, `apply_group` | `a_flow_of_retained_messages_shares_its_commits` |
| `DeliverPublish` | `Owner::plan_retained_qos0_result`, `RetainedList::decided` | `whatever_the_faults_the_last_retained_value_is_stored` |
| `TimeoutAny` | the deadline of the command, then `Effect::ResolveAndFence` | `a_command_without_a_certain_answer_holds_nobody` |
| `ResolveAny` | the answer of `resolve_and_fence`; `RetainedList::keep` | `a_command_without_a_certain_answer_holds_nobody` |
| `DropAny`, `ReissueAny` | `Owner::plan_fenced_retained_reissue`, `RetainedList::goes_next` | `a_fenced_value_never_comes_back_over_a_newer_one`, `a_second_issue_waits_for_the_other_answers_and_keeps_the_order`, `a_second_issue_does_not_wait_for_another_topic`, `a_second_issue_passes_the_older_messages_that_are_still_unknown`, `a_fence_in_the_middle_of_a_flow_keeps_the_last_values` |
| `WaitAny` | the deadline of the oldest fenced command, refused while the routes may move, waits at the head of the deferred inputs | `a_second_issue_waits_for_a_change_of_the_routes`, `a_fenced_retained_message_has_its_turn_among_clients_that_come_and_go` |
| `Unsubscribe`, `EndSession` | `Owner::plan_pubsub_packet`; a session command of the lifecycle | `a_second_issue_waits_for_a_change_of_the_routes` |
| `SendEnd`, `ServeEnd` | the owner holds the end of a session with subscriptions in its box while the store has not answered a command that names the routes (`Owner::command_waits`); the writer's control lane | `a_second_issue_waits_for_a_change_of_the_routes` |
| `DeliverChange`, `ResolveChange` | the answer of the change, or of its resolution | `a_second_issue_waits_for_a_change_of_the_routes` |
| `LeaveAny` | the command leaves the list (model only: its place is used again) | not replayed: no step of the code |
| `Subscribe`, `DeliverSubscribe`, `ResolveSubscribe` | `Owner::plan_pubsub_packet` and the answer of its command, `RetainedList::note`; a fenced SUBSCRIBE is refused to its client | `a_subscribe_waits_for_no_retained_command_in_flight`, `a_second_issue_reaches_the_client_that_subscribed_meanwhile`, `a_subscribe_that_crosses_a_fenced_message_ends_with_its_value`, `a_subscribe_sent_again_passes_the_messages_that_wait_in_a_closed_lane` |
| `Plain` | `Owner::passes_older`, `RetainedList::passed_by` | `a_second_issue_never_passes_a_later_message_of_its_topic` |
| `GoAway`, `Return` | the end of a connection and the attach of a session: `Owner::stored_qos0_open`, `RetainedList::owes` | `a_lane_opens_once_every_command_that_owes_a_copy_is_decided`, `whatever_the_faults_a_subscriber_ends_with_the_stored_value` |
| `ReadRows`, `ReadLane` | the stored copies read, then the lane of the connection opens | `a_session_that_returns_in_a_flow_reads_it_in_order` |
| `WillReady`, `WillSend` | `Owner::plan_will_page`, `RetainedList::admitted_behind`; its publication goes to the writer by the lane of the messages, in the order of submission | `a_retained_will_waits_for_no_retained_message`, `a_retained_message_waits_for_no_retained_will` |
| `DeliverPublish`, `ResolveAny` for a Will | `Owner::plan_will_result`, `RetainedList::decided` | `a_message_kept_since_before_a_retained_will_does_not_come_back_over_it`, `a_message_kept_since_before_a_retained_will_waits_for_its_answer` |
| `WillAgain` | the Will's retry deadline | `a_message_kept_since_before_a_retained_will_does_not_come_back_over_it` |
