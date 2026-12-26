# Messages to more than 1,024 receivers

`MWideFanout` follows the command of such a message from its plan to the last
of its copies (records 0065, 0066 and 0079). An ordinary command lists its
receivers one by one, 1,024 at most; a message to more, up to
`mqttiumd_max_receivers`, is one wide command. `MWideTurns` says who waits for
these commands when their clients publish without a pause, and `MWidePasses` who
has the core after one with the store in memory.

## Questions

- Is one wide command in flight at a time? (`OneWideInFlight`)
- Is each committed alone, after the commands before it?
  (`StandaloneWideCommit`)
- While its outcome is unknown, does it keep its places in the queues of its
  receivers, and do their claims wait? (`NoUnwindWhileUnknown`)
- After its commit, is no message claimed for a receiver whose shard has not
  read its copy? (`NoStaleLeaseAfterCommit`)
- Is a repeated command with other receivers a mismatch, and an identical one
  answered from the receipt? (`DigestMismatchDetected`)
- Does the count of each queue stay exact through refusals, deliveries and
  copies that expire? (`QueueCountExact`)
- In the end, is every committed copy delivered or expired, and every count
  zero? (`TerminalDelivered`)

Of `MWideTurns`:

- Does a small message, a SUBSCRIBE or a CONNECT wait for one wide commit at
  most, however many wide messages wait too? (`AMessageWaitsForOneWide`,
  `AConnectWaitsForOneWide`)
- Do the messages of one client keep their order? (`InOrder`)
- Does each of them go, the wide ones too, when no client ever pauses?
  (`EveryWideGoes`, `EveryMessageGoes`, `EveryConnectGoes`)

A change of the subscriptions waits as a small message does: both wait in the
common line for the session commands in flight. While a change is with the store
no stored message goes, small or wide: a wide message whose turn has come waits
for its end as the others do, and keeps its turn. The Wills to that many
receivers are one more client of wide messages, whose messages wait in the store
with nothing behind them. The first of them is read at their turn, which ends
without a message if that one does not need the place, as the turn of a client
whose receivers have gone. One that the store refuses waits for a delay, then
behind the others.

Of `MWidePasses`:

- However much the others send, does the next wide message go once they have had
  the core for as long as the last one held it? (`WideWaitsForItsTimeOnly`)
- While what they send can be read in that time, does each wait for one wide
  message at most? (`OthersWaitForOneWide`)

## Configurations

| Configuration | Scenario | Expected |
| - | - | - |
| `MWideFanout-repaired-one-after-another.cfg` | Three messages, one in flight at a time, an ordinary command before them, a message to too many receivers, a receiver whose queue is full | all invariants hold |
| `MWideFanout-repaired-unknown-and-expiry.cfg` | Two messages, unknown outcomes and their resolution, refusals, repeated commands, a copy that expires | all invariants hold |
| `MWideFanout-mut-release-barrier-before-invalidation.cfg` | The claims wait no longer after the commit, and the leases of the receivers are not taken back | `NoStaleLeaseAfterCommit` violated |
| `MWideFanout-mut-group-wide-with-ord.cfg` | The command joins the group of the ordinary one before it | `StandaloneWideCommit` violated |
| `MWideFanout-mut-unwind-barrier-on-unknown.cfg` | An unknown outcome gives the places back and ends the wait of the claims | `NoUnwindWhileUnknown` violated |
| `MWideFanout-mut-skip-target-digest-check.cfg` | A repeated command is answered without a look at its receivers | `DigestMismatchDetected` violated |
| `MWideFanout-mut-double-release-queue.cfg` | A copy that expires gives its place back twice | `QueueCountExact` violated |
| `MWideTurns-repaired-groups-of-two.cfg` | A client of wide messages, one of small ones, three that connect, two in a group | all invariants hold |
| `MWideTurns-repaired-more-than-a-group.cfg` | The same, one in a group | all invariants hold |
| `MWideTurns-repaired-two-that-publish.cfg` | Two clients of wide messages | all invariants hold |
| `MWideTurns-repaired-a-long-window.cfg` | Three messages without an answer | all invariants hold |
| `MWideTurns-repaired-every-wide.cfg`, `-every-message.cfg`, `-every-connect.cfg` | The same clients, without end | `EveryWideGoes`, `EveryMessageGoes`, `EveryConnectGoes` hold |
| `MWideTurns-repaired-beside-changes.cfg` | Two clients that change their subscriptions, one that connects | all invariants hold |
| `MWideTurns-repaired-every-wide-beside-changes.cfg`, `-every-message-`, `-every-connect-` | The same, without end | `EveryWideGoes`, `EveryMessageGoes`, `EveryConnectGoes` hold |
| `MWideTurns-repaired-one-that-replaces.cfg` | One of the clients that connect takes the place of the publisher | `EveryConnectGoes` holds |
| `MWideTurns-mut-waits-in-the-line-message.cfg`, `-connect.cfg` | A wide message without a place waits at the head of the common line | a small message, a CONNECT waits for two wide commits |
| `MWideTurns-mut-leaves-its-connection.cfg` | It waits aside, and what its client sent after it does not | `InOrder` violated |
| `MWideTurns-mut-goes-to-the-head.cfg` | It comes back at the head of the line | `AMessageWaitsForOneWide` violated |
| `MWideTurns-mut-goes-before-the-others.cfg` | A message found to be wide at its turn in the line goes before those behind it | `AMessageWaitsForOneWide` violated |
| `MWideTurns-mut-one-group-goes-first.cfg` | One group of CONNECTs goes before it, not all that waited | `AConnectWaitsForOneWide` violated |
| `MWideTurns-mut-counts-if-one-is-aside.cfg` | They go first only if a wide message waits already when the place is free | `AConnectWaitsForOneWide` violated |
| `MWideTurns-mut-forgets-those-that-read.cfg` | A CONNECT whose first step is under way is not among them | `AConnectWaitsForOneWide` violated |
| `MWideTurns-mut-a-new-one-takes-the-place.cfg` | A wide message that has just come takes the free place | `AConnectWaitsForOneWide` violated |
| `MWideTurns-mut-all-go-first.cfg` | Those that come later go first too | `EveryWideGoes` violated |
| `MWideTurns-mut-counts-who-is-not-ready.cfg` | A CONNECT that waits for the end of the publisher is waited for | `EveryConnectGoes` violated |
| `MWideTurns-mut-kept-for-one-that-went.cfg` | The place is kept for a client whose message went without it, its receivers gone | `EveryWideGoes` violated |
| `MWideTurns-mut-passes-the-line.cfg` | One that has just come goes at once, though others wait in the line | `AMessageWaitsForOneWide` violated |
| `MWideTurns-mut-loses-its-turn.cfg` | Its turn ends when it is tried, though it is refused for a change with the store | `EveryWideGoes` violated |
| `MWideTurns-reach-*.cfg` | A client that waits for a wide commit, two CONNECTs that go first, two publishers aside, a whole group beside one aside | each is reached |
| `MWidePasses-repaired-in-memory.cfg` | Four clients that never pause, one read in a pass, a wide message that holds the core for three | all invariants hold |
| `MWidePasses-mut-no-limit.cfg` | The next wide message waits for a pass without work, however long | `WideWaitsForItsTimeOnly` violated |

## Running

From `mqttiumd/`:

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/wide-fanout
```

## Correspondence

The unit tests of the core are in `owner/wide_commands.rs`, those of the writer
in `writer/stepped_tests.rs`.

| Model action | Code | Replay |
| - | - | - |
| `QueueOrd`, `StoreCommitOrd`, `ApplyOrdReply` | An ordinary command in front of the wide one (`Owner::plan_admission`; the group of the writer; `ShardPool::notify_dirty`) | `a_wide_commit_is_alone` |
| `AttemptOverCap` | More receivers than `mqttiumd_max_receivers` (`select_client_into`) | `a_small_limit_of_receivers`, on the executable |
| `PlanWide` | `receivers::packed`, `Owner::room_for_receivers`; the claims wait: `pubsub.open_stored` | `a_message_to_1025_receivers_is_one_wide_command`, `the_second_wide_command_waits_for_the_answer` |
| `SubmitWide` | The writer ends the group before it (`joins_a_group`) | `a_wide_commit_is_alone` |
| `StoreCommitWide` | Each store commits it as one transaction, with a receipt that holds the digest of its receivers | `a_wide_publication_goes_to_every_target`, common to the stores |
| `ApplyWideReply`, `ResolveWide` | The answer in `Owner::apply`: `close_stored`, and in the same step `mark_ineligible` and `mark_session_dirty_from` for each receiver; nothing on an unknown outcome | `an_unknown_wide_keeps_its_reservations`, `no_lease_survives_a_wide_commit` |
| `SubmitDupSame`, `SubmitDupMutated` | `WideReceipt` | `a_wide_publication_goes_to_every_target` |
| `ExpireObligation`, `DeliverMessagesExpired` | The expiry sweep, then `Input::MessagesExpired` | `an_expired_wide_copy_is_released_once` |
| `ShardScan` | The scan a shard begins at `CoordToShard::Stored` | `a_commit_tells_each_shard_once` |
| `ShardFinish` | The end of a delivery | `every_subscriber_of_one_filter_gets_the_message`, on the executable |
| `ShardPublishLease` | `DeliveryShardWorker::try_publish_lease` | none of its own: the models of `inline-lease` |
| `Done` | Nothing is left to do | none |

`MWideTurns`: the unit tests are in `runtime_tests/wide_turns.rs`. The limit of
one group is also seen on the executable, with twenty clients that connect
without a pause; in memory with eight, whose packets are read in the time they have
(`a_flow_of_wide_messages_holds_nobody_for_more_than_one`).

| Model action | Code | Replay |
| - | - | - |
| `WideComes`, `SmallComes` | `Owner::room_for_receivers`, whose turn is set by `Owner::set_wide_place`; `Runtime::offer_wide_place` says when nobody waits; `Runtime::step_aside` for one without a place, `Runtime::wait_aside` for those behind it | `the_others_wait_for_one_wide_message`, `a_new_wide_message_does_not_pass_the_line`, `a_client_that_leaves_waits_for_its_own_wide_messages` |
| `ConnComes` | A CONNECT, whose first step is the read of its client's Will | `a_connect_is_counted_from_its_first_step` |
| `HeadIsTried` | `Runtime::line_packet_taken`, `Runtime::line_packet_went` | `a_wide_message_goes_behind_what_waits_in_the_line`, `a_turn_that_takes_no_place_goes_on_to_the_next` |
| `HeadIsRefused` | `Runtime::defer`, which leaves the turn as it is | `a_wide_message_keeps_its_turn_while_the_subscriptions_change` |
| `OpensGo` | `Runtime::lifecycle_plan`, which counts them (`Runtime::opens_went`); before a change, `Runtime::before_head` | `the_others_wait_for_one_wide_message` |
| `Release` | `Runtime::look_at_wide_line` | `a_new_wide_message_does_not_pass_a_connect_that_waits`, `clients_that_connect_without_a_pause_do_not_hold_a_wide_message`, `a_connect_that_replaces_the_publisher_is_not_waited_for` |
| `StoreTakes`, `StoreAnswers` | The groups of the writer and their answers; the store in memory answers in the pass of the command, and nothing is read meanwhile: the count of the owner (`Owner::wide_commands`) tells the end of a wide one, and the others then have the core until a pass finds nothing to do for them, for as long as that one held it at most (`Runtime::the_others_go_on`). What came and is not read yet is in `MWidePasses` | all of them; in memory, `a_flow_of_wide_messages_holds_nobody_for_more_than_one` |

`MWidePasses`:

| Model action | Code | Replay |
| - | - | - |
| `Sends` | What comes while the store commits on the thread of the core | `a_flow_of_wide_messages_holds_nobody_for_more_than_one`, in memory |
| `Pass` | A pass of the loop, which reads the network first; `Runtime::wide_line_turn` and `Runtime::the_others_go_on` decide once in each whether the next one goes | `a_wide_message_goes_though_no_pass_is_empty` |
