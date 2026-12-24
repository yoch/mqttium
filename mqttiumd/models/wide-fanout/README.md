# Messages to more than 1,024 receivers

`MWideFanout` follows the command of such a message from its plan to the last
of its copies (records 0065, 0066 and 0079). An ordinary command lists its
receivers one by one, 1,024 at most; a message to more, up to
`mqttiumd_max_receivers`, is one wide command.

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
