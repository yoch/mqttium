# Messages kept in memory, and who waits for room

A session that ends with its connection leaves nothing to a restart. Its
messages at QoS 1 and 2 stay in memory, without a row in the store, and
memory needs a bound. These models hold the rule of that bound (record 0087;
in bytes only: no publisher waits for one receiver that is late):

- `MMemoryRoom`: clients that publish and receive at once, the global byte
  room, and how publishers wait for room.
- `MMemoryOrder`: one publisher, some of whose messages need a command at
  the store and others not.

The rule is in `Owner::take_lines` and `owner/lines/shortage.rs` for the core,
`runtime/publishers.rs` and `runtime/room.rs` (`LineWatch`) for the runtime.
The limit is `mqttiumd_clean_session_messages_limit`. These are TLA+ models of the
rule, with four clients at most; they prove nothing of the Rust code and
replace none of its tests.

## The rule (`MMemoryRoom`)

1. **Per-receiver cap, no late wait.** Each receiver queues up to `Most`
   waiting messages (`max_queued_messages`); any further incoming message
   misses that receiver. A publisher waits only when global room lacks.
2. **One FIFO line for room.** A message enters at once when room allows
   (`Taken <= Limit / 2` or `Taken + size <= Limit`) and the line is empty;
   otherwise it waits at its own connection in one FIFO line. Nobody behind
   the head passes it (`mut-whoever-fits-passes`).
3. **Acknowledgements pass a waiting publish.** While a publish waits at its
   connection, the broker reads ahead and processes acknowledgements behind
   it (`mut-an-acknowledgement-keeps-its-place`).
4. **Every room release wakes the line.** A receiver taking a message
   (`mut-a-write-wakes-nobody`), a receiver becoming silent
   (`mut-a-silent-one-wakes-nobody`), a connection ending
   (`mut-an-end-wakes-nobody`), a silent receiver giving up its unsent
   queue (`mut-what-is-given-up-wakes-nobody`), or an ACL reload
   withdrawing unsent messages (`mut-a-reload-wakes-nobody`,
   `mut-what-a-reload-took-keeps-room`) wakes the line.
5. **Silent receivers give up unsent messages.** A receiver that makes no
   output progress while a publisher waits is silent. When room lacks, it
   gives up everything not yet sent (`mut-a-silent-one-keeps-its-messages`),
   keeping its connection open (so a slow-acknowledging client at
   `Receive Maximum` is not disconnected).
6. **Shortage warns, lets warned holders pass one message, then closes.**
   If silent receivers still hold the room in their output after unsent
   queues are empty, those holders are warned and given one more interval.
   Meanwhile each warned holder may pass one waiting publish past the limit
   so a single-threaded client blocked in `send()` is read and can drain its
   output without being closed (`mut-one-that-keeps-the-room-waits-too`). If
   still silent after the warning interval, the holder is closed
   (`mut-a-silent-one-is-never-closed`).
7. **A client that leaves keeps nothing.** Its connection ends only once the
   messages that it sent before have gone, and one of them may wait for room.
   So all that waits for that client gives its room back when the end begins,
   not when it is over (`mut-one-that-leaves-keeps-its-messages`).

## Replays of `MMemoryRoom`

Each planted defect has one deterministic Rust test. The two marked with a star
are in `mqttiumd/crates/mqttiumd/src/runtime_tests/memory_lines.rs`, the others
in
`mqttiumd/crates/mqttiumd-core/src/owner/tests/retained_order/memory/shortage.rs`:

| Guard config | Property violated | Rust test |
| --- | --- | --- |
| `MMemoryRoom-mut-an-acknowledgement-keeps-its-place.cfg` | `NobodyMisses` | `puback_passes_a_room_waiting_publish_without_false_silence_drop` * |
| `MMemoryRoom-mut-a-silent-one-keeps-its-messages.cfg` | `WhoeverWaitsGoes` | `silent_non_acking_receiver_gives_up_unsent_queue_under_shortage` |
| `MMemoryRoom-mut-a-silent-one-is-never-closed.cfg` | `WhoeverWaitsGoes` | `silent_non_reading_receiver_holding_room_is_closed_after_warning` * |
| `MMemoryRoom-mut-one-that-keeps-the-room-waits-too.cfg` | `OnlySilentOnesAreClosed` | `warned_single_threaded_holder_passes_one_message_past_room_limit` |
| `MMemoryRoom-mut-whoever-fits-passes.cfg` | `WhoeverWaitsGoes` | `short_publishes_do_not_pass_a_waiting_large_publish_in_room_line` |
| `MMemoryRoom-mut-a-write-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `write_freeing_memory_room_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-a-silent-one-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `marking_a_receiver_silent_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-an-end-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `closing_a_receiver_freeing_memory_room_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-one-that-leaves-keeps-its-messages.cfg` | `WhoeverWaitsGoes` | `a_reader_that_leaves_wakes_its_own_waiting_message` |
| `MMemoryRoom-mut-what-is-given-up-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `silent_drop_waiting_reply_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-a-reload-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `acl_reload_freeing_memory_room_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-what-a-reload-took-keeps-room.cfg` | `KeptForItsReceivers` | `acl_reload_withdrawing_waiting_exchanges_releases_memory_room_bytes` |

## Model-checking results (TLC)

`run_tlc.py --models-dir models/memory-room` passes all 54 configurations
(about 900 s in total): 18/18 for `MMemoryOrder` (4 repaired, 10 guard, 4 reach) and
36/36 for `MMemoryRoom` (17 repaired with full action coverage across
all 19 actions, 12 guard mutants, 7 reach witnesses):

| `MMemoryRoom-repaired-` | Distinct states | Time |
| --- | --: | --: |
| `two-that-publish-to-each-other` | 24,438 | 9.1 s |
| `two-that-publish-to-each-other-in-the-end` | 3,462 | 10.7 s |
| `one-thread-that-publishes-to-itself` | 166 | 2.6 s |
| `one-thread-that-publishes-to-itself-in-a-full-room` | 709 | 3.7 s |
| `one-thread-each` | 262,390 | 85.1 s |
| `one-thread-in-a-full-room` | 175,250 | 67.4 s |
| `one-thread-that-keeps-the-room` | 49,898 | 65.6 s |
| `one-thread-each-in-a-full-room` | 84,768 | 241.4 s |
| `one-that-never-acknowledges` | 5,709 | 13.8 s |
| `one-that-never-acknowledges-and-holds-the-room` | 2,226 | 7.0 s |
| `one-that-does-not-read` | 4,491 | 11.2 s |
| `one-that-does-not-read-and-holds-the-room` | 2,190 | 6.9 s |
| `one-silent-of-three` | 2,684 | 6.8 s |
| `a-long-message-beside-short-ones` | 13,822 | 51.5 s |
| `one-that-ends` | 760 | 4.1 s |
| `one-that-leaves-behind-its-message` | 19,016 | 32.2 s |
| `one-whose-rights-change` | 3,386 | 6.8 s |

## Correspondence

`MMemoryRoom`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Publishes`, `BeginsToSend`, `HasSent`, `Takes`, `Answers` | The client; taking a message is the write that its socket accepted. | `whoever_waits_goes_in_the_end` |
| `Reads` | The broker reads a packet, including acknowledgements behind a message waiting for room (`ConnCore::end_exchanges`). | `puback_passes_a_room_waiting_publish_without_false_silence_drop` |
| `Looks` | `Owner::find_line_room` admits a message when room allows, or its connection joins the line (`Waits::waits`). | `short_publishes_do_not_pass_a_waiting_large_publish_in_room_line` |
| `FromTheLine`, `LookedAt` | `Owner::next_woken_publisher` names the first of the line, and `Runtime::publishers_go` tries its message again. | `write_freeing_memory_room_wakes_the_waiting_room_line` |
| `Asks`, `GivesAllUp` | `Owner::lines_are_silent`: one act, on the thread of the core. | `silent_non_acking_receiver_gives_up_unsent_queue_under_shortage` |
| `Withdraws` | `Owner::judge_lines` for what waits in the core, `ConnCore::judge_exchanges` for what waits at the connection. | `acl_reload_withdrawing_waiting_exchanges_releases_memory_room_bytes` |
| `SendsTo` | The connection assigns an identifier and writes a queued message when its window is open (`OutgoingState::go_on`). | `messages_in_memory_reach_their_readers_through_the_io_threads` |
| `BecomesSilent` | `LineWatch::look`: 2 s without a byte taken or, once it has all, without an acknowledgement. | `a_message_waits_for_those_that_take_and_acknowledge` |
| `Warns`, `Passes`, `Closes` | `Owner::line_shortage`, then the looks of `RoomNote` at the holders. | `warned_single_threaded_holder_passes_one_message_past_room_limit`, `silent_non_reading_receiver_holding_room_is_closed_after_warning` |
| `EndsByItself` | `Runtime::no_longer_reads`: `Owner::connection_leaves` for what waits in the core, `ConnCore::judge_exchanges` for what waits at the connection. `Lines::end` comes once the messages of that client have gone. | `closing_a_receiver_freeing_memory_room_wakes_the_waiting_room_line`, `a_client_that_leaves_gives_back_the_memory_that_its_own_message_waits_for` |
| `Rests` | None: no publisher remains connected. | none |

`MMemoryOrder`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Accept` | The core accepts a message that has room, and gives its command if it needs one (`Owner::plan_given` otherwise). | `a_message_without_a_command_waits_behind_one_that_has_one` |
| `Commits`, `Refuses` | The answer of the store to the first command. | the same, `a_refused_message_gives_its_memory_back` |
| `Answers` | PUBACK or PUBREC. | `a_message_without_a_command_waits_behind_one_that_has_one` |
| `Writes` | The output of a receiver. | `a_message_for_sessions_in_memory_has_no_command` |
| `Leaves`, `PublisherLeaves` | A connection ends, and with it a session in memory. | `the_messages_of_a_connection_end_with_it`, `what_waits_behind_the_store_outlives_its_publisher` |
| `Rests` | None: nothing is left to do. | none |

## What the models leave out

- **A wait for one receiver that is late:** the broker has none, a publisher
  waits for the memory of all.
- **Bytes and seconds:** a message counts 1 or 2, `Most` is a message count,
  and silence/warning intervals are non-deterministic transitions.
- **Retained vs live merge** (`held_live`), modelled separately in
  `models/held-live/` (`MHeldLive`).
- **Output mark tracking** between core and connection, modelled in
  `models/output-gone/`; the wake for memory given back is a Loom harness
  (`loom_what_is_given_back_is_seen_or_wakes_the_core`).
- **Clients that are slow and never silent.** Once no message has found room for
  4 s, the slowest are held to be silent too, as many as are needed.
- **QoS 0**, which passes messages waiting on `Receive Maximum`.
- **Store `unknown` outcomes**, after which the publisher's connection ends.
