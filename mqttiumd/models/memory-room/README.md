# Messages kept in memory, and who waits for room (D1)

A session that ends with its connection leaves nothing to a restart. Its
messages at QoS 1 and 2 stay in memory, without a row in the store, and
memory needs a bound. These models hold the D1 rule of that bound (byte
room only; per-receiver late waits and the entry table are deferred to D2):

- `MMemoryRoom`: clients that publish and receive at once, the global byte
  room, and how publishers wait for room.
- `MMemoryOrder`: one publisher, some of whose messages need a command at
  the store and others not.

Nothing of this is in the tree yet (`applies_to: "proposed"`). These are
TLA+ models of the rule, with four clients at most; they prove nothing of
the Rust code and replace none of its tests.

## The D1 rule (`MMemoryRoom`)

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

## Rust tests to write in Commit 5 (`MMemoryRoom`)

Each planted defect of `MMemoryRoom` maps to one deterministic Rust test
(listed as `pending` in `MMemoryRoom.json` until Commit 5 lands):

| Guard config | Property violated | Rust test to write in Commit 5 |
| --- | --- | --- |
| `MMemoryRoom-mut-an-acknowledgement-keeps-its-place.cfg` | `NobodyMisses` | `puback_passes_a_room_waiting_publish_without_false_silence_drop` |
| `MMemoryRoom-mut-a-silent-one-keeps-its-messages.cfg` | `WhoeverWaitsGoes` | `silent_non_acking_receiver_gives_up_unsent_queue_under_shortage` |
| `MMemoryRoom-mut-a-silent-one-is-never-closed.cfg` | `WhoeverWaitsGoes` | `silent_non_reading_receiver_holding_room_is_closed_after_warning` |
| `MMemoryRoom-mut-one-that-keeps-the-room-waits-too.cfg` | `OnlySilentOnesAreClosed` | `warned_single_threaded_holder_passes_one_message_past_room_limit` |
| `MMemoryRoom-mut-whoever-fits-passes.cfg` | `WhoeverWaitsGoes` | `short_publishes_do_not_pass_a_waiting_large_publish_in_room_line` |
| `MMemoryRoom-mut-a-write-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `write_freeing_memory_room_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-a-silent-one-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `marking_a_receiver_silent_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-an-end-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `closing_a_receiver_freeing_memory_room_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-what-is-given-up-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `silent_drop_waiting_reply_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-a-reload-wakes-nobody.cfg` | `WhoeverWaitsGoes` | `acl_reload_freeing_memory_room_wakes_the_waiting_room_line` |
| `MMemoryRoom-mut-what-a-reload-took-keeps-room.cfg` | `KeptForItsReceivers` | `acl_reload_withdrawing_waiting_exchanges_releases_memory_room_bytes` |

## Model-checking results (TLC)

`run_tlc.py --models-dir models/memory-room` passes all 52 configurations
(760 s total): 18/18 for `MMemoryOrder` (4 repaired, 10 guard, 4 reach) and
34/34 for D1 `MMemoryRoom` (16 repaired with full action coverage across
all 19 actions, 11 guard mutants, 7 reach witnesses):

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
| `one-that-does-not-read` | 4,071 | 14.1 s |
| `one-that-does-not-read-and-holds-the-room` | 2,190 | 6.9 s |
| `one-silent-of-three` | 2,684 | 6.8 s |
| `a-long-message-beside-short-ones` | 13,822 | 51.5 s |
| `one-that-ends` | 548 | 4.5 s |
| `one-whose-rights-change` | 3,386 | 6.8 s |

## Correspondence

`MMemoryRoom`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Publishes`, `BeginsToSend`, `HasSent`, `Takes`, `Answers` | The client; taking a message is the write that its socket accepted. | none yet |
| `Reads` | The broker reads a packet, including acknowledgements behind a message waiting for room. | none yet |
| `Looks` | The core admits a message when room allows, or queues its connection in the FIFO room line. | none yet |
| `FromTheLine`, `LookedAt` | The FIFO room line, examined whenever room or receiver silence changes. | none yet |
| `Asks`, `GivesAllUp` | Under room shortage, the core asks a silent receiver's connection to drop unsent waiting exchanges, and wakes the line on reply. | none yet |
| `Withdraws` | An ACL reload withdraws unauthorized unsent messages from a receiver's queue, freeing their room and waking the line. | none yet |
| `SendsTo` | The connection assigns an identifier and writes a queued message when its window is open. | none yet |
| `BecomesSilent` | The silence interval passes with no output progress while a publisher waits for room. | none yet |
| `Warns`, `Passes`, `Closes` | Under persistent output shortage, holders are warned, may pass one message past the limit, and are closed if still silent. | none yet |
| `EndsByItself` | A connection ends for any reason, releasing its room and waking the line. | none yet |
| `Rests` | None: no publisher remains connected. | none |

`MMemoryOrder`:

| Model action | In the broker | Replay |
| --- | --- | --- |
| `Accept` | The core accepts a message that has room, and gives its command if it needs one. | none yet |
| `Commits`, `Refuses` | The answer of the store to the first command. | none yet |
| `Answers` | PUBACK or PUBREC. | none yet |
| `Writes` | The output of a receiver. | none yet |
| `Leaves`, `PublisherLeaves` | A connection ends, and with it a session in memory. | none yet |
| `Rests` | None: nothing is left to do. | none |

## What the models leave out

- **Per-receiver late waits and the entry table** (`Own`, `Half`, `Entries`,
  majority-late backpressure, and `owner/late.rs`), deferred to D2.
- **Bytes and seconds:** a message counts 1 or 2, `Most` is a message count,
  and silence/warning intervals are non-deterministic transitions.
- **Retained vs live merge** (`held_live`), modelled separately in
  `models/held-live/` (`MHeldLive`).
- **Output mark tracking** between core and connection, modelled in
  `models/output-gone/`.
- **QoS 0**, which passes messages waiting on `Receive Maximum`.
- **Store `unknown` outcomes**, after which the publisher's connection ends.
