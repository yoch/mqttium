# The way back to the direct way

`MDirectWay` models the two ways by which a message at QoS 1 or 2 goes to a
connected client. It is a TLA+ model of one client, its owner and the lane of
commands to the store. It proves nothing of the Rust code and replaces none of
its tests.

- **The direct way:** one command stores the message and claims it. It stays in
  memory, and leaves once the commit is known.
- **Through the store:** the message is stored alone. A page reads it back, a
  second command claims it, then it is sent.

The second way is for a client that may hold no more in memory. Today one
message that takes it draws all the next ones after it, until the publishers
pause for longer than one read (`mut-the-rule-of-today`): a message is
claimed only while no other is stored without a claim, and there is always one.

## The rule

1. **What comes behind the gap is kept.** The messages that memory lacks are a
   gap. A message that comes behind it, and has room, is stored without a claim,
   but memory keeps it. So the gap has an end that no publisher can move.
2. **One gap in front of those kept.** A message without room is not kept, and
   nothing after it is kept until the gap in front is read. What memory then
   lacks behind those kept is the next gap.
3. **A read goes up to the first message kept, and no further.** It names that
   message as its end, and the store says whether it has met it. Then nothing is
   left before it, and the gap is closed, unless the end has left the memory in
   the meantime: the gap then goes on behind it, and the next read too, whether
   another message is still kept or not. What the page read goes in front of
   those kept.

   A page may still show a message kept: the read was asked while none was, or
   the store does not have its end. This closes the gap too. Nothing is kept
   behind a second gap, so those kept follow each other in the store. What the
   page shows behind the first of them, and memory lacks, is behind them all,
   and goes there.

   A page may show a message that memory has: it is recognised. It may show one
   that ended after the store read it. So the owner notes the messages that end
   while a read is under way, and the page leaves them out. The rest of the page
   counts.
4. **Then the messages kept are claimed, in their order,** and the next message
   goes by the direct way behind them. These claims wait for no answer: the
   store does the commands in their order. They do not wait for the window of
   the client either: only the PUBLISH does. And they all go before the next
   message: the turns of the session come before the next packet that arrives
   (`Runtime::rearm_ready_work`).
5. **A message kept that the store does not have leaves the memory:** when the
   store refuses it, when an unknown outcome is settled, or when its claim finds
   nothing. If it was the first one kept, the next one ends the gap.
6. **Those kept give their room only for a message that memory lacks.** A read
   that finds no room is made all the same, for no byte at all: the store says
   whether a message is left before the first one kept, and what it counts. If
   none is, the gap is closed. If one is, the last ones kept give their room,
   and are then behind those kept, as those of rule 2.

## Why the claims follow the order of the commits

Behind a gap, a message could be claimed at once and wait in memory. This saves
one command, and is wrong (`mut-claims-behind-the-gap`):

1. message 1 is stored alone, and message 2 behind it is claimed at once;
2. the broker stops, or the client has another connection;
3. the claimed messages go first, since they may have been sent before: the
   client gets 2, then 1.

So in the store no claimed message is ever behind one that is not
(`ClaimsComeFirst`). What a restart or another connection finds does not change,
and the model has neither of them.

## What would keep the client on the second way

- A message that waits for the answers of the claims before it
  (`mut-a-message-waits-for-the-claims`). When the messages come without a
  pause, one claim is always on its way, so the next message cannot go by the
  direct way.
- Claims that wait for the window of the client
  (`mut-claims-wait-for-the-window`). With a window of one, each acknowledgement
  lets one claim go while one message comes.

- Those kept that give their room to any read
  (`mut-room-is-given-before-it-is-needed`). Say that the messages under way
  fill the room, and that the gap has just been read: the next read finds
  nothing, and needs no room. If the last one kept leaves for it, there is a new
  gap, and the same goes on for ever.

## What would break the order

- A page that shows a message kept, and is taken for what comes before it
  (`mut-a-page-goes-past-those-kept`): what it read behind that message goes in
  front of it.
- A page that has not met its end, and is taken for the end of the gap
  (`mut-an-empty-page-ends-the-gap`): the messages of the gap may not be stored
  yet.
- An end that has left the memory, and is taken for the end of the gap
  (`mut-an-end-given-up-ends-the-gap`): that message is lacking now, and the one
  kept after it is claimed before it.
- An end that is over when the page comes, the last one kept, and a page that is
  taken for the last of what is stored
  (`mut-a-page-whose-end-is-over-is-the-last`): what was stored behind that
  message is read by nobody, and a later message goes before it.
- A page without an end that is taken for the end of the gap
  (`mut-the-gap-ends-with-the-page`): a message may have been stored since its
  read.
- Messages kept behind two gaps (`mut-keeps-behind-two-gaps`): they are claimed
  when the first gap is closed, in front of those of the second one.

A message may also come back after its end: a page under way shows it, and it
ends before the page comes (`mut-a-page-brings-back`).

## Properties

| Property | Meaning |
| - | - |
| `InOrder` | The client gets the messages in the order of their admission. |
| `ClaimsComeFirst` | In the store, no claimed message is behind one that is not. |
| `NothingTwice` | No message is in memory twice, nor put there again after its end. |
| `TheGapIsKnown` | The owner knows whether it lacks a message that the store has. |
| `EveryMessageGoes` | Each message leaves, whatever comes behind it. |
| `ComesBack` | Once the client keeps up, all its messages go by the direct way in the end. |

`ComesBack` assumes nothing of the publishers: they may go on for ever, with a
message always on its way. "The client keeps up" is a step that may come at any
time, and after which no more than `Calm` messages are under way at once.

Before this step any message may find no room, whatever the cause: the bytes of
the client, the room of all, no free identifier, a retained replay. And those
kept may leave the memory at any time, for another client.

## Correspondence

The last column names the tests, and the mutant that each was seen to catch.

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `Admit` | 1, 2, 4 | the admission of a PUBLISH: `Owner::plan_inline_claim`, and what is stored without a claim (`State::open_stored`) | `a_client_comes_back_to_the_direct_way_under_a_publisher_that_never_pauses` (`mut-the-rule-of-today`, `mut-a-message-waits-for-the-claims`); `a_page_that_has_not_met_its_end_does_not_close_the_gap` (`mut-claims-behind-the-gap`); `nothing_is_kept_behind_a_second_gap` (`mut-keeps-behind-two-gaps`) |
| `KeepsUp` | none | none: the client takes what comes | none |
| `AsksClaim` | 4 | the claim of a message in memory, up to the limit of the claims at admission | `the_claims_of_the_messages_kept_do_not_wait_for_the_window` (`mut-claims-wait-for-the-window`) |
| `Commit` | 4, 5 | the store does the first command of the lane | `a_message_kept_that_the_store_refuses_leaves_the_memory` (`mut-a-refused-row-stays`) |
| `Settles` | 5 | the receipt of an unknown outcome is known | the same |
| `Expires` | 5 | the time of a stored message is over, or a reload removes it: `Input::MessagesExpired`, `Owner::evict_expired_cache` | `the_end_of_a_gap_whose_time_is_over_leaves_it_to_the_next_one`, `the_end_of_a_gap_removed_by_a_reload_leaves_it_to_the_next_one` (none) |
| `GivesUp` | 6 | the content of what cannot be sent now is given back (`Deliveries::evict_session`) | none |
| `Read` | 3, 6 | `LoadWork`, which names the first message kept as its end | `a_read_that_finds_nothing_takes_no_room_from_those_kept` (`mut-room-is-given-before-it-is-needed`) |
| `StoreReads` | 3, 6 | the store reads the page of `LoadWork`, up to its end or its bound | none |
| `PageComes` | 3, 6 | `Owner::plan_work_page`, `Connections::complete_page` | `a_gap_is_read_though_those_kept_fill_the_room` (`mut-a-page-goes-past-those-kept`); `a_page_that_shows_a_message_kept_ends_the_gap` (`mut-a-row-kept-enters-twice`); `what_a_page_reads_goes_in_front_of_those_kept` (`mut-a-row-read-goes-last`); `a_message_stored_since_the_read_is_still_lacking` (`mut-the-gap-ends-with-the-page`, `mut-an-end-given-up-ends-the-gap`); `an_empty_page_does_not_close_the_gap` (`mut-an-empty-page-ends-the-gap`); `a_message_that_is_over_when_its_page_comes_hides_nothing_behind_it` (`mut-a-page-whose-end-is-over-is-the-last`); `the_messages_kept_give_their_room_to_the_read_of_the_gap` (`mut-kept-rows-hold-the-room`) |
| `Send`, `Acknowledged` | none | `Owner::plan_delivery_emit`, then PUBACK | none |
| `Finish` | 3 | `FinishDelivery`; a read under way notes the message, and its page leaves it out | `a_page_under_way_does_not_bring_back_a_message_that_ended` (`mut-a-page-brings-back`) |

## What is not here

- Bytes. A message takes one place, and gives it back when it ends; in the code
  a content leaves the memory once it is written.
- Several clients that share the room: `MReadRoom` (`models/read-room`). What a
  client keeps behind a gap is there one of the contents that cannot be written
  now.
- How the owner knows that it lacks nothing, with none kept: the cursors of the
  reads, `MWorkCursorFrontier` (`models/scan-frontier`).
- The place where a read begins, when the core does not know that of a claimed
  message exactly: `MReadAgain` (`models/read-again`).
- The room of a read under way: here it holds back no message of its client.
- When a read needs room, the last message kept leaves the memory here. In the
  code its content alone may leave, and be read again.
- The end of a connection and a restart: `ClaimsComeFirst` says that they find
  the messages in the order that they find today. More of those claimed may
  never have been sent: up to 256 behind the window.
- The clock of the messages that expire. None is claimed before it has its place
  in the window: after a restart a claimed message is sent whatever its age.
- The copies of retained messages: while a replay is under way nothing goes by
  the direct way.
- A claim whose outcome is unknown.
- A PUBLISH that waited for a place and is tried again. It goes before the turns
  of the session. If claims are still to be made, its message is kept behind
  them, and a later one goes by the direct way.
- Delivery shards.
