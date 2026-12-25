# What the core learns of a message at QoS 0 that has left

`MOutputGone` models how the core knows that a client has room, when nobody
reports a written message. It is a TLA+ model of one core and one I/O thread for
each client. It proves nothing of the Rust code and replaces none of its tests.

## The rule

1. **Nobody reports a message at QoS 0 that has left.** The I/O thread writes
   how far the output has gone: how many messages, and their bytes, in one
   variable. The core reads it only if a message has to wait for this client.
2. **Each message that the core counts is counted there once,** whatever its
   end: written, expired before its first byte, or lost with its connection. The
   core marks these frames. A frame of another kind is not counted.
3. **To be told, the core asks, then reads again.** If a message has to wait for
   its client, the core writes the point at which it wants to be told, then
   reads how far the output has gone. The I/O thread writes how far it has gone,
   then reads the point. If the point is passed, it writes so in its place, and
   lists the client, which wakes the core.
4. **The point is where half of what is being written has left,** in messages
   and in bytes. So it is never beyond the last message given. If so many wait
   that the oldest will soon have to leave, the point is where the window has
   its first place. If a message makes that many, the core writes this nearer
   point over the former one, whether that was answered or not, and reads again.
5. **Whoever takes a point back answers it, once.** The I/O thread takes back
   only the point that it has read. The core may have written another one
   meanwhile.
6. **The bytes of a content are given back in the act that frees it,** by the
   thread that does it. A content for several clients is freed with its last
   copy.
7. **A message that is lost in the output has a report, for its record.** At the
   end of a connection, the I/O thread gives the memory back, says that all has
   gone, puts the reports in the lane of the core, and is over, in that order.
   So "all has gone" does not say that the reports are there. Once a connection
   was given a message, its close waits until that thread is over, then reads
   the lane to its end, then forgets the connection.

## Why nobody waits beside room

Each side writes one variable, then reads the other. Whichever comes first, one
of the two sees the other. If both do, the exchange on the point says which one
answers.

- If the core does not read again (`mut-the-output-is-not-read-again`), the last
  message may have left just before the point was written. The same holds for a
  nearer point: it may hide the answer to the former one.
- If the I/O thread reads the point before it writes how far it has gone
  (`mut-the-point-is-read-too-early`), the point may come between the two.
- Half of a fixed number is not a safe point
  (`mut-a-point-beyond-the-last-message`): a few long messages fill the output,
  and that number never leaves.
- An answer to a point that the core has written since
  (`mut-a-newer-point-is-answered`) tells it something that is not true yet. It
  would look, find no room, and ask again.

What the core does not know of may cost a message. With half of the window as
the only point (`mut-many-that-wait-ask-for-half`,
`mut-nobody-asks-for-a-nearer-point`), the output may have room for several
messages while the next one that comes makes the oldest leave.

## Why each loss has its record

With `mut-a-close-trusts-what-has-gone` the core forgets a connection as soon as
all has gone. The reports of the messages lost come after that, and nobody reads
them. An end is not needed for it: if the lane was full when a message expired,
its report still waits in the I/O thread, and the message is counted as gone
(`reach-a-report-held-back`).

## Properties

| Property | Meaning |
| - | - |
| `TheLaneIsKnown` | What the core gave less what has gone is what is in the output. |
| `WhatIsCountedIsKept` | The bytes counted are those of the messages in memory. So the memory refuses a message only if it has no room for it at that moment. |
| `NobodyWaitsBesideRoom` | If the core sleeps and a message waits for its client, a point is written that is not passed, and that what was given will pass. |
| `WhoIsToldHasAsked` | The core is told of the point that it waits for, and of no other. |
| `NobodyIsLostBesideRoom` | If the next message would make the oldest one leave, the window of that client is full, or the core is about to look at it. |
| `EachLossHasItsRecord` | Once a connection is forgotten, each message lost in its output has its record. |
| `WhoWaitsIsServed` | A client does not keep messages waiting for ever. |
| `WhoEndsIsRemoved` | A connection that ends is forgotten in the end. |

A sleep has no end of its own in the model: what needs one is a violation.

## Correspondence

`Output` and `LiveTotals` are in `crates/mqttiumd/src/net/live.rs`, and
`OutputMark` and `LiveFrame` in `crates/mqttiumd-contract/src/live.rs`. Each
mutant was seen red in the code; the sidecar names the tests.

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `Writes`, `Expires` | 2 | the I/O thread is done with the first frame of its output (`Left::ends`) | `a_message_that_expired_in_the_output_gives_its_place_back` (`mut-an-expired-frame-is-not-counted`), `an_acknowledgement_takes_no_place_of_the_lane` (`mut-another-frame-is-counted`) |
| `Reported` | 7 | a report that found the lane full goes there (`ConnCore::flush_reports`) | none |
| `Tells`, `ReadsThePoint` | 1, 3 | it writes how far the output has gone, then reads the point (`Output::left`) | `loom_a_client_that_waits_is_served_or_wakes_the_core`, and its mutant `loom_a_point_read_too_early_mutant_fails` |
| `TakesThePoint` | 5 | a compare-and-exchange with the point that was read (`Output::takes`), then the list and the wake | `loom_a_newer_point_is_kept`, and its mutant `loom_a_newer_point_erased_mutant_fails` |
| `Goes` | 6 | the last share of a content is dropped (`LiveFrame::end`, `LiveContent::leave`) | `a_content_for_two_is_freed_by_the_second` (`mut-each-copy-gives-room-back`), `a_message_written_leaves_memory_before_the_core_looks` (`mut-counted-until-the-core-looks`) |
| `Stops`, `LastReports`, `Finishes` | 7 | the last turn of a connection: its output is closed, what is left there is lost and said to be gone (`ConnCore::say_left`), the reports go in the lane, and the thread is over (`ConnCore::finish_task_retired`) | `the_messages_left_in_an_output_that_ends_give_their_memory_back` |
| `Comes` | 4, 6 | a message is admitted, or lost for want of memory, once the core has read what came back (`Owner::live_freed`); it waits in the lane of its client, whose oldest leaves if too many do; it may ask for a nearer point (`VolatileQueue::presses`) | `a_client_that_keeps_up_near_its_limit_loses_no_qos0_message` (`mut-nobody-asks-for-a-nearer-point`) |
| `Another` | 2 | an acknowledgement, a message at QoS 1 or 2, or a stored one is given | none |
| `Looks`, `Gives` | 1 | if its point was passed, the core reads how far the output has gone (`Output::passed`); it gives what fits | none |
| `Asks`, `Presses`, `ReadsAgain`, `TakesBack` | 3, 4 | it writes the point, then reads again (`Output::ask`), at half of what is being written (`OutputMark`) or at the first place (`LiveSent::first_place`) | `loom_a_client_that_waits_is_served_or_wakes_the_core`, and its mutant `loom_an_output_not_read_again_mutant_fails`; `a_few_long_messages_wake_the_core_when_half_have_left` (`mut-a-point-beyond-the-last-message`), `a_client_that_keeps_up_near_its_limit_loses_no_qos0_message` (`mut-many-that-wait-ask-for-half`) |
| `Drops` | 6 | a message that waits expires | none |
| `Collects` | 7 | the core reads the lane of the reports (`Runtime::collect_written`) and writes the records (`Runtime::live_ended`) | none |
| `Closes`, `CollectsAll`, `Checks`, `Removes` | 7 | the core closes a connection (`Runtime::close`, `Runtime::step_retiring`, `Runtime::finish_close`) | `a_close_waits_for_the_report_of_a_live_message_that_its_transport_lost` (`mut-a-close-trusts-what-has-gone`) |
| `Done` | none | none: nothing is left to do | none |

## What is not here

- The order of memory. Each step here is seen at once by the other thread. In
  the code each side writes with `Release`, then has a `SeqCst` fence, then
  reads: without it both could read the old value
  (`loom_a_point_without_a_fence_mutant_fails`).
- The turn of an output. Here each message is told by itself. The code tells
  those of a turn at once, at its end (`ConnCore::say_left`): first the bytes
  that came back, then how far the output has gone. So the bytes of a message
  that was freed are counted until the end of that turn.
- The one variable for the number and the bytes. The two are written at once
  here. One part does not carry into the other
  (`a_part_that_starts_again_leaves_the_other`).
- The reports of messages that were written, if the operator asks for a record
  of each. They give no place back, and go through the same lane. So do the
  reports of QoS 1 and 2: that they come before the end of the thread, and that
  a close reads them after it, is also in `models/takeover`.
- The records that the core writes itself: for a message that waits when its
  connection ends, or that leaves because too many wait.
- The connections that a delivery shard serves. Their reports go to the shard,
  and their close always waits for the I/O thread.
- A client that no longer reads, if the broker ends its lane before its
  connection.
- A window that grows for a client that takes long messages fast, and that asks
  for an empty output to become small again.
- The share of the memory that a client may use, and which waiting message
  leaves when there is none.
- The signal that wakes the core, and the list of the connections. They are in
  `MWake` and `MReactorWake` (`models/reactor-wake`).
- QoS 1 and 2, which keep their reports, and a read of their stored messages
  that would wait for this memory: none does. Nobody waits for memory at QoS 0:
  a message without room for it is lost.
