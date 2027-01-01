# The room of the stored messages

`MReadRoom` models who reads next when the memory for the stored messages is
short. The owner loads the messages of its
sessions from the store, within one part of the outgoing memory. It is a TLA+
model of one owner and its clients. `MWriteAttempt` models one step of it: which
client is closed as silent. They prove nothing of the Rust code and replace none
of its tests.

## The rule

1. **The room is taken before the read.** What is loaded, what the reads under
   way have taken and the bound of the new read stay within the part. The store
   stops before the row that would pass the bound, and says what that row
   counts. The real size replaces the room taken when the page arrives.
2. **The next read asks for the weight of the row left out**, or for the first
   bound if that is more. If the first row alone passes the bound, the page is
   empty and carries that weight.
3. **One line, in order of arrival.** Nobody passes in front of the first. After
   an empty page a session goes back to its rank; after a page with rows it
   begins again at the end. A message claimed with its admission takes room only
   if nobody waits; without room it gives its content up, and its session reads
   it as any other.
4. **A content leaves the memory once it is written**, not when it is
   acknowledged. After a reconnection it is read again.
5. **Any message has room while no more than the threshold is taken.** The only
   excess is one message that counts more than what is left.
6. **When the first in the line has no room, the contents that cannot be written
   now are given up**, and their rows are read again.
7. **A session whose window is full does not wait in the line.** It enters it
   when an acknowledgement opens the window. Nor does a session whose claim of a
   message finds no place for its answer: that is not the room of the messages.
   It keeps its turn. In the line, it would hold a content that the first one
   lacks, and have no turn to send it.
8. **A client that has its first bound to take is not read for**, and no claim
   made inline brings its content, unless nobody waits and all that is loaded or
   may come stays within half of the part. It then gets up to its second bound.
   It never waits in the line for it: the end of its next write looks again.
   What counts is what is loaded for it, not written, and follows without a gap,
   with a place in its window or not. One longer message still leaves, alone.
9. **When there is nothing to give up, each client that has something to take
   has two seconds for it**, from the moment it is seen to have it. What it had
   then is counted. A client that has taken nothing after its two seconds, not
   even at a last attempt to write to it, is closed. One that has taken some, or
   all that it had, has two seconds again. If somebody has waited four seconds
   and no read has been under way in all that time, those that take some are
   closed too, the least advanced first, once each client has had its time. No
   more are closed than the need asks for. The first in the line is tried again
   after each time. What a client sends counts as what it takes, and so does a
   stop of the broker in reading it, at any moment of the two seconds.
10. **What a connection has ends with it.** Its contents leave the memory, that
    of a claim under way once the answer comes. It leaves the line, where it
    would hold up those behind it. Its read loses its rank at once and its room
    when its page comes, and that page says nothing of the read of the next
    connection.

Rules 4 to 7 are there for clients that take what is written and never
acknowledge it. `Acknowledge` has no fairness: the model includes the behaviours
in which any number of clients stay silent for ever. Rules 8 and 9 are there for
clients that take their bytes for ever and never a whole message (`Slow`): for
them a write has no fairness either.

A last rule is not about room. The transport reports the end of the messages and
also that of the answers to what a client publishes: PUBACK, PUBREC, PUBCOMP,
SUBACK. **The report of an answer is not that of a message.**

## The threshold

The report of a write costs a step of the owner. `Threshold` is what may be
loaded without asking for it, and both forms are checked:

- **half of the part** (2 of 4): contents that were written without a report
  wait for their acknowledgement, no more than half in all, and rule 5 gives
  room beside them. If the longest messages were read only when nothing else is
  loaded, the line would wait for these acknowledgements
  (`mut-the-longest-only-alone`);
- **0** (the `repaired-every-report` configurations): every write is reported,
  nothing waits for an acknowledgement, and the only excess is one message that
  counts more than the whole part, alone.

## What the rank is for

Two reads may be under way at once. A session that is put back at the front of
the line after an empty page passes one that came before it
(`mut-empty-page-goes-first`):

1. A, then B, wait. Both get the first bound.
2. A's page is empty: the line is A.
3. B's page is empty: at the front, the line is B, A. B reads first.

At its rank, B goes behind A.

## A content behind a gap

A content is given up while a read of rows further on is under way. The page
then loads a row behind the gap. When acknowledgements open the window, this row
is within it, but it cannot be written: the row before it goes first, and that
one waits for the room that the loaded one holds
(`mut-content-behind-a-gap-stays`). So what is given up is every content that
cannot be written now: beyond the window, or behind a row whose content is not
here.

## A stored message at QoS 0

It takes no place in the window, and is written with a full window if nothing
before it waits. But it is never written before what precedes it, so behind a
gap or beyond the window it waits for the same acknowledgements as the others,
and gives its content up as they do. It makes a gap itself when its content is
not here.

`released-qos0` is the code before this rule: it passed over the rows at QoS 0.
In its trace one client with a window of one stops the line for ever, though it
acknowledges:

1. Two messages at QoS 1 and a long one at QoS 0 are loaded.
2. The next read has no room: the second one gives its content up, the one at
   QoS 0 does not.
3. The first one is written and acknowledged. The second is to be read again;
   the one at QoS 0 holds the room, and waits behind it.

The model lets a session read again before its first message is written. The
code takes the places of the window first, so behind a gap one session holds the
rest of one page at most, and it takes several clients to fill the room.

A session whose window is full does not wait in the line, even if its next row
is at QoS 0: it reads that row after an acknowledgement.

## When the line is looked at

When the first in the line is refused, all the sessions are looked at, once.
While it waits, it is tried again only when it has room, or when another one
takes its place. A content that leaves the memory, a read that ends and a
connection that ends may each give this room. Without one of them the line can
stop for ever:
`mut-written-content-wakes-nobody`, `mut-page-wakes-nobody`,
`mut-end-of-connection-wakes-nobody`. The code does not wait for one of the
three: it looks after each step of the owner whether the first has room now.

So nothing may appear in the meantime that only a new look would find:

- **a content that cannot be sent** is given up at once when a page brings it,
  and when a claim ends and the message stays, which may come long after its
  connection has ended. When a connection ends its contents go whether or not
  somebody waits. Each of the three has a mutant that breaks
  `NothingIsHeldInVain`;
- **a content that the transport gets** may go to a slow client that had none.
  All the clients are looked at ten times a second while there is no room, so
  the time of that one begins then.

## Slow clients

What a client had when its time began is to be taken whole: a little of it from
time to time spares it only as long as reads leave. So the rule bounds the time
between two reads, not the time that one reader waits. Three shorter rules let
the line wait for ever:

- **one look at the clients** (`mut-only-the-first-look-sees-them`). A page is
  under way when the first in the line is refused, and brings its content to a
  slow client after the look. That client has no time, nothing is closed, and
  nobody looks again;
- **a time that always starts again for a client that takes some**
  (`mut-a-time-starts-again-while-nobody-reads`). A slow client takes a little
  of its message in each two seconds. Its time starts again before it can be
  closed, and nobody ever reads;
- **a time without a read that starts again with each first in the line**
  (`mut-each-first-reader-starts-the-time-again`). One slow client holds the
  room, and takes a little of its message in each two seconds: it is closed only
  if no read was under way in all that time. Two others wait, and leave in turn
  before the time has passed: the one that becomes the first starts it again.
  Each of them comes back before the other leaves, so the line is never empty,
  and nobody ever reads.

Those that take some wait for the time of the others
(`mut-the-others-are-not-awaited`). Without it a client that takes its message
slowly is closed for the room that a silent one holds, only because the time of
the silent one began later.

They do not wait for ever, because no new content comes while the first read
waits: no other read starts, and no message is claimed inline. Without this
(`mut-new-content-while-a-read-waits`) a client that writes each message at once
gets the next one, and its time begins again with each: those that take some are
never closed, and the first read waits for ever. `repaired-endless-messages`
checks it with as many messages as the publishers like.

The time of a client is that of what it had when it began. If it stayed for the
next content (`mut-a-time-stays-for-the-next-content`), a client could be closed
as soon as it is given some.

The bound of rule 8 counts more than what the transport has: also what waits for
a place in the window, since several acknowledgements may come at once and give
it all to the transport (`mut-the-bound-forgets-what-waits-for-the-window`). But
it does not count what is behind a gap. A client that is not slow could then
stop for good, alone (`mut-the-bound-counts-what-cannot-be-sent`): the row in
the gap is to be read before anything else can be written, and no read starts.

Messages claimed inline need the bound too. A slow client would otherwise hold
as many contents as its window has places, all from live messages
(`mut-a-claim-forgets-the-bound`). The contents of a connection that has ended
must go for the same reason: the next connection reads again what was written
and not acknowledged, and would add it to what was left.

**The second bound.** The first one is 64 KiB in the code, the second 1 MiB.
With the first one alone a quick client gets one long message at a time, and
waits for the owner between two. What it gets more must make nobody wait, or
clients that take what they are given would be closed for it. Beside half of the
part any message has room (rule 5). So it is enough that no read beyond the
first bound takes the part past its half: if the first in the line has no room,
first bounds have been read since, and their clients free them in their time.
Two simpler rules close a client that took a whole message in each of its times
(`WhoTakesInTimeIsNotClosed`):

- **what is free in the whole part** (`mut-beyond-the-half`);
- **half of what the others leave** (`comparison-beyond-half-of-the-rest`), so
  that something is always left for the next one: one client then takes more
  than half of the part, or several do together.

So does the right rule if it says only whether the client is read for, and not
how much the read may bring (`mut-a-read-is-not-cut-to-the-half`).

They all fail in the same way, with a part of 5:

1. a client gets a message of 1 and one of 3 together;
2. another client waits for a message of 3: there is no room;
3. the first one takes its message of 1 in its time. It still has 3, more than
   half, and the message of the other one does not fit beside it;
4. its time is over, and it is closed.

How much is read beyond the first bound, and whether it is, is left open in the
model. So the rule holds with any second bound, and with any share of the half.

What a client may have changes when the others take room or give it back. The
end of a write must look at what the client has now, and not at whether this
write changes the answer (`mut-a-bound-that-moved-wakes-nobody`): if another one
gave its room back just before, the client had not enough already, and has not
enough after. Nobody would look at it again.

**A client that sends.** Many clients read nothing before their own send
returns. Such a client takes nothing while a long message of its own is on its
way, or while the broker leaves its socket unread, having no place for what
comes: a slow store is enough. It is not silent, so it is not asked first. Four
rules get it wrong:

- **what it sends does not count** (`mut-one-that-sends-is-silent`). It is
  closed after two seconds, in the middle of a message that the broker reads;
- **a stop of the broker does not count** (`mut-one-left-unread-is-silent`). It
  is closed for what the broker does;
- **only a stop that lasts at the end of the time counts**
  (`mut-a-stop-counts-only-at-the-end`). The broker reads again just before the
  look, and the client has had no time to take or send anything;
- **it is never closed** (`mut-one-left-unread-is-spared`). A client may send
  for ever and read nothing. Its time always starts again, and the first read
  waits for ever.

In `repaired-senders` such a client may send for ever, and the broker may leave
it unread for ever, or stop and go on as often as it likes: whoever waits still
reads in the end (`reach-a-close-of-one-left-unread`).

**A known cost.** A message longer than the bound is counted as the others. On a
slow link its client is closed, comes back and gets the same message again, as
long as the room is short (`reach-a-close-for-a-long-message`).

## Who is silent

A client that reads can be seen for seconds without a byte taken: the system
says that a socket takes bytes again only once a third of its buffer has left.
Until then only a write shows it. The network thread makes the writes, when it
can, so it is the one that judges (`MWriteAttempt`):

1. While there is no room the owner looks at the clients ten times a second.
   Once the time of a client is over and no write has shown it to take bytes,
   it is to try once more.
2. At the next look the owner asks for the end of those that still show nothing,
   the one whose time began first before the others, no more than it needs. It
   closes nobody.
3. The network thread tries to write to each of them again, and judges by this
   attempt. A client that takes bytes is spared; one that takes none is closed,
   even if room has come in the meantime.
4. The owner counts on the room of who was asked until it sees that the client
   was spared. It then asks others, and the time of that one begins again.

So a silent client is asked to end at a bounded number of looks after the first
that sees it (`ASilentOneIsAskedSoon`): those of its time, one to try, and one
for each client that is asked before it and spared. The looks at which an answer
is awaited are not counted: the network thread may be late. The bound does not
hold in two shorter rules:

- **a time that begins again at each look**
  (`mut-a-time-starts-again-at-each-look`): it is never over;
- **an order that is always the same** (`mut-the-lowest-is-asked-first`). Two
  clients are before a silent one in this order. Each of them takes bytes at the
  last attempt only, and the network thread is late. The time of the first is
  over again when the second is spared, so they are asked in turn, and the
  silent one never is.

The code before asked for the attempt, and closed the client itself 100 ms
later. So it closed clients that read, in two ways:

- **on an old attempt** (`released-an-old-attempt-counts`). The attempt shows
  nothing, then room comes before the judgement. The count stays, and says that
  the attempt was made. The client reads. When there is no room again, however
  long after, it is closed at once;
- **without an attempt** (`released-a-request-counts`). The network thread had
  something else to do in these 100 ms. The client took bytes in its time,
  which nothing has shown, and it is closed.

A spared client that the owner still counts on would hold the line for ever, if
it takes nothing afterwards (`mut-a-spared-client-is-awaited`).

## The answers to a client

The transport has one answer at a time for a client; the next one waits for its
report. That report may come while the transport has messages for the same
client (`reach-a-report-among-messages`). Taken for the report of one of them,
it is lost: no other report of that answer comes, its exchange never ends, and
the next answer is never sent (`mut-a-reply-is-taken-for-a-message`, which
breaks `EveryReplyLeaves`).

## The rows of the table

The owner keeps the rows that it knows in a table with a limit. After a restart
every stored message is a row without content. A read may bring rows that the
owner does not know, and nobody knows it before the page is there, so the table
has a margin for the reads under way. `released-rows-of-the-table` is the code
before: a read took its rows from the table itself, and a table that the store
had filled refused every read, with all its contents to be read.

## Properties

| Property | Meaning |
| - | - |
| `WithinThePart` | What is loaded or may come stays within the part. The only excess is one message beside no more than the threshold. |
| `TheSilentKeepLittle` | What waits for acknowledgements keeps no more than the threshold. |
| `InOrderOfArrival` | Nobody takes room before one that has waited longer and waits still. |
| `OneEmptyPage` | After an empty page the next one is not. |
| `OneClientKeepsLittle` | However slow, a client keeps less than its first bound and one read, or stays within half of the part with all the others. |
| `WhoTakesInTimeIsNotClosed` | If every client takes a whole message in the time that it has, none is closed. It is checked with `InTime`, which says so of the clients. |
| `NothingIsHeldInVain` | While the first in the line waits, nobody holds a content that it cannot send. |
| `RoomIsForARead` | Room is taken only for a read under way. |
| `OnlyWhoCanSendWaits` | Who waits is connected and has a place in its window. |
| `NobodyIsForgotten` | An idle session that can send has nothing to read. |
| `NobodyStopsItself` | Who has a row to read and a place in its window waits, reads, or has something to be written. |
| `NothingHoldsTheLine` | While the first in the line is refused, a page, the answer to a claim, the end of a write or, if a slow client has something to take, the end of its time is to come: nothing depends on a client. |
| `NobodyIsClosedBeforeItsTime` | Whoever may be closed had something to take, has it still, and had its time for it. |
| `TheSilentAreClosedFirst` | A client that took or sent something, or that the broker left unread, is closed only if each of those that have something to take is in one of these two cases, and no read was under way for as long. |
| `TheLineEmpties` | After the last message the line empties, whoever stays silent. So the first in it always reads in the end, and no two sessions give way to each other for ever. |
| `WhoWaitsReads` | Whoever waits reads in the end, whatever the slow clients do. |
| `SomebodyReads` | While somebody waits somebody reads in the end, even if those that wait leave and come back for ever. |
| `EveryReplyLeaves` | While a client waits for an answer, the report that lets the next one go is to come. |
| `ASilentOneIsAskedSoon` | A client that takes nothing is asked to end at a bounded number of looks after the first that sees it (`MWriteAttempt`). |
| `WhoReadsIsNotClosed` | No client that took bytes since its time began, and so since it was asked to end, is closed as silent (`MWriteAttempt`). |
| `TheSilentAreClosed` | A client that takes nothing any more is closed, if there is no room for ever (`MWriteAttempt`). |

`TheLineEmpties`, `WhoWaitsReads`, `SomebodyReads` and `TheSilentAreClosed` are
liveness properties.
The first is checked in `repaired-line`, `repaired-qos0` and
`repaired-every-report`, the second in `repaired-slow-clients`,
`repaired-senders`, `repaired-long-messages` and `repaired-endless-messages`,
the third in `repaired-restless-clients`, the last one in `repaired-attempt`,
under weak fairness of what the owner, the store and the transport do, and of
the time that passes. The write to a client that is not slow always ends.

## Correspondence

The tests are in `owner/pubsub/tests/outgoing_bytes.rs` and `owner/tests.rs` of
the core; in the broker those of the line are in `runtime/turns.rs`,
`runtime_tests/session_debt.rs` and `runtime_tests/page_admission.rs`, those of
the slow clients in `runtime/room.rs`, that of a claim made again in
`runtime_tests/combined_charging.rs`, and that of the table in
`tests/limits_wire.rs`. Each guard names the tests that were seen to fail with
its defect in the code.

| Model action | Rule | Code | Replay |
| - | - | - | - |
| `Publish` | a stored message makes its session wait | `Connections::mark_dirty_from` | none |
| `Claim`, `ClaimWithoutRoom` | 3 | an inline claim committed with its admission (`Owner::plan_inline_claim`) | `no_message_is_claimed_while_a_read_waits` (`mut-claim-passes-the-line`, `mut-new-content-while-a-read-waits`); `a_client_that_holds_enough_is_given_no_claimed_content` (`mut-a-claim-forgets-the-bound`); `what_waits_for_the_window_counts_for_a_client` (`mut-the-bound-forgets-what-waits-for-the-window`) |
| `ReadMore` | 8 | `Owner::plan_page_read` for a connection that holds its first bound: `State::holds_enough` lets it read (`State::takes_more`), as much as `State::read_bytes` says | `a_client_that_reads_gets_long_stored_messages_in_few_turns`; `what_a_client_holds_past_its_first_limit_leaves_half_of_the_room` (`mut-beyond-the-half`, `mut-a-read-is-not-cut-to-the-half`); `a_client_does_not_wait_with_the_others_past_its_first_limit` (`mut-beyond-the-bound-before-those-that-wait`) |
| `TakeRoom` | 1, 3, 5 | `Owner::plan_page_read` | `a_read_takes_the_room_of_its_page_before_it_is_asked_for` (`mut-room-after-the-read`, `mut-the-longest-only-alone`, `mut-any-room-is-enough`); `a_client_that_holds_enough_is_read_for_once_it_wrote` (`mut-no-bound-for-a-client`); `a_client_is_read_for_whatever_waits_behind_the_message_it_lacks` (`mut-the-bound-counts-what-cannot-be-sent`); `a_store_as_full_as_its_limit_is_delivered` (`released-rows-of-the-table`) |
| `Wait` | 3, 6 | `ReadLine::wait`: the first in the line stays refused until the next event | `a_long_message_leaves_before_the_short_ones_that_come_after_it` |
| `Read` | 1, 2 | `Effect::LoadWork`, whose page stops at its bound in bytes | `a_message_longer_than_a_page_is_read_alone` (`mut-same-bound-again`) |
| `Apply` | 1, 2, 3 | `Owner::plan_work_page` | `a_message_longer_than_a_page_keeps_its_place` (`mut-empty-page-goes-behind`); `two_empty_pages_leave_their_sessions_in_order` (`mut-empty-page-goes-first`); `a_page_gives_back_the_room_it_did_not_need` (`mut-page-wakes-nobody`); `nothing_that_cannot_be_sent_stays_while_a_read_waits` (`mut-a-page-keeps-what-cannot-be-sent`) |
| `Write` | 4, 7 | the transport has taken the last byte of the PUBLISH: `Deliveries::mark_written`, or `Deliveries::written_through` for one without a report of its own | `a_written_message_gives_its_content_back` (`mut-content-leaves-at-the-acknowledgement`); `a_read_without_room_waits_for_a_release` (`mut-written-content-wakes-nobody`); `a_client_is_read_for_when_another_one_has_moved_its_limit` (`mut-a-bound-that-moved-wakes-nobody`) |
| `Acknowledge` | 7 | PUBACK, or the end of a QoS 2 exchange | `a_silent_client_gives_its_room_and_reads_nothing_until_it_acknowledges` (`mut-full-window-stays-in-line`); `an_acknowledgement_that_opens_the_window_names_its_session` (`mut-opened-window-asks-nothing`) |
| `GiveUp` | 6 | `Owner::evict_unsendable_payloads`, then `Owner::give_back_unsendable` while the line waits | `a_silent_client_gives_its_room_and_reads_nothing_until_it_acknowledges` (`mut-waiting-content-stays`); `a_page_takes_the_content_that_waits_behind_a_message_without_it` (`mut-content-behind-a-gap-stays`); `a_stored_qos0_message_behind_a_full_window_gives_its_content_back`, `a_message_finds_room_again_whatever_waits_behind_it` (`released-qos0`) |
| `Begin` | 9 | `RoomNote::see` notes what the transport has got for a connection that holds some room of the stored messages, at the first look that sees something to write (`Noted`) | `the_time_of_each_begins_when_it_has_something_to_write` (`mut-only-the-first-look-sees-them`); `one_that_has_written_all_it_had_has_its_time_again` (`mut-a-time-stays-for-the-next-content`); `one_that_stops_is_silent_in_its_next_time`; `those_that_advance_are_closed_when_nothing_else_does_it` (`mut-a-time-starts-again-while-nobody-reads`) |
| `Take` | 9 | the socket takes 1 KiB of what the client is given (`OutputProgress::taken`) | `those_that_hardly_advance_are_closed_first` |
| `Send` | 9 | the socket gave some bytes of the peer (`OutputProgress::received`, stored by `ConnCore::note_received`) | `one_that_sends_is_not_silent`, `threaded_a_client_that_sends_slowly_is_not_the_silent_one`, `the_bytes_of_a_record_count_before_it_is_whole` (`mut-one-that-sends-is-silent`) |
| `Stop`, `Resume` | 9 | the transport leaves the socket unread, or reads it again, at the end of a turn (`ConnCore::note_input`), and `OutputProgress::input_changes` counts it; `RoomNote::see` looks at the count | `a_read_stopped_by_a_full_lane_is_resumed_without_a_new_edge`, `an_input_left_unread_is_told_to_the_core`; `one_that_was_left_unread_is_not_silent` (`mut-one-left-unread-is-silent`, `mut-a-stop-counts-only-at-the-end`); `threaded_a_client_left_unread_is_not_the_silent_one` (`mut-one-left-unread-is-silent`) |
| `Over` | 9 | `ROOM_WAIT` has passed since `Noted::since`, and one more try was made if nothing was taken (`Noted::tried`) | `an_old_try_closes_nobody` |
| `Unserved` | 9 | `ReadLine::unserved` is as old as `ROOM_WAIT` | `a_first_reader_that_leaves_restarts_nothing` (`mut-each-first-reader-starts-the-time-again`) |
| `Close` | 9 | `RoomNote::close`; then the actions of `MWriteAttempt` | `those_that_advance_wait_until_each_has_had_its_time` (`mut-the-others-are-not-awaited`); `one_left_unread_is_closed_when_nothing_else_does_it` (`mut-one-left-unread-is-spared`) |
| `Receive`, `Report` | the last one | the answer to a packet of the client goes to the transport; the end of its write is reported | `the_report_of_an_answer_is_not_that_of_a_message` (`mut-a-reply-is-taken-for-a-message`) |
| `Ask`, `Answer` | 6 | the claim or the start of a delivery leaves for the store, and its answer comes | `nothing_that_cannot_be_sent_stays_while_a_read_waits` (`mut-an-operation-keeps-what-cannot-be-sent`) |
| `Refuse` | 7 | a claim finds no room for its answer (`no_reply_room`), and `Draft::page_refused` is not set | `a_claim_without_room_for_its_answer_is_not_a_read_refused`, `a_claim_refused_for_its_answer_is_made_again` (`mut-a-refused-claim-waits-as-a-read`) |
| `Leave`, `Return` | 4, 10 | the connection ends; the client comes back | `a_connection_that_ends_gives_its_room` (`mut-end-of-connection-wakes-nobody`); `nothing_that_cannot_be_sent_stays_while_a_read_waits` (`mut-an-end-keeps-what-cannot-be-sent`); `a_place_is_that_of_one_connection` (`mut-an-ended-read-keeps-its-place`); `threaded_a_client_that_leaves_gives_its_place_in_the_line_of_the_reads`, `direct_a_client_that_leaves_gives_its_place_in_the_line_of_the_reads` (`mut-one-that-left-stays-in-the-line`) |
| `Drop` | 1, 10 | the answer to a read of a connection that has ended (`Owner::page_gone`) | `a_page_holds_its_room_after_its_connection` (`mut-room-returns-with-the-connection`, `mut-dropped-answer-keeps-the-room`); `a_place_is_that_of_one_connection` (`mut-an-ended-read-ends-the-next-one`) |
| `Done` | nothing waits, and everything is acknowledged | none | none |

Those of `MWriteAttempt` are in `runtime/room.rs` and `net/outgoing.rs` of the broker.

| Model action | Step | Code | Replay |
| - | - | - | - |
| `NoRoom`, `Room` | what the rest of the rules brings | `Owner::page_lack` | none |
| `Take` | a client takes bytes | the counter of the socket says nothing of it before a write | `one_that_takes_bytes_when_it_tries_again_is_not_silent` |
| `Look` | 1, 2, 4 | `RoomNote::look`: `RoomNote::see` asks for the first attempt, `RoomNote::close` calls `Outputs::end` with what spares the client | `long_looks_come_less_often_until_one_is_at_its_last_try`, `another_is_asked_soon_after_one_is_spared`; `those_that_hardly_advance_are_closed_first` (`mut-a-time-starts-again-at-each-look`); `a_silent_one_is_asked_before_one_that_was_spared` (`mut-the-lowest-is-asked-first`); `a_client_is_judged_by_the_try_that_the_network_makes` (`mut-a-spared-client-is-awaited`) |
| `Attempt` | 3 | a turn of the task of the connection that leaves some of a write: `ConnCore::give_room` | `the_attempt_that_judges_spares_a_client_that_takes_bytes` (`mut-nobody-is-spared`) |

In the code before, `RoomNote::close` ended the connection itself:
`an_old_try_closes_nobody` (`released-an-old-attempt-counts`) and
`a_client_is_judged_by_the_try_that_the_network_makes`
(`released-a-request-counts`).

## What is not here

- Live QoS 0 messages have a part of their own and take nothing from this one.
- A read also takes a number of rows, which has its own limit.
- One content shared by several sessions is counted once for each of them.
- How many sessions read at once has no bound here but the room.
- That a client gets more than its first bound when it may. The model lets the
  broker do without, so it says nothing of the speed.
- The second bound of one client, 1 MiB. The model has every read that stays
  within the half, so it has those of any second bound, or of a smaller share.
- In the configurations with one bound, a session that goes back to the line
  asks for its first bound again. The code asks for what its last page left out
  (`Connections::page_bytes`): it has one empty page less.
- With `InTime` each client takes one message in its time, which is its first
  bound there. A client slower than that may be closed, as with one bound.
- Expiry, removals and the frontier of a replay are in `message-expiry` and
  `scan-frontier`.
- The window of a client is the same on each of its connections.
- A connection that ends leaves the line at once here. The code takes its place
  out when it comes first (`Runtime::offer_first_reader`): until then it holds
  nobody up. A client that is back before that has its former place.
- Times have no length here: each ends at any moment after it began. That the
  first in the line waits 2 s for silent clients, as many times as they fill the
  part, and 6 s at most for the others, follows from the rules, as no other read
  starts while it waits, but is not checked.
- How a silent client is told from the others is in `MWriteAttempt`, which has
  no line and no contents: the lack of room comes and goes there as it likes.
  `MReadRoom` takes the request and the attempt for one step, `Close`.
  Between the two, only what a client takes spares it: not what it sends, nor a
  stop of the broker.
- The attempt and the judgement are one step. A request that comes between the
  two is judged by the attempt just made.
- The time between two looks. While a client is at its last try the next look
  comes 100 ms later. After the others the code waits longer if a look took
  long, 2 s at most. Test:
  `long_looks_come_less_often_until_one_is_at_its_last_try`.
- A stop of the whole broker. The code counts the time without a read from its
  end. Test: `a_stop_of_the_broker_is_not_a_wait_of_the_first_read`.
- A client that is not silent is asked to end without a condition on what it
  takes (rule 9): only the end of what it had when its time began spares it.
- Bytes. "Nothing" is less than 1 KiB, which a client takes at once or never
  here. Those that take some are closed in any order: that the least advanced is
  the first is not said, nor that the system may take some for a client that
  reads nothing. Hence the four seconds of rule 9. Test:
  `one_for_which_only_the_system_takes_bytes_is_closed_before_one_that_sends`.
- Above the threshold the owner knows of each write when it ends. The code may
  ask for one report for several writes.
- A message at QoS 0 leaves the store and is written in one step. How many are
  written at once has a bound in the code, which only the end of a write frees.
