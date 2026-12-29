# Several Wills at once

Four models of the Wills that the broker publishes several at a time: when many
clients die together, or when the broker starts again with their Wills in the
store. They are TLA+ models of two to four Wills. They prove nothing of the Rust
code and replace none of its tests.

| Model | Question |
| - | - |
| `MWillsTogether` | In what order do receivers and the store see the Wills and the retained messages, whatever fails? |
| `MWillsInPasses` | When more Wills are due than one page holds, does each have its turn, whatever the others do? |
| `MWillsBesidePublications` | Do the Wills and the publications share one lane without holding each other for long? |
| `MWillsBesideChanges` | The same for subscription changes and session commands, which may move the routes that a Will was planned on. |

Here a session command is the end of a session with subscriptions, also as a
CONNECT asks for a new session. The other session commands move no route: they
wait for no page and no change, and hold none.

## The rule

1. **A Will is a command as a PUBLISH is.** The owner reads a page of the Wills
   that are due, and admits them one after the other. They go to the store by
   the lane of the publications. The writer commits together what it finds in
   the lane: a commit may take half of a page, and messages with it.
2. **The receivers get a Will once the store has it**, and a message at QoS 0
   when it is admitted, if nothing retained is before it.
3. **One order for each topic.** What is retained on a topic reaches the
   receivers in the order of the commands, which is that of the store. Behind a
   Will without a last answer, a copy waits in memory (`models/qos0-queue`).
   Nothing waits before its command.
4. **An unknown outcome holds its client, and the readers at QoS 1 or 2 it was
   claimed for.** The Will has no other command until its receipt is known. The
   reads pass over it. Such a reader keeps its packet identifiers, and gets no
   later message at QoS 1 or 2 before it.
5. **One page at a time.** The next read is asked for once every Will of the
   last page has a first answer, and stands in the line behind what waits
   already, but behind one subscription change at most. Its page goes at the head
   of the line. So a page waits for seven commits at most, however many changes
   and session commands wait: five of changes at most, and five of session
   commands at most. If the first of the line lacks an exchange, the read goes
   past the line: a client may keep one as long as it likes, and a Will takes none.
6. **The passes.** A pass goes through the Wills that were due when it began,
   the oldest first, page after page. A Will that comes due meanwhile owes the
   next pass. A pass that can find only Wills put off starts after a short
   delay, which holds nothing else.
7. **A client gets in once its Will has its last answer.** The store has it no
   more, and the owner holds no command of it.
8. **A Will that cannot go.** If the cause is its own, it is put off alone, and
   read again after a delay: the store refuses it, or it has too many receivers.
   One to more than 1,024 receivers waits for the turn of the Wills instead, as
   the messages of a client to that many do (`models/wide-fanout`).
   If it finds no receipt, the page ends there, and the rest goes back to its
   place. The other commands leave the last receipt to a Will that waits.
9. **A page waits for what may move the routes**, a change or session commands
   that are with the store. What comes after it goes behind it. The session
   commands that may go are handed over before the next read is asked for.

## Why each command has its own answer

A group of Wills is three things that do not coincide: the page that was read,
the Wills without a last answer, and the commit that the writer makes. If all
the Wills of a page had one answer, a refusal of one would hold the others, and
a page cut in two would have none. So no rule here speaks of a group.

## The order on a topic

The store has a Will before its receivers do, and a message at QoS 0 after. In
the lane the two are in one order, but the receivers could see another one.
Three steps show it (`mut-message-passes-will`):

1. a retained Will goes to the store;
2. a message on its topic is admitted, and its receivers get it;
3. the Will is stored, then the message. The receivers get the Will: they end on
   it, and the store on the message.

So the copy of the message waits in memory for the last answer of the Will
(`OnlyAWillHoldsACopy`). Its command has gone: it holds nobody, whatever the
outcome of the Will.

A second retained Will of the topic is as the message: its command goes, its
copies wait (`mut-will-passes-will`). If the first was not stored, it is sent
again, after the second, and the value of the older Will stays. It is the same
when the store refused the first. The store and the receivers agree, unless a
copy is dropped for want of room. The clients of the two Wills are not the same:
MQTT gives their messages no order.

If the Wills had a lane of their own, that the writer serves first, a Will could
pass a message admitted before it (`mut-another-lane`). The list of the owner
would not be the order of the store any more.

## The reader at QoS 1

Its copy is stored with the Will. The commit claims it, with a packet
identifier, and it leaves with the answer. If it were read after the commit, the
client could come back and publish at QoS 0 in between. That message waits for
nothing, and the reader would end on the older value (`mut-reads-them-all`).

Two cases keep the read after the commit: its window is full
(`repaired-a-window-of-one`), or the outcome of an earlier claim is unknown
(`repaired-a-claim-of-unknown-outcome`). `OwnWillFirstAtQos1` and
`TheOtherEndsOnTheValue` are not promised there, only that each copy comes, once.
If it were read beside a claim of unknown outcome, that claim could be stored,
and its copy come twice (`mut-reads-beside-an-unknown`). If the Will is refused,
its identifiers go back (`mut-refused-keeps-its-claim`).

## The table

A Will without a last answer has a place in a table. A page takes half of the
places at most, and the next one is read once the last has its first answers. So
one lost commit does not fill the table, and the other Wills go on
(`repaired-an-outcome-never-known`, whose table is twice a commit). Two of them
may fill it. The Wills that come next then wait in the store until a receipt
frees a place, and none is lost (`repaired-a-small-table`).

## The client that comes back

Its Will goes before anything that it says in its new session. The store alone
cannot tell: it may have published the Will, and the owner not know it yet
(`reach-answer-on-its-way`). The session would open, and its first message would
reach a receiver before the Will (`mut-asks-only-the-store`). So the CONNECT
waits for the answer that the owner is about to take.

The outcome may be unknown for longer than a CONNECT may wait. The client is
then refused, and tries again. It gets in all the same (`TheClientGetsIn`,
`WhoTriesGetsIn`): the Wills go whether their clients wait or not, and a CONNECT
that is refused leaves no Will. So a crowd that comes back cannot go round for
ever: each Will goes once.

The last answer may be a refusal that nothing follows: the user lost its access
while the outcome was unknown, and the store removed the Will. It frees the
client as any other does (`repaired-its-user-loses-its-access`). Else the client
would wait for nothing until its deadline (`mut-refusal-wakes-nobody`).

## The passes

If a pass took the Wills that come due meanwhile, clients that die and come back
for ever would keep it going, and a Will behind it would never be read again
(`mut-the-pass-never-ends`).

A page that finds no receipt ends there. The rest keeps its place: if the next
Wills went on, one of them would take the next receipt before the one that waits
(`mut-goes-on-without-a-receipt`, `mut-rest-loses-its-place`). A Will that is
refused is another matter: it leaves the page, and the others go on
(`mut-refusal-ends-the-page`).

A Will put off is found again by each pass. A pass that can find only such Wills
waits for a short delay after the start of the last one. The delay holds the
start of a pass and nothing else. If it held each page, the Wills behind one
that is put off would take one delay for each page
(`mut-delay-inside-a-pass`). A Will that comes due is read at once.

A page does not take the Will of a client that waits before the older ones. By
calculation, with 100,000 clients that come back within a minute, the last one
would be back after 350 s instead of 351 s. The model of that order showed what
it costs: the pass must keep the first place of each page, or a crowd that comes
back for ever holds the Wills of the others.

## Beside the publications

At most one page goes before a publication, wherever it stands in a line of
publications (`APublicationWaitsForOnePage`): the read is asked for after the
answers of the last page, and takes its place behind it. This needs no share of
the commits for the Wills. A page waits for what was in the line and the lane when it was asked
for, and for one lane more while it comes back (`APageWaitsForABoundedPart`).

## Beside the subscription changes

The subscription changes of several clients go together, and a commit takes
those that it finds. A read that stood behind a long line of them would wait for
as many commits as the line has groups, and the clients that come back with it
(`mut-the-read-goes-last`). So it stands behind one of them at most. It closes no
group: the changes behind it follow it to the store. The other half of the same
rule: a change waits for one page, and for one more for each change that was
before it (`AChangeWaitsForAPageEach`), and only while Wills are due.

The change before the read may wait for the former change of its client, or for a
place among those in flight. Neither closes the group, so changes of other
clients that come meanwhile pass both. With them, five commits at most go before
a page (`AWillWaitsForFiveCommits`):

1. the one under way when the read is asked for;
2. the one of the former change of the client at the head of the line;
3. the one of the changes that passed meanwhile;
4. the one of the change before the read;
5. the one of the changes that follow the read before its page comes.

Once the page is there it closes the group: no change goes before it
(`mut-changes-pass-the-page`). A session command that waits closes it too; what
that is for is in `MChangesWithoutPause` (`models/changes-together`), as here the
pages would close the groups anyway.

A group stays closed until its last change is answered. A CONNECT that waits may
be withdrawn, as its client leaves. If that opened the group again, the changes
that come would pass the first one of the line, which was refused when the group
was closed and is tried again after an answer only. Each CONNECT that comes and
goes would then cost one more commit (`mut-opens-again`).

A commit is counted for a group. The store takes 64 commands in one, as many as
a group has changes, and 256 with the log. If other commands stand between the
changes of a full group, or if session commands take their half of a commit, it
may take one commit more.

An answer of the store wakes the line: each of those that wait is tried in its
turn, until one must wait. Some need no command, as a SUBSCRIBE that the broker
refuses. No answer of the store comes after them. If only those are tried that
were there at the wake, a read that came since stays alone in the line, until
their client has read the refusal, or for good if it reads no more
(`mut-the-tries-are-counted`). So whoever leaves the line lets the next one try,
whenever it came.

## Beside the session commands

A page holds the session commands that come while it waits. If the next read is
asked for before they are handed over, its page holds them again, and so on
(`mut-reads-before-the-sessions`): each time that they could go, the owner did
something else first. So one turn of the owner hands them over, then asks for
the read.

## Properties

| Property | Meaning |
| - | - |
| `NoWillIsLost` | A Will is in the store, or held by the owner, or its receivers have it. |
| `NoWillComesTwice` | A receiver gets each Will once at most, whatever fails. |
| `OneCommandEach` | A Will has one command at most without a last answer. |
| `WithinTheTable` | The owner holds no more Wills than its table has places. |
| `ReaderEndsOnTheValue` | Once the commands of a topic are answered, a receiver that was there throughout ends on the value that the store has. |
| `OnlyAWillHoldsACopy` | A copy that waits in memory waits for a Will without a last answer. |
| `OwnWillFirst` | A Will comes before what its client says in its next session. |
| `AClaimHasItsCommand` | An identifier claimed for a Will belongs to a command without a last answer, and a reader has no more of them than its window. |
| `NoCopyComesTwice`, `EveryCopyComes` | A reader at QoS 1 gets each Will once, whatever fails. |
| `OwnWillFirstAtQos1`, `TheOtherEndsOnTheValue` | The same as `OwnWillFirst` and `ReaderEndsOnTheValue` for a reader at QoS 1 whose window has room, while no answer is lost. |
| `EveryWillComes`, `EveryWillGoes` | Every Will that the store takes is published in the end. |
| `TheOthersCome` | The same while the outcome of one stays unknown for ever, for those that are not retained. |
| `NobodyWaitsForNothing` | A client waits only for a Will that the store has, or that the owner holds. |
| `TheClientGetsIn`, `WhoTriesGetsIn` | A client that is refused and tries again gets in. |
| `ThePassKeepsItsOrder` | The Wills of a pass go from the oldest to the newest, but those put off. |
| `EveryPassEnds` | Nothing holds a pass that has begun, the delay between two passes neither. |
| `APublicationWaitsForOnePage` | One page at most goes before a publication that has no subscription change before it. |
| `APageWaitsForABoundedPart` | The line, and the lane twice, at most go before a page. |
| `EveryPublicationGoes`, `ThePagesGoOn` | Neither the publications nor the pages stop for the others. |
| `NoWillIsRefused` | No Will is with the store on routes that have moved since it was planned. |
| `NobodyIsLeft` | Who waits in the line and is not being tried waits for an answer that wakes the line. |
| `NoChangeBesideSessions` | No session command is with the store beside a change. |
| `AChangeWaitsForAPageEach` | A change waits for one page, and for one more for each change that was before it in the line. |
| `AReadWaitsForOneChange` | A read of the Wills waits for one change of the line at most, however many wait. |
| `AWillWaitsForFiveCommits` | Five commits of changes at most are made while a page is waited for. |
| `ASessionWaitsForTwoPages` | How many pages go before a session command. |
| `EveryChangeGoes`, `EverySessionGoes` | None of them waits for ever. |

## Correspondence

The last column names the tests, and the mutant that each catches.

`MWillsTogether`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `ReadGoes` | 5 | the owner asks for the next page of the Wills that are due | `the_next_page_waits_for_the_first_answers_only`, `the_others_go_beside_a_will_of_unknown_outcome` (`mut-unknown-holds-all`) |
| `PlanWill` | 1, 3, 4 | `Owner::plan_will_page`: the next Will of the page is admitted, passed over, put off, or ends the page | `a_will_whose_row_is_still_there_has_one_command` (`mut-takes-a-row-again`); `the_copy_of_a_will_leaves_with_its_answer` (`mut-reads-them-all`) |
| `TakeReply` | 2, 4, 8 | `Owner::plan_will_result`, `Owner::apply_will` | `a_will_that_is_not_stored_is_given_once` (`mut-gives-before-the-answer`); `a_will_that_is_not_stored_gives_its_identifiers_back` (`mut-refused-keeps-its-claim`); `a_will_of_unknown_outcome_is_not_lost` (`mut-forgets-the-unknown`); `a_message_kept_since_before_a_retained_will_does_not_come_back_over_it` (`mut-old-message-comes-back`); `everyone_ends_on_the_second_will_when_the_answer_to_the_first_is_lost` (`mut-will-passes-will`) |
| `Receipts` | 4 | the receipt of a command of unknown outcome is asked for after a delay, or the store fences it | `a_will_of_unknown_outcome_is_not_lost` |
| `Again` | 3 | a retained message that was fenced is issued again | the tests of `MRetainedOrder` |
| `Retry` | 8 | the deadline of the Wills put off is over | `a_fenced_will_publication_is_issued_again_after_the_delay_and_published_once` (`mut-forgets-the-refused`) |
| `GroupCommits` | 1 | the writer commits what it finds in the lane; `apply_in_two` may cut it | `a_will_goes_behind_the_publications_before_it` (`mut-another-lane`) |
| `ReadsLate` | 2 | the copies that have no claim are read from the store after the commit, once no claim of the reader has an unknown outcome | `a_reader_waits_for_the_outcome_of_the_will_that_it_was_claimed_for` (`mut-reads-beside-an-unknown`) |
| `Acknowledged` | 2 | the PUBACK of the reader frees the identifier | none |
| `ServeRead`, `ServeReceipt` | 1 | the store answers a read or a receipt | none |
| `MessageComes` | 3 | a retained QoS 0 message is admitted; behind an open one of its topic, its copies wait (`Owner::plan_retained_qos0`, `Owner::plan_live_behind`) | `a_retained_message_does_not_pass_the_will_before_it` (`mut-message-passes-will`), `a_retained_message_waits_for_no_retained_will` |
| `ClientAsks` | 7 | the CONNECT is judged: the store has no Will of its client, and the owner holds none | `a_connect_waits_for_the_answer_of_its_will` (`mut-asks-only-the-store`) |
| `WillIsRemoved` | 7 | the end of a session whose user lost its access (`Input::EndAbsentSession`) removes the Wills of this user; a refusal is then the last answer of one of unknown outcome, and frees its client as any last answer does (`Owner::take_freed_client`) | `a_connect_goes_on_once_its_will_is_refused` (`mut-refusal-wakes-nobody`) |
| `ClientIsRefused` | 7 | the CONNECT has waited too long | `a_client_refused_for_its_will_gets_in_later` |
| `ClientPublishes` | 7 | the first PUBLISH of the new session | `a_connect_waits_for_the_answer_of_its_will` |
| `Done` | nothing is left | none | none |

`MWillsInPasses`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `Dies` | 6 | the end of a connection leaves its Will in the store, and owes a pass | `a_will_behind_the_cursor_does_not_wait_for_the_end_of_newer_ones` (`mut-the-pass-never-ends`) |
| `ComesBack` | 7 | the CONNECT goes on once the Will of its client has gone | none |
| `Read` | 5, 6 | `Owner::plan_will_discover`: a page of the pass under way, or the first of the next one | `the_wills_of_a_page_go_together`, `a_page_has_no_more_wills_than_the_table_has_places` |
| `DelayEnds` | 6 | the delay between two passes is over (`Runtime::discover_work_at`, `Owner::will_read_at_once`) | `the_next_page_of_a_pass_is_read_at_once` (`mut-delay-inside-a-pass`) |
| `PlanWill` | 8 | `Owner::plan_will_page` finds a receipt or not, or the Will cannot go | `the_rest_of_a_page_without_receipt_keeps_its_place` (`mut-rest-loses-its-place`, `mut-goes-on-without-a-receipt`); `one_refused_will_does_not_end_its_page` (`mut-refusal-ends-the-page`) |
| `Answer` | 5 | the Wills of the page have their first answers | `the_next_page_waits_for_the_first_answers_only` |
| `Settles` | 4 | the receipt of a Will of unknown outcome is known | `the_others_go_beside_a_will_of_unknown_outcome` |
| `Retry` | 8 | the deadline of the Wills put off is over | `one_refused_will_does_not_end_its_page` |
| `AnotherTakes` | 8 | another command takes a receipt | `a_will_put_off_for_a_receipt_gets_the_next_one` (`mut-no-receipt-kept`) |
| `ReceiptComes` | 8 | the store frees a receipt (`Owner::will_receipts_released`) | `a_will_put_off_for_a_receipt_gets_the_next_one` |

`MWillsBesidePublications`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `PublicationComes` | 5 | a PUBLISH is admitted, or waits in the line of what found no place (`Runtime::retry_deferred`) | `the_next_page_waits_for_the_first_answers_only` (`mut-reads-before-the-answers`); `a_publication_does_not_pass_the_line` (`mut-passes-the-line`) |
| `WaitsForAClient`, `ReadGoesPast`, `TheClientGives` | 5 | a PUBLISH at the head of the line lacks an exchange (`Runtime::head_waits_for_a_client`): the read is not put behind it, or leaves the line (`Runtime::will_read_goes_past`) | `the_read_of_the_wills_goes_past_a_message_that_waits_for_an_exchange` (`mut-waits-for-the-client`) |
| `AsksToRead` | 5 | the next read stands in the line | `the_read_of_the_wills_waits_in_the_line` (`mut-the-read-goes-first`) |
| `PlaceGoes` | 5 | a place of the lane goes to the page, then to the line (`Runtime::defer_will_page`) | `a_page_of_wills_goes_before_the_line` (`mut-the-line-goes-first`) |
| `Commit`, `ReadIsServed` | 1 | the writer takes the first commands of its lane | none |

`MWillsBesideChanges`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `ChangeComes`, `SessionAsks` | 9 | a SUBSCRIBE or an UNSUBSCRIBE comes; a session is to open or end | none |
| `SessionLeaves` | 9 | a CONNECT that waits is withdrawn; the changes in flight stay closed until the last answer | `a_connect_that_is_withdrawn_does_not_open_the_changes_again` (`mut-opens-again`) |
| `AsksToRead`, `ReadGoes` | 5, 9 | the next read stands in the line behind one change at most (`Runtime::ask_for_wills`), and goes in its turn, once the session commands that may go are handed over | `the_read_of_a_will_waits_for_one_change_of_the_line` (`mut-the-read-goes-last`); `the_read_of_the_wills_waits_in_the_line` (`mut-the-read-goes-first`); `a_session_command_is_handed_over_before_the_read_of_a_will` (`mut-reads-before-the-sessions`) |
| `PageGoes` | 9 | the page is admitted once no change and no session command is with the store | `a_will_waits_for_the_session_that_ended_while_it_was_read` (`mut-page-passes-sessions`); `a_subscription_during_the_read_of_a_will_refuses_neither_the_will_nor_its_client` (`mut-page-passes-a-change`) |
| `GivesWay`, `ChangesGo`, `ChangePasses` | 9 | the first change of a group lets the session commands that wait go once (`Runtime::head_lets_others_go`), then goes with those for which there is a place; none joins them once a page or a session command waits | `clients_that_subscribe_without_pause_hold_no_open` (`mut-never-gives-way`); `a_subscription_is_not_passed_by_session_commands_without_end` (`mut-always-gives-way`); `no_change_joins_a_group_that_a_page_waits_for` (`mut-changes-pass-the-page`) |
| `TriesTheRest`, `FirstWaits` | 9 | the line is tried until it is empty or its head must wait (`Runtime::pop_selected_input`, `Runtime::defer`) | `the_read_of_a_will_goes_after_a_packet_that_needs_no_command` (`mut-the-tries-are-counted`) |
| `SessionsGo` | 9 | session commands that change the routes go, unless a page or a change waits. The others wait for neither, and are not in this model | `a_page_is_not_passed_by_the_ends_of_sessions_with_subscriptions` (`mut-sessions-join-before-the-page`) |
| `StoreTakes`, `StoreAnswers` | 1 | the writer takes the first command of its lane, or all the changes that it finds there, in one commit | none |
| `SessionsAreTaken`, `SessionsAreServed` | 9 | a pass of the writer begins with one commit of the session commands that it finds, then serves its lane; one that came behind Wills is held until they are answered | `a_session_command_waits_for_the_wills_before_it` (`mut-session-passes-wills`) |

## What is not here

- Durations. A receipt is asked for after some time, a CONNECT is refused after
  some time, and the Wills put off are read again after some time. Nothing here
  says that a crowd is served within a minute.
- Numbers. A page is of two or three Wills, not 32, and has no limit in bytes.
- The topics of the Wills of a pass: two of one topic are in `MWillsTogether`.
- The end of the broker. A Will that is in the store is read again after it.
- Receivers that come or go. `ReaderEndsOnTheValue` says nothing of one that was
  away. A reader at QoS 2 is as one at QoS 1.
- The order in which several threads hand the claims over: `MInlineLease`.
- Retained messages at QoS 1 and 2: they are in `MRetainedValue`
  (`models/qos0-queue`).
- The second issue of a message, and what stands behind it on its topic, are in
  `MRetainedOrder` (`models/retained-order`).
- The Will delay interval. A Will is due or not.
- A lack of receipts beside a lack of places in the lane.
- A line of publications and subscription changes together. A publication behind
  changes waits for as many pages as a change in its place would.
