# Several Wills at once

Three models of the Wills that the broker publishes several at a time: when many
clients die together, or when the broker starts again with their Wills in the
store. They are written before their code: `applies_to` is `proposed`, no test
that they name exists yet, and every guard is pending. They are TLA+ models of
two or three Wills. They prove nothing of the Rust code and replace none of its
tests.

| Model | Question |
| - | - |
| `MWillsTogether` | In what order do receivers and the store see the Wills and the retained messages, whatever fails? |
| `MWillsBesidePublications` | Do the Wills and the publications share one lane without holding each other for long? |
| `MWillsBesideChanges` | The same for subscription changes and session commands, which may move the routes that a Will was planned on. |

## The rule

1. **A Will is a command as a PUBLISH is.** The owner reads a page of the Wills
   that are due, and admits them one after the other. They go to the store by
   the lane of the publications. The writer commits together what it finds in
   the lane: a commit may take half of a page, and messages with it.
2. **The receivers get a Will once the store has it**, and a message when it is
   admitted.
3. **One order for each topic.** Whatever comes behind a retained Will of its
   topic, message or Will, waits for the answer of that Will. A retained message
   waits for nothing else.
4. **An unknown outcome holds its topic and its client, and nobody else.** The
   Will has no other command until its receipt is known. The reads pass over it.
5. **One page at a time.** The next read is asked for once every Will of the
   last page has a first answer, and stands in the line behind the publications
   that wait already. Its page goes at the head of the line.
6. **The order of a page.** The next Will of the pass, then those of the clients
   that wait for theirs, in the order of their CONNECTs, then more of the pass.
   A CONNECT brings its Will forward once.
7. **A client gets in once its Will has its last answer.** The store has it no
   more, and the owner holds no command of it.
8. **A Will that cannot go.** If the cause is its own, it is put off alone, and
   read again after a delay: the store refuses it, or it has too many receivers.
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

A receiver gets a message at its admission, before it is stored, and a Will
after its commit. In the lane the two are in one order, but the receiver may see
another one. Three steps show it (`mut-message-passes-will`):

1. a retained Will goes to the store;
2. a message on its topic is admitted, and its receivers get it;
3. the Will is stored, then the message. The receivers get the Will: they end on
   it, and the store on the message.

Two retained Wills of a topic have the same need when the outcome of the first
is unknown (`mut-two-on-one-topic`): the second is stored and given, then the
receipt says that the first was stored before it, and it is given last. So the
second waits. If the first is about to be answered, the page ends there. If its
outcome is unknown the second is put off alone, and is read again once the topic
is free (`mut-forgets-who-waits`).

This costs nothing on the other topics, whatever the outcome of a Will or of a
message (`OnlyItsTopicHoldsAMessage`, `mut-waits-for-any-will`).

If the Wills had a lane of their own, that the writer serves first, a Will could
pass a message admitted before it (`mut-another-lane`). The list of the owner
would not be the order of the store any more.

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

## The pass goes first

A page keeps one place for the pass, or clients that die and come back for ever
would hold the Wills of those that never do (`mut-own-wills-take-all`). That
place is the first of the page, not the last. A page that finds one receipt
sends one Will. If it were that of a client that waits, the pass would never go
on (`mut-the-pass-goes-last`):

1. one receipt is left, and is kept for the Wills;
2. the page takes the Will of a client that waits, then finds no receipt;
3. that client gets in, dies, and comes back. It is first again.

A Will put off is found again by each pass. A pass that can find only such Wills
waits for a short delay after the start of the last one. The delay holds the
start of a pass and nothing else. If it held each page, the Wills behind one
that is put off would take one delay for each page
(`mut-delay-inside-a-pass`). A Will that comes due is read at once.

## Beside the publications

At most one page goes before a publication, wherever it stands in the line
(`APublicationWaitsForOnePage`): the read is asked for after the answers of the
last page, and takes its place behind it. This needs no share of the commits for
the Wills. A page waits for what was in the line and the lane when it was asked
for, and for one lane more while it comes back (`APageWaitsForABoundedPart`).

A publication on the topic of a Will of unknown outcome waits aside. In the line
it would hold all those behind it until the receipt is known
(`mut-waits-in-the-line`).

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
| `OnlyItsTopicHoldsAMessage` | A retained message waits only for a retained Will of its own topic. |
| `OwnWillFirst` | A Will comes before what its client says in its next session. |
| `EveryWillComes`, `EveryWillGoes` | Every Will that the store takes is published in the end. |
| `TheOthersCome` | The same while the outcome of one stays unknown for ever, but for those of its topic. |
| `TheClientGetsIn`, `WhoTriesGetsIn` | A client that is refused and tries again gets in. |
| `OwnWillInItsTurn` | With n others before it, the Will of a client that waits is in the page n / (page - 1) + 1 at the latest, while receipts last. |
| `ThePassKeepsItsOrder` | The Wills of a pass go from the oldest to the newest, but those brought forward and those put off. |
| `APublicationWaitsForOnePage` | One page at most goes before a publication. |
| `APageWaitsForABoundedPart` | The line, and the lane twice, at most go before a page. |
| `EveryPublicationGoes`, `ThePagesGoOn` | Neither the publications nor the pages stop for the others. |
| `NoWillIsRefused` | No Will is with the store on routes that have moved since it was planned. |
| `ChangeGoesAlone` | No session command is with the store beside a change. |
| `AChangeWaitsForOnePage`, `ASessionWaitsForTwoPages` | How many pages go before a change, and before a session command. |
| `EveryChangeGoes`, `EverySessionGoes` | None of them waits for ever. |

## Correspondence

The last column names the tests to write, and the mutant that each must catch.

`MWillsTogether`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `ReadGoes` | 5 | the owner asks for the next page of the Wills that are due | `the_next_page_waits_for_the_first_answers_only`, `the_others_go_beside_a_will_of_unknown_outcome` (`mut-unknown-holds-all`) |
| `PlanWill` | 1, 3, 4 | `Owner::plan_will_page`: the next Will of the page is admitted, passed over, put off, or ends the page | `two_retained_wills_of_a_topic_are_given_as_they_are_stored` (`mut-two-on-one-topic`); `a_will_whose_row_is_still_there_has_one_command` (`mut-takes-a-row-again`); `a_will_put_off_for_its_topic_is_read_once_it_is_free` (`mut-forgets-who-waits`) |
| `TakeReply` | 2, 4, 8 | `Owner::plan_will_result`, `Owner::apply_will` | `a_will_that_is_not_stored_is_given_once` (`mut-gives-before-the-answer`); `a_will_of_unknown_outcome_is_not_lost` (`mut-forgets-the-unknown`); `a_will_ends_an_older_message_of_its_topic` (`mut-old-message-comes-back`) |
| `Receipts` | 4 | the receipt of a command of unknown outcome is asked for after a delay, or the store fences it | `a_will_of_unknown_outcome_is_not_lost` |
| `Again` | 3 | a retained message that was fenced is issued again | the tests of `MRetainedOrder` |
| `Retry` | 8 | the deadline of the Wills put off is over | `a_will_that_the_store_refuses_is_read_again` (`mut-forgets-the-refused`) |
| `GroupCommits` | 1 | the writer commits what it finds in the lane; `apply_in_two` may cut it | `a_page_cut_by_two_commits_keeps_its_order` (`mut-another-lane`) |
| `ServeRead`, `ServeReceipt` | 1 | the store answers a read or a receipt | none |
| `MessageComes` | 3 | a retained QoS 0 message is admitted, unless `Owner::retained_will_on` finds a Will of its topic | `a_retained_message_waits_for_the_will_of_its_topic` (`mut-message-passes-will`); `a_retained_message_passes_the_wills_of_other_topics` (`mut-waits-for-any-will`) |
| `ClientAsks` | 7 | the CONNECT is judged: the store has no Will of its client, and the owner holds none | `a_connect_waits_for_the_answer_of_its_will` (`mut-asks-only-the-store`) |
| `ClientIsRefused` | 7 | the CONNECT has waited too long | `a_client_refused_for_its_will_gets_in_later` |
| `ClientPublishes` | 7 | the first PUBLISH of the new session | `a_connect_waits_for_the_answer_of_its_will` |
| `Done` | nothing is left | none | none |

`MWillsBesidePublications`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `PublicationComes` | 5 | a PUBLISH is admitted, or waits in the line of what found no place (`Runtime::retry_deferred`) | `a_publication_waits_for_one_page_of_wills` (`mut-reads-before-the-answers`); `a_publication_does_not_pass_the_line` (`mut-passes-the-line`) |
| `OnTheTopic` | 4 | a retained PUBLISH on the topic of a Will of unknown outcome waits aside | `a_publication_behind_an_unknown_will_holds_no_other` (`mut-waits-in-the-line`) |
| `AsksToRead` | 5 | the next read stands in the line | `the_read_of_the_wills_waits_in_the_line` (`mut-the-read-goes-first`) |
| `PlaceGoes` | 5 | a place of the lane goes to the page, then to the line (`Runtime::defer_will_page`) | `a_page_of_wills_goes_before_the_line` (`mut-the-line-goes-first`) |
| `Commit`, `ReadIsServed` | 1 | the writer takes the first commands of its lane | none |
| `Settles` | 4 | the receipt of the Will of unknown outcome is known | `a_publication_behind_an_unknown_will_holds_no_other` |

`MWillsBesideChanges`:

| Model action | Rule | In the code | Replay |
| - | - | - | - |
| `ChangeComes`, `SessionAsks` | 9 | a SUBSCRIBE or an UNSUBSCRIBE comes; a session is to open or end | none |
| `AsksToRead`, `ReadGoes` | 5, 9 | the next read stands in the line, and goes in its turn, once the session commands that may go are handed over | `the_read_of_the_wills_waits_in_the_line` (`mut-the-read-goes-first`); `session_commands_go_before_the_next_read` (`mut-reads-before-the-sessions`) |
| `PageGoes` | 9 | the page is admitted once no change and no session command is with the store | `a_page_waits_for_the_session_commands` (`mut-page-passes-sessions`); `a_page_waits_for_a_change` (`mut-page-passes-a-change`) |
| `GivesWay`, `ChangeGoes` | 9 | the change at the head lets the session commands that wait go once, then goes alone (`Runtime::before_change`) | `a_change_lets_the_sessions_go_once` (`mut-never-gives-way`, `mut-always-gives-way`) |
| `SessionsGo` | 9 | session commands go, unless a page or a change waits | `a_page_is_not_passed_by_new_sessions` (`mut-sessions-join-before-the-page`) |
| `LaneIsServed` | 1 | the writer takes the first command of its lane | none |
| `SessionIsServed` | 9 | the store answers a session command; one that came behind Wills is held until they are answered | `a_session_command_waits_for_the_wills_before_it` (`mut-session-passes-wills`) |

## What is not here

- Durations. A receipt is asked for after some time, a CONNECT is refused after
  some time, and the Wills put off are read again after some time. Nothing here
  says that a crowd is served within a minute.
- The order of the Wills in a page (rule 6), and a page that finds no receipt
  (rule 8). Their model comes with their code.
- Numbers. A page is of two or three Wills, not 32, and has no limit in bytes.
- The end of the broker. A Will that is in the store is read again after it.
- Receivers at QoS 1 and 2, whose copies are stored with the Will, and receivers
  that come or go. `ReaderEndsOnTheValue` says nothing of one that was away.
- Retained messages at QoS 1 and 2: they are given after their commit too, and
  wait for nothing that the QoS 0 ones do not.
- The second issue of a message, and what stands behind it on its topic, are in
  `MRetainedOrder` (`models/retained-order`).
- The Will delay interval. A Will is due or not.
- A lack of receipts beside a lack of places in the lane.
