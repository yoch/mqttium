# Messages that are read again while others end

`MReadAgain` models one client whose messages wait in the core. When room is
needed, those that cannot be sent now lose their content, and are read again
later. It is a TLA+ model of the core, the store and what goes between them. It
proves nothing of the Rust code and replaces none of its tests.

The page of a read and the answer of an end come by two roads. With the store of
`durability = "volatile"` in the thread of the coordinator, an end is answered
at once, and a page at the next pass over the answers. So a page may show a
message whose end the core knows already. The core has forgotten this message:
taken as it is, it is new, and is sent a second time.

## What the core knows of a place

The store orders the messages by their place: the revision of their commit, then
their identity.

| Message in the core | Its place there |
| - | - |
| shown by a page | exact |
| claimed with its admission | too low: the core does not know its revision, and takes the greatest one that it holds |

And several messages can share a revision: the copies of retained messages that
one SUBSCRIBE stores.

A read begins after the last message that stands before the first one without
content, at the place that the core has for it. A place that is too low is safe
here: some messages are read twice, and none is left out. It is not safe to say
from it that a message ended before the place where the read began.

## The rule

A read keeps the identities of the messages that end while it is under way, and
its page leaves them out. No place is compared, and no page is read in vain.

It asks nothing of the order in which the store does its commands: the command
of a Will may pass the others (`repaired-beside-a-will`).

## What would break

- The page does not use the identities (`mut-the-page-leaves-nothing-out`).
- An end is compared by its place instead (`mut-compares-the-places`): it makes
  the page void unless it stands before the start of the read. Messages 1 and 2
  are claimed, and 3 loses its content. The read begins after 2, whose place is
  too low, so its page shows 1 and 2 again. 1 ends: its place is before that of
  2, the page is taken, and 1 is sent again.
- The read begins after the whole revision (`mut-begins-after-the-revision`): of
  two copies of one SUBSCRIBE, the first is known and the second has lost its
  content. It is never read.

## Properties

| Property | Meaning |
| - | - |
| `SentOnce` | No message is sent twice on one connection. |
| `NothingIsSkipped` | With no read owed nor under way, the core has each message that the store has, with its content if it waits. |
| `NeverTooHigh` | The place that the core has is exact, or lower. |
| `InOrder` | The client gets the messages in the order of the store. Not beside a Will, which may be stored before a message that is claimed already. |
| `EachOneGoes` | Each stored message ends. |

## Correspondence

Each test was seen to fail with the defect of the mutant that it stands for.
Those of `mut-compares-the-places` failed with the code as it was before.

| Model action | In the code | Replay |
| - | - | - |
| `StoredAlone` | a publication stored without a claim, and the copies of a SUBSCRIBE | none |
| `Claimed` | `Owner::plan_inline_claim_target`; the place is `Deliveries::claim_place` | none |
| `Commits` | the commit and its answer (`Connections::mark_dirty_from`) | none |
| `Send` | `Owner::plan_delivery_emit` | none |
| `Ends` | PUBACK, then the store does `FinishDelivery` | none |
| `EndComes` | the answer of `FinishDelivery` (`Connections::ended`) | `a_qos1_message_that_ends_during_the_read_after_it_is_not_sent_again` and, with the broker, `an_end_that_passes_a_page_keeps_its_message_ended` (`mut-compares-the-places`) |
| `GivesBack` | `Deliveries::evict_session`, `Connections::read_again` | `a_read_of_messages_of_one_revision_leaves_none_out` (`mut-begins-after-the-revision`) |
| `Asks` | `Owner::plan_page_read`, `Connections::begin_scan` | none |
| `StoreReads` | the store reads the page of `LoadWork` | none |
| `PageComes` | `Owner::plan_work_page`, `Connections::complete_page` | `a_qos1_message_that_ends_during_the_read_after_it_is_not_sent_again`, the same at QoS 2, `a_page_under_way_does_not_bring_back_a_message_that_ended` (`mut-the-page-leaves-nothing-out`) |
| `Done` | nothing is left to do | none |

## What is not here

- The answer of a commit comes with the commit. So the cases where a page passes
  the answer of a commit are in `MWorkCursorFrontier` (`models/scan-frontier`),
  with the end of a connection and retained copies in several pages.
- QoS 2. A message ends there with the answer of its last command, as here.
- Messages that expire. They are left out of the page as those that end are.
- Bytes and other clients: any message that waits may lose its content here, and
  those behind it lose theirs too.
- An unknown outcome of an end.
