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
content. A place that is too low is safe here: some messages are read twice. It
is not safe to say that a message ended before the place where the read began.

## Two rules

- **`whole-revision`,** that of the code. The read begins with the whole
  revision of that last message. Its page is void, and read again, for each
  message that ends while it is under way. A read that goes on after a page
  begins at an exact place: its page is void unless the revision and the
  identity both put the end before it.
- **`leaves-out`,** a simpler one. The read begins after that last message, at
  the place that the core has for it. While it is under way it keeps the
  identities of the messages that end, and its page leaves them out. No place is
  compared, and no page is void.

Both hold when the messages are committed in the order of their admission. The
command of a Will may pass the others. The first rule is then not enough
(`comparison-the-whole-revision-beside-a-will`), and the second one is:

1. message 2 is claimed with its admission; the Will 3 comes behind it, passes
   it, and is stored first;
2. a page shows 3; the next read begins after it, and shows 2;
3. 2 ends. Its revision in the core is too low and its identity is lower than
   that of 3, so the page is taken, and 2 is sent again.

**A store that lets a Will pass and that answers in any order breaks the rule of
the code.** No store of the broker does both: the one in the thread of the
coordinator does each command at once, and the others answer an end and a page
in one queue. A store that is added and does both needs the second rule.

## What would break

- The read begins at the place in memory (`mut-the-place-in-memory`), the one
  that the core has, and an end is compared with it. Messages 1 and 2 are
  claimed, and 3 loses its content. The read begins after 2, whose place is too
  low, so its page shows 1 and 2 again. 1 ends: its place is before that of 2,
  the page is taken, and 1 is sent again.
- The read begins after the whole revision (`mut-begins-after-the-revision`): of
  two copies of one SUBSCRIBE, the first is known and the second has lost its
  content. It is never read.
- An end of the same revision is spared (`mut-spares-the-same-revision`): 1 and
  2 of the first case share a revision in the core.
- After a page, the revision alone is compared (`mut-compares-no-identity`):
  that of a claimed message is too low.
- A void page is not asked for again (`mut-a-void-page-is-not-asked-again`).
- The second rule keeps the identities, and its page does not use them
  (`mut-leaves-nothing-out`).

## Properties

| Property | Meaning |
| - | - |
| `SentOnce` | No message is sent twice on one connection. |
| `NothingIsSkipped` | With no read owed nor under way, the core has each message that the store has, with its content if it waits. |
| `NeverTooHigh` | The place that the core has is exact, or lower. |
| `InOrder` | The client gets the messages in the order of the store. Not beside a Will, which may be stored before a message that is claimed already. |
| `EachOneGoes` | Each stored message ends: void pages do not go on for ever. |

## Correspondence

The tests of `mut-the-place-in-memory` were seen to fail with the code as it was
before. The others are marked `pending`: their test is not written, or was not
seen to fail with the defect.

| Model action | In the code | Replay |
| - | - | - |
| `StoredAlone` | a publication stored without a claim, and the copies of a SUBSCRIBE | none |
| `Claimed` | `Owner::plan_inline_claim_target`; the place is `Deliveries::claim_place` | none |
| `Commits` | the commit and its answer (`Connections::mark_dirty_from`) | none |
| `Send` | `Owner::plan_delivery_emit` | none |
| `Ends` | PUBACK, then the store does `FinishDelivery` | none |
| `EndComes` | the answer of `FinishDelivery` (`Connections::invalidate_reads_for`) | `a_qos1_message_that_ends_during_the_read_after_it_is_not_sent_again` and, with the broker, `an_end_that_passes_a_page_keeps_its_message_ended` (`mut-the-place-in-memory`, `mut-spares-the-same-revision`); `a_finish_spares_a_read_only_when_key_and_id_are_before_it` (`mut-compares-no-identity`) |
| `GivesBack` | `Deliveries::evict_session`, `Connections::read_again` | `a_read_of_messages_of_one_revision_leaves_none_out` (`mut-begins-after-the-revision`) |
| `Asks` | `Owner::plan_page_read`, `Connections::begin_scan` | none |
| `StoreReads` | the store reads the page of `LoadWork` | none |
| `PageComes` | `Owner::plan_work_page`, `Connections::complete_page` | `a_void_page_is_asked_for_again` (`mut-a-void-page-is-not-asked-again`); `a_page_leaves_out_what_ended_during_its_read` (`mut-leaves-nothing-out`) |
| `Done` | nothing is left to do | none |

## What is not here

- The answer of a commit comes with the commit. So the cases where a page passes
  the answer of a commit are in `MWorkCursorFrontier` (`models/scan-frontier`),
  with the end of a connection and retained copies in several pages.
- QoS 2. A message ends there with the answer of its last command, as here.
- Messages that expire: they void each read of the session, or are left out of
  the page if the core does not know them.
- Bytes and other clients: any message that waits may lose its content here, and
  those behind it lose theirs too.
- An unknown outcome of an end.
