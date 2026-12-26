# What wakes the head of the line

`MLineWakes` models what makes the broker look again at a Will that waits, and
at what waits behind it. It is a TLA+ model of one broker and its store, with
one Will, one change of subscriptions and the ends of two sessions. It proves
nothing of the Rust code and replaces none of its tests.

The other models of the Wills let each thing go as soon as it may. The broker
does not work so: it looks again only when an event tells it to. If an event is
missed, something waits for ever, or until a deadline. Here each step is taken
when its flag is set, and not when its condition holds.

## The rule

A Will that is due waits for one of these. What wakes it is in the second
column.

| It waits for | What wakes it |
| - | - |
| its turn to be read | the end that left it, even while a read is under way |
| a change that the store has | the answer of the change |
| the end of a session that may move the routes | the answer of that end |
| a place for its command | the next answer |
| room in the box | what is handed on |
| a receipt | the collection, or its deadline |
| fewer receivers | a route that goes, or its deadline |
| the messages that the store has | their answers: the box is handed on again |
| a place in the store | what gives one back, or its deadline |
| the end of a reload | that end: the page is read again |

The end of a session waits behind it, for one of these:

| It waits for | What wakes it |
| - | - |
| the packets of its own client in the line | the packet that leaves |
| a release that is not settled | the answer of the release |
| the line | the plan is made again when what it read has changed |

**A place that comes back is remembered while the command of a Will is under
way.** The store refuses this Will for want of a place. The place comes back,
and the broker sees this before the refusal: the two answers come by two lanes,
which it reads one after the other. Nobody waits for a place yet, so this alone
would wake nobody. The refusal comes next, and the Will would wait for its
deadline, 10 seconds at most (`mut-a-place-before-the-refusal-is-forgotten`,
`comparison-the-place-is-forgotten-and-the-deadline`). With the rule, the
refusal finds that a place came back since the Will was planned, and the Will is
read again at once. This may cost one read for nothing.

## Properties

| Property | Meaning |
| - | - |
| `NobodyIsLeft` | When the broker and the store have nothing more to do, nobody waits for them: neither in the line nor in the box, nor for a visit or a plan. A Will still waits only if what it waits for is still there. |
| `TheWillGoes` | Without that rule, the Will goes in the end, at its deadline. |

The deadline does not count among what the broker has to do. So a Will that goes
only at its deadline is a violation. What the clients do does not count either:
an end that comes later would wake the line and hide the fault.

## Correspondence

The last column names a test for each mutant. Each was seen to fail when the
line of code that gives this wake is taken out, and to pass with it. Every
answer of the store to a command wakes the line at one place in the code, so one
mutant stands for all of them.

| Model action | In the code | Replay |
| - | - | - |
| `TriesTheHead` | the walk of the line from its head (`Runtime::pop_selected_input`, `Runtime::lifecycle_goes`) | `a_change_goes_after_a_page_whose_will_does_not` and, for the request of a page, `a_change_goes_after_a_read_that_finds_no_will` (`mut-the-walk-stops-at-the-page`); `a_disconnect_waits_for_what_the_core_put_aside` (`mut-the-packet-that-leaves-tells-nobody`) |
| `TakesFirst` | `Runtime::writer_results` reads the lane of the Wills and of the session commands | `a_release_that_comes_before_the_refusal_reads_the_will_again` (`mut-a-place-before-the-refusal-is-forgotten`); `an_end_owes_a_read_only_if_it_leaves_a_will` (`mut-the-end-asks-for-no-read`); `a_will_waits_for_the_session_that_ended_while_it_was_read` (`mut-an-answer-wakes-nobody`); `a_receipt_collection_reads_again_a_will_deferred_for_the_receipt_window` (`mut-a-receipt-wakes-nobody`) |
| `LooksAtTheFirst` | it finds that lane empty, and goes to the other one | `a_release_that_comes_before_the_refusal_reads_the_will_again` |
| `TakesSecond` | the same function reads the other lane | `an_unsubscribe_reads_again_a_will_deferred_for_its_fanout` (`mut-routes-that-go-wake-nobody`); `a_finished_delivery_reads_again_a_will_refused_for_message_references` (`mut-a-place-wakes-nobody`); `an_end_beside_an_empty_page_keeps_its_read` (`mut-an-end-beside-a-read-is-forgotten`); `a_held_owner_publishes_no_will_until_released` (`mut-a-page-read-before-a-reload-is-lost`) |
| `ReadStarts` | the read of the Wills that is owed (`Input::DiscoverWills`) | none |
| `Retry` | the deadline of a Will that was put off | none |
| `HandsOn` | `Runtime::dispatch`, at the end of each pass | none |
| `BoxEmpties` | what fills the box is handed on | `a_will_without_room_in_the_box_goes_once_it_empties` (`mut-the-box-that-empties-wakes-nobody`) |
| `Visits` | the visit of a connection that has ended | none |
| `Settles` | a session whose release is not settled is looked at again | `direct_a_protocol_close_waits_for_a_requested_release` (`mut-a-release-settles-nothing`) |
| `Plans` | the plan of the session commands, here those that change the routes | `a_page_is_not_passed_by_the_ends_of_sessions_with_subscriptions` (`mut-a-held-plan-is-not-made-again`) |
| `StoreEnds`, `StoreWill`, `StoreReads`, `StoreChanges`, `StoreFrees` | the store does a command, or a read, and answers | none |
| `Dies`, `ChangeComes`, `ConnectionEnds` | what the clients do | none |
| `Begins`, `ReloadEnds` | a message goes to the store, the box fills, a reload begins, then ends | none |
| `Done` | none: nothing is left to do | none |

## What is not here

- The change that lets others go before it, and that passes over several Wills:
  `MWillsBesideChanges` (`models/wills-together`).
- The limit of 5 seconds of an end whose packets do not leave.
- More than one Will. Each has its own memory of what came back.
- The bytes and the retained values: here they are one place.
- A place that a delivery shard gives back: it comes by a third road.
- The CONNECT that waits for the Will of its client.
- The wakes of the threads themselves: `models/reactor-wake`.
- The first lane may be found empty some time before the other one is read. The
  model allows more here than the code does.
