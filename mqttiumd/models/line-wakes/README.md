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
which it reads one after the other. Nobody waits for a place yet, so today this
wakes nobody. The refusal comes next, and the Will waits for its deadline, 10
seconds at most (`mut-the-rule-of-today`, `today-goes-at-its-deadline`). With
the rule, the refusal finds that a place came back since the Will was planned,
and the Will is read again at once. This may cost one read for nothing.

## Properties

| Property | Meaning |
| - | - |
| `NobodyIsLeft` | When the broker and the store have nothing more to do, nobody waits for them: neither in the line nor in the box, nor for a visit or a plan. A Will still waits only if what it waits for is still there. |
| `TheWillGoes` | With the rule of today and the deadline, the Will goes in the end. |

The deadline does not count among what the broker has to do. So a Will that goes
only at its deadline is a violation. What the clients do does not count either:
an end that comes later would wake the line and hide the fault.

## Correspondence

The rule is not in the code yet. The last column names the tests, written or to
write, and the mutant that each must catch.

| Model action | In the code | Replay |
| - | - | - |
| `TriesTheHead` | the walk of the line from its head (`Runtime::pop_selected_input`, `Runtime::before_change`) | `a_will_put_off_does_not_slow_the_others_among_subscriptions_without_pause` (`mut-the-walk-stops-at-the-page`); `an_end_behind_a_will_waits_on_when_the_will_leaves` (`mut-the-packet-that-leaves-tells-nobody`) |
| `TakesFirst` | `Runtime::writer_results` reads the lane of the Wills and of the session commands | `a_release_that_comes_before_the_refusal_reads_the_will_again` (`mut-the-rule-of-today`); `the_commit_of_an_end_asks_for_the_read_of_its_will_at_once` (`mut-the-end-asks-for-no-read`); `a_will_waits_for_the_session_that_ended_while_it_was_read` (`mut-the-answer-of-an-end-wakes-nobody`); `a_subscription_during_the_read_of_a_will_refuses_neither_the_will_nor_its_client` (`mut-the-answer-of-a-will-wakes-nobody`); `a_receipt_collection_reads_again_a_will_deferred_for_the_receipt_window` (`mut-a-receipt-wakes-nobody`); `a_will_without_a_place_in_the_lane_goes_at_the_next_answer` (`mut-room-that-comes-back-wakes-nobody`) |
| `LooksAtTheFirst` | it finds that lane empty, and goes to the other one | `a_release_that_comes_before_the_refusal_reads_the_will_again` |
| `TakesSecond` | the same function reads the other lane | `one_subscription_alone_goes_before_a_will_that_is_read` (`mut-the-answer-of-a-change-wakes-nobody`); `a_reconnect_behind_a_will_deferred_for_its_fanout_is_answered_once_a_destination_leaves` (`mut-routes-that-go-wake-nobody`); `a_reconnect_behind_a_will_refused_for_the_retained_inventory_is_answered_once_a_topic_is_cleared` (`mut-a-place-wakes-nobody`); `an_end_beside_an_empty_page_keeps_its_read` (`mut-an-end-beside-a-read-is-forgotten`); `reconcile_will_page_in_flight_at_sighup` (`mut-a-page-read-before-a-reload-is-lost`) |
| `ReadStarts` | the read of the Wills that is owed (`Input::DiscoverWills`) | none |
| `Retry` | the deadline of a Will that was put off | none |
| `HandsOn` | `Runtime::dispatch` | `a_session_that_ends_goes_behind_the_will_that_waits_for_a_message` (`mut-the-box-is-not-handed-on-again`) |
| `BoxEmpties` | what fills the box is handed on | `a_will_without_room_in_the_box_goes_once_it_empties` (`mut-the-box-that-empties-wakes-nobody`) |
| `Visits` | the visit of a connection that has ended | `an_end_behind_a_will_waits_on_when_the_will_leaves` |
| `Settles` | a session whose release is not settled is looked at again | `an_end_goes_on_once_its_release_is_answered` (`mut-a-release-settles-nothing`) |
| `Plans` | the plan of the session commands | `a_plan_that_was_held_is_made_again_when_the_line_empties` (`mut-a-held-plan-is-not-made-again`) |
| `StoreEnds`, `StoreWill`, `StoreReads`, `StoreChanges`, `StoreFrees` | the store does a command, or a read, and answers | none |
| `Dies`, `ChangeComes`, `ConnectionEnds` | what the clients do | none |
| `Begins`, `ReloadEnds` | a message goes to the store, the box fills, a reload begins, then ends | none |
| `Done` | none: nothing is left to do | none |

## What is not here

- The change that lets others go before it, and that passes over several Wills:
  `MChangeTurn`.
- The limit of 5 seconds of an end whose packets do not leave.
- More than one Will. Each has its own memory of what came back.
- The bytes and the retained values: here they are one place.
- A place that a delivery shard gives back: it comes by a third road.
- The CONNECT that waits for the Will of its client.
- The wakes of the threads themselves: `models/reactor-wake`.
- The first lane may be found empty some time before the other one is read. The
  model allows more here than the code does.
