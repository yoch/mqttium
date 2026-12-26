# The places at the store

`MStorePlaces` models who gets the places of the commands at the store, while
the publishers have more messages for it than it takes. The code is
`Owner::message_goes`, which limits the messages, and `messages_in_flight` in
`runtime.rs`, which sets the limit. It is a TLA+ model of one owner, one box,
one store and one client that is behind. It proves nothing of the Rust code and
replaces none of its tests.

## The rule

1. **Seven places in eight at most are for the messages of the clients**, at
   every QoS, and no more than four commits of the store take. A message counts
   from its step until the store has said what became of it. So it counts in the
   box, at the store, while its outcome is unknown, and while it waits to go
   again after it was fenced.
2. **A message beyond that waits with its packet**, at the head of the line. The
   next answer of the store lets it try again.
3. The limit covers nothing else: an acknowledgement, the end of a session, the
   question about an unknown outcome and a Will need only a place.

## Why

The box and the store have two shapes. Without a limit, an acknowledgement waits
in both as long as the line is not empty (`mut-no-limit-small`,
`mut-no-limit-large`).

- **The box is larger than the store** (`small`). What finds no place at the
  store queues in the box. The messages fill it, and an acknowledgement stands
  behind all of them.
- **The answers bound the box and the store together** (`large`): the shape of
  the default configuration. Nothing queues in the box, and what finds no place
  waits outside. The line goes first at each answer, and takes each place that
  comes free.

## What the rule does not promise

- **That a client catches up** (`comparison-a-client-that-is-behind`). An
  acknowledgement has its answer within a number of commits, so a client that is
  behind is served. But the places that the messages leave are one in eight, and
  each message needs one command more at least for each of its receivers. While
  the line is never empty, the stored messages grow, until the bound of a queue
  skips them. With fewer messages at once it would catch up
  (`repaired-fewer-messages`), but the publishers would wait for it.
- **That an acknowledgement keeps its place beside a wave of Wills**
  (`comparison-an-acknowledgement-beside-the-wills`). When many clients with a
  Will are lost at once, the messages and the Wills together may take every
  place. The acknowledgements then wait until the wave is over
  (`repaired-large-wills`).

## Properties

| Property | Statement |
| - | - |
| `MessagesLeaveRoom` | The messages in the box and at the store are within their limit. |
| `AcksDoNotWait` | An acknowledgement has its answer within a number of commits. With a wave of Wills, the number grows with the wave. |
| `TheLineMoves` | The line gives a message within a number of commits. |
| `TheLineGoesOn` | It gives one again and again, also when every place of the messages is held by some of unknown outcome or fenced, until their deadline. |
| `TheClientComesBack` | A client that is behind and answers at once catches up. Not promised with this limit. |

The line is never empty, so a message that waits for an answer nobody owes
would be a state without a next one: TLC reports it as a deadlock in every
configuration.

## Correspondence

| Model action | Rust code | Replay |
| - | - | - |
| `ToStore` | `Runtime::dispatch`: the box goes to the writer in its order, as many commands as `Limits::in_flight` | `a_client_that_is_behind_is_served_while_a_line_waits`, `a_client_is_served_while_nothing_waits_in_the_box` |
| `TryLine` | `Runtime::pop_selected_input`: the head of `deferred_inputs`; `Owner::message_goes`; `Runtime::defer` when it stays | `the_messages_leave_room_at_the_store_for_what_ends_work`, `a_client_that_is_behind_is_served_while_a_line_waits`, `a_client_is_served_while_nothing_waits_in_the_box` |
| `TakeAck` | `Runtime::pop_ordinary_input`, then the step of the acknowledgement: it waits at the head of its lane without a place (`Owner::set_reply_room`) | `a_client_that_is_behind_is_served_while_a_line_waits`, `a_client_is_served_while_nothing_waits_in_the_box` |
| `Commit` | The writer begins a commit with the commands that it has | `a_client_that_is_behind_is_served_while_a_line_waits`, `a_client_is_served_while_nothing_waits_in_the_box` |
| `AnyAnswer` | The answers of a commit, and their steps; `Runtime::retry_deferred` | `the_messages_leave_room_at_the_store_for_what_ends_work`, `a_client_that_is_behind_is_served_while_a_line_waits`, `a_client_is_served_while_nothing_waits_in_the_box` |
| `ClientsAreLost` | The end of many connections with a Will; `Owner` reads their Wills by pages, 64 without an answer at most | none |
| `Ask` | The deadline of a command without an answer: `Effect::ResolveAndFence` | `the_messages_leave_room_at_the_store_for_what_ends_work` |
| `GoAgain` | The deadline of a fenced retained message: `Owner::plan_fenced_retained_reissue` | `the_messages_leave_room_at_the_store_for_what_ends_work` |

## Planted defects

| Configuration | Defect | Property | Replay |
| - | - | - | - |
| `mut-no-limit-small` | The messages have no limit | `AcksDoNotWait` | `the_messages_leave_room_at_the_store_for_what_ends_work` |
| `mut-no-limit-large` | The same | `AcksDoNotWait` | `the_messages_leave_room_at_the_store_for_what_ends_work`, `a_client_is_served_while_nothing_waits_in_the_box` |
| `mut-fenced-goes-past-the-limit` | A fenced message leaves its place, and goes again without asking | `MessagesLeaveRoom` | `the_messages_leave_room_at_the_store_for_what_ends_work` |
| `mut-limit-for-all` | The limit holds an acknowledgement back too | `AcksDoNotWait` | `the_messages_leave_room_at_the_store_for_what_ends_work` |
| `mut-a-place-is-lost` | A fenced message that goes again takes a second place, and never gives it back | a deadlock | `the_messages_leave_room_at_the_store_for_what_ends_work` |

## Limits of the model

- The numbers are four places, three messages and one Will. The default
  configuration has 512 places, 448 or 256 messages, and 64 Wills.
- The owner is fast: it does all that it can between two answers. A wait is
  counted in commits, not in time.
- One client is behind, and it acknowledges at once. A silent client has no
  acknowledgement that waits.
- Each message has one receiver, and needs one command more. A client that is
  far behind needs two, a claim and an end.
- The operations of the sessions have places of their own, and are not here.
- A packet that stands behind a message of its own client waits with it.

## Running

From `mqttiumd/`:

```bash
python -B models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/store-places
```

25 configurations, some seconds each with one worker on a 4-core ARM board, and
about one minute for the largest, which explores 11,735 states.
