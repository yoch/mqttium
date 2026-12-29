# The end of a connection, and what its client sent before it

A packet that the broker received whole before the end of its connection is
taken first, as if the client had stayed. `MEndWaits` states how the end waits
for it, and that no such wait lasts for ever. It is a refinement model of
`crates/mqttiumd/src/runtime.rs`; it is not a proof of that code.

## The rule

- **One line.** The packets that the core cannot take yet are put aside in one
  line for all the connections (`Runtime::deferred_inputs`), served from its
  head. The end of a connection waits until the line has nothing of it
  (`TakenOrGivenUp`; `mut-discard-at-close` is a close that does not look).
- **The end of the client's input** also waits for the packets that the
  connection still holds. The other ends give those up: the broker decided them,
  or the transport is broken.
- **A limit without progress.** After `Bounds::credit` without progress the
  connection gives up the publications that it still has, and ends. A DISCONNECT
  behind them is read first: the client said that it leaves, and its Will goes
  (`DisconnectRead`; `mut-disconnect-lost-at-the-limit`). Progress is a packet of its
  own that was taken, or, if it has something in the line, the head of the line
  that left. A packet that leaves from behind the head is none: behind a head
  that waits for ever, each connection that gives up would give the others that
  much time again (`mut-any-packet-is-progress`).
- **A publication at QoS 2 over the window** waits for a place that only a PUBREL frees.
  Once all that was received is read none can come: it is given up at once, and the end goes on
  (`mut-window-without-limit`).

- **A visit that somebody asks for.** The coordinator sleeps when no visit did
  anything. A connection is visited when its transport, its packet that left the
  line or its deadline asks for it, or after a visit that did something (`Ask`,
  `Runtime::pass_runnable`). Once the limit is reached there is no deadline left: the limit itself asks for the next
  visit (`mut-limit-without-visit`).

`EndTaken` is also what a takeover needs: the open of the new connection waits
until the old one is gone (`Runtime::takeover_blocked_by`).

## Configurations

| Configuration | What it is | Result |
| - | - | - |
| `repaired` | The rule, three connections | passes |
| `repaired-end`, `repaired-line` | The two liveness properties, two connections | pass |
| `mut-discard-at-close` | A close throws away what the core has put aside | breaks `TakenOrGivenUp` |
| `mut-any-packet-is-progress` | A packet that leaves from behind the head counts as progress of the line | breaks `LineGoesOn` |
| `mut-disconnect-lost-at-the-limit` | The limit takes the end at once, though the connection holds a DISCONNECT | breaks `DisconnectRead` |
| `mut-limit-without-visit` | Nothing asks for a visit after the limit | breaks `EndTaken` |
| `mut-window-without-limit` | The end waits for the place of a publication at QoS 2 over the window | breaks `EndTaken` |
| `reach-end-behind-another` | An end waits behind the packet of another connection | reached |
| `reach-limit-behind-a-stuck-head` | An end reaches its limit behind a head that waits for ever | reached |
| `reach-disconnect-after-the-limit` | A DISCONNECT is left to read after the limit | reached |

## Bounds

Two or three connections, each with one packet at most in the line, eight in
the code, and two that it holds. Time is a tick, and the limit is two of them; a
limit that is due is served before the next tick, which the code does within a
turn. The limit of an open connection starts again at each credit that the
broker returns (`Progress::credit`), which the model leaves out: while credits
come back, an open connection at the head keeps the line, and the ends behind it
go at their own limit. In the code, an event of any connection also gives a
visit to all those that are listed; the model does not count on it.

## Running

```bash
python models/check_models.py
python ../tools/formal/run_tlc.py --models-dir models/connection-end
```

## Correspondence

| Model action | Code | Replay |
| - | - | - |
| `Give` | A packet of the connection is given to the core, which puts it aside (`Runtime::packet_at`, `Runtime::defer`). | `a_disconnect_waits_for_what_the_core_put_aside` |
| `Take` | The head of the line is tried again and taken (`Runtime::retry_deferred`), which is progress for its connection and for those behind it (`EndWait::stands`). | `a_disconnect_waits_for_what_the_core_put_aside`, `a_message_taken_from_the_line_is_progress` |
| `End` | The end of the input is read (`Runtime::on_input_ended`), or another close is decided. | `the_end_of_the_input_waits_for_what_the_core_put_aside`, `a_close_of_the_broker_waits_for_what_the_core_put_aside` |
| `Read` | The DISCONNECT is read in its turn (`Runtime::packet_at`), also after the limit. | `a_disconnect_waits_for_what_the_core_put_aside`, `a_disconnect_behind_what_is_given_up_is_read` |
| `Leave` | The end has its turn (`Runtime::take_input_end`, `Runtime::finish_close`). | `everything_sent_before_the_end_of_the_input_is_taken` |
| `GiveUp` | The limit is reached (`EndWait::limit`, `Runtime::end_waits`), which asks for the next visit; what the core has put aside goes with the end (`Runtime::seal_inputs`). | `an_end_that_waits_goes_at_its_limit`, `the_limit_of_an_end_asks_for_the_next_visit` |
| `GiveUpWindow` | The publication that waits for a PUBREL is given up, once all that was received is read (`Runtime::input_end_turn`). | `a_qos2_message_over_the_window_does_not_hold_the_end`, `a_qos2_message_over_the_window_is_taken_when_a_pubrel_was_received` |
| `CloseStuck` | An open connection waited too long for a credit (`PeerCold::capacity_wait`). | `the_line_goes_on_past_the_end_of_a_connection_that_never_gets_its_exchange` |
| `Return` | The client comes back; its open waits for the old connection to be gone (`Runtime::takeover_blocked_by`). | `a_takeover_waits_for_what_the_core_put_aside` |
| `Tick` | Time goes on. | every configuration |
