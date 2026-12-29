# The row of an inbound exchange

`Slot::on` (`owner/exchange.rs`) is the one place that changes the row of a
message received at QoS 1 or QoS 2. `Slot::on_publish` and `Slot::on_pubrel` say
what a packet is to that row, and `Next::after` what an answer makes of it.
Shown with Kani on those bodies, built from `mqttiumd-core`, for ONE row, with
all its numbers symbolic and its topic empty.

    python3 proofs/prove.py exchange-in

## Shown

**One event.** Any event, of each of its seventeen kinds, on any valid row. The
table of the design is written again in the harness.

- E1, E5. The event is refused, or it leaves the row in the state of the table.
- E2, E3. A refused event changes nothing. A row that is over is left as it was.
- E4. The row stays valid (`valid` in the harness: which state goes with which
  QoS, with a known admission, with a message in memory, with a session that
  ended).
- E6. The bytes of a message are given back when its result is known, then only.
- E7. A command outlives its session, and the row says so.
- E8, E9. What names the exchange and its message never changes; the operation of
  its admission, once known, is kept.

**One input.** A PUBLISH received again, a PUBREL, any answer of the store, a
deadline or a wake, the turn of a held answer, a write, the loss of the
connection, on any valid row, with the decisions of the product
(`durable_ack` included). `known` is what the store has.

- T1. No event planned for the input is refused: a refusal stops the broker.
- T2, T3. The row stays valid, and says what the store has.
- T4, T8. A PUBREC, or a PUBACK, that accepts leaves only for a message whose
  commit is known, or that the store was told nothing of.
- T5, T6. At QoS 2 a copy opens no exchange. It waits if the exchange ends.
- T11, T12, T14, T15, T18. Only a message that is stored is released, and its
  PUBCOMP leaves with the commit of this release and of no other. The PUBCOMP of
  a message in memory waits for nothing.
- T16, T19, T20. A session that ended gets no answer; an unknown result answers
  nothing; the refusal of a release is kept, or stops the broker.
- T17. The commit of an admission is taken only by a row that does not have it.

**The opening.** A new row, given to the store or kept in memory, and one read
from the store, are valid and say what the store has.

## Read, not proved

- Any sequence. A row opens valid; each input leaves it valid and saying what the
  store has (T2, T3), which is all that the next one assumes. So T4 to T20 hold
  after any number of inputs. By T17 and T3 the message is then given to its
  receivers once from its PUBLISH to the end of its exchange, however many copies
  come. This induction is an argument, not a harness.
- What the owner does with a decision. The harness repeats which event it plans
  (`plan_packet`, `plan_result_change`, `plan_deadline`, `plan_frame_result`); it
  does not run those functions. The order of a step that changes the row twice,
  the copy first and then the answer it lets go, is repeated too.

## Assumed

- The indexes lead to the right row (checked in the tests of the owner after each
  step), and one packet finds no row whose session ended, that was replaced, or
  whose PUBACK is on its way.
- An event carries what its planner gives it: an answer of the QoS of the
  exchange, a PUBREC that accepts when it is sent again, a command just submitted,
  the phase `Indeterminate` for an unknown result.
- The store says that it committed only what it did, and once.
- Two messages have two digests.

## Not said

Nothing on several rows: the order of the answers is `proofs/order`, the leases
are `proofs/lease-lighten`. Nothing on when an answer leaves, only on what it
waits for. A message at QoS 1 that comes again on another connection is another
message, delivered again, as the protocol allows.

Kani's checks of memory are left out, since the crate forbids `unsafe`. Under Kani
two enums of the row have a tag of their own (`repr(u8)`): the same values, laid
out so that the proof takes four times less memory.
