# The places of an effect box

An `Outbox` keeps the effects of an owner until an adapter takes them. A
transition reserves places, then fills them. The harnesses call the product's
functions, on a box of three places whose table has three entries.

A box is **valid** when each entry of its table is free at some generation,
or holds a reservation of one place or more, or is spent; when the count of
the places reserved is the sum of theirs; and when that sum and the effects
held fit in the box. `State::any` takes any such box, at every generation,
and `State::agrees` checks after the call that the box is one again.

## Shown

From any valid box, one call of `reserve`, `release` or `publish`:

- `reserve` answers what `check_reserve` said, reason included. It grants
  when an entry is free and the places asked for are neither filled nor
  reserved. Otherwise it changes nothing.
- `release` ends the reservation its key names and gives back the places not
  filled. Any other key, of a former reservation of the entry, of another
  entry or another box, changes nothing.
- `publish` fills one place of the reservation its key names, behind the
  effects that wait, and ends the reservation with its last place. It never
  fails for lack of room. Any other key changes nothing.
- The box is valid again: filled and reserved places never pass its capacity.

The queue under the box, `BoundedQueue`, is called on numbers, from every
filling of three places at every point of its ring: it refuses only when it is
full, and gives first what entered first.

## Not covered

- `dispatch` and the other calls that empty the box: which effects they offer
  to the adapter, and that those it refuses keep their places. They move
  effects by value, and the solver does not end on all that an effect can own.
  A test plays every box of five effects at most before every adapter, scanned
  twice: `an_effect_stays_in_the_box_only_for_a_reason`, in `effects.rs`.
- More than three places or three entries.
- What an effect holds: the kind used owns no memory.
- That a new box is valid: it is empty, and its entries are free at zero.
- `from_entries`, `entries_are` and the rest of the module `proof`, in
  `effects.rs` under `cfg(kani)`, are read. They are no part of the product.

~~~sh
python3 proofs/prove.py outbox
~~~
