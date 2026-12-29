# The leases of an account

`LeaseTable` holds every reservation of an account: what a client keeps in
the memory of the broker. The harnesses call the product's functions, on a
table of three slots, with every cost, limit and generation of 64 bits.

A table is **valid** when each slot was never used, or holds or held last a
lease of some generation and gives the following one to its next lease, or
none after the last; when the free slots and the two counts are those of
the slots; and when the account is charged for the sum of the leases held,
within its limits. `Table::any` takes any such table, and
`Table::agrees` checks after the step that the table is one again.

## Shown

From any valid table, one call of any operation:

- `reserve` answers what `check` said. It grants when a slot is left and the
  cost fits, and then gives the lowest free slot under the generation that
  this slot never used; the account is charged for that cost.
- `release` frees the lease its key names, and gives back its cost: what is
  used is then the sum of the others. Any other key, of a former lease of the
  slot, of another slot or another account, changes nothing.
- `lighten` replaces the lease its key names by a lighter one, under a new
  key, and charges the difference less. It never makes a lease larger.
- `restore` takes a slot that holds nothing, at a generation it never used,
  when the cost fits. Otherwise it changes nothing.
- Each of them leaves a valid table, where every other slot holds what it
  held. A refusal changes no slot, no count and no account. Nothing wraps:
  the product is built with the overflow checks, which Kani verifies.

A new table is valid, and makes a slot when a stored lease first takes it.
So every table that these calls make from a new one is valid.

## Read, not proved

- `Table::any` lets the account use any amount within the limits, and the
  release and the lightening of a lease assume that this amount is that
  lease and a remainder. The sum of the leases held is such an amount
  whichever lease is taken: the additions are exact and in any order.
- The other harnesses start from a table whose slots all have their storage.
  A slot without storage reads as one never used; only the first lease of a
  new table is checked to make it.

## Assumed

- Tables of more than three slots: the search among more than 64 slots, by
  two levels of words, is not covered here.
- `from_slots`, `slots_are` and `summary_is_of`, in `leases.rs` under
  `cfg(kani)`: they are read. They are no part of the product.

~~~sh
python3 proofs/prove.py lease-lighten
~~~
