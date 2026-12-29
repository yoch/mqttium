# The open-addressed map

`FlatMap` looks for a key from its own place on, the one its hash names, and
moves the following entries back when one is removed. The harnesses call it
beside a plain list of four keys, on its smallest table, of 16 places.

A table is **valid** when each key is held once, with no empty place between
its own and it, and when the count is that of the keys held. `Both::any` takes
any valid table whose keys are among the four, with any values of 8 bits, and
`Both::agrees` checks after the call that the table is one again.

The four keys have the last two places of the table and the first one for
their own, and two of them the same: they stand in each other's place, and go
round the end of the table.

## Shown

From any such table, one insertion or one removal of any of the keys:

- the call gives what the list gives: the value replaced, or taken;
- then a reading of any key gives what the list holds for it;
- the table is valid again, and the places outside the run stay empty.

A new map holds none of the keys, and is such a table after its first
insertion. So after any sequence of insertions and removals of these keys,
the map answers as the list does.

## Not covered

- More than four keys, and the growth of the table.
- The hashes of the product's keys: the four keys choose their own places.
- `retain`, `get_or_insert_with`, and the maps made of several tables.
- `from_places` and `place_at`, in `flat_map.rs` under `cfg(kani)`, are read.
  They are no part of the product.

~~~sh
python3 proofs/prove.py flat-map
~~~
