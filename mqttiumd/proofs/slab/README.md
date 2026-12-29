# The places of a slab

`BoundedSlab` holds the rows of an owner, each at an index that does not
move. The harnesses compile its file, `slab.rs`, as it is, and call it on
slabs of three places that hold numbers of 32 bits.

A slab is **valid** when its list of free places names each empty row once
and nothing else, when its count is that of the other rows, and when its two
vectors keep the storage they had from the start. `Slab::any` takes any such
slab, and `Slab::agrees` checks after the call that the slab is one again.

## Shown

From any valid slab, one call of `insert`, `insert_with` or `discard`:

- An insertion is refused when all the places are taken, and only then; the
  value comes back. So the slab never holds more than its capacity, and it
  asks for no more memory.
- The place given was free, and it then holds the value.
- `discard` empties a place that was taken, and says no for any other. That
  place can then be given again: it is in the list of the free ones.
- Every other place holds what it held, by `get` and `get_mut`; an index
  outside the slab gives nothing.
- The slab is valid again. A new one is valid too, so every slab that these
  calls make is.

## Not covered

- More than three places, and rows that own memory: what `discard` drops is
  the business of the row.
- `from_rows` and `is_valid`, in `slab.rs` under `cfg(kani)`, are read. They
  are no part of the product.
- `SmallIndexSet`, in the same file.

~~~sh
python3 proofs/prove.py slab
~~~
