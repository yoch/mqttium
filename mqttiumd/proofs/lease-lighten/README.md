# Reducing a lease after PUBREC

The Kani harness calls the product's `LeaseTable::lighten` on a two-entry
table. One unit of bytes and one slot belong to a separate session. A
durable row restores the target lease at a symbolic generation. Old and
new costs range over both integer dimensions, subject to the old costs
fitting alongside the other lease. The checked outcomes include reducing
to the one-slot, zero-byte obligation retained after PUBREC.

For a decrease, the proof checks on that table the total account charge,
the number of held slots, the other lease's identity, the new generation and
invalidation of the old key. For growth, equality, an exhausted generation
or a key outside the live entry, it checks the result and preserved state.
Eight covers require a witness for each named branch. The unwind limit is
two: every call of `ensure_slot` materialises at most one slot of this
two-entry table, and the unwinding assertion of its growth loop is checked
at that limit. The set-up's restore cannot be refused under the harness's
assumptions, which leave room for both charges and unwrap its result, but
that branch is only discharged by the solver, so the bounded unrolling still
pays for it. Measured: at a limit of five the check exhausted memory; at two
it completes. How a larger limit multiplies the cost inside the tool was
inferred from that experiment, not read in the tool. This
harness covers valid tables constructed through the public API. It
establishes no property about a table of arbitrary size or asynchronous
recovery.

`proof.toml` lists the harness and one mutant: the restore charges the
original cost after issuing the new key, and the total credit assertion
must fail.

~~~sh
python3 proofs/prove.py lease-lighten
~~~
