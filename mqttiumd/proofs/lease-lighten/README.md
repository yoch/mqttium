# Reducing a lease after PUBREC

The Kani harness calls the product's `LeaseTable::lighten` on a two-entry
table. One unit of bytes and one slot belong to a separate session. A
durable row restores the target lease at a symbolic generation. Old and
new costs range over both integer dimensions, subject to the old costs
fitting alongside the other lease. The checked outcomes include reducing
to the one-slot, zero-byte obligation retained after PUBREC.

On the constructed table, for a decrease, the proof checks the observed
totals and identities: the exact total account charge, the unchanged number
of held slots, the other lease's identity, the new generation and the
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

Run both proofs with the pinned toolchain from the broker workspace.

~~~sh
proofs/credits/run.sh
python3 proofs/lease-lighten/run.py
~~~

The second command runs the shared runner (`proofs/run_proofs.py`) against
the reviewed pin `proofs/pins/lease-lighten.json`. It requires the harness
verified with its eight named witnesses and its named checks; the coverage
of `lighten`, where every region is covered except the three defensive ones
the pin audits by name with their reason; every file with a region in the
coverage report to be a pinned input; and the digests of every input. That
report names the files in which a region ran, not every file the crates
depend on: a change to another module of theirs is not refused. It then
copies the source to a temporary directory, changes the restore to charge
the original cost after issuing the new key, and requires the failed checks
to be exactly the total credit assertion. Compilation errors, timeouts, and
failures at other assertions fail this control. Logs and the result
manifest are written to `proofs/target/proof-lease-lighten` or the
directory in `LIGHTEN_PROOF_OUT`. The pilot for `release_if_current`
retains its separate scope and digest.
