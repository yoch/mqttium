# 0084 — The reading of a conformance claim follows the code of its witness

Status: **Accepted** (22 December 2026, by the project owner). Applies to `mqttiumd/conformance/`. Neither the product nor
the execution receipts change.

## Context

A claim of the conformance register is certified once an independent reader has compared its witness and its mutant with
the clause. That reading was bound to the text of the witness: a corrected comment undid it, though the test checked
the same thing.

## Decision

1. **What a reading is bound to.** The code of the witness, and the mutant as it is written. The comments, the prose
   documentation and the layout of a Rust witness do not count. Its names, values, operators and attributes do, in their
   order, and so do the files it includes as data and the documentation a macro can read. A wire witness is bound by its
   values in their order, with the evaluator of its assertion as it is written.
2. **What is compared.** The digests the claim carries with those of the present tree, and nothing else: no history of
   readings is kept. The only verdict is `sound`; a claim found otherwise carries none. `by` and `at` are declarations
   of the reader.
3. **What cannot be read.** A witness that cannot be read, resolved or parsed has no digest, and its reading does not
   hold.
4. **The tool.** The tokeniser is identified by its source and `Cargo.lock`. One built from others is refused.

## Consequences

- A change of comments or layout in a Rust witness asks nothing of its author. After any other change of a witness, or
  any change of a mutant, an independent reader reads the claim again and records it, or `reviewed` is removed and the
  row is set `killed-unreviewed`. `check.py` is then run.
- The register does not vouch for comments.
- A witness that was narrowed, or new digests written under the name of the earlier reader, pass the check: they show
  only in the diff of `claims.json`.
- An edit outside what the digest covers (a helper elsewhere in the file, another module or crate) leaves the reading
  standing, and shows only in the diff of that change. The execution receipts catch it when it lets the mutant pass.
- The bar a reading is made against is not decided here.
