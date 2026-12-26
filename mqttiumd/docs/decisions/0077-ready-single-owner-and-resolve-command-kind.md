# 0077 — The v1 product-event schema admits `single_owner` in `ready` and the command kind `Resolve`

Status: **Accepted** (8 December 2026, by the repository owner). Amends the
v1 product-event schema
([`contracts/schema/v1/product-event.schema.json`](../../contracts/schema/v1/product-event.schema.json));
applies to its readers (`tools/check_product_event_stream.py`,
`tests/system/tcp_probe.py`) and their tests. No product source changes.

## Context

The product-event schema is closed and versioned: a stream checker refuses
a record that names a field or a value the schema does not admit. Two
things the broker emits were never added to it:

1. The `ready` event carries `single_owner`, a boolean that says whether the
   broker serves in the single-owner mode (`--io-threads 0`). It was added to
   the readiness record by commit `404299f2`
   (`crates/mqttiumd/src/runtime/start.rs`). The closed definition
   `$defs/ready_details` did not name it, and capped a record at 50 fields
   while the broker now writes 51.
2. The event `store_result_undecided` records the command kind `Resolve` for
   an undecided `ResolveAndFence` (`crates/mqttiumd/src/writer.rs`,
   `CommandKind::Resolve`, since commit `a62ab79e`, decision
   [0071](0071-undecided-store-answers-and-session-open-resolution.md)). The
   enumeration of `command_kind` had 20 values, not that one.

`tools/check_product_event_stream.py` therefore refused the event stream of
a real broker (`product_event_schema_mismatch`): every stream at `ready`, and
a stream holding an undecided resolution at that record.

Decision [0067](0067-bounded-operational-event-details.md) (Proposed)
describes the earlier shape: 50 readiness fields and a cap of 50.

## Decision

The schema is amended; the product keeps both pieces of information.

1. `$defs/ready_details` names `single_owner`, a boolean.
2. `$defs/ready_details` carries no `maxProperties`. The definition is closed
   (`additionalProperties: false`) and every named field is optional, so a
   record holds at most as many fields as the definition names, all of them
   at once if a producer writes them all. The bound is the number of named
   properties (59 after this record) and it is not written a second time:
   adding a named field moves it, and there is no other number to keep in
   step. The cap of 50 was such a second number, and it fell behind the
   names the first time a field was added.
3. The enumeration of `command_kind` admits `Resolve`.

4. `$defs/ready_details` names `max_connections_bound`, a string that says
   what decided the number of connections: `written`, `global_max_clients`,
   `open files` or `memory` (amended 26 December 2026, by the project
   owner).

The readers derive the readiness bound from the names:
`tests/system/tcp_probe.py`, whose quick reader applies a field count and no
names, counts the named properties of `$defs/ready_details`;
`tools/check_product_event_stream.py` applies the schema itself and needs no
number. `maxProperties` equal to the count, with a test that pins the
equality, was the alternative; it was not chosen because it keeps a second
number that only a test holds in step, whereas a closed definition already
states the bound.

Tests keep this class of gap from coming back unseen
(`tools/test_product_event_details.py`):

- the `ready` event of a real start of the executable, in each serving mode
  that changes its fields (the three storage modes, periodic snapshots, the
  single-owner mode, delivery shards), is read by the stream checker;
- each closed list of the schema that the code fills from a closed list of
  its own (`command_kind`, `cause`, `phase`, `storage_mode`,
  `durability_guarantee`, the fields of `ready`, `receipt_policy` and
  `tls_profile`, and the fields of each closed details record emitted as a
  literal) is compared with the names the source code can emit: an emitted
  name the schema does not admit fails. A name the schema admits and the
  code no longer emits is kept, because a checker must still read the
  streams of earlier producers; such names are pinned, so that a new one is
  reported rather than removed. Two are pinned today: the command kind
  `WillPublication` and the eight Will fields that moved from `ready` to
  `will_capabilities` (commit `f0884251`).

## Consequences

- A stream written by the current broker satisfies the schema at `ready` and
  at `store_result_undecided` for a resolution. Streams written before this
  record keep satisfying it: the amendment only admits more.
- The contract digest moves, as for any change of a file of `schema/v1/`;
  the ledger of `contracts/README.md` records the previous and the new
  digest.
- The example `contracts/examples/v1/valid/product-ready-limits.json` carries
  every named readiness field at once.
- A field added to `ready`, or a command kind added to the writer, fails the
  tests above until the schema names it, by a record like this one.
