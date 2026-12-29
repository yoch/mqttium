# Canonical recipe codecs (`mqttiumd-contract`)

`mqttiumd_contract::command` and `mqttiumd_contract::retained` hold the
canonical recipe wire format shared by the SQLite store and the `.mlog`
journal. `Recipe::decode_up_to` validates the 7-byte header via
`Recipe::check_header` and dispatches the proved kinds (2, 4, 5, 6, 19)
directly to each variant's `decode_canonical_body`; `Recipe::encode_canonical`,
`FrozenRecipe::encode_canonical_into`, and `FrozenRecipe::canonical_arc`
share each proved variant's `encode_stack` helper with `encode_canonical`.

No `unsafe` and no stubs are used in this crate. Every harness executes the
production functions directly under Kani (CBMC) with explicit unwinding
bounds.

What is shown:

- `header_checks_magic_format_and_kind` (`unwind(4)`): over every 0..=8-byte
  slice and every `last_kind: u8`, `Recipe::check_header` terminates without
  panic, rejects inputs shorter than 4 bytes as `Truncated`, wrong magic as
  `BadMagic`, truncated format as `Truncated`, `format != 1` as
  `UnknownFormat`, missing kind as `Truncated`, `kind > last_kind` as
  `UnknownKind`, and otherwise returns the exact `(kind, body)` split.
- `kind_2_release_inbound_decode_is_total_and_canonical` (`unwind(4)`) and
  `kind_2_release_inbound_roundtrips` (`unwind(4)`): over every 0..=51-byte
  body, `ReleaseInbound::decode_canonical_body` terminates without panic,
  rejects truncation, zero `packet_id`, and trailing bytes, and every
  accepted body re-encodes byte-for-byte identically via
  `ReleaseInbound::encode_canonical`; every well-formed `ReleaseInbound`
  struct round-trips equal through `encode_canonical` -> `check_header` ->
  `decode_canonical_body`, while `exchange.session != source_session` fails
  with `ForeignExchange`.
- `kind_4_claim_delivery_decode_is_total_and_canonical` (`unwind(4)`) and
  `kind_4_claim_delivery_roundtrips` (`unwind(4)`): exact totality, unique
  canonical encoding, and round-trip over every 0..=87-byte body and every
  `ClaimDelivery` struct.
- `kinds_5_and_19_finish_delivery_decode_is_total_and_canonical` (`unwind(4)`)
  and `kinds_5_and_19_finish_delivery_roundtrip` (`unwind(4)`): exact
  totality, unique canonical encoding, distinct kind tags (`5` vs `19`), and
  round-trip over every 0..=119-byte body and every `FinishDelivery` /
  `PreparePubrel` struct.
- `kind_6_consume_delivery_decode_is_total_and_canonical` (`unwind(4)`) and
  `kind_6_consume_delivery_roundtrips` (`unwind(4)`): exact totality, unique
  canonical encoding, and round-trip over every 0..=85-byte body and every
  `ConsumeDelivery` struct.
- `retain_mask_wide_is_canonical_and_unique` (`unwind(12)`): over every
  0..=10-byte slice and `target_count <= 80`, `RetainMask::check` rejects
  every `Wide` slice of length `<= 8` or with a trailing zero byte and
  accepts canonical `Wide` slices iff the highest set bit `< target_count`;
  `RetainMask::from_bytes` produces only canonical `Inline`/`Wide` values,
  preserves every bit, and agrees with `is_zero()`.

What is not proved, and why:

- **The other kinds** are in `recipe-lists`, whose README has the table of all of
  them, `recipe-fields`, `recipe-subscriptions`, `recipe-session`,
  `recipe-openings` and `recipe-publications`: they have texts and lists, and are
  proved part by part.
- **`Recipe::decode_up_to` top-level `match kind` table**: covered by unit
  and round-trip tests in `mqttiumd-contract` rather than linked into each
  per-kind CBMC goto-program.

Each of the 7 mutants in `proof.toml` mutates one rule in `command.rs` or
`retained.rs` and must make its aimed check fail.

~~~sh
python3 proofs/prove.py recipe
~~~
