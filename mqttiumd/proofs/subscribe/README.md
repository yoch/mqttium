# Proof of SUBSCRIBE and UNSUBSCRIBE decoding (`mqttiumd-wire::codec`)

Bounded Kani (CBMC) proofs of `mqttiumd_wire::codec::read_filter`
(`Filter::read`), `valid_subscribe_with`, `FilterRequests::next_unit_with`,
`FilterRequests::next_request`, and `FilterRequests::answer_len` against
independent MQTT 3.1.1 §3.8 / §3.10 and MQTT 5.0 §3.8 / §3.10 / §4.8.2 rules,
compiled without the `mutants` feature.

## What is proved

1. **`filter_read_short_grammar_and_options_exact`** (`read_filter` / `Filter::read`,
   `unwind(5)`):
   Over MQTT 3.1.1 and MQTT 5.0, SUBSCRIBE and UNSUBSCRIBE, all 256 option
   bytes, and all symbolic `0..=3`-byte filters (empty, UTF-8, invalid UTF-8,
   wildcards), proves that reserved option bits are rejected as
   `ErrorKind::Malformed` (MQTT-3.8.3-4 / MQTT-3.8.3-5), QoS 3 and Retain
   Handling 3 are rejected as `ErrorKind::Protocol`, empty filters and
   misplaced wildcards are rejected, and every accepted entry preserves exact
   bytes, QoS, option bits, and cursor advance.
2. **`filter_read_shared_and_no_local_exact`** (`read_filter` / `Filter::read`,
   `unwind(12)`):
   Over the `$share/` family (`$share/g/a`, `$share/g/`, `$share//a`,
   `$share/+/a`, `$share/#/a`) and all 256 option bytes in V3.1.1 and V5.0,
   proves malformed `$share/` filters are rejected in MQTT 5.0
   (MQTT-4.8.2-1/-2) while valid 3.1.1 wildcard filters stay accepted in 3.1.1,
   and `$share` with No Local is rejected as `ErrorKind::Protocol`
   (MQTT-3.8.3-4).
3. **`subscribe_empty_list_zero_id_and_invalid_filter_rejected`**
   (`valid_subscribe_with`, `unwind(4)`):
   Over MQTT 3.1.1 and MQTT 5.0, SUBSCRIBE and UNSUBSCRIBE, proves rejection of
   zero Packet Identifier (MQTT-2.2.1-3), rejection of empty filter lists
   (MQTT-3.8.3-2 / MQTT-3.10.3-2), whole-packet rejection when a later filter
   in a multi-filter list is invalid, and exact decoding of valid 2-filter
   packets (with symbolic `packet_id` and option bytes in V3.1.1).
4a. **`filter_requests_long_subscribe_chunking_exact`** (`valid_subscribe_with`,
   `FilterRequests::next_unit_with`, `FilterRequests::is_read`,
   `FilterRequests::answer_len`, `unwind(10)`):
   Over a 9-filter MQTT 5.0 SUBSCRIBE (> `MAX_FILTERS = 8`), proves chunking
   terminates with `is_read == true`, splits into 2 chunks (`8 + 1 <= 8`),
   reproduces all 9 filters and their QoS in exact order with none lost and
   none twice, and matches MQTT 5.0 SUBACK wire length with `answer_len()`.
4b. **`filter_requests_long_unsubscribe_chunking_exact`** (`valid_subscribe_with`,
   `FilterRequests::next_unit_with`, `FilterRequests::is_read`,
   `FilterRequests::answer_len`, `unwind(10)`):
   Over a 9-filter MQTT 3.1.1 UNSUBSCRIBE (> `MAX_FILTERS = 8`), proves
   chunking terminates with `is_read == true`, splits into 2 chunks (`8 + 1`),
   reproduces all 9 filters in exact order, and matches MQTT 3.1.1 UNSUBACK
   wire length (4 bytes, no reason codes) with `answer_len()`.
5. **`filter_requests_interleaved_unstorable_exact`** (`valid_subscribe_with`,
   `FilterRequests::next_unit_with`, `unwind(5)`):
   Over a 3-filter V5 SUBSCRIBE with leading, middle (triggering
   break-without-advance), and trailing unstorable filters (`max_topic = 1`,
   code `0x97`) and a 3-filter V3.1.1 SUBSCRIBE hitting `to_core = 1`
   exhaustion (code `0x80`), proves exact ordering and unstorable code
   placement with none skipped or duplicated across the break boundary.
6. **`filter_requests_next_request_packaging_exact`** (`valid_subscribe_with` ->
   `FilterRequests::next_request`, `unwind(5)`):
   End-to-end packaging of a 2-filter unstorable/storable SUBSCRIBE in MQTT
   3.1.1 and MQTT 5.0 (with and without `bounds.bridge`), verifying owned
   `SharedBytes`, `FilterList`, `BRIDGE_OPTIONS`, and exact unstorable code
   order.

## What joins the pieces

- `subscribe` calls `valid_subscribe_with` collecting into a stack `FilterUnit`
  and returns `Packet::Requests(requests)` whenever
  `unit.is_empty() || unit.len() < requests.filters`, or calls `unit_request`
  directly in the single-unit case. `FilterRequests::next_request` calls
  `FilterRequests::next_unit_with` into a stack `FilterUnit` and passes its
  slice directly to `unit_request`. Harnesses 3–5 prove `valid_subscribe_with`
  and `next_unit_with`; Harness 6 proves the `next_request -> unit_request ->
  InboundPacket` wrapper.
- MQTT 1.5.4 UTF-8 validation (`codec::utf8`) is proved for all `0..=4`-byte
  inputs in `mqttiumd-proof-wire`.
- Non-empty MQTT 5.0 SUBSCRIBE / UNSUBSCRIBE properties (`0x0b` Subscription
  Identifier, `0x26` User Property) are proved in `mqttiumd-proof-properties`.
- `encode_filter_ack` wire encoding (matching `FilterRequests::answer_len`) is
  proved in `mqttiumd-proof-encode`.

## Stubs, bounds, and assumptions

- **No `unsafe` is used.**
- `mqttiumd_wire::codec::utf8` is stubbed by `model_codec_utf8_3` (loop-free
  exact MQTT 1.5.4 on `0..=3`-byte slices) in Harnesses 1 and 3–6, and by
  `model_codec_utf8_sub` (exact MQTT 1.5.4 on `0..=3`-byte slices, printable
  ASCII on `4..=12`-byte slices) in Harness 2 for the `$share/...` family.
- Harnesses 4a and 4b stub `mqttiumd_wire::codec::filter` with
  `model_codec_filter_literal1` (asserting 1-byte non-wildcard/non-slash
  filters and returning `Ok((false, 0))`) to avoid 18× `slice::iter` /
  `topic::shared` unwinding; `codec::filter` itself is proved unstubbed in
  Harnesses 1–3, 5, and 6.
- Harness 6 calls `core::mem::forget` on the inspected `InboundPacket` /
  `Option<InboundPacket>` after checking every packaged field to avoid `Arc`
  drop glue overhead in CBMC; drop safety of `SharedBytes` / `FilterList` is
  assumed from the standard library.

## Running

```bash
python3 proofs/prove.py subscribe
```
