# Wire framing, PUBLISH rules, and WebSocket reader (`mqttiumd-wire`)

`mqttiumd_wire::codec` and `mqttiumd_wire::ws::frame` hold the bounded
MQTT 3.1.1 / 5.0 wire parser and the RFC 6455 / MQTT-6.0.0 WebSocket frame
reader. The product keeps `std::str::from_utf8` in both modules; to keep
CBMC out of the standard library's word-at-a-time SWAR validation loop
without using `unsafe`, the proof crate stubs `core::str::from_utf8` with
`model_from_utf8` (which obtains the validated `&str` slice safely via
`bytes.utf8_chunks().next()`, asserts `bytes.len() <= 4`, and asserts that
its verdict matches the pure RFC 3629 model `model_utf8_valid_4`) or
`model_from_utf8_empty` (asserting `bytes.is_empty()`), after proving in
Property 0 that `model_utf8_valid_4` agrees with `core::str::from_utf8` on
every sequence of up to 4 bytes.

What is left assumed by that stub: that the model and `core::str::from_utf8`
agree on longer texts, which are sequences of such characters (and every
bounded harness here asserts `bytes.len() <= 4` or `bytes.is_empty()` at
every call site).

What is shown, by bounded model checking with Kani (CBMC) on the production
bodies built from `mqttiumd-wire` without the `mutants` feature, with
independent oracles in the harnesses and explicit unwinding bounds:

- `utf8_model_matches_std_str_from_utf8` (`unwind(7)`, no stub): over every
  byte sequence of up to 4 bytes, `model_utf8_valid_4` agrees with
  `core::str::from_utf8` on validity (all 1-, 2-, 3-, and 4-byte encodings,
  overlong forms, surrogates, and values above `U+10FFFF`).
- `header_framing_is_total_canonical_prefix_stable_and_matches_wire_size`
  (`unwind(6)`, no stub): over every byte buffer of up to 5 bytes and
  arbitrary `max_packet`, `codec::header` never panics, rejects every
  reserved packet type and invalid fixed-header flag (including QoS 3 and
  DUP-at-QoS-0 PUBLISH), rejects non-canonical and >4-byte Remaining Length
  encodings, enforces `remaining + encoded_len <= max_packet`, matches
  `codec::wire_size(remaining)`, returns `Ok(None)` on every strict prefix
  of a complete header, and is unaffected by bytes beyond `encoded_len`.
- `publish_topic_rules_reject_empty_wildcards_and_count_separators`
  (`unwind(6)`, no stub): over every slice of up to 4 bytes, `codec::topic`
  rejects empty topics and `+`/`#` wildcards with reason `0x90` and counts
  `/` separators exactly.
- `publish_utf8_rules_reject_invalid_controls_and_nonchars` (`unwind(5)`,
  `model_from_utf8`): over every slice of up to 3 bytes and every 4-byte
  sequence starting with `0xF0..=0xFF`, `codec::utf8` rejects invalid UTF-8
  as `Malformed("InvalidUtf8")` and rejects NUL, C0/C1 controls,
  `U+FDD0..=U+FDEF`, and `*FFFE`/`*FFFF` noncharacters (including 4-byte
  astral noncharacters) as `Malformed("DisallowedUtf8")`, while preserving
  BOM (`U+FEFF`).
- `publish_invalid_flags_rejected_and_preserve_frame` (`unwind(4)`,
  `model_from_utf8_empty`): over every body of up to 4 bytes, arbitrary
  bounded `Bounds`, and both MQTT 3.1.1 and MQTT 5.0, `codec::decode_frame`
  and `codec::well_formed` reject QoS 3 (`0x36`) and DUP-at-QoS-0 (`0x38`)
  PUBLISH frames and `codec::decode_frame` leaves `FrameBytes::Heap`
  byte-identical on error.
- `ws_rfc6455_header_prefix_rejection` (`unwind(3)`,
  `model_from_utf8_empty`): over all 65,536 2-byte WebSocket header prefixes
  fed byte-by-byte, `ws::frame::Reader::read` rejects non-zero RSV bits,
  initial continuation frames, unknown opcodes, fragmented control frames,
  and >125-byte control frames as `Fault::Protocol`, rejects Text frames as
  `Fault::Text` (MQTT-6.0.0-1), and rejects unmasked client frames as
  `Fault::Unmasked`.
- `ws_16bit_length_header_rejects_noncanonical` (`unwind(10)`,
  `model_from_utf8_empty`): over every 8-byte masked 16-bit extended length
  Binary header and every 2-chunk split `1..=7`, lengths `< 126` are
  rejected as `Fault::Length` and lengths `>= 126` are accepted identically.
- `ws_64bit_length_header_rejects_noncanonical_and_msb_set` (`unwind(16)`,
  `model_from_utf8_empty`): over every 14-byte masked 64-bit extended length
  Binary header and every 2-chunk split `1..=13`, lengths `< 65_536` or with
  MSB bit 63 set are rejected as `Fault::Length` and valid lengths are
  accepted identically.
- `ws_chunk_invariance_binary_frame` (`unwind(10)`,
  `model_from_utf8_empty`): over every 8-byte masked Binary frame (6-byte
  header + 2-byte payload) and every 2-chunk split `1..=7`,
  `ws::frame::Reader::read` yields the exact same unmasked payload bytes.
- `ws_chunk_invariance_ping_frame` (`unwind(10)`,
  `model_from_utf8_empty`): over every 8-byte masked Ping frame (6-byte
  header + 2-byte payload) and every 2-chunk split `1..=7`,
  `ws::frame::Reader::read` yields the exact same 4-byte Pong carrying the
  unmasked payload.
- `ws_close_frame_status_and_utf8_reason_validation` (`unwind(8)`,
  `model_from_utf8`): over masked Close frames of 0 bytes (empty), 1 byte
  (truncated), and 6 bytes (2-byte status + 4-byte reason), empty Close is
  echoed as empty Close, 1-byte Close, disallowed RFC 6455 status codes, and
  invalid UTF-8 reasons are rejected as `Fault::Protocol`, and valid Close
  frames echo only the 2-byte status.
- `ws_word_boundary_unmask_and_rollback_are_exact` (`unwind(11)`,
  `model_from_utf8_empty`): over every 10-byte masked Binary payload
  crossing the 8-byte `as_chunks_mut::<8>` word boundary, arbitrary first
  read length `1..=10`, arbitrary `come_again` rollback `0..=first_len`, and
  arbitrary resumed read length, `unmask`, `come_again`, and `data_ahead`
  produce exact `byte ^ mask[offset & 3]` XOR bytes and exact remaining
  byte counts.

What is not shown: inputs longer than the stated bounds; the allocating
`Ok` path of `codec::decode_frame` / `codec::decode_for` (`Arc<[u8]>` /
`Arc<FrameTail>` allocation and `Packet` drop exceeded the SAT budget) and
MQTT 5.0 PUBLISH property-table decoding (dropped for the same reason; both
stay covered by unit, differential, and conformance tests in
`mqttiumd-wire`); multi-frame WebSocket continuation sequences and
WebSocket handshake (`ws::handshake`); and callers outside `mqttiumd-wire`.

Each of the 14 mutants in `proof.toml` mutates one rule in `codec.rs` or
`ws/frame.rs` and must make its aimed check fail.

~~~sh
python3 proofs/prove.py wire
~~~
