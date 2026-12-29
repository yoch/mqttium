# Proof of broker-sent control frames and acknowledgements (`mqttiumd-wire::codec`)

Bounded Kani (CBMC) proofs of `mqttiumd_wire::codec` outbound control-frame
encoders and acknowledgement decoding (`encode_connack`, `connack_wire_size`,
`announcing`, `encode_frame_bytes`, `encode_for`, `encode_filter_ack`,
`filter_ack_codes`, `disconnect_reason`, `refusal`, `refusal_for`,
`session_refusal_for`, and `acknowledgement`) against independent MQTT 3.1.1
and MQTT 5.0 wire readers, compiled without the `mutants` feature. Outbound
PUBLISH encoding (`encode_publication*`, `publication_lengths`,
`push_varint_frame`) is verified in its own proof crate.

## What is proved

1. **`encode_connack_and_wire_size_exact`** (`encode_connack`,
   `connack_wire_size`, `announcing`, `unwind(3)`):
   Over both V3.1.1 and V5.0, symbolic `session_present`, optional
   `session_expiry`, `server_keep_alive`, and 3-byte `assigned_client_id`
   (covering V3.1.1 4 B, V5 default inline 24 B, V5 exact `INLINE_FRAME_CAP`
   30 B, and V5 heap all-optional 38 B), proves the independent MQTT 3.1.1 /
   5.0 CONNACK wire reader recovers every field and property without
   duplicates or trailing bytes, `connack_wire_size` and `wire_size(remaining)`
   equal the exact written length, V3.1.1 emits exactly 4 bytes ignoring V5
   properties, and `announcing` rejects V3.1.1 and patches only Receive
   Maximum, Maximum Packet Size, and Topic Alias Maximum in place on V5.
2a. **`encode_connack_varint_boundaries_exact`** (`encode_connack`,
    `unwind(3)`):
    Over MQTT 5.0 `assigned_client_id` lengths `103` (2-byte Remaining Length
    `128`, 1-byte Property Length `125`, 131 B total) and `106` (2-byte
    Remaining Length `132`, 2-byte Property Length `128`, 135 B total),
    proves exact byte-for-byte wire framing, exact `wire_size`, and exact
    preservation of every byte of `assigned_client_id`.
2b. **`connack_announcing_2byte_varint_exact`** (`announcing`, `unwind(3)`):
    Over the 135-byte 2-byte Remaining Length + 2-byte Property Length V5
    CONNACK shape proved in 2a, proves `announcing` locates and patches only
    Receive Maximum, Maximum Packet Size, and Topic Alias Maximum across
    multi-byte varint headers while preserving length, `Session Present`,
    capability flags, and every byte of `assigned_client_id`.
3. **`encode_control_acks_and_pingresp_exact`** (`encode_frame_bytes`,
   `encode_for`, `unwind(4)`):
   Over both V3.1.1 and V5.0, arbitrary `packet_id` (`1..=65535`), all 6
   `PubackReason` variants, all 6 `AckReason` variants for `Pubrec` and
   `Pubcomp`, `Pubrel`, and `Pingresp`, proves exact fixed-header flags
   (including `0x62` for PUBREL), exact Remaining Length and written byte
   count, MQTT 5.0 reason-code table compliance and omitted success code,
   V3.1.1 2-byte ACK framing and refusal of unencodable transient reasons,
   rejection of mismatched V5 ACK reasons (`0x92` in PUBREC,
   non-`0x00`/`0x92` in PUBCOMP), and identical behavior under both
   `encode_frame_bytes` and `encode_for`.
4a. **`encode_filter_ack_short_exact`** (`encode_filter_ack`,
    `filter_ack_codes`, `unwind(2)`):
    Over both V3.1.1 and V5.0, SUBACK and UNSUBACK, arbitrary `packet_id`
    (`1..=65535`), and arbitrary `1..=4`-byte code slices, proves exact wire
    framing, announced `wire_size` equality, V3.1.1 UNSUBACK empty payload,
    exact code order preservation, and `filter_ack_codes` agreement.
4b. **`encode_filter_ack_varint_boundary_exact`** (`encode_filter_ack`,
    `unwind(3)`):
    Across the 1-byte to 2-byte Remaining Length boundary (`124..=126` codes
    for V5 SUBACK/UNSUBACK and V3.1.1 SUBACK, plus V3.1.1 UNSUBACK dropping
    126 codes to Remaining Length 2), proves canonical 1- and 2-byte
    Remaining Length encoding, exact `wire_size`, and exact code preservation.
5. **`encode_frame_bytes_suback_unsuback_exact`** (`encode_frame_bytes`,
   `filter_ack_codes`, `unwind(4)`):
   Over both V3.1.1 and V5.0, `OutboundFrame::Suback` and
   `OutboundFrame::Unsuback`, arbitrary `packet_id` (`1..=65535`), empty
   result lists and arbitrary 2-code lists (`[u8; 2]`), proves empty-list
   rejection, exact MQTT 5.0 Table 3-8 / Table 3-9 reason-code enforcement,
   V3.1.1 SUBACK `> 2 -> 0x80` mapping into `{0x00, 0x01, 0x02, 0x80}`,
   V3.1.1 UNSUBACK code gating and payload omission, and `filter_ack_codes`
   agreement.
6. **`disconnect_and_refusals_exact`** (`disconnect_reason`, `refusal`,
   `refusal_for`, `session_refusal_for`, `unwind(3)`):
   Exhaustive over all 256 `reason: u8` values, both versions, and
   `before_connack: bool`: proves exact 4-byte V5 DISCONNECT framing,
   strict MQTT 5.0 Table 3-1 (CONNACK) and Table 3-13 (Server DISCONNECT)
   error-code filtering with `0x83` fallback, `Session Present == 0` on every
   refusal CONNACK in both versions, MQTT 3.1.1 `1..=5` mapping before
   CONNACK and `None` after CONNACK, and `session_refusal_for` admitting only
   the 7 documented CONNACK refusal codes.
7. **`acknowledgement_decode_exact`** (`acknowledgement`, `unwind(2)`):
   Exhaustive over both versions, all 256 `first: u8` bytes, and arbitrary
   `0..=4`-byte bodies, proves exact agreement with MQTT 3.1.1 / 5.0
   PUBACK/PUBREC/PUBCOMP decoding (reserved flags, zero Packet ID, Table
   3-4/3-5/3-7 reason codes, V5 empty property length, trailing-byte
   rejection), composing directly with Harness 3's outbound
   PUBACK/PUBREC/PUBCOMP wire frames.

## Stubs, bounds, and assumptions

- **No `unsafe` is used.**
- **No visibility expansion in `codec.rs`**: `puback_fields` and
  `qos2_ack_fields` are private helpers extracted from `puback`/`qos2_ack` so
  `acknowledgement` extracts `(OutboundPacketId, u8)` directly without
  constructing and dropping a full `Packet` enum.
- Harness 7 stubs `mqttiumd_wire::codec::read_property` with
  `unreachable_read_property` (which unconditionally asserts `false`), proved
  unreachable on `0..=4`-byte acknowledgement bodies because a 4-byte body
  leaves 0 bytes after its 1-byte Property Length (`0x00` enters the property
  loop 0 times; any `> 0` fails `take(length)` before the loop). Non-empty
  MQTT 5.0 `Context::Acknowledge` properties are proved in
  `mqttiumd-proof-properties`.
- Harnesses call `core::mem::forget` on returned `FrameBytes` / `Vec<u8>`
  buffers after verifying every field to avoid `Vec` deallocation glue in
  CBMC.
- `encode_filter_ack` writes caller-supplied codes verbatim (validated by
  `FilterRequests` / core) and does not re-validate code values or reject
  empty slices (documented intentionally for `EmptySubscriptionList` mutant
  observation).

## Running

```bash
python3 proofs/prove.py encode
```
