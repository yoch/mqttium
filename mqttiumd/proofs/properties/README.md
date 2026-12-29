# Proof of MQTT 5.0 property decoding (`mqttiumd-wire::codec`)

Bounded Kani (CBMC) proofs of `mqttiumd_wire::codec::Context::allows`,
`read_property` (`property`), and `read_properties` (`properties`) against
independent MQTT 5.0 Table 2-4, §2.2.2.2, and §3.1–§3.15 rules, compiled
without the `mutants` feature.

## What is proved

1. **`context_allows_matches_mqtt5_table_2_4`** (`Context::allows`,
   `unwind(2)`):
   Exhaustive over all 8 inbound `Context` values (`Connect`, `Will`,
   `Publish`, `Acknowledge`, `Disconnect`, `Subscribe`, `Unsubscribe`, `Auth`),
   all `id: u8` (`0..=255`), and representative IDs `> 255`. Proves exact
   agreement with MQTT 5.0 Table 2-4 inbound rules (rejecting `0x0b`
   Subscription Identifier in client-to-server PUBLISH per MQTT-3.3.4-6,
   rejecting server-only `0x1c` Server Reference in client DISCONNECT per
   §3.14.2.2.5, and rejecting all CONNACK-only properties in every inbound
   role), and that every allowed ID fits in the 64-bit duplicate bitmap.
2a. **`property_scalar_and_varint_rules_exact`** (`read_property` / `property`,
   `unwind(5)`):
   Over all scalar (Byte boolean, Two-Byte, Four-Byte), Variable Byte Integer
   (`0x0b`), and unknown property IDs (`0x00..=0x2b`, `0x7f`) on arbitrary
   `0..=5`-byte inputs, proves unknown IDs are rejected as
   `ErrorKind::Malformed`, boolean values `> 1` are rejected as
   `ErrorKind::Protocol`, zero Receive Maximum (`0x21`), Topic Alias (`0x23`,
   reason `0x94`, MQTT-3.3.2-8), Maximum Packet Size (`0x27`), and Subscription
   Identifier (`0x0b`) are rejected as `ErrorKind::Protocol`, truncated and
   non-canonical varints are rejected as `Malformed`, and consumed byte counts
   and decoded values are exact.
2b. **`property_text_binary_and_user_rules_exact`** (`read_property` /
   `property`, `unwind(4)`):
   Over all 10 UTF-8 String (`0x03`, `0x08`, `0x12`, `0x15`, `0x1a`, `0x1c`,
   `0x1f`), Binary Data (`0x09`, `0x16`), and User Property (`0x26`) IDs on
   arbitrary `0..=4`-byte inputs, proves UTF-8, binary, and string-pair
   validation, Response Topic (`0x08`) rejection of empty and wildcard strings
   (MQTT-3.3.2-14, reason `0x90`), truncation rejection, and exact consumed byte
   counts and borrowed slices.
3a. **`properties_context_enforcement_exact`** (`read_properties` /
   `properties`, `unwind(2)`):
   Over all 8 inbound contexts, proves disallowed properties are rejected as
   `ErrorKind::Protocol` and allowed properties consume the exact declared
   block.
3b. **`properties_duplicate_rejection_exact`** (`read_properties` /
   `properties`, `unwind(3)`):
   Over `Connect`, `Subscribe`, `Acknowledge`, and `Disconnect`, proves
   duplicate non-`0x26` properties in their legal contexts are rejected as
   `ErrorKind::Protocol`.
3c. **`properties_declared_length_bounds_exact`** (`read_properties` /
   `properties`, `unwind(3)`):
   Proves a declared Property Length that cuts mid-property, exceeds available
   input, or uses a non-canonical varint is rejected as `ErrorKind::Malformed`,
   while a valid declared length bounds consumption strictly leaving arbitrary
   trailing bytes (including `0xff` and valid subsequent properties) untouched.
4a. **`properties_auth_and_non_message_user_props_exact`** (`read_properties` /
   `properties`, `unwind(3)`):
   Proves repeated `0x26` User Properties are accepted and left unused in
   non-message contexts (`Connect`, `Subscribe`, `Unsubscribe`, `Acknowledge`,
   `Disconnect`), and that `0x16` Authentication Data without `0x15`
   Authentication Method is rejected as `ErrorKind::Protocol` (MQTT-3.1.2-29 /
   §3.15.2.2.3) in both `Connect` and `Auth`, while either ordering with `0x15`
   is accepted with `authentication == true && unsupported == true`.
4b. **`properties_message_user_properties_exact`** (`read_properties` /
   `properties`, `unwind(3)`):
   Over `Publish` and `Will` with symbolic ASCII key/value pairs, proves
   adjacent repeated `0x26` User Properties stay `Cow::Borrowed` and preserve
   exact wire bytes and order (including duplicate keys).

## What joins the pieces

- `properties` calls `#[inline] read_property(id, &cursor.bytes[cursor.at..])`
  and advances `cursor.at += used`; `read_property` calls `property` directly
  on a `Cursor`, and `read_properties` calls `properties` directly on a
  `Cursor`. Harnesses 2a and 2b prove `read_property` unstubbed across all 27
  MQTT 5.0 property IDs and unknown IDs; Harnesses 3a–4b prove `properties`
  with `read_property` stubbed by `model_read_property_short`.
- Every packet decoder (`valid_connect`, `valid_publish`, `puback`,
  `qos2_ack`, `pubrel`, `disconnect`, `valid_subscribe_with`, and `AUTH` in
  `decode_for_with`) calls `properties` / `versioned_properties` directly with
  its `Context`.
- MQTT 1.5.4 UTF-8 validation (`codec::utf8`) is proved for all `0..=4`-byte
  inputs in `mqttiumd-proof-wire`.

## Stubs, bounds, and assumptions

- **No `unsafe` is used.**
- Harness 2a stubs `mqttiumd_wire::codec::utf8` with `model_codec_utf8_1`
  (asserting `len <= 1`, unreachable for scalar/varint IDs); Harness 2b stubs
  `codec::utf8` with `model_codec_utf8_2` (loop-free exact MQTT 1.5.4 on
  `0..=2`-byte slices, asserting `len <= 2`).
- Harnesses 3a–4b stub `mqttiumd_wire::codec::read_property` with
  `model_read_property_short`, which agrees identically with `read_property`
  (proved unstubbed in 2a/2b) on the short property values passed in 3a–4b.
- Harnesses 3a, 3c, 4a, and 4b call `core::mem::forget(props)` after checking
  every decoded field to avoid `Cow` / `Vec` drop glue overhead in CBMC.

## Running

```bash
python3 proofs/prove.py properties
```
