# Proof of CONNECT decoding (`mqttiumd-wire::codec`)

Bounded Kani (CBMC) proofs of `mqttiumd_wire::codec::valid_connect`,
`mqttiumd_wire::codec::client_connect`, and
`mqttiumd_wire::codec::check_client_id`, built from the product sources without
the `mutants` feature and checked against independent MQTT 3.1.1 §3.1 and
MQTT 5.0 §3.1 rules.

## What is proved

1. **`connect_arbitrary_bytes_exact`** (`valid_connect`, `unwind(5)`):
   Over every byte buffer of length `0..=12` (all bytes unconstrained: Protocol
   Name, Protocol Level, Connect Flags, Keep Alive, and ClientID length), every
   `v311` setting (`v5 = false`), and every `offer_credentials` setting,
   `valid_connect` never panics, accepts if and only if the buffer is a valid
   12-byte MQTT 3.1.1 (level `4` or Mosquitto bridge `0x84`) empty-ClientID
   CONNECT with zero reserved/Will/credential flags, and returns the exact
   decoded version, `clean_start`, session expiry, `keep_alive`, and empty
   fields.
2. **`connect_v311_will_credentials_and_flags_exact`** (`valid_connect`,
   `unwind(5)`):
   Over a 27-byte MQTT 3.1.1 CONNECT carrying all fields (1-byte ClientID,
   2-byte Will topic, 2-byte Will payload, 1-byte User Name, 1-byte Password),
   all 256 Connect Flag values, symbolic Keep Alive, and all listener
   credential/version settings, `valid_connect` accepts if and only if §3.1
   allows the packet (reserved bit 0 rejected as `ErrorKind::Malformed` per
   MQTT-3.1.2-3, Will QoS in `0..=2`, valid UTF-8 ClientID/User Name, valid
   Will topic name without wildcards, no trailing bytes, listener profile
   satisfied) and returns every field byte-for-byte.
3. **`connect_v5_will_credentials_and_flags_exact`** (`valid_connect`,
   `unwind(5)`):
   Same exact §3.1 acceptance and byte-for-byte field proof over a 29-byte
   MQTT 5.0 CONNECT with empty CONNECT and Will property blocks across all 256
   Connect Flag values and all listener credential/version settings.
4. **`connect_credentials_by_version_exact`** (`valid_connect`, `unwind(5)`):
   Over a 16-byte MQTT 3.1.1 and 17-byte MQTT 5.0 single-credential CONNECT
   across all 256 Connect Flag values, symbolic ClientID, symbolic credential
   byte, and listener `offer_credentials`, proves the version difference
   between MQTT 3.1.1 (`MQTT-3.1.2-22`: Password without User Name is always
   rejected) and MQTT 5.0 (§3.1.2.9: Password without User Name is accepted for
   any binary byte when credentials are offered), together with rejection of
   Will QoS/Retain bits without Will Flag and truncated Will/Password fields.
5. **`client_connect_packages_owned_fields_exact`** (`client_connect` and
   `check_client_id`, `unwind(5)`):
   Proves that `client_connect` packages a validated Will + credentials CONNECT
   into owned `SharedBytes` (`client_id`, `will.topic`, `will.payload`),
   `WillSpec`, and `Credentials` without altering any byte (symbolic Keep Alive,
   Will payload, and binary Password), and that `check_client_id` enforces
   MQTT-3.1.3-7 and MQTT-3.1.3-8 (empty ClientID with `clean_start = false` is
   rejected with reason `0x85` in MQTT 3.1.1 and controlled by `allowed` in
   MQTT 5.0).

## What joins the pieces

- `client_connect` is a thin wrapper around `valid_connect` that copies the
  validated borrowed slices into `SharedBytes` / `WillSpec` / `Credentials`.
  Harnesses 1–4 exhaustively verify `valid_connect` without heap allocation;
  Harness 5 verifies the `valid_connect -> Connect` packaging in
  `client_connect` and the follow-up empty-ClientID rule `check_client_id`.
- MQTT 1.5.4 UTF-8 validation (`codec::utf8`) and topic-name validation
  (`codec::topic`) are proved directly for all 0..=4-byte inputs in
  `mqttiumd-proof-wire`.
- Non-empty MQTT 5.0 CONNECT and Will properties (`codec::property`,
  `codec::properties`) are proved directly in `mqttiumd-proof-properties`.
- Fixed-header framing (`0x10` flag bits and Remaining Length varint) is proved
  in `mqttiumd-proof-wire`.

## Stubs, bounds, and assumptions

- **No `unsafe` is used.**
- `mqttiumd_wire::codec::utf8` is stubbed by `model_codec_utf8_connect`, which
  asserts `bytes.len() <= 10`, applies exact loop-free MQTT 1.5.4 rules on all
  `0..=2`-byte slices (every ClientID, Will topic, and User Name in these
  harnesses), and returns `Ok(())` on `3..=10`-byte slices (reachable only for
  Protocol Name, where `valid_connect` immediately requires `== b"MQTT"`).
  Equivalence of `codec::utf8` with MQTT 1.5.4 is proved on `0..=4` bytes in
  `mqttiumd-proof-wire::publish_utf8_rules_reject_invalid_controls_and_nonchars`.
- `core::str::from_utf8` is stubbed by `model_from_utf8_unreachable` in
  Harnesses 1–4 (proving it is unreachable without Payload Format Indicator 1)
  and by `model_from_utf8_1` (exact 0..=1-byte safe table lookup) in Harness 5.
- `zeroize::optimization_barrier` is stubbed by a no-op in Harness 5 because
  `zeroize` emits an aarch64 inline `asm!("# {}")` unsupported by Kani; the
  barrier does not affect byte values.
- Harness 5 calls `core::mem::forget(c)` after verifying every owned field to
  keep `Arc`/`Zeroizing` drop glue within the solver memory guard; drop safety
  of `Arc<[u8]>`, `Arc<str>`, and `Zeroizing<Vec<u8>>` is assumed from the
  standard library and `zeroize`.
- Longer field lengths (`> 2` bytes) and `Bounds` size-limit overflows beyond
  `test_bounds()` (`max_client_id = 16`, `max_topic = 16`, `max_payload = 16`)
  are outside these bounded harnesses and covered by unit/conformance tests.

## Running

```bash
python3 proofs/prove.py connect
```
