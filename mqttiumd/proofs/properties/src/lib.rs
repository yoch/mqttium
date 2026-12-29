//! Kani proofs of `mqttiumd_wire::codec` MQTT 5.0 property decoding
//! (`Context::allows`, `read_property` / `property`, and `read_properties` /
//! `properties`) against MQTT 5.0 Table 2-4, §2.2.2.2, and §3.1–§3.15,
//! compiled without the `mutants` feature.
//!
//! Harnesses:
//! 1. `context_allows_matches_mqtt5_table_2_4`: exhaustive over all 8 inbound
//!    `Context` values, all `id: u8` (`0..=255`), and representative IDs
//!    `> 255`.
//! 2a. `property_scalar_and_varint_rules_exact`: `read_property` over all
//!     scalar (Byte boolean, Two-Byte, Four-Byte), Variable Byte Integer
//!     (`0x0b`), and unknown property IDs on arbitrary `0..=5`-byte inputs.
//! 2b. `property_text_binary_and_user_rules_exact`: `read_property` over all
//!     10 UTF-8 String (`0x03, 0x08, 0x12, 0x15, 0x1a, 0x1c, 0x1f`), Binary
//!     Data (`0x09, 0x16`), and User Property (`0x26`) IDs on arbitrary
//!     `0..=4`-byte inputs (including `0x08` Response Topic empty/wildcard
//!     rejection with reason `0x90`).
//! 3a. `properties_context_enforcement_exact`: `read_properties` over all 8
//!     inbound contexts proving disallowed properties rejected as `Protocol`
//!     and allowed properties consume the exact declared block.
//! 3b. `properties_duplicate_rejection_exact`: `read_properties` proving
//!     duplicate non-`0x26` properties in their legal contexts are rejected as
//!     `Protocol`.
//! 3c. `properties_declared_length_bounds_exact`: `read_properties` proving
//!     declared Property Length cutting mid-property, truncated length, and
//!     non-canonical length varint are rejected as `Malformed`, while valid
//!     declared length stops consumption at the exact boundary leaving
//!     arbitrary trailing bytes untouched.
//! 4a. `properties_auth_and_non_message_user_props_exact`: `read_properties`
//!     proving repeated `0x26` accepted in non-message contexts and `0x16`
//!     Authentication Data without `0x15` Authentication Method rejected as
//!     `Protocol` while both orderings with `0x15` are accepted.
//! 4b. `properties_message_user_properties_exact`: `read_properties` in
//!     `Publish` and `Will` proving adjacent repeated `0x26` User Properties
//!     stay `Cow::Borrowed` and preserve exact wire bytes and order.

#[cfg(kani)]
mod harnesses {
    use std::borrow::Cow;

    use mqttiumd_wire::codec::{
        Context, Error, ErrorKind, Property, connack_too_large, read_properties, read_property,
    };

    /// Constructs a `codec::Error` with the desired kind and reason without
    /// invoking `header()`, `topic()`, or `Result::unwrap_err` (zero loops or
    /// `core::fmt` formatting in CBMC).
    #[inline(always)]
    fn stub_err(kind: ErrorKind, reason: u8) -> Error {
        let mut e = connack_too_large(0);
        e.kind = kind;
        e.code = "StubError";
        e.reason = reason;
        e
    }

    // -------------------------------------------------------------------------
    // Independent MQTT 5.0 Table 2-4, §1.5.4, and §2.2.2.2 spec oracles
    // -------------------------------------------------------------------------

    /// Loop-free MQTT 5.0 §1.5.4 UTF-8 validation on `0..=2`-byte slices
    /// (proved equivalent to `codec::utf8` on `0..=4` bytes in
    /// `mqttiumd-proof-wire::publish_utf8_rules_reject_invalid_controls_and_nonchars`).
    fn valid_mqtt_utf8_2(bytes: &[u8]) -> bool {
        let len = bytes.len();
        if len == 0 {
            return true;
        }
        let asc = |b: u8| (0x20..0x7f).contains(&b);
        let u2 = |x: u8, y: u8| {
            (0xC2..=0xDF).contains(&x) && (y & 0xC0) == 0x80 && !(x == 0xC2 && y <= 0x9F)
        };
        if len == 1 {
            return asc(bytes[0]);
        }
        if len == 2 {
            return (asc(bytes[0]) && asc(bytes[1])) || u2(bytes[0], bytes[1]);
        }
        false
    }

    #[allow(dead_code)]
    fn model_codec_utf8_2(bytes: &[u8]) -> Result<(), Error> {
        assert!(
            bytes.len() <= 2,
            "P0: stubbed codec::utf8 only sees 0..=2-byte slices here"
        );
        if valid_mqtt_utf8_2(bytes) {
            Ok(())
        } else {
            Err(stub_err(ErrorKind::Malformed, 0x81))
        }
    }

    #[allow(dead_code)]
    fn model_codec_utf8_1(bytes: &[u8]) -> Result<(), Error> {
        assert!(
            bytes.len() <= 1,
            "P0: scalar/varint harness never passes multi-byte strings"
        );
        if bytes.is_empty() || (0x20..0x7f).contains(&bytes[0]) {
            Ok(())
        } else {
            Err(stub_err(ErrorKind::Malformed, 0x81))
        }
    }

    /// Loop-free `read_property` stub for `read_properties` harnesses
    /// (3a, 3b, 3c, 4a, 4b). Agrees identically with `read_property` (proved
    /// unstubbed across all 27 defined MQTT 5.0 IDs and unknown IDs in 2a/2b)
    /// on the short property values passed here, preventing quadratic symbolic
    /// path growth inside `properties()`'s loop.
    #[allow(dead_code)]
    fn model_read_property_short<'a>(
        id: u32,
        body: &'a [u8],
    ) -> Result<(Property<'a>, usize), Error> {
        let malformed = stub_err(ErrorKind::Malformed, 0x81);
        let protocol = stub_err(ErrorKind::Protocol, 0x82);
        match id {
            0x01 | 0x17 => {
                if body.is_empty() {
                    return Err(malformed);
                }
                if body[0] > 1 {
                    return Err(protocol);
                }
                Ok((Property::Byte(body[0]), 1))
            }
            0x22 | 0x23 => {
                if body.len() < 2 {
                    return Err(malformed);
                }
                let v = u16::from_be_bytes([body[0], body[1]]);
                if id == 0x23 && v == 0 {
                    return Err(stub_err(ErrorKind::Protocol, 0x94));
                }
                Ok((Property::Two(v), 2))
            }
            0x02 | 0x11 => {
                if body.len() < 4 {
                    return Err(malformed);
                }
                Ok((
                    Property::Four(u32::from_be_bytes([body[0], body[1], body[2], body[3]])),
                    4,
                ))
            }
            0x0b => {
                if body.is_empty() {
                    return Err(malformed);
                }
                let v = body[0];
                assert!(v < 0x80, "P0: stub expects 1-byte Subscription Identifier");
                if v == 0 {
                    return Err(protocol);
                }
                Ok((Property::Four(u32::from(v)), 1))
            }
            0x15 | 0x1c | 0x1f => {
                if body.len() < 3 || body[0] != 0 || body[1] != 1 {
                    return Err(malformed);
                }
                if !(0x20..0x7f).contains(&body[2]) {
                    return Err(malformed);
                }
                // `properties()` ignores the text slice for `0x15`, `0x1c`, `0x1f`.
                Ok((Property::Text(&[]), 3))
            }
            0x16 => {
                if body.len() < 3 || body[0] != 0 || body[1] != 1 {
                    return Err(malformed);
                }
                Ok((Property::Binary(&[]), 3))
            }
            0x26 => {
                if body.len() < 6 || body[0] != 0 || body[1] != 1 || body[3] != 0 || body[4] != 1 {
                    return Err(malformed);
                }
                if !(0x20..0x7f).contains(&body[2]) || !(0x20..0x7f).contains(&body[5]) {
                    return Err(malformed);
                }
                Ok((Property::Other, 6))
            }
            _ => Err(malformed),
        }
    }

    fn context_from_index(idx: u8) -> Context {
        match idx {
            0 => Context::Connect,
            1 => Context::Will,
            2 => Context::Publish,
            3 => Context::Acknowledge,
            4 => Context::Disconnect,
            5 => Context::Subscribe,
            6 => Context::Unsubscribe,
            _ => Context::Auth,
        }
    }

    /// Independent MQTT 5.0 Table 2-4 + directional inbound rule table.
    ///
    /// Server-to-client-only properties (`0x12`, `0x13`, `0x1a`, `0x24`,
    /// `0x25`, `0x28`, `0x29`, `0x2a` for CONNACK; `0x0b` for server PUBLISH
    /// per MQTT-3.3.4-6; `0x1c` Server Reference for server DISCONNECT per
    /// §3.14.2.2.5) are disallowed from clients.
    fn spec_context_allows(ctx: Context, id: u32) -> bool {
        match id {
            0x01 | 0x02 | 0x03 | 0x08 | 0x09 => matches!(ctx, Context::Publish | Context::Will),
            0x0b => matches!(ctx, Context::Subscribe),
            0x11 => matches!(ctx, Context::Connect | Context::Disconnect),
            0x15 | 0x16 => matches!(ctx, Context::Connect | Context::Auth),
            0x17 | 0x19 | 0x21 | 0x22 | 0x27 => matches!(ctx, Context::Connect),
            0x18 => matches!(ctx, Context::Will),
            0x1f => matches!(
                ctx,
                Context::Acknowledge | Context::Disconnect | Context::Auth
            ),
            0x23 => matches!(ctx, Context::Publish),
            0x26 => true,
            _ => false,
        }
    }

    /// Independent canonical MQTT 5.0 §1.5.5 Variable Byte Integer reader.
    fn spec_varint(bytes: &[u8]) -> Option<(u32, usize)> {
        let mut value = 0u32;
        let mut i = 0usize;
        while i < 4 {
            if i >= bytes.len() {
                return None;
            }
            let b = bytes[i];
            value |= u32::from(b & 0x7f) << (i * 7);
            if b & 0x80 == 0 {
                if i > 0 && b == 0 {
                    return None;
                }
                return Some((value, i + 1));
            }
            i += 1;
        }
        None
    }

    /// Loop-free MQTT 5.0 §3.3.2.3.5 Response Topic check on `0..=2`-byte
    /// slices (non-empty MQTT UTF-8 string with no `+` or `#` wildcards,
    /// MQTT-3.3.2-14).
    fn spec_response_topic_ok_2(bytes: &[u8]) -> bool {
        let len = bytes.len();
        if len == 0 || len > 2 {
            return false;
        }
        let ok = |b: u8| b != b'+' && b != b'#';
        ok(bytes[0]) && (len < 2 || ok(bytes[1]))
    }

    fn slices_eq_2(a: &[u8], b: &[u8]) -> bool {
        let len = a.len();
        len == b.len() && len <= 2 && (len < 1 || a[0] == b[0]) && (len < 2 || a[1] == b[1])
    }

    /// Independent MQTT 5.0 §2.2.2.2 single-property spec for scalar, varint,
    /// and unknown IDs on `0..=5` bytes.
    fn spec_read_scalar_or_varint(
        id: u32,
        bytes: &[u8],
    ) -> Result<(Property<'_>, usize), (ErrorKind, Option<u8>)> {
        match id {
            0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2a => {
                if bytes.is_empty() {
                    return Err((ErrorKind::Malformed, None));
                }
                let v = bytes[0];
                if v > 1 {
                    return Err((ErrorKind::Protocol, None));
                }
                Ok((Property::Byte(v), 1))
            }
            0x13 | 0x21 | 0x22 | 0x23 => {
                if bytes.len() < 2 {
                    return Err((ErrorKind::Malformed, None));
                }
                let v = u16::from_be_bytes([bytes[0], bytes[1]]);
                if id == 0x21 && v == 0 {
                    return Err((ErrorKind::Protocol, None));
                }
                if id == 0x23 && v == 0 {
                    return Err((ErrorKind::Protocol, Some(0x94)));
                }
                Ok((Property::Two(v), 2))
            }
            0x02 | 0x11 | 0x18 | 0x27 => {
                if bytes.len() < 4 {
                    return Err((ErrorKind::Malformed, None));
                }
                let v = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                if id == 0x27 && v == 0 {
                    return Err((ErrorKind::Protocol, None));
                }
                Ok((Property::Four(v), 4))
            }
            0x0b => {
                let Some((v, consumed)) = spec_varint(bytes) else {
                    return Err((ErrorKind::Malformed, None));
                };
                if v == 0 {
                    return Err((ErrorKind::Protocol, None));
                }
                Ok((Property::Four(v), consumed))
            }
            _ => Err((ErrorKind::Malformed, None)),
        }
    }

    /// Independent MQTT 5.0 §2.2.2.2 single-property spec for UTF-8 String,
    /// Binary Data, and User Property IDs on `0..=4` bytes.
    fn spec_read_text_binary_user<'a>(
        id: u32,
        bytes: &'a [u8],
    ) -> Result<(Property<'a>, usize), (ErrorKind, Option<u8>)> {
        if id == 0x26 {
            if bytes.len() == 4 && bytes[0] == 0 && bytes[1] == 0 && bytes[2] == 0 && bytes[3] == 0
            {
                return Ok((Property::Other, 4));
            }
            return Err((ErrorKind::Malformed, None));
        }
        if bytes.len() < 2 {
            return Err((ErrorKind::Malformed, None));
        }
        let slen = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        if bytes.len() < 2 + slen {
            return Err((ErrorKind::Malformed, None));
        }
        let slice = &bytes[2..2 + slen];
        if id == 0x09 || id == 0x16 {
            return Ok((Property::Binary(slice), 2 + slen));
        }
        if !valid_mqtt_utf8_2(slice) {
            return Err((ErrorKind::Malformed, None));
        }
        if id == 0x08 && !spec_response_topic_ok_2(slice) {
            return Err((ErrorKind::Protocol, Some(0x90)));
        }
        Ok((Property::Text(slice), 2 + slen))
    }

    // -------------------------------------------------------------------------
    // Harness 1: `Context::allows` exact against MQTT 5.0 Table 2-4
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(2)]
    fn context_allows_matches_mqtt5_table_2_4() {
        let ctx_idx: u8 = kani::any();
        kani::assume(ctx_idx <= 7);
        let ctx = context_from_index(ctx_idx);

        let wide: bool = kani::any();
        let id: u32 = if !wide {
            let b: u8 = kani::any();
            u32::from(b)
        } else {
            let pick: u8 = kani::any();
            kani::assume(pick <= 3);
            match pick {
                0 => 0x100,
                1 => 0x1000,
                2 => 0x0fff_ffff,
                _ => u32::MAX,
            }
        };

        let actual = ctx.allows(id);
        let expected = spec_context_allows(ctx, id);
        assert!(
            actual == expected,
            "P1a: Context::allows matches MQTT 5.0 Table 2-4 inbound rules"
        );
        if actual {
            assert!(
                id < 64,
                "P1b: every allowed property identifier fits in the 64-bit seen bitmap"
            );
        }

        kani::cover!(
            matches!(ctx, Context::Publish) && id == 0x0b && !actual,
            "P1-publish-rejects-sub-id"
        );
        kani::cover!(
            matches!(ctx, Context::Subscribe) && id == 0x0b && actual,
            "P1-subscribe-allows-sub-id"
        );
        kani::cover!(
            matches!(ctx, Context::Disconnect) && id == 0x1c && !actual,
            "P1-disconnect-rejects-server-reference"
        );
        kani::cover!(
            matches!(ctx, Context::Unsubscribe) && id == 0x26 && actual,
            "P1-unsubscribe-allows-user-property"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 2a: `read_property` / `property` over all scalar (Byte boolean,
    // u16, u32), Variable Byte Integer (`0x0b`), and unknown IDs on `0..=5`
    // arbitrary bytes.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_1)]
    #[kani::unwind(5)]
    fn property_scalar_and_varint_rules_exact() {
        let id_u8: u8 = kani::any();
        kani::assume(
            (id_u8 <= 0x2b || id_u8 == 0x7f)
                && !matches!(
                    id_u8,
                    0x03 | 0x08 | 0x09 | 0x12 | 0x15 | 0x16 | 0x1a | 0x1c | 0x1f | 0x26
                ),
        );
        let id = u32::from(id_u8);

        let raw: [u8; 5] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 5);
        let body = &raw[..len];

        let res = read_property(id, body);
        match spec_read_scalar_or_varint(id, body) {
            Err((exp_kind, exp_reason)) => {
                let Err(err) = res else {
                    assert!(false, "P2a: invalid property value or unknown ID rejected");
                    return;
                };
                assert!(
                    err.kind() == exp_kind,
                    "P2b: property rejection error kind matches MQTT 5.0"
                );
                if let Some(reason) = exp_reason {
                    assert!(
                        err.reason == reason,
                        "P2c: specific property reason code (0x94) preserved"
                    );
                }
            }
            Ok((exp_prop, exp_consumed)) => {
                let Ok((actual_prop, actual_consumed)) = res else {
                    assert!(false, "P2d: valid scalar/varint property value accepted");
                    return;
                };
                assert!(
                    actual_consumed == exp_consumed,
                    "P2e: property consumed byte count exact"
                );
                let val_eq = match (actual_prop, exp_prop) {
                    (Property::Byte(a), Property::Byte(b)) => a == b,
                    (Property::Two(a), Property::Two(b)) => a == b,
                    (Property::Four(a), Property::Four(b)) => a == b,
                    _ => false,
                };
                assert!(
                    val_eq,
                    "P2f: decoded scalar/varint value matches wire bytes"
                );
            }
        }

        kani::cover!(
            id_u8 == 0x01 && len >= 1 && raw[0] == 2,
            "P2a-boolean-2-rejected"
        );
        kani::cover!(
            id_u8 == 0x23 && len >= 2 && raw[0] == 0 && raw[1] == 0,
            "P2a-zero-topic-alias-0x94"
        );
        kani::cover!(
            id_u8 == 0x0b && len >= 1 && raw[0] == 0,
            "P2a-zero-sub-id-rejected"
        );
        kani::cover!(id_u8 == 0x2b && len == 0, "P2a-unknown-id-malformed");
    }

    // -------------------------------------------------------------------------
    // Harness 2b: `read_property` / `property` over all 10 UTF-8 String,
    // Response Topic (`0x08`), Binary Data, and User Property (`0x26`) IDs on
    // arbitrary `0..=4`-byte inputs (single assertion block, unstubbed `topic`).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_2)]
    #[kani::unwind(4)]
    fn property_text_binary_and_user_rules_exact() {
        let pick: u8 = kani::any();
        kani::assume(pick <= 9);
        let id: u32 = match pick {
            0 => 0x03,
            1 => 0x08,
            2 => 0x09,
            3 => 0x12,
            4 => 0x15,
            5 => 0x16,
            6 => 0x1a,
            7 => 0x1c,
            8 => 0x1f,
            _ => 0x26,
        };

        let raw: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let body = &raw[..len];

        let res = read_property(id, body);
        match spec_read_text_binary_user(id, body) {
            Err((exp_kind, exp_reason)) => {
                let Err(err) = res else {
                    assert!(
                        false,
                        "P2g: invalid text/binary/user property value rejected"
                    );
                    return;
                };
                assert!(
                    err.kind() == exp_kind,
                    "P2h: text/binary/user rejection error kind matches MQTT 5.0"
                );
                if let Some(reason) = exp_reason {
                    assert!(
                        err.reason == reason,
                        "P2i: Response Topic invalid reason code (0x90) preserved"
                    );
                }
            }
            Ok((exp_prop, exp_consumed)) => {
                let Ok((actual_prop, actual_consumed)) = res else {
                    assert!(false, "P2j: valid text/binary/user property accepted");
                    return;
                };
                assert!(
                    actual_consumed == exp_consumed,
                    "P2k: text/binary/user consumed byte count exact"
                );
                let val_eq = match (actual_prop, exp_prop) {
                    (Property::Text(a), Property::Text(b)) => slices_eq_2(a, b),
                    (Property::Binary(a), Property::Binary(b)) => slices_eq_2(a, b),
                    (Property::Other, Property::Other) => true,
                    _ => false,
                };
                assert!(
                    val_eq,
                    "P2l: decoded text/binary/user slice matches wire bytes"
                );
            }
        }

        kani::cover!(
            id == 0x08 && len == 3 && raw[0] == 0 && raw[1] == 1 && raw[2] == b'+',
            "P2b-response-topic-wildcard-rejected"
        );
        kani::cover!(
            id == 0x09 && len == 3 && raw[0] == 0 && raw[1] == 1 && raw[2] == 0x00,
            "P2b-binary-nul-accepted"
        );
        kani::cover!(
            id == 0x26 && len == 4 && raw[0] == 0 && raw[1] == 0 && raw[2] == 0 && raw[3] == 0,
            "P2b-user-property-empty-pair-valid"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 3a: `read_properties` context enforcement across all 8 inbound
    // contexts (1 property per block -> `unwind(2)`, zero `Cow::to_mut()`).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::read_property, model_read_property_short)]
    #[kani::unwind(2)]
    fn properties_context_enforcement_exact() {
        let ctx_idx: u8 = kani::any();
        kani::assume(ctx_idx <= 7);
        let ctx = context_from_index(ctx_idx);

        let pick: u8 = kani::any();
        kani::assume(pick <= 5);
        let mut buf = [0u8; 8];
        let len: usize;
        let id: u32;
        match pick {
            0 => {
                buf[..3].copy_from_slice(&[2, 0x01, 1]);
                len = 3;
                id = 0x01;
            }
            1 => {
                buf[..3].copy_from_slice(&[2, 0x0b, 5]);
                len = 3;
                id = 0x0b;
            }
            2 => {
                buf[..6].copy_from_slice(&[5, 0x11, 0, 0, 0, 7]);
                len = 6;
                id = 0x11;
            }
            3 => {
                buf[..5].copy_from_slice(&[4, 0x1c, 0, 1, b's']);
                len = 5;
                id = 0x1c;
            }
            4 => {
                buf[..4].copy_from_slice(&[3, 0x23, 0, 2]);
                len = 4;
                id = 0x23;
            }
            _ => {
                buf[..5].copy_from_slice(&[4, 0x1f, 0, 1, b'r']);
                len = 5;
                id = 0x1f;
            }
        }

        let expect_ok = spec_context_allows(ctx, id);
        let res = read_properties(&buf[..len], ctx);
        if expect_ok {
            let Ok((props, consumed)) = res else {
                assert!(false, "P3a: allowed property in context accepted");
                return;
            };
            assert!(
                consumed == len,
                "P3a: consumed length equals declared block"
            );
            core::mem::forget(props);
        } else {
            let Err(err) = res else {
                assert!(false, "P3a: disallowed property in context rejected");
                return;
            };
            assert!(
                err.kind() == ErrorKind::Protocol,
                "P3a: disallowed property rejected as ProtocolError"
            );
        }

        kani::cover!(expect_ok, "P3a-allowed-in-context");
        kani::cover!(!expect_ok, "P3a-disallowed-in-context");
    }

    // -------------------------------------------------------------------------
    // Harness 3b: `read_properties` duplicate non-`0x26` property rejection
    // across `Connect`, `Subscribe`, `Acknowledge`, and `Disconnect`
    // (concrete `Context` per arm so CBMC prunes `Publish | Will` `Cow::to_mut`).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::read_property, model_read_property_short)]
    #[kani::unwind(3)]
    fn properties_duplicate_rejection_exact() {
        static DUP_CONNECT: [u8; 11] = [10, 0x11, 0, 0, 0, 1, 0x11, 0, 0, 0, 2];
        static DUP_SUBSCRIBE: [u8; 8] = [4, 0x0b, 1, 0x0b, 2, 0, 0, 0];
        static DUP_ACK: [u8; 9] = [8, 0x1f, 0, 1, b'a', 0x1f, 0, 1, b'b'];
        static DUP_DISCONNECT: [u8; 11] = [10, 0x11, 0, 0, 0, 3, 0x11, 0, 0, 0, 4];

        let pick: u8 = kani::any();
        kani::assume(pick <= 3);
        let res = match pick {
            0 => read_properties(&DUP_CONNECT, Context::Connect),
            1 => read_properties(&DUP_SUBSCRIBE[..5], Context::Subscribe),
            2 => read_properties(&DUP_ACK, Context::Acknowledge),
            _ => read_properties(&DUP_DISCONNECT, Context::Disconnect),
        };

        let Err(err) = res else {
            assert!(
                false,
                "P3b: duplicate non-User-Property rejected as ProtocolError"
            );
            return;
        };
        assert!(
            err.kind() == ErrorKind::Protocol,
            "P3b: duplicate non-User-Property is ProtocolError"
        );

        kani::cover!(pick == 0, "P3b-duplicate-connect-expiry-rejected");
        kani::cover!(pick == 1, "P3b-duplicate-subscribe-id-rejected");
        kani::cover!(pick == 2, "P3b-duplicate-ack-reason-rejected");
        kani::cover!(pick == 3, "P3b-duplicate-disconnect-expiry-rejected");
    }

    // -------------------------------------------------------------------------
    // Harness 3c: `read_properties` declared length boundary exactness
    // (symbolic trailing bytes `t0, t1, t2` proving arbitrary payload or
    // trailing properties past the declared length are left untouched).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::read_property, model_read_property_short)]
    #[kani::unwind(3)]
    fn properties_declared_length_bounds_exact() {
        let case_id: u8 = kani::any();
        kani::assume(case_id <= 3);

        let rpi: u8 = kani::any();
        kani::assume(rpi <= 1);
        let t0: u8 = kani::any();
        let t1: u8 = kani::any();
        let t2: u8 = kani::any();

        let mut buf = [0u8; 8];
        let len: usize;
        match case_id {
            0 => {
                buf[0] = 2;
                buf[1] = 0x17;
                buf[2] = rpi;
                buf[3] = t0;
                buf[4] = t1;
                buf[5] = t2;
                len = 6;
            }
            1 => {
                buf[0] = 1;
                buf[1] = 0x17;
                buf[2] = 0;
                len = 3;
            }
            2 => {
                buf[0] = 0x80;
                buf[1] = 0x00;
                len = 2;
            }
            _ => {
                buf[0] = 5;
                buf[1] = 0x17;
                buf[2] = 0;
                len = 3;
            }
        }

        let res = read_properties(&buf[..len], Context::Connect);
        if case_id == 0 {
            let Ok((props, consumed)) = res else {
                assert!(
                    false,
                    "P3d: valid property block with arbitrary trailing bytes accepted"
                );
                return;
            };
            assert!(
                consumed == 3 && props.alias_maximum.is_none(),
                "P3d: declared length bounds exact consumption; trailing bytes untouched"
            );
            assert!(
                props.problem_information == Some(rpi != 0),
                "P3d: property value decoded accurately"
            );
            core::mem::forget(props);
        } else {
            let Err(err) = res else {
                assert!(
                    false,
                    "P3c: cut, non-canonical, or truncated property length rejected"
                );
                return;
            };
            assert!(
                err.kind() == ErrorKind::Malformed,
                "P3c: cut, non-canonical, or truncated property length is Malformed"
            );
        }

        kani::cover!(
            case_id == 0 && t0 == 0xff,
            "P3c-trailing-invalid-id-untouched"
        );
        kani::cover!(
            case_id == 0 && t0 == 0x22 && t1 == 0 && t2 == 1,
            "P3c-trailing-valid-prop-untouched"
        );
        kani::cover!(case_id == 1, "P3c-cut-mid-property-rejected");
        kani::cover!(case_id == 2, "P3c-noncanonical-length-rejected");
        kani::cover!(case_id == 3, "P3c-truncated-length-rejected");
    }

    // -------------------------------------------------------------------------
    // Harness 4a: `read_properties` repeated `0x26` in non-message contexts
    // and Authentication Data (`0x16`) / Authentication Method (`0x15`) rules
    // (concrete `Context` per arm so CBMC prunes `Publish | Will` `Cow::to_mut`).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::read_property, model_read_property_short)]
    #[kani::unwind(3)]
    fn properties_auth_and_non_message_user_props_exact() {
        static TWO_USER: [u8; 15] = [
            14, 0x26, 0, 1, b'a', 0, 1, b'1', 0x26, 0, 1, b'b', 0, 1, b'2',
        ];
        static AUTH_DATA_ONLY: [u8; 8] = [4, 0x16, 0, 1, 0xab, 0, 0, 0];
        static AUTH_METHOD_THEN_DATA: [u8; 9] = [8, 0x15, 0, 1, b'm', 0x16, 0, 1, 0xab];
        static AUTH_DATA_THEN_METHOD: [u8; 9] = [8, 0x16, 0, 1, 0xab, 0x15, 0, 1, b'm'];

        let case_id: u8 = kani::any();
        kani::assume(case_id <= 5);

        match case_id {
            0 => {
                // Repeated 0x26 in Connect & Unsubscribe -> validated and left unused.
                let unsub: bool = kani::any();
                let res = if !unsub {
                    read_properties(&TWO_USER, Context::Connect)
                } else {
                    read_properties(&TWO_USER, Context::Unsubscribe)
                };
                let Ok((props, consumed)) = res else {
                    assert!(
                        false,
                        "P4c: repeated User Properties accepted in non-message contexts"
                    );
                    return;
                };
                assert!(
                    consumed == 15 && props.user_properties.is_empty() && !props.unsupported,
                    "P4c: non-message User Properties validated and left unused"
                );
                core::mem::forget(props);
            }
            1 => {
                // Authentication Data without Authentication Method in Connect -> ProtocolError.
                let Err(err) = read_properties(&AUTH_DATA_ONLY[..5], Context::Connect) else {
                    assert!(
                        false,
                        "P4d: Authentication Data without Authentication Method rejected"
                    );
                    return;
                };
                assert!(
                    err.kind() == ErrorKind::Protocol,
                    "P4d: Authentication Data without Method is ProtocolError"
                );
            }
            2 => {
                // Authentication Data without Authentication Method in Auth -> ProtocolError.
                let Err(err) = read_properties(&AUTH_DATA_ONLY[..5], Context::Auth) else {
                    assert!(
                        false,
                        "P4d: Authentication Data without Authentication Method rejected"
                    );
                    return;
                };
                assert!(
                    err.kind() == ErrorKind::Protocol,
                    "P4d: Authentication Data without Method is ProtocolError"
                );
            }
            3 => {
                // Method then Data in Connect -> accepted with authentication=true.
                let Ok((props, consumed)) =
                    read_properties(&AUTH_METHOD_THEN_DATA, Context::Connect)
                else {
                    assert!(false, "P4e: Auth Method + Auth Data accepted");
                    return;
                };
                assert!(
                    consumed == 9 && props.authentication && props.unsupported,
                    "P4e: Auth Method + Data marks authentication and unsupported"
                );
                core::mem::forget(props);
            }
            4 => {
                // Data then Method in Connect -> accepted with authentication=true.
                let Ok((props, consumed)) =
                    read_properties(&AUTH_DATA_THEN_METHOD, Context::Connect)
                else {
                    assert!(false, "P4e: Auth Method + Auth Data accepted");
                    return;
                };
                assert!(
                    consumed == 9 && props.authentication && props.unsupported,
                    "P4e: Auth Method + Data marks authentication and unsupported"
                );
                core::mem::forget(props);
            }
            _ => {
                // Data then Method in Auth -> accepted with authentication=true.
                let Ok((props, consumed)) = read_properties(&AUTH_DATA_THEN_METHOD, Context::Auth)
                else {
                    assert!(false, "P4e: Auth Method + Auth Data accepted");
                    return;
                };
                assert!(
                    consumed == 9 && props.authentication && props.unsupported,
                    "P4e: Auth Method + Data marks authentication and unsupported"
                );
                core::mem::forget(props);
            }
        }

        kani::cover!(case_id == 0, "P4a-non-message-user-props-accepted");
        kani::cover!(case_id == 1, "P4a-auth-data-without-method-rejected");
        kani::cover!(case_id == 4, "P4a-auth-data-before-method-accepted");
    }

    // -------------------------------------------------------------------------
    // Harness 4b: `read_properties` in `Publish` and `Will` with adjacent
    // repeated `0x26` User Properties (symbolic key/value ASCII bytes): stays
    // `Cow::Borrowed` and preserves exact wire bytes and order.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::read_property, model_read_property_short)]
    #[kani::unwind(3)]
    fn properties_message_user_properties_exact() {
        let is_will: bool = kani::any();
        let ctx = if is_will {
            Context::Will
        } else {
            Context::Publish
        };
        let k1: u8 = kani::any();
        let v1: u8 = kani::any();
        let k2: u8 = kani::any();
        let v2: u8 = kani::any();
        kani::assume((0x20..0x7f).contains(&k1));
        kani::assume((0x20..0x7f).contains(&v1));
        kani::assume((0x20..0x7f).contains(&k2));
        kani::assume((0x20..0x7f).contains(&v2));
        let buf = [14, 0x26, 0, 1, k1, 0, 1, v1, 0x26, 0, 1, k2, 0, 1, v2];
        let Ok((props, consumed)) = read_properties(&buf, ctx) else {
            assert!(false, "P4a: adjacent User Properties accepted");
            return;
        };
        assert!(consumed == 15, "P4a: consumed length exact");
        assert!(
            matches!(props.user_properties, Cow::Borrowed(_)),
            "P4a: adjacent User Properties borrow packet slice without allocating"
        );
        let up = props.user_properties.as_ref();
        assert!(
            up.len() == 14
                && up[0] == 0x26
                && up[3] == k1
                && up[6] == v1
                && up[7] == 0x26
                && up[10] == k2
                && up[13] == v2,
            "P4a: adjacent User Properties preserve exact bytes and order"
        );
        core::mem::forget(props);

        kani::cover!(!is_will && k1 != k2, "P4b-publish-adjacent-user-props");
        kani::cover!(is_will && k1 == k2, "P4b-will-duplicate-key-user-props");
    }
}
