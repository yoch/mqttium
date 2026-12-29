//! Kani proofs of `mqttiumd_wire::codec` SUBSCRIBE and UNSUBSCRIBE decoding
//! (`read_filter` / `Filter::read`, `valid_subscribe_with`,
//! `FilterRequests::next_unit_with`, `FilterRequests::next_request`, and
//! `FilterRequests::answer_len`) against MQTT 3.1.1 §3.8 / §3.10 and MQTT 5.0
//! §3.8 / §3.10 / §4.8.2, compiled without the `mutants` feature.
//!
//! Harnesses:
//! 1. `filter_read_short_grammar_and_options_exact`: `Filter::read` (via
//!    `read_filter`) over MQTT 3.1.1 and MQTT 5.0, SUBSCRIBE and UNSUBSCRIBE,
//!    all 256 option bytes, and all symbolic `0..=3`-byte filters. Proves
//!    reserved option bits rejected as `Malformed` (`MQTT-3.8.3-5`), QoS 3 and
//!    Retain Handling 3 rejected as `Protocol`, empty filters, invalid UTF-8,
//!    and misplaced wildcards rejected, plus exact decoded QoS, options, and
//!    cursor advance.
//! 2. `filter_read_shared_and_no_local_exact`: `Filter::read` over the
//!    `$share/` family (`$share/g/a`, `$share/g/`, `$share//a`, `$share/+/a`,
//!    `$share/#/a`) and all 256 option bytes in V3.1.1 and V5.0. Proves
//!    malformed `$share/` rejected in V5 (`MQTT-4.8.2-1/-2`), allowed in V3.1.1
//!    when valid 3.1.1 wildcard grammar, and `$share` with No Local rejected
//!    (`MQTT-3.8.3-4`).
//! 3. `subscribe_empty_list_zero_id_and_invalid_filter_rejected`:
//!    `valid_subscribe_with` over MQTT 3.1.1 and MQTT 5.0, SUBSCRIBE and
//!    UNSUBSCRIBE: zero Packet ID, empty filter list, invalid second filter
//!    rejected whole-packet before returning, and valid 2-filter packets
//!    decoded with exact fields.
//! 4a. `filter_requests_long_subscribe_chunking_exact`: 9-filter
//!    (> `MAX_FILTERS = 8`) MQTT 5.0 SUBSCRIBE split by
//!    `FilterRequests::next_unit_with` into 8 + 1 chunks. Proves termination,
//!    `count <= 8`, exact order and QoS with none lost and none twice,
//!    `is_read`, and `answer_len()` equal to the MQTT 5.0 SUBACK wire size.
//! 4b. `filter_requests_long_unsubscribe_chunking_exact`: 9-filter
//!    (> `MAX_FILTERS = 8`) MQTT 3.1.1 UNSUBSCRIBE split by
//!    `FilterRequests::next_unit_with` into 8 + 1 chunks. Proves termination,
//!    exact order with none lost and none twice, `is_read`, and `answer_len()`
//!    equal to the MQTT 3.1.1 UNSUBACK wire size (4 bytes, no reason codes).
//! 5. `filter_requests_interleaved_unstorable_exact`: 3-filter SUBSCRIBE with
//!    leading, middle (break-without-advance), and trailing unstorable filters
//!    (V5 `max_topic = 1` -> `0x97`; V3.1.1 `to_core = 1` -> `0x80`). Proves no
//!    filter is skipped or duplicated across the break-without-advance boundary.
//! 6. `filter_requests_next_request_packaging_exact`: end-to-end
//!    `valid_subscribe_with` -> `FilterRequests::next_request` ->
//!    `InboundPacket` on a 2-filter unstorable/storable SUBSCRIBE in V3.1.1 and
//!    V5.0 (with and without `bounds.bridge`), proving `SharedBytes` /
//!    `FilterList` packaging, `BRIDGE_OPTIONS`, and exact code order.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_contract::packet::{InboundPacket, Qos};
    use mqttiumd_contract::pubsub::{MAX_FILTERS, SubscriptionOptions};
    use mqttiumd_wire::codec::{
        Bounds, Error, ErrorKind, Version, read_filter, topic, valid_subscribe_with,
    };

    // -------------------------------------------------------------------------
    // Independent MQTT 1.5.4 UTF-8 and §4.7 / §4.8.2 topic filter oracle
    // (proved equivalent to `codec::utf8` on 0..=4 bytes in `mqttiumd-proof-wire`)
    // -------------------------------------------------------------------------

    fn valid_mqtt_utf8_3(bytes: &[u8]) -> bool {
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
        if len == 3 {
            let (b0, b1, b2) = (bytes[0], bytes[1], bytes[2]);
            let u3 = (0xE0..=0xEF).contains(&b0) && (b1 & 0xC0) == 0x80 && (b2 & 0xC0) == 0x80 && {
                let cp = ((u32::from(b0 & 0x0F)) << 12)
                    | ((u32::from(b1 & 0x3F)) << 6)
                    | u32::from(b2 & 0x3F);
                cp >= 0x800
                    && !(0xD800..=0xDFFF).contains(&cp)
                    && !(0xFDD0..=0xFDEF).contains(&cp)
                    && (cp & 0xFFFE) != 0xFFFE
            };
            return (asc(b0) && asc(b1) && asc(b2))
                || (asc(b0) && u2(b1, b2))
                || (u2(b0, b1) && asc(b2))
                || u3;
        }
        false
    }

    /// Loop-free `codec::utf8` stub for `0..=3`-byte filters (exact MQTT 1.5.4).
    /// Avoids unwinding a loop inside dead property-parser paths in CBMC.
    #[allow(dead_code)]
    fn model_codec_utf8_3(bytes: &[u8]) -> Result<(), Error> {
        if bytes.len() <= 3 && valid_mqtt_utf8_3(bytes) {
            Ok(())
        } else {
            Err(topic(&[]).unwrap_err())
        }
    }

    /// Loop-free `codec::filter` stub for 1-byte literal filters (`"0".."8"`)
    /// in the 9-filter chunking harnesses (4a/4b). Full `codec::filter`
    /// (wildcards, `$share/`, separators) is proved unstubbed in Harnesses 1–3,
    /// 5, and 6.
    #[allow(dead_code)]
    fn model_codec_filter_literal1(
        _version: Version,
        bytes: &[u8],
    ) -> Result<(bool, usize), Error> {
        assert!(
            bytes.len() == 1 && bytes[0] != b'/' && bytes[0] != b'#' && bytes[0] != b'+',
            "S0: 9-filter chunking harness only passes 1-byte literal filters"
        );
        Ok((false, 0))
    }

    /// Sound `codec::utf8` stub for `$share/...` tests: exact MQTT 1.5.4 on
    /// `0..=3`-byte slices; printable ASCII `0x20..0x7f` on `4..=12`-byte slices.
    #[allow(dead_code)]
    fn model_codec_utf8_sub(bytes: &[u8]) -> Result<(), Error> {
        let len = bytes.len();
        assert!(
            len <= 12,
            "S0: stubbed codec::utf8 only sees 0..=12-byte slices here"
        );
        if len <= 3 {
            if valid_mqtt_utf8_3(bytes) {
                Ok(())
            } else {
                Err(topic(&[]).unwrap_err())
            }
        } else {
            let mut i = 0;
            while i < len {
                if !(0x20..0x7f).contains(&bytes[i]) {
                    return Err(topic(&[]).unwrap_err());
                }
                i += 1;
            }
            Ok(())
        }
    }

    /// Independent MQTT §4.7.1 wildcard grammar on a non-empty filter slice.
    fn spec_wildcards_ok(bytes: &[u8]) -> bool {
        if bytes.is_empty() {
            return false;
        }
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            let at_start = i == 0 || bytes[i - 1] == b'/';
            let at_end = i + 1 == bytes.len();
            if b == b'#' && (!at_start || !at_end) {
                return false;
            }
            if b == b'+' && (!at_start || (!at_end && bytes[i + 1] != b'/')) {
                return false;
            }
            i += 1;
        }
        true
    }

    /// Independent MQTT 3.1.1 §3.8.3 / MQTT 5.0 §3.8.3.1 option validation.
    /// Returns `Ok((qos, opts_bits))` or `Err(is_malformed)`.
    fn spec_check_options(version: Version, shared: bool, options: u8) -> Result<(Qos, u8), bool> {
        let reserved_bad = match version {
            Version::V311 => (options & 0xfc) != 0,
            Version::V5 => (options & 0xc0) != 0,
        };
        if reserved_bad {
            return Err(true); // Malformed Packet (MQTT-3.8.3-4 / MQTT-3.8.3-5)
        }
        let qos_bits = options & 0x03;
        let retain_handling = (options >> 4) & 0x03;
        let no_local = (options & 0x04) != 0;
        if qos_bits == 3 || retain_handling == 3 || (shared && no_local) {
            return Err(false); // Protocol Error (MQTT-3.8.3-4)
        }
        let qos = match qos_bits {
            0 => Qos::AtMostOnce,
            1 => Qos::AtLeastOnce,
            _ => Qos::ExactlyOnce,
        };
        Ok((qos, options & !0x03))
    }

    fn test_bounds() -> Bounds {
        Bounds {
            max_packet: 128,
            max_client_id: 16,
            max_topic: 16,
            max_filters: 8,
            max_payload: 16,
            bridge: false,
        }
    }

    // -------------------------------------------------------------------------
    // Harness 1: `Filter::read` (via `read_filter`) on all 0..=3-byte filters
    // and all 256 option bytes (V3.1.1 & V5.0, SUBSCRIBE & UNSUBSCRIBE).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_3)]
    #[kani::unwind(5)]
    fn filter_read_short_grammar_and_options_exact() {
        let is_v5: bool = kani::any();
        let version = if is_v5 { Version::V5 } else { Version::V311 };
        let unsubscribe: bool = kani::any();
        let options: u8 = kani::any();

        let sym_raw: [u8; 3] = kani::any();
        let sym_len: usize = kani::any();
        kani::assume(sym_len <= 3);
        let text = &sym_raw[..sym_len];
        let text_ok = sym_len > 0 && valid_mqtt_utf8_3(text) && spec_wildcards_ok(text);

        let mut buf = [0u8; 6];
        buf[0] = 0;
        buf[1] = sym_len as u8;
        if sym_len >= 1 {
            buf[2] = sym_raw[0];
        }
        if sym_len >= 2 {
            buf[3] = sym_raw[1];
        }
        if sym_len == 3 {
            buf[4] = sym_raw[2];
        }
        let wire_len = if unsubscribe {
            2 + sym_len
        } else {
            buf[2 + sym_len] = options;
            3 + sym_len
        };

        let res = read_filter(version, unsubscribe, &buf[..wire_len]);

        if !text_ok {
            assert!(
                res.is_err(),
                "S1a: empty filter, invalid UTF-8, or misplaced wildcard rejected"
            );
        } else if unsubscribe {
            let Ok((f, consumed)) = res else {
                assert!(false, "S1b: valid UNSUBSCRIBE filter accepted");
                return;
            };
            assert!(
                consumed == 2 + sym_len,
                "S1b: UNSUBSCRIBE consumes string only"
            );
            assert!(
                f.text.len() == sym_len
                    && (sym_len < 1 || f.text[0] == sym_raw[0])
                    && (sym_len < 2 || f.text[1] == sym_raw[1])
                    && (sym_len < 3 || f.text[2] == sym_raw[2]),
                "S1b: filter text bytes preserved"
            );
        } else {
            match spec_check_options(version, false, options) {
                Err(is_malformed) => {
                    let Err(err) = res else {
                        assert!(
                            false,
                            "S1c: invalid subscription options (reserved, QoS 3, RH 3) rejected"
                        );
                        return;
                    };
                    if is_malformed {
                        assert!(
                            err.kind() == ErrorKind::Malformed,
                            "S1d: reserved option bits rejected as Malformed (MQTT-3.8.3-5)"
                        );
                    } else {
                        assert!(
                            err.kind() == ErrorKind::Protocol,
                            "S1e: QoS 3 and Retain Handling 3 rejected as Protocol"
                        );
                    }
                }
                Ok((exp_qos, exp_bits)) => {
                    let Ok((f, consumed)) = res else {
                        assert!(false, "S1f: valid SUBSCRIBE filter+options accepted");
                        return;
                    };
                    assert!(
                        consumed == 3 + sym_len,
                        "S1f: SUBSCRIBE consumes string + 1 option byte"
                    );
                    assert!(
                        f.text.len() == sym_len
                            && (sym_len < 1 || f.text[0] == sym_raw[0])
                            && (sym_len < 2 || f.text[1] == sym_raw[1])
                            && (sym_len < 3 || f.text[2] == sym_raw[2]),
                        "S1f: filter text bytes preserved"
                    );
                    assert!(f.qos == exp_qos, "S1f: QoS matches bits 0..1");
                    assert!(
                        f.options.bits() == exp_bits,
                        "S1f: SubscriptionOptions bits match wire bits 2..5"
                    );
                }
            }
        }

        kani::cover!(
            is_v5 && !unsubscribe && text_ok && ((options >> 4) & 3) == 3 && (options & 0xc0) == 0,
            "S1-v5-retain-handling-3-rejected"
        );
        kani::cover!(
            is_v5 && !unsubscribe && text_ok && (options & 0xc0) != 0,
            "S1-v5-reserved-bits-malformed"
        );
        kani::cover!(
            is_v5 && unsubscribe && sym_len == 0,
            "S1-empty-filter-rejected"
        );
        kani::cover!(
            !is_v5 && !unsubscribe && text_ok && options == 2,
            "S1-v311-valid-qos2-accepted"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 2: `Filter::read` on `$share/` filters and all 256 option bytes
    // (valid `$share/g/a` + No Local forbidden by MQTT-3.8.3-4; malformed
    // `$share/` forbidden in V5 by MQTT-4.8.2-1/-2, allowed in V3.1.1).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_sub)]
    #[kani::unwind(12)]
    fn filter_read_shared_and_no_local_exact() {
        let is_v5: bool = kani::any();
        let version = if is_v5 { Version::V5 } else { Version::V311 };
        let options: u8 = kani::any();
        let case_id: u8 = kani::any();
        kani::assume(case_id <= 4);

        let check_shared = |wire: &[u8], text_len: usize, text_ok: bool, is_shared: bool| {
            let res = read_filter(version, false, wire);
            if !text_ok {
                assert!(res.is_err(), "S1g: malformed $share/ filter rejected");
            } else {
                match spec_check_options(version, is_shared, options) {
                    Err(is_malformed) => {
                        let Err(err) = res else {
                            assert!(
                                false,
                                "S1h: invalid options or $share with No Local (MQTT-3.8.3-4) rejected"
                            );
                            return;
                        };
                        if is_malformed {
                            assert!(
                                err.kind() == ErrorKind::Malformed,
                                "S1h: reserved option bits rejected as Malformed"
                            );
                        } else {
                            assert!(
                                err.kind() == ErrorKind::Protocol,
                                "S1h: $share + No Local / QoS 3 / RH 3 rejected as Protocol"
                            );
                        }
                    }
                    Ok((exp_qos, exp_bits)) => {
                        let Ok((f, consumed)) = res else {
                            assert!(false, "S1i: valid $share filter accepted");
                            return;
                        };
                        assert!(consumed == 3 + text_len, "S1i: consumed length exact");
                        assert!(f.qos == exp_qos, "S1i: qos preserved");
                        assert!(f.options.bits() == exp_bits, "S1i: options preserved");
                    }
                }
            }
        };

        match case_id {
            0 => {
                let w = [
                    0, 10, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'g', b'/', b'a', options,
                ];
                check_shared(&w, 10, true, true);
            }
            1 => {
                let w = [
                    0, 9, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'g', b'/', options,
                ];
                check_shared(&w, 9, !is_v5, false);
            }
            2 => {
                let w = [
                    0, 9, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'/', b'a', options,
                ];
                check_shared(&w, 9, !is_v5, false);
            }
            3 => {
                let w = [
                    0, 10, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'+', b'/', b'a', options,
                ];
                check_shared(&w, 10, !is_v5, false);
            }
            _ => {
                let w = [
                    0, 10, b'$', b's', b'h', b'a', b'r', b'e', b'/', b'#', b'/', b'a', options,
                ];
                check_shared(&w, 10, false, false);
            }
        }

        kani::cover!(
            is_v5 && case_id == 0 && (options & 4) != 0 && (options & 0xc0) == 0,
            "S1-v5-shared-no-local-rejected"
        );
        kani::cover!(
            is_v5
                && case_id == 0
                && (options & 0xc4) == 0
                && ((options >> 4) & 3) != 3
                && (options & 3) != 3,
            "S1-v5-shared-valid-accepted"
        );
        kani::cover!(
            !is_v5 && case_id == 3 && options <= 2,
            "S1-v311-share-plus-accepted"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 3: `valid_subscribe_with` packet-level rules — zero Packet ID,
    // empty filter list, invalid second filter rejected whole-packet, valid
    // 2-filter packet. V3.1.1 uses fully symbolic `packet_id`, `opt1`, `opt2`;
    // V5 uses static constant-byte packets so CBMC folds empty `properties()`.
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_3)]
    #[kani::unwind(4)]
    fn subscribe_empty_list_zero_id_and_invalid_filter_rejected() {
        let case_id: u8 = kani::any();
        kani::assume(case_id <= 4);

        // Storage >= 8 bytes so CBMC constant-folds byte 2 == 0 through slice indexing.
        static V5_EMPTY_STORAGE: [u8; 8] = [0, 7, 0, 0, 0, 0, 0, 0];
        static V5_SUB_ZERO_ID: [u8; 8] = [0, 0, 0, 0, 1, b'a', 0, 0];
        static V5_SUB_BAD_SECOND: [u8; 11] = [0, 7, 0, 0, 1, b'a', 0, 0, 1, b'b', 0x30];
        static V5_SUB_VALID: [u8; 11] = [0, 7, 0, 0, 1, b'a', 0x25, 0, 1, b'b', 0x02];

        match case_id {
            0 => {
                // V5 empty filter list rejected for both SUBSCRIBE and UNSUBSCRIBE.
                let unsub: bool = kani::any();
                let res = if unsub {
                    valid_subscribe_with(
                        Version::V5,
                        &V5_EMPTY_STORAGE[..3],
                        true,
                        test_bounds(),
                        |_| {},
                    )
                } else {
                    valid_subscribe_with(
                        Version::V5,
                        &V5_EMPTY_STORAGE[..3],
                        false,
                        test_bounds(),
                        |_| {},
                    )
                };
                assert!(
                    res.is_err(),
                    "S2a: subscribe acceptance matches MQTT §3.8 / §3.10"
                );
            }
            1 => {
                // V5 zero Packet ID rejected.
                let res = valid_subscribe_with(
                    Version::V5,
                    &V5_SUB_ZERO_ID[..7],
                    false,
                    test_bounds(),
                    |_| {},
                );
                assert!(
                    res.is_err(),
                    "S2a: subscribe acceptance matches MQTT §3.8 / §3.10"
                );
            }
            2 => {
                // V5 invalid second filter (Retain Handling 3 = 0x30) rejects whole packet.
                let res = valid_subscribe_with(
                    Version::V5,
                    &V5_SUB_BAD_SECOND,
                    false,
                    test_bounds(),
                    |_| {},
                );
                assert!(
                    res.is_err(),
                    "S2a: subscribe acceptance matches MQTT §3.8 / §3.10"
                );
            }
            3 => {
                // V5 valid 2-filter SUBSCRIBE preserves packet_id, count, and both filters.
                let mut seen = 0usize;
                let mut ok0 = false;
                let mut ok1 = false;
                let res =
                    valid_subscribe_with(Version::V5, &V5_SUB_VALID, false, test_bounds(), |f| {
                        if seen == 0 {
                            ok0 = f.text.len() == 1 && f.text[0] == b'a';
                        } else if seen == 1 {
                            ok1 = f.text.len() == 1 && f.text[0] == b'b';
                        }
                        seen += 1;
                    });
                let Ok((reqs, unit_len)) = res else {
                    assert!(false, "S2a: subscribe acceptance matches MQTT §3.8 / §3.10");
                    return;
                };
                assert!(
                    reqs.packet_id.get() == 7
                        && !reqs.unsubscribe
                        && reqs.filters == 2
                        && unit_len == 2
                        && seen == 2
                        && ok0
                        && ok1,
                    "S2b: V5 2-filter SUBSCRIBE fields preserved"
                );
            }
            _ => {
                // V3.1.1 symbolic packet_id (incl. 0), empty list, and 2-filter options.
                let packet_id: u16 = kani::any();
                let [id_hi, id_lo] = packet_id.to_be_bytes();
                let empty: bool = kani::any();
                if empty {
                    let unsub: bool = kani::any();
                    let pkt = [id_hi, id_lo];
                    let res =
                        valid_subscribe_with(Version::V311, &pkt, unsub, test_bounds(), |_| {});
                    assert!(
                        res.is_err(),
                        "S2a: subscribe acceptance matches MQTT §3.8 / §3.10"
                    );
                } else {
                    let opt1: u8 = kani::any();
                    let opt2: u8 = kani::any();
                    let pkt = [id_hi, id_lo, 0, 1, b'a', opt1, 0, 1, b'b', opt2];
                    let expect_ok = packet_id != 0
                        && spec_check_options(Version::V311, false, opt1).is_ok()
                        && spec_check_options(Version::V311, false, opt2).is_ok();
                    let res =
                        valid_subscribe_with(Version::V311, &pkt, false, test_bounds(), |_| {});
                    assert!(
                        res.is_ok() == expect_ok,
                        "S2a: subscribe acceptance matches MQTT §3.8 / §3.10"
                    );
                    if let Ok((reqs, unit_len)) = res {
                        assert!(
                            reqs.packet_id.get() == packet_id && reqs.filters == 2 && unit_len == 2,
                            "S2b: V3.1.1 2-filter SUBSCRIBE fields preserved"
                        );
                    }
                }
            }
        }

        kani::cover!(case_id == 0, "S2-v5-empty-sub-rejected");
        kani::cover!(case_id == 1, "S2-v5-zero-packet-id-rejected");
        kani::cover!(case_id == 2, "S2-second-filter-rh3-rejected");
        kani::cover!(case_id == 3, "S2-valid-v5-sub-accepted");
    }

    // -------------------------------------------------------------------------
    // Harness 4a: `FilterRequests::next_unit_with` & `answer_len` on a 9-filter
    // (> `MAX_FILTERS = 8`) MQTT 5.0 SUBSCRIBE. Proves split 8 + 1, exact order
    // `"0".."8"` with none lost and none twice, QoS preservation, `is_read`,
    // and `answer_len() == encode_filter_ack.len()`.
    // -------------------------------------------------------------------------
    #[inline(always)]
    fn check_nine_filters(version: Version, unsubscribe: bool, body: &[u8]) {
        let bounds = Bounds {
            max_filters: 9,
            max_topic: 1,
            ..test_bounds()
        };

        let Ok((mut reqs, unit_preview_len)) =
            valid_subscribe_with(version, body, unsubscribe, bounds, |_| {})
        else {
            assert!(false, "S3a: 9-filter SUBSCRIBE/UNSUBSCRIBE valid");
            return;
        };
        assert!(
            unit_preview_len < reqs.filters,
            "S3a: 9-filter packet (> MAX_FILTERS=8) takes Packet::Requests path"
        );
        assert!(reqs.filters == 9, "S3a: filter count is 9");

        let mut emitted_pos = 0usize;
        let mut on_item = |item: Result<mqttiumd_wire::codec::Filter<'_>, u8>| match item {
            Ok(f) => {
                assert!(emitted_pos < 9, "S3d: no filter emitted twice");
                assert!(
                    f.text.len() == 1 && f.text[0] == b'0' + emitted_pos as u8,
                    "S3d: filters arrive in exact order, none lost and none twice"
                );
                if !unsubscribe {
                    assert!(
                        f.qos.to_wire() == (emitted_pos as u8) % 3,
                        "S3d: filter QoS preserved"
                    );
                }
                emitted_pos += 1;
            }
            Err(_) => assert!(false, "S3c: all 9 filters storable within budget"),
        };
        let Ok(c1) = reqs.next_unit_with(body, &mut on_item) else {
            assert!(false, "S3b: next_unit_with cannot fail on validated body");
            return;
        };
        assert!(
            c1 == MAX_FILTERS && c1 <= MAX_FILTERS,
            "S3b: chunk never exceeds MAX_FILTERS"
        );
        let Ok(c2) = reqs.next_unit_with(body, &mut on_item) else {
            assert!(false, "S3b: next_unit_with cannot fail on validated body");
            return;
        };
        assert!(
            c2 == 1 && c2 <= MAX_FILTERS,
            "S3e: second chunk has 1 filter"
        );
        let Ok(c3) = reqs.next_unit_with(body, &mut on_item) else {
            assert!(false, "S3b: next_unit_with cannot fail on validated body");
            return;
        };
        assert!(c3 == 0, "S3e: terminates after second chunk");
        assert!(reqs.is_read(body), "S3e: body fully consumed");
        assert!(emitted_pos == 9, "S3e: all 9 filters accounted for");
        // Independent MQTT §3.9 / §3.11 wire length for 9 filters (Remaining Length < 128):
        // fixed header (1) + varint len (1) + packet_id (2) + [v5 props len (1)] + [codes (9)].
        let exp_remaining = match version {
            Version::V5 => 2 + 1 + 9,
            Version::V311 if unsubscribe => 2,
            Version::V311 => 2 + 9,
        };
        assert!(
            reqs.answer_len() == 1 + 1 + exp_remaining,
            "S3f: FilterRequests::answer_len matches MQTT wire length"
        );
    }

    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_3)]
    #[kani::stub(mqttiumd_wire::codec::filter, model_codec_filter_literal1)]
    #[kani::unwind(10)]
    fn filter_requests_long_subscribe_chunking_exact() {
        static BODY_V5_SUB: [u8; 39] = [
            0, 7, 0, 0, 1, b'0', 0, 0, 1, b'1', 1, 0, 1, b'2', 2, 0, 1, b'3', 0, 0, 1, b'4', 1, 0,
            1, b'5', 2, 0, 1, b'6', 0, 0, 1, b'7', 1, 0, 1, b'8', 2,
        ];
        check_nine_filters(Version::V5, false, &BODY_V5_SUB);
        kani::cover!(true, "S3-9-sub-v5-split-8-and-1");
    }

    // -------------------------------------------------------------------------
    // Harness 4b: `FilterRequests::next_unit_with` & `answer_len` on a 9-filter
    // (> `MAX_FILTERS = 8`) MQTT 3.1.1 UNSUBSCRIBE (split 8 + 1, `answer_len`
    // == 4 with no payload codes).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_3)]
    #[kani::stub(mqttiumd_wire::codec::filter, model_codec_filter_literal1)]
    #[kani::unwind(10)]
    fn filter_requests_long_unsubscribe_chunking_exact() {
        static BODY_V311_UNSUB: [u8; 29] = [
            0, 7, 0, 1, b'0', 0, 1, b'1', 0, 1, b'2', 0, 1, b'3', 0, 1, b'4', 0, 1, b'5', 0, 1,
            b'6', 0, 1, b'7', 0, 1, b'8',
        ];
        check_nine_filters(Version::V311, true, &BODY_V311_UNSUB);
        kani::cover!(true, "S3-9-unsub-v311-split-8-and-1");
    }

    // -------------------------------------------------------------------------
    // Harness 5: `FilterRequests::next_unit_with` with interleaved leading /
    // middle-break / trailing unstorable filters (V5 `max_topic=1`, `0x97`) and
    // `to_core` budget exhaustion break-without-advance (V3.1.1 `to_core=1`,
    // `0x80`).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_3)]
    #[kani::unwind(5)]
    fn filter_requests_interleaved_unstorable_exact() {
        let is_v5: bool = kani::any();

        // V5: ["aa" (unstorable > max_topic=1), "b" (storable), "cc" (unstorable -> break!)].
        static BODY_V5: [u8; 17] = [
            0, 9, 0, // packet_id = 9, empty props
            0, 2, b'a', b'a', 0, // [0] leading unstorable (0x97)
            0, 1, b'b', 1, // [1] storable core filter
            0, 2, b'c', b'c', 2, // [2] triggers break-without-advance, then trailing 0x97
        ];
        // V3.1.1: ["b" (storable), "c" (over to_core=1 -> break!), "d" (over to_core=1)].
        static BODY_V311: [u8; 14] = [
            0, 9, // packet_id = 9
            0, 1, b'b', 1, // [0] storable core filter
            0, 1, b'c',
            2, // [1] triggers break-without-advance when to_core hits 0, then 0x80
            0, 1, b'd', 0, // [2] trailing unstorable (0x80)
        ];

        let bounds = Bounds {
            max_topic: 1,
            max_filters: 1,
            ..test_bounds()
        };

        if is_v5 {
            let Ok((mut reqs, unit_preview_len)) =
                valid_subscribe_with(Version::V5, &BODY_V5, false, bounds, |_| {})
            else {
                assert!(false, "S3g: interleaved V5 SUBSCRIBE valid");
                return;
            };
            assert!(
                unit_preview_len < reqs.filters && reqs.filters == 3,
                "S3g: 3-filter interleaved V5 SUBSCRIBE takes Requests path"
            );
            let mut pos = 0usize;
            let mut steps = 0usize;
            while steps < 3 {
                steps += 1;
                let Ok(count) = reqs.next_unit_with(&BODY_V5, |item| match item {
                    Ok(f) => {
                        assert!(
                            pos == 1 && f.text.len() == 1 && f.text[0] == b'b',
                            "S3i: V5 filter [1] in order"
                        );
                        pos += 1;
                    }
                    Err(code) => {
                        assert!(code == 0x97, "S3h: V5 unstorable code is 0x97");
                        assert!(pos == 0 || pos == 2, "S3h: V5 unstorable at exact position");
                        pos += 1;
                    }
                }) else {
                    assert!(false, "S3g: next_unit_with ok");
                    return;
                };
                if count == 0 {
                    break;
                }
            }
            assert!(reqs.is_read(&BODY_V5) && pos == 3, "S3j: all 3 V5 ordered");
        } else {
            let Ok((mut reqs, unit_preview_len)) =
                valid_subscribe_with(Version::V311, &BODY_V311, false, bounds, |_| {})
            else {
                assert!(false, "S3g: V3.1.1 budget SUBSCRIBE valid");
                return;
            };
            assert!(
                unit_preview_len < reqs.filters && reqs.filters == 3,
                "S3g: 3-filter V3.1.1 SUBSCRIBE takes Requests path"
            );
            let mut pos = 0usize;
            let mut steps = 0usize;
            while steps < 3 {
                steps += 1;
                let Ok(count) = reqs.next_unit_with(&BODY_V311, |item| match item {
                    Ok(f) => {
                        assert!(
                            pos == 0 && f.text.len() == 1 && f.text[0] == b'b',
                            "S3i: V3.1.1 filter [0] in order within to_core=1"
                        );
                        pos += 1;
                    }
                    Err(code) => {
                        assert!(code == 0x80, "S3h: V3.1.1 unstorable code is 0x80");
                        assert!(
                            pos == 1 || pos == 2,
                            "S3h: V3.1.1 unstorable at exact position"
                        );
                        pos += 1;
                    }
                }) else {
                    assert!(false, "S3g: next_unit_with ok");
                    return;
                };
                if count == 0 {
                    break;
                }
            }
            assert!(
                reqs.is_read(&BODY_V311) && pos == 3,
                "S3j: all 3 V3.1.1 ordered"
            );
        }

        kani::cover!(is_v5, "S3-interleaved-v5-break-and-trailing");
        kani::cover!(!is_v5, "S3-interleaved-v311-to-core-exhausted");
    }

    // -------------------------------------------------------------------------
    // Harness 6: End-to-end `FilterRequests::next_request` packaging into
    // `InboundPacket` (including `SharedBytes`, `FilterList`, and bridge
    // options `BRIDGE_OPTIONS`).
    // -------------------------------------------------------------------------
    #[inline(always)]
    fn check_packaging(version: Version, body: &[u8], bridge: bool) {
        let bounds = Bounds {
            max_topic: 1,
            max_filters: 8,
            bridge,
            ..test_bounds()
        };

        let Ok((mut reqs, unit_preview_len)) =
            valid_subscribe_with(version, body, false, bounds, |_| {})
        else {
            assert!(false, "S4a: valid 2-filter SUBSCRIBE");
            return;
        };
        assert!(
            unit_preview_len < reqs.filters,
            "S4a: must take Packet::Requests path"
        );

        let mut codes = Vec::with_capacity(2);
        let Ok(Some(p1)) = reqs.next_request(body, &mut codes) else {
            assert!(false, "S4b: chunk 1 present");
            return;
        };
        let exp_unstorable = if version == Version::V5 { 0x97 } else { 0x80 };
        assert!(
            codes.len() == 1 && codes[0] == exp_unstorable,
            "S4b: leading unstorable code pushed before chunk 1"
        );
        let exp_opts = if bridge {
            SubscriptionOptions::from_bits(4 | 8).unwrap()
        } else {
            SubscriptionOptions::DEFAULT
        };
        match &p1 {
            InboundPacket::Subscribe {
                packet_id, filters, ..
            } => {
                assert!(packet_id.get() == 42, "S4b: chunk 1 packet_id");
                let s = filters.as_slice();
                assert!(s.len() == 1, "S4b: chunk 1 len");
                let fb = s[0].filter.as_slice();
                assert!(fb.len() == 1 && fb[0] == b'a', "S4b: chunk 1 filter");
                assert!(s[0].qos == Qos::AtLeastOnce, "S4b: chunk 1 qos");
                assert!(
                    s[0].options == exp_opts,
                    "S4b: chunk 1 options (incl. bridge)"
                );
            }
            _ => assert!(false, "S4b: expected InboundPacket::Subscribe"),
        }
        core::mem::forget(p1);
        codes.push(1);

        let Ok(p2) = reqs.next_request(body, &mut codes) else {
            assert!(false, "S4c: end ok");
            return;
        };
        assert!(p2.is_none() && reqs.is_read(body), "S4c: finished cleanly");
        core::mem::forget(p2);
        assert!(codes.len() == 2, "S4c: 2 codes total");
    }

    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::utf8, model_codec_utf8_3)]
    #[kani::unwind(5)]
    fn filter_requests_next_request_packaging_exact() {
        let is_v5: bool = kani::any();
        let bridge: bool = kani::any();

        // 2-filter SUBSCRIBE: "bb"(unstorable > max_topic=1), "a"(QoS 1, storable).
        // `next_request` pushes the unstorable code (`0x97`/`0x80`), packages ["a"]
        // with `SharedBytes`/`FilterList`/`BRIDGE_OPTIONS`, and then returns None.
        static BODY_V311: [u8; 11] = [
            0, 42, // packet_id = 42
            0, 2, b'b', b'b', 0, // unstorable
            0, 1, b'a', 1, // storable
        ];
        static BODY_V5: [u8; 12] = [
            0, 42, 0, // packet_id = 42, empty props
            0, 2, b'b', b'b', 0, // unstorable
            0, 1, b'a', 1, // storable
        ];
        if !is_v5 {
            check_packaging(Version::V311, &BODY_V311, bridge);
        } else {
            check_packaging(Version::V5, &BODY_V5, bridge);
        }

        kani::cover!(is_v5 && bridge, "S4-v5-bridge-packaged");
        kani::cover!(!is_v5 && !bridge, "S4-v311-plain-packaged");
    }
}
