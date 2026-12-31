//! Kani proofs of `mqttiumd-wire` (compiled without the `mutants` feature):
//!
//! 0. RFC 3629 UTF-8 model equivalence against `core::str::from_utf8` on all
//!    0..=4-byte sequences (`utf8_model_matches_std_str_from_utf8`), justifying
//!    `#[kani::stub(core::str::from_utf8, model_from_utf8)]` (which asserts
//!    `bytes.len() <= 4` at every call site in the bounded harnesses below).
//! 1. Fixed-header & Remaining Length framing soundness (`codec::header`,
//!    `codec::wire_size`).
//! 2. PUBLISH validation and `decode_frame` error-preserves-frame (`codec::utf8`,
//!    `codec::topic`, `codec::well_formed`, `codec::decode_frame`) for MQTT 3.1.1
//!    and MQTT 5.0.
//! 3. WebSocket frame reader totality, RFC 6455 / MQTT-6.0.0 rejection,
//!    chunk-invariance across splits, Close status & UTF-8 reason validation,
//!    16-bit and 64-bit extended length canonicality, and `unmask`/`come_again`
//!    exactness (`ws::frame::Reader`).

#[cfg(kani)]
mod harnesses {
    use mqttiumd_wire::FrameBytes;
    use mqttiumd_wire::codec::{
        Bounds, ErrorKind, Version, decode_frame, header, topic, utf8, well_formed, wire_size,
    };
    use mqttiumd_wire::topic_aliases::TopicAliases;
    use mqttiumd_wire::ws::frame::{Event, Fault, Reader};

    // -------------------------------------------------------------------------
    // UTF-8 model for `#[kani::stub(core::str::from_utf8, model_from_utf8)]`
    // -------------------------------------------------------------------------

    /// Pure RFC 3629 UTF-8 codepoint decoder used only in the proof crate as a
    /// stub for `core::str::from_utf8` (avoiding CBMC's cubic unrolling of
    /// stdlib's SWAR `run_utf8_validation`). Property 0 proves equivalence with
    /// `core::str::from_utf8` on all 0..=4-byte sequences.
    fn decode_utf8_char(bytes: &[u8], i: usize) -> Option<(u32, usize)> {
        let b0 = *bytes.get(i)?;
        if b0 < 0x80 {
            return Some((u32::from(b0), 1));
        }
        if (0xC2..=0xDF).contains(&b0) {
            let b1 = *bytes.get(i + 1)?;
            if (b1 & 0xC0) != 0x80 {
                return None;
            }
            return Some((((u32::from(b0 & 0x1F)) << 6) | u32::from(b1 & 0x3F), 2));
        }
        if (0xE0..=0xEF).contains(&b0) {
            let b1 = *bytes.get(i + 1)?;
            let b2 = *bytes.get(i + 2)?;
            if (b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 {
                return None;
            }
            let cp = ((u32::from(b0 & 0x0F)) << 12)
                | ((u32::from(b1 & 0x3F)) << 6)
                | u32::from(b2 & 0x3F);
            if cp < 0x800 || (0xD800..=0xDFFF).contains(&cp) {
                return None;
            }
            return Some((cp, 3));
        }
        if (0xF0..=0xF4).contains(&b0) {
            let b1 = *bytes.get(i + 1)?;
            let b2 = *bytes.get(i + 2)?;
            let b3 = *bytes.get(i + 3)?;
            if (b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80 {
                return None;
            }
            let cp = ((u32::from(b0 & 0x07)) << 18)
                | ((u32::from(b1 & 0x3F)) << 12)
                | ((u32::from(b2 & 0x3F)) << 6)
                | u32::from(b3 & 0x3F);
            if !(0x1_0000..=0x10_FFFF).contains(&cp) {
                return None;
            }
            return Some((cp, 4));
        }
        None
    }

    /// Validates a 0..=4-byte slice against RFC 3629 UTF-8 by copying into a
    /// 4-byte stack array (preventing symbolic indexing into larger caller
    /// buffers such as WebSocket's 127-byte `Control`) with no loop.
    fn model_utf8_valid_4(bytes: &[u8]) -> bool {
        let len = bytes.len();
        if len == 0 {
            return true;
        }
        let b0 = bytes[0];
        let b1 = if len > 1 { bytes[1] } else { 0 };
        let b2 = if len > 2 { bytes[2] } else { 0 };
        let b3 = if len > 3 { bytes[3] } else { 0 };
        let buf = [b0, b1, b2, b3];
        let slice = &buf[..len];
        let mut i = 0;
        if i < len {
            let Some((_, w)) = decode_utf8_char(slice, i) else {
                return false;
            };
            i += w;
        }
        if i < len {
            let Some((_, w)) = decode_utf8_char(slice, i) else {
                return false;
            };
            i += w;
        }
        if i < len {
            let Some((_, w)) = decode_utf8_char(slice, i) else {
                return false;
            };
            i += w;
        }
        if i < len {
            let Some((_, w)) = decode_utf8_char(slice, i) else {
                return false;
            };
            i += w;
        }
        i == len
    }

    #[allow(dead_code, invalid_from_utf8)]
    const MODEL_UTF8_ERROR: core::str::Utf8Error = match core::str::from_utf8(&[0xFF]) {
        Err(err) => err,
        Ok(_) => unreachable!(),
    };

    #[allow(dead_code)]
    fn model_from_utf8(bytes: &[u8]) -> Result<&str, core::str::Utf8Error> {
        assert!(
            bytes.len() <= 4,
            "W0b: stubbed core::str::from_utf8 only sees 0..=4-byte slices in this proof"
        );
        let expected = model_utf8_valid_4(bytes);
        let res = match bytes.utf8_chunks().next() {
            None => Ok(""),
            Some(chunk) if chunk.invalid().is_empty() && chunk.valid().len() == bytes.len() => {
                Ok(chunk.valid())
            }
            Some(_) => Err(MODEL_UTF8_ERROR),
        };
        assert!(
            res.is_ok() == expected,
            "W0c: safe utf8_chunks agrees with RFC 3629 UTF-8 model"
        );
        res
    }

    /// Zero-loop stub for harnesses where `core::str::from_utf8` is only
    /// reachable with an empty slice; asserts emptiness so Kani proves
    /// non-empty inputs cannot reach it.
    #[allow(dead_code)]
    fn model_from_utf8_empty(bytes: &[u8]) -> Result<&str, core::str::Utf8Error> {
        assert!(
            bytes.is_empty(),
            "W3-empty-utf8: core::str::from_utf8 is only reached with empty slice here"
        );
        Ok("")
    }

    // -------------------------------------------------------------------------
    // Property 0: UTF-8 model equivalence with `core::str::from_utf8`
    // -------------------------------------------------------------------------

    // Exhaustive over every 0..=4-byte sequence (all 1-, 2-, 3-, and 4-byte
    // UTF-8 encodings, overlong forms, surrogates, and >U+10FFFF).
    #[kani::proof]
    #[kani::unwind(7)]
    fn utf8_model_matches_std_str_from_utf8() {
        let raw: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let bytes = &raw[..len];

        let std_ok = core::str::from_utf8(bytes).is_ok();
        let model_ok = model_utf8_valid_4(bytes);
        assert!(
            model_ok == std_ok,
            "W0a: UTF-8 model agrees with core::str::from_utf8 on all 0..=4-byte sequences"
        );
        kani::cover!(!std_ok, "W0-invalid-utf8");
        kani::cover!(std_ok && len == 2 && raw[0] >= 0xC2, "W0-valid-2byte");
        kani::cover!(std_ok && len == 3 && raw[0] >= 0xE0, "W0-valid-3byte");
        kani::cover!(std_ok && len == 4 && raw[0] >= 0xF0, "W0-valid-4byte");
    }

    // -------------------------------------------------------------------------
    // Property 1: Fixed-header & Remaining Length framing soundness
    // -------------------------------------------------------------------------

    fn expected_valid_flags(first: u8) -> bool {
        let ptype = first >> 4;
        let low = first & 0x0f;
        match ptype {
            0 => false,
            3 => {
                let qos = (first >> 1) & 3;
                let dup = (first & 8) != 0;
                qos != 3 && !(qos == 0 && dup)
            }
            6 | 8 | 10 => low == 2,
            1..=15 => low == 0,
            _ => false,
        }
    }

    fn expected_varint(slice: &[u8]) -> Option<Result<(usize, usize), ()>> {
        let mut rem = 0usize;
        for i in 0..4 {
            let Some(&b) = slice.get(i) else {
                return None;
            };
            rem += usize::from(b & 0x7f) << (i * 7);
            if b & 0x80 == 0 {
                if i > 0 && b == 0 {
                    return Some(Err(()));
                }
                return Some(Ok((rem, i + 1)));
            }
        }
        Some(Err(()))
    }

    fn expected_wire_size(remaining: usize) -> usize {
        let var_len = if remaining < 128 {
            1
        } else if remaining < 16_384 {
            2
        } else if remaining < 2_097_152 {
            3
        } else {
            4
        };
        remaining + 1 + var_len
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn header_framing_is_total_canonical_prefix_stable_and_matches_wire_size() {
        let buf: [u8; 5] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 5);
        let max_packet: usize = kani::any();

        let slice = &buf[..len];
        let res = header(slice, max_packet);

        if len == 0 {
            assert!(
                matches!(res, Ok(None)),
                "W1a: empty buffer always returns Ok(None)"
            );
            kani::cover!(true, "W1-empty");
            return;
        }

        if !expected_valid_flags(buf[0]) {
            assert!(
                matches!(res, Err(e) if e.kind == ErrorKind::Malformed),
                "W1b: invalid fixed-header flags are rejected as Malformed"
            );
            kani::cover!(buf[0] >> 4 == 0, "W1-type-zero");
            kani::cover!(
                buf[0] >> 4 == 3 && ((buf[0] >> 1) & 3) == 3,
                "W1-publish-qos3"
            );
            kani::cover!(
                buf[0] >> 4 == 3 && ((buf[0] >> 1) & 3) == 0 && (buf[0] & 8) != 0,
                "W1-publish-dup-qos0"
            );
            kani::cover!(
                matches!(buf[0] >> 4, 6 | 8 | 10) && (buf[0] & 0x0f) != 2,
                "W1-reserved-2-flags"
            );
            kani::cover!(
                matches!(buf[0] >> 4, 1 | 2 | 4 | 5 | 7 | 9 | 11..=15) && (buf[0] & 0x0f) != 0,
                "W1-reserved-0-flags"
            );
            return;
        }

        match expected_varint(&slice[1..]) {
            None => {
                assert!(
                    matches!(res, Ok(None)),
                    "W1c: incomplete remaining length returns Ok(None)"
                );
                kani::cover!(len == 1, "W1-incomplete-1");
                kani::cover!(len == 4, "W1-incomplete-4");
            }
            Some(Err(())) => {
                assert!(
                    matches!(res, Err(e) if e.kind == ErrorKind::Malformed),
                    "W1d: non-canonical or overlong remaining length is rejected as Malformed"
                );
                kani::cover!(
                    len >= 3 && (buf[1] & 0x80) != 0 && buf[2] == 0,
                    "W1-noncanonical-varint"
                );
                kani::cover!(
                    len == 5
                        && (buf[1] & 0x80) != 0
                        && (buf[2] & 0x80) != 0
                        && (buf[3] & 0x80) != 0
                        && (buf[4] & 0x80) != 0,
                    "W1-varint-too-long"
                );
            }
            Some(Ok((expected_rem, expected_var_len))) => {
                let expected_enc = expected_var_len + 1;
                let expected_total = expected_rem + expected_enc;
                assert!(
                    expected_rem <= 268_435_455,
                    "W1e: canonical remaining length stays within MQTT 256 MiB ceiling"
                );
                assert!(
                    wire_size(expected_rem) == expected_total
                        && expected_wire_size(expected_rem) == expected_total,
                    "W1f: wire_size matches decoded remaining + encoded header length"
                );
                let over: usize = kani::any();
                kani::assume(over > 268_435_455);
                assert!(
                    wire_size(over) >= over,
                    "W1f: wire_size does not overflow and is never less than remaining above 268_435_455"
                );
                if expected_total > max_packet {
                    assert!(
                        matches!(res, Err(e) if e.kind == ErrorKind::Oversized),
                        "W1g: packet exceeding max_packet is rejected as Oversized"
                    );
                    kani::cover!(true, "W1-oversized");
                } else {
                    let Ok(Some(h)) = res else {
                        panic!("W1h: valid bounded header must succeed with Ok(Some)");
                    };
                    assert!(
                        h.first == buf[0]
                            && h.remaining == expected_rem
                            && h.encoded_len == expected_enc
                            && h.encoded_len <= len
                            && h.remaining + h.encoded_len <= max_packet,
                        "W1i: decoded header fields match canonical value and bounds"
                    );
                    let cut: usize = kani::any();
                    kani::assume(cut < h.encoded_len);
                    assert!(
                        matches!(header(&buf[..cut], max_packet), Ok(None)),
                        "W1j: every strict prefix of a complete header returns Ok(None)"
                    );
                    let mut altered = buf;
                    let tail_idx: usize = kani::any();
                    if tail_idx < 5 && tail_idx >= h.encoded_len {
                        altered[tail_idx] = kani::any();
                    }
                    assert!(
                        header(&altered[..len], max_packet) == Ok(Some(h)),
                        "W1k: bytes beyond encoded_len never alter a complete header"
                    );
                    kani::cover!(h.encoded_len == 2, "W1-len-2");
                    kani::cover!(h.encoded_len == 3, "W1-len-3");
                    kani::cover!(h.encoded_len == 4, "W1-len-4");
                    kani::cover!(h.encoded_len == 5, "W1-len-5");
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Property 2: PUBLISH decoding, `well_formed`, and `decode_frame`
    // -------------------------------------------------------------------------

    fn valid_mqtt_utf8_4(bytes: &[u8]) -> bool {
        let len = bytes.len();
        if len > 4 {
            return false;
        }
        let b0 = if len > 0 { bytes[0] } else { 0 };
        let b1 = if len > 1 { bytes[1] } else { 0 };
        let b2 = if len > 2 { bytes[2] } else { 0 };
        let b3 = if len > 3 { bytes[3] } else { 0 };
        let buf = [b0, b1, b2, b3];
        let slice = &buf[..len];
        let mut i = 0;
        let check_one = |pos: &mut usize| -> bool {
            if *pos == len {
                return true;
            }
            let Some((cp, width)) = decode_utf8_char(slice, *pos) else {
                return false;
            };
            if cp <= 0x1f
                || (0x7f..=0x9f).contains(&cp)
                || (0xfdd0..=0xfdef).contains(&cp)
                || (cp & 0xfffe) == 0xfffe
            {
                return false;
            }
            *pos += width;
            true
        };
        check_one(&mut i) && check_one(&mut i) && check_one(&mut i) && check_one(&mut i) && i == len
    }

    fn any_publish_bounds(max_body: usize) -> Bounds {
        let max_packet: usize = kani::any();
        let max_topic: usize = kani::any();
        let max_payload: usize = kani::any();
        kani::assume(max_packet <= max_body + 4);
        kani::assume(max_topic <= max_body);
        kani::assume(max_payload <= max_body);
        Bounds {
            max_packet,
            max_topic,
            max_payload,
            max_client_id: 16,
            max_filters: 4,
            bridge: false,
        }
    }

    fn bytes_eq_raw_unrolled(slice: &[u8], raw: &[u8], len: usize) -> bool {
        if slice.len() != len {
            return false;
        }
        (len < 1 || slice[0] == raw[0])
            && (len < 2 || slice[1] == raw[1])
            && (len < 3 || slice[2] == raw[2])
            && (len < 4 || slice[3] == raw[3])
            && (len < 5 || slice[4] == raw[4])
            && (len < 6 || slice[5] == raw[5])
            && (len < 7 || slice[6] == raw[6])
            && (len < 8 || slice[7] == raw[7])
            && (len < 9 || slice[8] == raw[8])
    }

    // Property 2a: PUBLISH Topic Name rules (`codec::topic`) over every
    // 0..=4-byte slice: rejects empty topics and `+`/`#` wildcards, and
    // counts `/` separators exactly.
    #[kani::proof]
    #[kani::unwind(6)]
    fn publish_topic_rules_reject_empty_wildcards_and_count_separators() {
        let raw: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let bytes = &raw[..len];

        let has_wildcard = (len >= 1 && matches!(raw[0], b'+' | b'#'))
            || (len >= 2 && matches!(raw[1], b'+' | b'#'))
            || (len >= 3 && matches!(raw[2], b'+' | b'#'))
            || (len >= 4 && matches!(raw[3], b'+' | b'#'));
        let expected_seps = usize::from(len >= 1 && raw[0] == b'/')
            + usize::from(len >= 2 && raw[1] == b'/')
            + usize::from(len >= 3 && raw[2] == b'/')
            + usize::from(len >= 4 && raw[3] == b'/');

        let res = topic(bytes);
        if len == 0 || has_wildcard {
            assert!(
                matches!(res, Err(e) if e.kind == ErrorKind::Protocol && e.reason == 0x90),
                "W2f: codec::topic rejects empty topics and '+'/'#' wildcards with reason 0x90"
            );
            kani::cover!(len == 0, "W2-empty-topic-rejected");
            kani::cover!(len > 0 && has_wildcard, "W2-wildcard-rejected");
        } else {
            assert!(
                res == Ok(expected_seps),
                "W2f: codec::topic accepts wildcard-free non-empty topics and counts '/' separators"
            );
            kani::cover!(expected_seps == 0, "W2-topic-no-sep");
            kani::cover!(expected_seps >= 2, "W2-topic-multi-sep");
        }
    }

    // Property 2b: MQTT 1.5.4 UTF-8 string validation (`codec::utf8`) over
    // every 0..=3-byte slice and every 4-byte non-ASCII-leading slice
    // (`raw[0] >= 0xF0`): rejects invalid UTF-8, NUL, C0/C1 controls,
    // U+FDD0..=U+FDEF, and `*FFFE`/`*FFFF` noncharacters (including 4-byte
    // astral noncharacters), while preserving BOM (U+FEFF).
    #[kani::proof]
    #[kani::unwind(5)]
    #[kani::stub(core::str::from_utf8, model_from_utf8)]
    fn publish_utf8_rules_reject_invalid_controls_and_nonchars() {
        let raw: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 3 || (len == 4 && raw[0] >= 0xF0));
        let bytes = &raw[..len];

        let res = utf8(bytes);
        let expected_ok = valid_mqtt_utf8_4(bytes);
        assert!(
            res.is_ok() == expected_ok,
            "W2g: codec::utf8 accepts iff valid UTF-8 free of NUL, C0/C1 controls, and noncharacters"
        );
        if !model_utf8_valid_4(bytes) {
            assert!(
                matches!(
                    res,
                    Err(e)
                        if e.kind == ErrorKind::Malformed
                            && matches!(
                                e.code.as_bytes(),
                                [b'I', b'n', b'v', b'a', b'l', b'i', b'd', b'U', b't', b'f', b'8']
                            )
                ),
                "W2g: invalid UTF-8 is rejected as Malformed(InvalidUtf8)"
            );
        } else if !expected_ok {
            assert!(
                matches!(
                    res,
                    Err(e)
                        if e.kind == ErrorKind::Malformed
                            && matches!(
                                e.code.as_bytes(),
                                [
                                    b'D', b'i', b's', b'a', b'l', b'l', b'o', b'w', b'e', b'd',
                                    b'U', b't', b'f', b'8'
                                ]
                            )
                ),
                "W2g: disallowed MQTT 1.5.4 codepoints are rejected as Malformed(DisallowedUtf8)"
            );
        }

        let is_invalid_utf8 = matches!(
            res,
            Err(e) if matches!(
                e.code.as_bytes(),
                [b'I', b'n', b'v', b'a', b'l', b'i', b'd', b'U', b't', b'f', b'8']
            )
        );
        let is_disallowed_utf8 = matches!(
            res,
            Err(e) if matches!(
                e.code.as_bytes(),
                [
                    b'D', b'i', b's', b'a', b'l', b'l', b'o', b'w', b'e', b'd',
                    b'U', b't', b'f', b'8'
                ]
            )
        );
        kani::cover!(
            res.is_ok() && len == 3 && raw[0] == 0xEF && raw[1] == 0xBB && raw[2] == 0xBF,
            "W2-bom-preserved"
        );
        kani::cover!(res.is_ok() && len == 4, "W2-valid-4byte-char");
        kani::cover!(is_invalid_utf8, "W2-invalid-utf8-rejected");
        kani::cover!(is_disallowed_utf8 && len == 1, "W2-c0-control-rejected");
        kani::cover!(is_disallowed_utf8 && len == 2, "W2-c1-control-rejected");
        kani::cover!(is_disallowed_utf8 && len == 3, "W2-bmp-nonchar-rejected");
        kani::cover!(is_disallowed_utf8 && len == 4, "W2-astral-nonchar-rejected");
    }

    // Property 2c: `decode_for`, `well_formed`, and `decode_frame` reject
    // QoS 3 (0x36) and DUP-at-QoS-0 (0x38), and `decode_frame` leaves
    // `FrameBytes::Heap` byte-identical on both, for both V311 and V5.
    #[kani::proof]
    #[kani::unwind(4)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn publish_invalid_flags_rejected_and_preserve_frame() {
        let raw: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let body = &raw[..len];
        let bounds = any_publish_bounds(4);
        let version = if kani::any::<bool>() {
            Version::V5
        } else {
            Version::V311
        };

        let mut vec1 = Vec::from(raw);
        vec1.truncate(len);
        let mut frame1 = FrameBytes::from(vec1);
        let mut aliases = TopicAliases::new(kani::any());
        let r1 = decode_frame(version, 0x36, &mut frame1, bounds, None, None);
        assert!(
            r1.is_err() && well_formed(version, 0x36, body, bounds, &mut aliases).is_err(),
            "W2b: QoS 3 PUBLISH is always rejected"
        );
        assert!(
            matches!(frame1, FrameBytes::Heap(_))
                && bytes_eq_raw_unrolled(frame1.as_slice(), &raw, len),
            "W2k: decode_frame leaves FrameBytes::Heap byte-identical on QoS 3 Err"
        );

        let mut vec2 = Vec::from(raw);
        vec2.truncate(len);
        let mut frame2 = FrameBytes::from(vec2);
        let r2 = decode_frame(version, 0x38, &mut frame2, bounds, None, None);
        assert!(
            r2.is_err() && well_formed(version, 0x38, body, bounds, &mut aliases).is_err(),
            "W2b: DUP-at-QoS-0 PUBLISH is always rejected"
        );
        assert!(
            matches!(frame2, FrameBytes::Heap(_))
                && bytes_eq_raw_unrolled(frame2.as_slice(), &raw, len),
            "W2k: decode_frame leaves FrameBytes::Heap byte-identical on DUP-at-QoS-0 Err"
        );

        kani::cover!(version == Version::V311, "W2-invalid-flags-v311");
        kani::cover!(version == Version::V5, "W2-invalid-flags-v5");
    }

    // -------------------------------------------------------------------------
    // Property 3: WebSocket frame reader totality, RFC 6455 / MQTT-6.0.0
    //             rejection, chunk-invariance, Close validation, 16/64-bit
    //             length canonicality, and word-boundary unmask / rollback
    // -------------------------------------------------------------------------

    // Property 3a: All 0..=2-byte WebSocket header prefixes fed byte-by-byte:
    // totality and RFC 6455 / MQTT-6.0.0 rejection for non-zero RSV, Text
    // frames, initial continuation, unknown opcode, fragmented control,
    // unmasked frames, and >125-byte control frames.
    #[kani::proof]
    #[kani::unwind(3)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn ws_rfc6455_header_prefix_rejection() {
        let first: u8 = kani::any();
        let second: u8 = kani::any();
        let mut reader = Reader::default();

        let mut b0 = [first];
        let res0 = reader.read(&mut b0);

        let rsv = first & 0x70;
        let op = first & 0x0f;
        let fin = (first & 0x80) != 0;
        if rsv != 0 {
            assert!(
                matches!(res0, Err(Fault::Protocol)),
                "W3h: non-zero RSV bits are rejected as Fault::Protocol"
            );
            kani::cover!(true, "W3-rsv-rejected");
            return;
        }
        if op == 0x1 {
            assert!(
                matches!(res0, Err(Fault::Text)),
                "W3i: WebSocket text frames are rejected as Fault::Text (MQTT-6.0.0-1)"
            );
            kani::cover!(true, "W3-text-rejected");
            return;
        }
        if op == 0x0 || !matches!(op, 0x2 | 0x8 | 0x9 | 0xA) || (op >= 0x8 && !fin) {
            assert!(
                matches!(res0, Err(Fault::Protocol)),
                "W3j: initial continuation, unknown opcode, or fragmented control frame is Fault::Protocol"
            );
            kani::cover!(op == 0x0, "W3-initial-cont-rejected");
            kani::cover!(op >= 0x8 && !fin, "W3-fragmented-control-rejected");
            return;
        }
        assert!(
            matches!(res0, Ok((1, Event::More))),
            "W3c: valid 1-byte header prefix yields Ok((1, Event::More))"
        );

        let mut b1 = [second];
        let res1 = reader.read(&mut b1);
        let masked = (second & 0x80) != 0;
        let short_len = second & 0x7f;
        if !masked {
            assert!(
                matches!(res1, Err(Fault::Unmasked)),
                "W3k: unmasked client frame is rejected as Fault::Unmasked"
            );
            kani::cover!(true, "W3-unmasked-rejected");
        } else if op >= 0x8 && short_len > 125 {
            assert!(
                matches!(res1, Err(Fault::Protocol)),
                "W3l: control frame with length > 125 is rejected as Fault::Protocol"
            );
            kani::cover!(true, "W3-long-control-rejected");
        } else {
            assert!(
                matches!(res1, Ok((1, Event::More))),
                "W3c: valid 2-byte header prefix yields Ok((1, Event::More))"
            );
            kani::cover!(op == 0x2, "W3-valid-binary-prefix");
            kani::cover!(op == 0x9, "W3-valid-ping-prefix");
        }
    }

    // Property 3b: 16-bit extended length header canonicality across all 8
    // header bytes and every split `1..=7`.
    #[kani::proof]
    #[kani::unwind(10)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn ws_16bit_length_header_rejects_noncanonical() {
        let mut hdr8: [u8; 8] = kani::any();
        hdr8[0] = 0x82; // FIN | BINARY
        hdr8[1] = 0xFE; // MASK | 126
        let ext = u16::from_be_bytes([hdr8[2], hdr8[3]]);
        let invalid_len = ext < 126;

        let mut b1 = hdr8;
        let mut r1 = Reader::default();
        let res1 = r1.read(&mut b1);
        if invalid_len {
            assert!(
                matches!(res1, Err(Fault::Length)),
                "W3m: non-canonical 16-bit frame length is rejected as Fault::Length"
            );
            kani::cover!(true, "W3-noncanonical-16-rejected");
        } else {
            assert!(
                matches!(res1, Ok((8, Event::More))) && r1.data_ahead(100) == 100,
                "W3o: valid 16-bit frame length is accepted"
            );
            kani::cover!(true, "W3-valid-16-accepted");
        }

        for cut in 1..8usize {
            let mut b2 = hdr8;
            let mut r2 = Reader::default();
            let (h1, h2) = b2.split_at_mut(cut);
            let res2 = match r2.read(h1) {
                Ok((t, Event::More)) => {
                    assert!(t == h1.len(), "W3c: Event::More consumes the whole chunk");
                    r2.read(h2)
                }
                other => other,
            };
            if invalid_len {
                assert!(
                    matches!(res2, Err(Fault::Length)),
                    "W3m: non-canonical 16-bit frame length is rejected as Fault::Length across any split"
                );
            } else {
                assert!(
                    matches!(res2, Ok((_, Event::More))) && r2.data_ahead(100) == 100,
                    "W3o: valid 16-bit frame length is accepted across any split"
                );
            }
        }
    }

    // Shared helper for chunk-invariance across every split `1..=7` of an
    // 8-byte masked frame (6-byte header + 2-byte payload).
    #[derive(PartialEq, Eq)]
    enum FrameResult {
        Data([u8; 2]),
        Pong([u8; 4]),
        Close([u8; 4]),
        Fault(Fault),
    }

    fn run_one_frame_8(raw: [u8; 8], cut: usize) -> FrameResult {
        let mut buf = raw;
        let mut reader = Reader::default();
        let (first, second) = buf.split_at_mut(cut);
        let mut out = [0u8; 2];
        let mut out_len = 0usize;

        let mut chunks: [&mut [u8]; 2] = [first, second];
        for chunk in &mut chunks {
            if chunk.is_empty() {
                continue;
            }
            match reader.read(chunk) {
                Ok((taken, Event::More)) => {
                    assert!(
                        taken == chunk.len(),
                        "W3c: Event::More consumes the whole chunk"
                    );
                }
                Ok((taken, Event::Data(count))) => {
                    assert!(
                        count > 0 && count <= taken && taken == chunk.len(),
                        "W3d: Event::Data count is positive and consumes the frame payload"
                    );
                    let start = taken - count;
                    out[out_len..out_len + count].copy_from_slice(&chunk[start..taken]);
                    out_len += count;
                }
                Ok((taken, Event::Ping(pong))) => {
                    assert!(taken == chunk.len(), "W3b: Ping consumes the frame");
                    let b = pong.as_bytes();
                    assert!(b.len() == 4, "W3e: 2-byte Ping yields 4-byte Pong");
                    return FrameResult::Pong([b[0], b[1], b[2], b[3]]);
                }
                Ok((taken, Event::Close(answer))) => {
                    assert!(taken == chunk.len(), "W3b: Close consumes the frame");
                    let b = answer.as_bytes();
                    assert!(b.len() == 4, "W3f: 2-byte Close yields 4-byte Close answer");
                    return FrameResult::Close([b[0], b[1], b[2], b[3]]);
                }
                Err(fault) => return FrameResult::Fault(fault),
            }
        }
        assert!(
            out_len == 2,
            "W3g: 2-byte Binary frame delivers both unmasked bytes"
        );
        FrameResult::Data(out)
    }

    fn check_split_frame_8<const OP: u8>(mask: [u8; 4], p0: u8, p1: u8) -> FrameResult {
        let raw = [OP, 0x82, mask[0], mask[1], mask[2], mask[3], p0, p1];
        let whole = run_one_frame_8(raw, 8);
        for cut in 1..8usize {
            let split = run_one_frame_8(raw, cut);
            assert!(
                whole == split,
                "W3g: WebSocket Reader output is invariant across every split 1..=7"
            );
        }
        whole
    }

    // Property 3c: Chunk-invariance across every split `1..=7` for 8-byte
    // masked Binary frames (arbitrary mask and 2-byte payload).
    #[kani::proof]
    #[kani::unwind(10)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn ws_chunk_invariance_binary_frame() {
        let mask: [u8; 4] = kani::any();
        let p0: u8 = kani::any();
        let p1: u8 = kani::any();
        let plain = [p0 ^ mask[0], p1 ^ mask[1]];
        let bin = check_split_frame_8::<0x82>(mask, p0, p1);
        assert!(
            bin == FrameResult::Data(plain),
            "W3t: Binary frame delivers exact unmasked payload across every split"
        );
        kani::cover!(true, "W3-binary-split");
    }

    // Property 3d: Chunk-invariance across every split `1..=7` for 8-byte
    // masked Ping frames (arbitrary mask and 2-byte payload).
    #[kani::proof]
    #[kani::unwind(10)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn ws_chunk_invariance_ping_frame() {
        let mask: [u8; 4] = kani::any();
        let p0: u8 = kani::any();
        let p1: u8 = kani::any();
        let plain = [p0 ^ mask[0], p1 ^ mask[1]];
        let ping = check_split_frame_8::<0x89>(mask, p0, p1);
        assert!(
            ping == FrameResult::Pong([0x8A, 2, plain[0], plain[1]]),
            "W3e: Ping frame yields Pong carrying exact unmasked payload across every split"
        );
        kani::cover!(true, "W3-ping-split");
    }

    fn check_close_len<const LEN: usize>(
        mask: [u8; 4],
        plain: [u8; 6],
        masked_all: [u8; 6],
    ) -> bool {
        let mut hdr = [
            0x88u8,
            0x80 | (LEN as u8),
            mask[0],
            mask[1],
            mask[2],
            mask[3],
        ];
        let mut masked = masked_all;
        let mut reader = Reader::default();
        let res = if LEN == 0 {
            reader.read(&mut hdr)
        } else {
            assert!(matches!(reader.read(&mut hdr), Ok((6, Event::More))));
            reader.read(&mut masked[..LEN])
        };

        let expected_ok = match LEN {
            0 => true,
            1 => false,
            n => {
                let status = u16::from_be_bytes([plain[0], plain[1]]);
                let valid_status = matches!(status, 1000..=1003 | 1007..=1014 | 3000..=4999);
                valid_status && model_utf8_valid_4(&plain[2..n])
            }
        };

        if expected_ok {
            let Ok((_, Event::Close(answer))) = res else {
                panic!("W3u: valid Close frame must yield Event::Close");
            };
            let bytes = answer.as_bytes();
            if LEN == 0 {
                assert!(
                    bytes == [0x88, 0],
                    "W3v: empty Close is answered with empty Close"
                );
            } else {
                assert!(
                    bytes == [0x88, 2, plain[0], plain[1]],
                    "W3w: Close with status and valid UTF-8 reason echoes only the 2-byte status"
                );
            }
        } else {
            assert!(
                matches!(res, Err(Fault::Protocol)),
                "W3x: 1-byte Close, disallowed status, or invalid UTF-8 reason is Fault::Protocol"
            );
        }
        expected_ok
    }

    // Property 3e: Close frame empty (0B), truncated (1B), and status + 4-byte
    // UTF-8 reason (6B) validation.
    #[kani::proof]
    #[kani::unwind(8)]
    #[kani::stub(core::str::from_utf8, model_from_utf8)]
    fn ws_close_frame_status_and_utf8_reason_validation() {
        let mask: [u8; 4] = kani::any();
        let plain: [u8; 6] = kani::any();
        let masked_all = [
            plain[0] ^ mask[0],
            plain[1] ^ mask[1],
            plain[2] ^ mask[2],
            plain[3] ^ mask[3],
            plain[4] ^ mask[0],
            plain[5] ^ mask[1],
        ];

        let ok0 = check_close_len::<0>(mask, plain, masked_all);
        let ok1 = check_close_len::<1>(mask, plain, masked_all);
        let ok6 = check_close_len::<6>(mask, plain, masked_all);
        let valid_status = matches!(
            u16::from_be_bytes([plain[0], plain[1]]),
            1000..=1003 | 1007..=1014 | 3000..=4999
        );
        kani::cover!(ok0, "W3-close-empty");
        kani::cover!(!ok1, "W3-close-1byte-rejected");
        kani::cover!(ok6, "W3-close-valid-utf8-reason");
        kani::cover!(valid_status && !ok6, "W3-close-bad-utf8-rejected");
    }

    // Property 3g: 64-bit extended length header canonicality and MSB-bit-63
    // rejection across all 14 header bytes and every split `1..=13`.
    #[kani::proof]
    #[kani::unwind(16)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn ws_64bit_length_header_rejects_noncanonical_and_msb_set() {
        let mut hdr14: [u8; 14] = kani::any();
        hdr14[0] = 0x82; // FIN | BINARY
        hdr14[1] = 0xFF; // MASK | 127

        let ext = u64::from_be_bytes([
            hdr14[2], hdr14[3], hdr14[4], hdr14[5], hdr14[6], hdr14[7], hdr14[8], hdr14[9],
        ]);
        let invalid_len = ext < 65_536 || (ext >> 63) != 0;

        let mut b1 = hdr14;
        let mut r1 = Reader::default();
        let res1 = r1.read(&mut b1);
        if invalid_len {
            assert!(
                matches!(res1, Err(Fault::Length)),
                "W3n: non-canonical or MSB-set 64-bit length is rejected as Fault::Length"
            );
            kani::cover!(ext < 65_536, "W3-noncanonical-64-rejected");
            kani::cover!((ext >> 63) != 0, "W3-msb-64-rejected");
        } else {
            assert!(
                matches!(res1, Ok((14, Event::More))),
                "W3o: valid 64-bit length header is accepted"
            );
            assert!(
                r1.data_ahead(1024) == 1024,
                "W3p: accepted 64-bit binary frame exposes remaining data_ahead"
            );
        }

        for cut in 1..=13usize {
            let mut b2 = hdr14;
            let mut r2 = Reader::default();
            let (h1, h2) = b2.split_at_mut(cut);
            let res2 = match r2.read(h1) {
                Ok((t, Event::More)) => {
                    assert!(t == h1.len(), "W3c: Event::More consumes the whole chunk");
                    r2.read(h2)
                }
                other => other,
            };
            if invalid_len {
                assert!(
                    matches!(res2, Err(Fault::Length)),
                    "W3n: non-canonical or MSB-set 64-bit length is rejected as Fault::Length across any split"
                );
            } else {
                assert!(
                    matches!(res2, Ok((_, Event::More))) && r2.data_ahead(1024) == 1024,
                    "W3o: valid 64-bit length header is accepted across any split"
                );
            }
        }
        kani::cover!(!invalid_len, "W3-valid-64-split");
    }

    // Property 3h: Word-boundary `unmask` + `come_again` exactness over a
    // 10-byte binary payload (crossing the 8-byte `as_chunks_mut::<8>` word
    // boundary and all mask alignments mod 4).
    #[kani::proof]
    #[kani::unwind(11)]
    #[kani::stub(core::str::from_utf8, model_from_utf8_empty)]
    fn ws_word_boundary_unmask_and_rollback_are_exact() {
        let mask: [u8; 4] = kani::any();
        // Concrete 10-byte masked binary header keeps header_len() constant.
        let mut hdr6 = [0x82u8, 0x80 | 10, mask[0], mask[1], mask[2], mask[3]];
        let mut r = Reader::default();
        assert!(matches!(r.read(&mut hdr6), Ok((6, Event::More))));
        assert!(
            r.data_ahead(16) == 10,
            "W3q: data_ahead reports exact remaining binary payload bytes"
        );

        let first_len: usize = kani::any();
        let rollback: usize = kani::any();
        let second_len: usize = kani::any();
        kani::assume((1..=10).contains(&first_len));
        kani::assume(rollback <= first_len);
        let resume = first_len - rollback;
        kani::assume((1..=10 - resume).contains(&second_len));

        let masked_orig: [u8; 10] = kani::any();
        let mut pass1 = masked_orig;
        r.unmask(&mut pass1[..first_len]);
        assert!(
            r.data_ahead(16) == 10 - first_len,
            "W3q: data_ahead tracks remaining payload bytes after unmask"
        );

        r.come_again(rollback);
        assert!(
            r.data_ahead(16) == 10 - resume,
            "W3r: come_again restores exact remaining payload count"
        );

        let mut pass2 = masked_orig;
        r.unmask(&mut pass2[resume..resume + second_len]);
        assert!(
            r.data_ahead(16) == 10 - resume - second_len,
            "W3r: unmask after come_again updates remaining payload count"
        );

        let mut j = 0;
        while j < first_len {
            assert!(
                pass1[j] == (masked_orig[j] ^ mask[j & 3]),
                "W3t: unmask XORs every payload byte with mask[j & 3]"
            );
            j += 1;
        }
        let mut k = resume;
        while k < resume + second_len {
            assert!(
                pass2[k] == (masked_orig[k] ^ mask[k & 3]),
                "W3s: unmask after come_again produces exact XOR at resumed offset"
            );
            k += 1;
        }

        kani::cover!(first_len >= 9, "W3-unmask-word-plus-tail");
        kani::cover!(rollback % 4 == 1, "W3-rollback-mod1");
        kani::cover!(rollback % 4 == 3, "W3-rollback-mod3");
        kani::cover!(
            resume + second_len == 10 && rollback > 0,
            "W3-resume-to-end"
        );
    }
}
