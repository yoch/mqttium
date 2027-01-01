//! Kani proofs of `mqttiumd_wire::codec` broker-sent control frames and
//! acknowledgements (`encode_connack`, `connack_wire_size`, `announcing`,
//! `encode_frame_bytes` / `encode_for`, `encode_filter_ack`,
//! `filter_ack_codes`, `disconnect_reason`, `refusal`, `refusal_for`,
//! `session_refusal_for`, and `acknowledgement`) against independent MQTT
//! 3.1.1 and MQTT 5.0 wire readers, compiled without the `mutants` feature.
//!
//! Harnesses:
//! - 1: `encode_connack_and_wire_size_exact`: `encode_connack`,
//!   `connack_wire_size`, and `announcing` across both V3.1.1 and V5.0 with
//!   symbolic `session_present`, optional `session_expiry`,
//!   `server_keep_alive`, and `assigned_client_id`.
//! - 2: `encode_connack_varint_boundaries_exact`: `encode_connack`,
//!   `connack_wire_size`, and `announcing` across the MQTT 5.0 1-byte to
//!   2-byte Remaining Length (`127 -> 128`) and Property Length (`127 -> 128`)
//!   varint transitions (`assigned_client_id` lengths `102, 103, 105, 106`).
//! - 3: `encode_control_acks_and_pingresp_exact`: `encode_frame_bytes` and
//!   `encode_for` for `PUBACK`, `PUBREC`, `PUBREL`, `PUBCOMP`, and `PINGRESP`
//!   across both V3.1.1 and V5.0, arbitrary `packet_id`, and all
//!   `PubackReason` / `AckReason` variants.
//! - 4a: `encode_filter_ack_short_exact`: `encode_filter_ack` and
//!   `filter_ack_codes` for V3.1.1 and V5.0 SUBACK/UNSUBACK on arbitrary
//!   `1..=4`-byte code slices.
//! - 4b: `encode_filter_ack_varint_boundary_exact`: `encode_filter_ack` across
//!   the MQTT 3.1.1 and MQTT 5.0 1-byte to 2-byte Remaining Length boundary
//!   (`124..=126` codes).
//! - 5: `encode_frame_bytes_suback_unsuback_exact`: `encode_frame_bytes` and
//!   `encode_for` for `OutboundFrame::Suback` and `OutboundFrame::Unsuback`
//!   in both V3.1.1 and V5.0 on `0..=3` arbitrary reason codes.
//! - 6: `disconnect_and_refusals_exact`: `disconnect_reason`, `refusal`,
//!   `refusal_for`, and `session_refusal_for` exhaustively over all 256
//!   `reason: u8` values, both versions, and `before_connack: bool`.
//! - 7: `acknowledgement_decode_and_roundtrip_exact`: `acknowledgement` on
//!   both versions, all 256 `first: u8` values, and arbitrary `0..=4`-byte
//!   bodies, plus round-trip from `encode_frame_bytes` PUBACK/PUBREC/PUBCOMP.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_contract::ids::{InboundPacketId, OutboundPacketId};
    use mqttiumd_contract::packet::{AckReason, OutboundFrame, PubackReason};
    use mqttiumd_contract::pubsub::FilterResults;
    use mqttiumd_contract::window::Acknowledgement;
    use mqttiumd_wire::codec::{
        ANNOUNCED_PACKET_BYTES, ConnackInfo, Error, ErrorKind, Property, Version, acknowledgement,
        announcing, connack_too_large, connack_wire_size, disconnect_reason, encode_connack,
        encode_filter_ack, encode_for, encode_frame_bytes, filter_ack_codes, refusal, refusal_for,
        session_refusal_for, wire_size,
    };
    use mqttiumd_wire::{DEFAULT_RECEIVE_MAXIMUM, topic_aliases};

    // -------------------------------------------------------------------------
    // Independent MQTT 3.1.1 / 5.0 wire readers (written from the standards)
    // -------------------------------------------------------------------------

    /// Independent canonical MQTT §1.5.5 Variable Byte Integer reader.
    fn read_varint(bytes: &[u8]) -> Option<(usize, usize)> {
        let mut value = 0usize;
        let mut i = 0usize;
        while i < 4 {
            if i >= bytes.len() {
                return None;
            }
            let b = bytes[i];
            value |= usize::from(b & 0x7f) << (i * 7);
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

    /// Reads one complete MQTT frame and asserts exact length agreement:
    /// `1 + varint_bytes + remaining == bytes.len()` (no truncation, no
    /// trailing bytes).
    fn read_whole_packet(bytes: &[u8]) -> Option<(u8, usize, &[u8])> {
        if bytes.is_empty() {
            return None;
        }
        let first = bytes[0];
        let (remaining, vlen) = read_varint(&bytes[1..])?;
        let body_start = 1 + vlen;
        if body_start + remaining != bytes.len() {
            return None;
        }
        Some((first, remaining, &bytes[body_start..]))
    }

    fn read_prop_bool(bytes: &[u8], pos: &mut usize, expected_id: u8) -> Option<u8> {
        if *pos + 2 > bytes.len() || bytes[*pos] != expected_id {
            return None;
        }
        let v = bytes[*pos + 1];
        if v > 1 {
            return None;
        }
        *pos += 2;
        Some(v)
    }

    fn read_prop_u16(bytes: &[u8], pos: &mut usize, expected_id: u8) -> Option<u16> {
        if *pos + 3 > bytes.len() || bytes[*pos] != expected_id {
            return None;
        }
        let v = u16::from_be_bytes([bytes[*pos + 1], bytes[*pos + 2]]);
        *pos += 3;
        Some(v)
    }

    fn read_prop_u32(bytes: &[u8], pos: &mut usize, expected_id: u8) -> Option<u32> {
        if *pos + 5 > bytes.len() || bytes[*pos] != expected_id {
            return None;
        }
        let v = u32::from_be_bytes([
            bytes[*pos + 1],
            bytes[*pos + 2],
            bytes[*pos + 3],
            bytes[*pos + 4],
        ]);
        *pos += 5;
        Some(v)
    }

    fn read_prop_str_range(
        bytes: &[u8],
        pos: &mut usize,
        expected_id: u8,
    ) -> Option<(usize, usize)> {
        if *pos + 3 > bytes.len() || bytes[*pos] != expected_id {
            return None;
        }
        let slen = usize::from(u16::from_be_bytes([bytes[*pos + 1], bytes[*pos + 2]]));
        let start = *pos + 3;
        if start + slen > bytes.len() {
            return None;
        }
        *pos = start + slen;
        Some((start, slen))
    }

    struct DecodedV5SuccessConnack {
        remaining: usize,
        session_present: bool,
        receive_maximum: u16,
        max_packet_size: u32,
        retain_available: u8,
        topic_alias_maximum: u16,
        wildcard_available: u8,
        sub_id_available: u8,
        shared_available: u8,
        session_expiry: Option<u32>,
        server_keep_alive: Option<u16>,
        assigned_range: Option<(usize, usize)>,
    }

    fn read_v5_props_at(
        bytes: &[u8],
        remaining: usize,
        session_present: bool,
        mut pos: usize,
        has_expiry: bool,
        has_keep_alive: bool,
        has_assigned: bool,
    ) -> Option<DecodedV5SuccessConnack> {
        let receive_maximum = read_prop_u16(bytes, &mut pos, 0x21)?;
        if receive_maximum == 0 {
            return None;
        }
        let max_packet_size = read_prop_u32(bytes, &mut pos, 0x27)?;
        if max_packet_size == 0 {
            return None;
        }
        let retain_available = read_prop_bool(bytes, &mut pos, 0x25)?;
        let topic_alias_maximum = read_prop_u16(bytes, &mut pos, 0x22)?;
        let wildcard_available = read_prop_bool(bytes, &mut pos, 0x28)?;
        let sub_id_available = read_prop_bool(bytes, &mut pos, 0x29)?;
        let shared_available = read_prop_bool(bytes, &mut pos, 0x2a)?;
        let session_expiry = if has_expiry {
            Some(read_prop_u32(bytes, &mut pos, 0x11)?)
        } else {
            None
        };
        let server_keep_alive = if has_keep_alive {
            Some(read_prop_u16(bytes, &mut pos, 0x13)?)
        } else {
            None
        };
        let assigned_range = if has_assigned {
            Some(read_prop_str_range(bytes, &mut pos, 0x12)?)
        } else {
            None
        };
        if pos != bytes.len() {
            return None;
        }
        Some(DecodedV5SuccessConnack {
            remaining,
            session_present,
            receive_maximum,
            max_packet_size,
            retain_available,
            topic_alias_maximum,
            wildcard_available,
            sub_id_available,
            shared_available,
            session_expiry,
            server_keep_alive,
            assigned_range,
        })
    }

    /// Loop-free independent MQTT 5.0 (§3.2) success CONNACK wire reader:
    /// checks fixed header `0x20`, canonical 1- or 2-byte Remaining Length ==
    /// exact packet length, reserved Connect Acknowledge Flags bits 7–1 == 0,
    /// reason `0x00`, canonical 1- or 2-byte Property Length == exact remaining
    /// bytes, every broker property's MQTT 5.0 wire encoding (non-zero Receive
    /// Maximum and Maximum Packet Size, boolean `<= 1`), and exact exhaustion
    /// (`pos == bytes.len()`, no duplicate or trailing bytes). Dispatches on
    /// concrete varint widths (`1` vs `2`) so property offsets stay constant
    /// in CBMC instead of generating 135-way array multiplexers.
    fn read_v5_success_connack_wire(
        bytes: &[u8],
        has_expiry: bool,
        has_keep_alive: bool,
        has_assigned: bool,
    ) -> Option<DecodedV5SuccessConnack> {
        if bytes.len() < 5 || bytes[0] != 0x20 {
            return None;
        }
        if bytes[1] < 0x80 {
            // 1-byte Remaining Length (body starts at 2).
            let remaining = usize::from(bytes[1]);
            if 2 + remaining != bytes.len() || remaining < 3 {
                return None;
            }
            let flags = bytes[2];
            if flags > 1 || bytes[3] != 0 {
                return None;
            }
            if bytes[4] < 0x80 {
                let prop_len = usize::from(bytes[4]);
                if 5 + prop_len != bytes.len() {
                    return None;
                }
                read_v5_props_at(
                    bytes,
                    remaining,
                    flags == 1,
                    5,
                    has_expiry,
                    has_keep_alive,
                    has_assigned,
                )
            } else {
                // Property Length >= 128 cannot fit in Remaining Length < 128.
                None
            }
        } else {
            // 2-byte Remaining Length (body starts at 3).
            if bytes.len() < 7 || bytes[2] >= 0x80 || bytes[2] == 0 {
                return None;
            }
            let remaining = usize::from(bytes[1] & 0x7f) | (usize::from(bytes[2]) << 7);
            if 3 + remaining != bytes.len() {
                return None;
            }
            let flags = bytes[3];
            if flags > 1 || bytes[4] != 0 {
                return None;
            }
            if bytes[5] < 0x80 {
                let prop_len = usize::from(bytes[5]);
                if 6 + prop_len != bytes.len() {
                    return None;
                }
                read_v5_props_at(
                    bytes,
                    remaining,
                    flags == 1,
                    6,
                    has_expiry,
                    has_keep_alive,
                    has_assigned,
                )
            } else {
                if bytes[6] >= 0x80 || bytes[6] == 0 {
                    return None;
                }
                let prop_len = usize::from(bytes[5] & 0x7f) | (usize::from(bytes[6]) << 7);
                if 7 + prop_len != bytes.len() {
                    return None;
                }
                read_v5_props_at(
                    bytes,
                    remaining,
                    flags == 1,
                    7,
                    has_expiry,
                    has_keep_alive,
                    has_assigned,
                )
            }
        }
    }

    /// Loop-free independent MQTT 3.1.1 (§3.2) success CONNACK wire reader.
    fn read_v311_success_connack_wire(bytes: &[u8]) -> Option<(usize, bool)> {
        let (first, remaining, body) = read_whole_packet(bytes)?;
        if first != 0x20 || remaining != 2 || body.len() != 2 {
            return None;
        }
        let flags = body[0];
        let code = body[1];
        if flags > 1 || code != 0 {
            return None;
        }
        Some((remaining, flags == 1))
    }

    /// Loop-free independent MQTT 3.1.1 / 5.0 refusal CONNACK reader (empty
    /// properties, non-zero error code, mandatory `Session Present == 0`).
    fn read_refusal_connack_wire(version: Version, bytes: &[u8]) -> Option<u8> {
        let (first, remaining, body) = read_whole_packet(bytes)?;
        if first != 0x20 || body.len() < 2 {
            return None;
        }
        let flags = body[0];
        let reason = body[1];
        if flags != 0 || reason == 0 {
            return None;
        }
        match version {
            Version::V311 => {
                if remaining != 2 || body.len() != 2 {
                    return None;
                }
                Some(reason)
            }
            Version::V5 => {
                if remaining != 3 || body.len() != 3 || body[2] != 0 {
                    return None;
                }
                Some(reason)
            }
        }
    }

    /// Independent MQTT 3.1.1 (§3.9/§3.11) and MQTT 5.0 (§3.9/§3.11)
    /// SUBACK/UNSUBACK wire reader.
    fn read_filter_ack_wire<'a>(
        version: Version,
        unsubscribe: bool,
        bytes: &'a [u8],
    ) -> Option<(usize, u16, &'a [u8])> {
        let (first, remaining, body) = read_whole_packet(bytes)?;
        let expected_first = if unsubscribe { 0xb0 } else { 0x90 };
        if first != expected_first || body.len() < 2 {
            return None;
        }
        let pid = u16::from_be_bytes([body[0], body[1]]);
        if pid == 0 {
            return None;
        }
        if version == Version::V311 {
            if unsubscribe {
                if body.len() != 2 {
                    return None;
                }
                return Some((remaining, pid, &[]));
            }
            return Some((remaining, pid, &body[2..]));
        }
        let (prop_len, pvlen) = read_varint(&body[2..])?;
        if prop_len != 0 {
            return None;
        }
        Some((remaining, pid, &body[2 + pvlen..]))
    }

    /// Independent MQTT 5.0 (§3.14) Server DISCONNECT wire reader (no
    /// properties, 4 bytes exact).
    fn read_v5_disconnect_wire(bytes: &[u8]) -> Option<u8> {
        let (first, remaining, body) = read_whole_packet(bytes)?;
        if first != 0xe0 || remaining != 2 || body.len() != 2 || body[1] != 0 {
            return None;
        }
        Some(body[0])
    }

    /// MQTT 5.0 Table 3-1 CONNACK error Reason Codes (`>= 0x80`).
    fn is_mqtt5_connack_error(r: u8) -> bool {
        matches!(
            r,
            0x80..=0x8a | 0x8c | 0x90 | 0x95 | 0x97 | 0x99..=0x9d | 0x9f
        )
    }

    /// MQTT 5.0 Table 3-13 Server-sent DISCONNECT error Reason Codes (`>= 0x80`).
    fn is_mqtt5_server_disconnect_error(r: u8) -> bool {
        matches!(
            r,
            0x80..=0x83 | 0x87 | 0x89 | 0x8b | 0x8d..=0x90 | 0x93..=0xa2
        )
    }

    /// MQTT 5.0 Table 3-4 / Table 3-5 PUBACK / PUBREC Reason Codes.
    fn is_mqtt5_puback_or_pubrec_reason(r: u8) -> bool {
        matches!(
            r,
            0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
        )
    }

    /// MQTT 5.0 Table 3-7 PUBCOMP Reason Codes.
    fn is_mqtt5_pubcomp_reason(r: u8) -> bool {
        matches!(r, 0x00 | 0x92)
    }

    /// MQTT 5.0 Table 3-8 SUBACK Reason Codes.
    fn is_mqtt5_suback_reason(r: u8) -> bool {
        matches!(
            r,
            0x00 | 0x01 | 0x02 | 0x80 | 0x83 | 0x87 | 0x8f | 0x91 | 0x97 | 0x9e | 0xa1 | 0xa2
        )
    }

    /// MQTT 5.0 Table 3-9 UNSUBACK Reason Codes.
    fn is_mqtt5_unsuback_reason(r: u8) -> bool {
        matches!(r, 0x00 | 0x11 | 0x80 | 0x83 | 0x87 | 0x8f | 0x91)
    }

    fn slices_eq_4(a: &[u8], b: &[u8]) -> bool {
        let n = a.len();
        n == b.len()
            && n <= 4
            && (n < 1 || a[0] == b[0])
            && (n < 2 || a[1] == b[1])
            && (n < 3 || a[2] == b[2])
            && (n < 4 || a[3] == b[3])
    }

    fn puback_reason_from_index(idx: u8) -> PubackReason {
        match idx {
            0 => PubackReason::Success,
            1 => PubackReason::NoMatchingSubscribers,
            2 => PubackReason::QuotaExceeded,
            3 => PubackReason::ImplementationSpecificError,
            4 => PubackReason::NotAuthorized,
            _ => PubackReason::OverSizeLimit,
        }
    }

    fn ack_reason_from_index(idx: u8) -> AckReason {
        match idx {
            0 => AckReason::Success,
            1 => AckReason::PacketIdentifierNotFound,
            2 => AckReason::QuotaExceeded,
            3 => AckReason::ImplementationSpecificError,
            4 => AckReason::NotAuthorized,
            _ => AckReason::OverSizeLimit,
        }
    }

    #[allow(dead_code)]
    fn unreachable_read_property<'a>(
        _id: u32,
        _body: &'a [u8],
    ) -> Result<(Property<'a>, usize), Error> {
        assert!(
            false,
            "E7: read_property is unreachable on <=4-byte acknowledgement bodies"
        );
        Err(connack_too_large(0))
    }

    /// Closed-form expected MQTT 5.0 CONNACK wire length (independent of
    /// `connack_wire_size`).
    fn expected_v5_connack_len(info: &ConnackInfo<'_>) -> usize {
        let props = 19
            + info.session_expiry.map_or(0, |_| 5)
            + info.server_keep_alive.map_or(0, |_| 3)
            + info.assigned_client_id.map_or(0, |id| 3 + id.len());
        let prop_vlen = if props < 128 { 1 } else { 2 };
        let rem = 2 + prop_vlen + props;
        let rem_vlen = if rem < 128 { 1 } else { 2 };
        1 + rem_vlen + rem
    }

    fn verify_v5_connack_case(info: &ConnackInfo<'_>, check_announcing: bool) {
        let expected_total = expected_v5_connack_len(info);
        let Ok(bytes) = encode_connack(Version::V5, info) else {
            assert!(false, "E1a: valid ConnackInfo always encodes");
            return;
        };
        let slice = bytes.as_slice();
        assert!(
            slice.len() == expected_total,
            "E1c: encode_connack writes exact expected wire length"
        );
        let has_expiry = info.session_expiry.is_some();
        let has_keep_alive = info.server_keep_alive.is_some();
        let has_assigned = info.assigned_client_id.is_some();
        if !check_announcing {
            let Some(dec) =
                read_v5_success_connack_wire(slice, has_expiry, has_keep_alive, has_assigned)
            else {
                core::mem::forget(bytes);
                assert!(false, "E1d: independent CONNACK reader accepts frame");
                return;
            };
            assert!(
                wire_size(dec.remaining) == slice.len(),
                "E1e: wire_size(remaining) matches total encoded bytes"
            );
            assert!(
                dec.session_present == info.session_present,
                "E1f: Session Present preserved"
            );
            assert!(
                dec.receive_maximum == DEFAULT_RECEIVE_MAXIMUM
                    && dec.max_packet_size == ANNOUNCED_PACKET_BYTES
                    && dec.retain_available == 1
                    && dec.topic_alias_maximum == topic_aliases::DEFAULT
                    && dec.wildcard_available == 1
                    && dec.sub_id_available == 1
                    && dec.shared_available == 1,
                "E1j: V5 CONNACK fixed broker capability properties exact"
            );
            assert!(
                dec.session_expiry == info.session_expiry
                    && dec.server_keep_alive == info.server_keep_alive,
                "E1k: V5 CONNACK optional expiry and Server Keep Alive exact"
            );
            match (dec.assigned_range, info.assigned_client_id) {
                (None, None) => {}
                (Some((start, slen)), Some(exp)) => {
                    assert!(
                        slen == exp.len() && slices_eq_4(&slice[start..start + slen], exp),
                        "E1l: V5 CONNACK Assigned Client Identifier bytes exact"
                    );
                }
                _ => {
                    assert!(
                        false,
                        "E1l: V5 CONNACK Assigned Client Identifier presence exact"
                    );
                }
            }
        } else {
            let rm: u16 = kani::any();
            let mp: u32 = kani::any();
            let ta: u16 = kani::any();
            kani::assume(rm > 0 && mp > 0);
            let Some(patched) = announcing(slice, rm, mp, ta) else {
                core::mem::forget(bytes);
                assert!(false, "E1m: announcing accepts broker V5 CONNACK");
                return;
            };
            let pslice = patched.as_slice();
            assert!(
                pslice.len() == slice.len(),
                "E1n: announcing preserves exact frame length"
            );
            let Some(pdec) =
                read_v5_success_connack_wire(pslice, has_expiry, has_keep_alive, has_assigned)
            else {
                core::mem::forget(patched);
                core::mem::forget(bytes);
                assert!(
                    false,
                    "E1o: independent CONNACK reader accepts announced frame"
                );
                return;
            };
            assert!(
                pdec.receive_maximum == rm
                    && pdec.max_packet_size == mp
                    && pdec.topic_alias_maximum == ta
                    && pdec.session_present == info.session_present
                    && pdec.session_expiry == info.session_expiry
                    && pdec.server_keep_alive == info.server_keep_alive,
                "E1p: announcing updates only the three capability limits"
            );
            core::mem::forget(patched);
        }
        core::mem::forget(bytes);
    }

    // -------------------------------------------------------------------------
    // Harness 1: `encode_connack`, `connack_wire_size`, and `announcing` on
    // both V3.1.1 and V5.0 across concrete optional-field shapes (so CBMC
    // folds `Inline`/`Heap` and capacity) with fully symbolic field values.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(3)]
    fn encode_connack_and_wire_size_exact() {
        let case_id: u8 = kani::any();
        kani::assume(case_id <= 4);
        let session_present: bool = kani::any();
        let expiry_val: u32 = kani::any();
        let keep_alive_val: u16 = kani::any();
        let assigned_raw: [u8; 3] = kani::any();

        match case_id {
            0 => {
                // V3.1.1: ignores all V5 optional fields, emits 4 bytes.
                let has_opt: bool = kani::any();
                let info = ConnackInfo {
                    session_present,
                    assigned_client_id: if has_opt { Some(&assigned_raw) } else { None },
                    session_expiry: if has_opt { Some(expiry_val) } else { None },
                    server_keep_alive: if has_opt { Some(keep_alive_val) } else { None },
                };
                let Ok(bytes) = encode_connack(Version::V311, &info) else {
                    assert!(false, "E1a: valid ConnackInfo always encodes");
                    return;
                };
                let slice = bytes.as_slice();
                let Some((rem, sp)) = read_v311_success_connack_wire(slice) else {
                    core::mem::forget(bytes);
                    assert!(false, "E1d: independent CONNACK reader accepts frame");
                    return;
                };
                assert!(
                    slice.len() == 4 && wire_size(rem) == 4 && sp == session_present,
                    "E1g: V3.1.1 CONNACK is exactly 4 bytes without properties"
                );
                assert!(
                    announcing(slice, 10, 1024, 5).is_none(),
                    "E1h: announcing rejects V3.1.1 CONNACK"
                );
                core::mem::forget(bytes);
            }
            1 => {
                // V5 default inline path (24 B via `encode_frame_bytes`).
                let info = ConnackInfo {
                    session_present,
                    assigned_client_id: None,
                    session_expiry: None,
                    server_keep_alive: None,
                };
                verify_v5_connack_case(&info, false);
            }
            2 => {
                // V5 with 3-byte `assigned_client_id` (30 B exact `INLINE_FRAME_CAP`).
                let info = ConnackInfo {
                    session_present,
                    assigned_client_id: Some(&assigned_raw),
                    session_expiry: None,
                    server_keep_alive: None,
                };
                verify_v5_connack_case(&info, false);
            }
            3 => {
                // V5 with all three optional properties (38 B heap) + `announcing`.
                let check_announcing: bool = kani::any();
                let info = ConnackInfo {
                    session_present,
                    assigned_client_id: Some(&assigned_raw),
                    session_expiry: Some(expiry_val),
                    server_keep_alive: Some(keep_alive_val),
                };
                verify_v5_connack_case(&info, check_announcing);
            }
            _ => {
                // `connack_wire_size` across V3.1.1 (4 B) and V5 heap (38 B).
                let is_v5: bool = kani::any();
                let (res, exp) = if !is_v5 {
                    let info = ConnackInfo {
                        session_present,
                        assigned_client_id: Some(&assigned_raw),
                        session_expiry: Some(expiry_val),
                        server_keep_alive: Some(keep_alive_val),
                    };
                    (connack_wire_size(Version::V311, &info), 4usize)
                } else {
                    let info = ConnackInfo {
                        session_present,
                        assigned_client_id: Some(&assigned_raw),
                        session_expiry: Some(expiry_val),
                        server_keep_alive: Some(keep_alive_val),
                    };
                    (connack_wire_size(Version::V5, &info), 38usize)
                };
                let Ok(announced_len) = res else {
                    assert!(false, "E1b: connack_wire_size succeeds for valid info");
                    return;
                };
                assert!(
                    announced_len == exp,
                    "E1c: connack_wire_size equals actual encoded length"
                );
            }
        }

        kani::cover!(case_id == 0 && session_present, "E1-v311-sp1");
        kani::cover!(case_id == 3, "E1-v5-heap-all-optional");
        kani::cover!(case_id == 4, "E1-connack-wire-size");
    }

    #[inline(always)]
    fn verify_boundary_connack(assigned: &[u8], session_present: bool, do_announcing: bool) {
        let info = ConnackInfo {
            session_present,
            assigned_client_id: Some(assigned),
            session_expiry: None,
            server_keep_alive: None,
        };
        let expected_total = expected_v5_connack_len(&info);
        let Ok(bytes) = encode_connack(Version::V5, &info) else {
            assert!(false, "E2a: boundary CONNACK encodes");
            return;
        };
        let slice = bytes.as_slice();
        assert!(
            slice.len() == expected_total,
            "E2c: boundary encode_connack writes exact expected length"
        );
        if !do_announcing {
            let Some(dec) = read_v5_success_connack_wire(slice, false, false, true) else {
                core::mem::forget(bytes);
                assert!(
                    false,
                    "E2d: independent CONNACK reader accepts varint boundary frame"
                );
                return;
            };
            assert!(
                wire_size(dec.remaining) == slice.len() && dec.session_present == session_present,
                "E2e: Remaining Length and Session Present exact across varint boundary"
            );
            let Some((start, slen)) = dec.assigned_range else {
                core::mem::forget(bytes);
                assert!(false, "E2f: Assigned Client Identifier present");
                return;
            };
            assert!(
                slen == assigned.len(),
                "E2g: Assigned Client Identifier length exact"
            );
            let idx: usize = kani::any();
            kani::assume(idx < assigned.len());
            assert!(
                slice[start + idx] == assigned[idx],
                "E2h: every byte of Assigned Client Identifier preserved"
            );
        } else {
            let rm: u16 = kani::any();
            let mp: u32 = kani::any();
            let ta: u16 = kani::any();
            kani::assume(rm > 0 && mp > 0);
            let Some(patched) = announcing(slice, rm, mp, ta) else {
                core::mem::forget(bytes);
                assert!(
                    false,
                    "E2i: announcing handles 1-byte and 2-byte varint CONNACKs"
                );
                return;
            };
            let pslice = patched.as_slice();
            let Some(pdec) = read_v5_success_connack_wire(pslice, false, false, true) else {
                core::mem::forget(patched);
                core::mem::forget(bytes);
                assert!(
                    false,
                    "E2j: independent reader accepts announced boundary CONNACK"
                );
                return;
            };
            assert!(
                pdec.receive_maximum == rm
                    && pdec.max_packet_size == mp
                    && pdec.topic_alias_maximum == ta
                    && pslice.len() == slice.len(),
                "E2k: announcing patches exact fields across 1-byte and 2-byte varints"
            );
            core::mem::forget(patched);
        }
        core::mem::forget(bytes);
    }

    static LONG_CONNACK_ID: [u8; 106] = [
        b'a', b'b', b'c', b'd', b'e', b'f', b'g', b'h', b'i', b'j', b'k', b'l', b'm', b'n', b'o',
        b'p', b'q', b'r', b's', b't', b'u', b'v', b'w', b'x', b'y', b'z', b'0', b'1', b'2', b'3',
        b'4', b'5', b'6', b'7', b'8', b'9', b'A', b'B', b'C', b'D', b'E', b'F', b'G', b'H', b'I',
        b'J', b'K', b'L', b'M', b'N', b'O', b'P', b'Q', b'R', b'S', b'T', b'U', b'V', b'W', b'X',
        b'Y', b'Z', b'a', b'b', b'c', b'd', b'e', b'f', b'g', b'h', b'i', b'j', b'k', b'l', b'm',
        b'n', b'o', b'p', b'q', b'r', b's', b't', b'u', b'v', b'w', b'x', b'y', b'z', b'0', b'1',
        b'2', b'3', b'4', b'5', b'6', b'7', b'8', b'9', b'A', b'B', b'C', b'D', b'E', b'F', b'G',
        b'H',
    ];

    // -------------------------------------------------------------------------
    // Harness 2a: `encode_connack` across MQTT 5.0 1-byte -> 2-byte Remaining
    // Length (`127 -> 128`) and Property Length (`127 -> 128`) varint
    // transitions (`assigned_client_id` lengths `103` and `106`).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(3)]
    fn encode_connack_varint_boundaries_exact() {
        let pick: u8 = kani::any();
        kani::assume(pick <= 1);
        let session_present: bool = kani::any();

        if pick == 0 {
            // 2B Remaining Length (128), 1B Property Length (125), total 131 B.
            verify_boundary_connack(&LONG_CONNACK_ID[..103], session_present, false);
        } else {
            // 2B Remaining Length (132), 2B Property Length (128), total 135 B.
            verify_boundary_connack(&LONG_CONNACK_ID[..106], session_present, false);
        }

        kani::cover!(pick == 0, "E2-rem-128-prop-125-2B-1B");
        kani::cover!(pick == 1, "E2-rem-132-prop-128-2B-2B");
    }

    const fn make_2byte_connack(sp: bool) -> [u8; 135] {
        let [rm_hi, rm_lo] = DEFAULT_RECEIVE_MAXIMUM.to_be_bytes();
        let mp_def = ANNOUNCED_PACKET_BYTES.to_be_bytes();
        let [ta_hi, ta_lo] = topic_aliases::DEFAULT.to_be_bytes();
        let header: [u8; 29] = [
            0x20,
            0x84,
            0x01, // Remaining Length = 132 (2 bytes)
            if sp { 1 } else { 0 },
            0x00,
            0x80,
            0x01, // Property Length = 128 (2 bytes)
            0x21,
            rm_hi,
            rm_lo,
            0x27,
            mp_def[0],
            mp_def[1],
            mp_def[2],
            mp_def[3],
            0x25,
            1,
            0x22,
            ta_hi,
            ta_lo,
            0x28,
            1,
            0x29,
            1,
            0x2a,
            1,
            0x12,
            0,
            106,
        ];
        let mut wire = [0u8; 135];
        let mut i = 0;
        while i < 29 {
            wire[i] = header[i];
            i += 1;
        }
        let mut j = 0;
        while j < 106 {
            wire[29 + j] = LONG_CONNACK_ID[j];
            j += 1;
        }
        wire
    }

    // -------------------------------------------------------------------------
    // Harness 2b: `announcing` on a 2-byte Remaining Length + 2-byte Property
    // Length V5 CONNACK (`assigned_client_id` length `106`, total `135 B`,
    // matching the exact wire shape proved for `encode_connack` in 2a).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(3)]
    fn connack_announcing_2byte_varint_exact() {
        static WIRE_SP0: [u8; 135] = make_2byte_connack(false);
        static WIRE_SP1: [u8; 135] = make_2byte_connack(true);

        let session_present: bool = kani::any();
        let rm: u16 = kani::any();
        let mp: u32 = kani::any();
        let ta: u16 = kani::any();
        kani::assume(rm > 0 && mp > 0);
        let patched_opt = if !session_present {
            announcing(&WIRE_SP0, rm, mp, ta)
        } else {
            announcing(&WIRE_SP1, rm, mp, ta)
        };
        let Some(patched) = patched_opt else {
            assert!(
                false,
                "E2i: announcing handles 1-byte and 2-byte varint CONNACKs"
            );
            return;
        };
        let pslice = patched.as_slice();
        let Some(pdec) = read_v5_success_connack_wire(pslice, false, false, true) else {
            core::mem::forget(patched);
            assert!(
                false,
                "E2j: independent reader accepts announced boundary CONNACK"
            );
            return;
        };
        assert!(
            pslice.len() == 135
                && pdec.session_present == session_present
                && pdec.receive_maximum == rm
                && pdec.max_packet_size == mp
                && pdec.topic_alias_maximum == ta
                && pdec.retain_available == 1
                && pdec.wildcard_available == 1
                && pdec.sub_id_available == 1
                && pdec.shared_available == 1,
            "E2k: announcing patches exact fields across 1-byte and 2-byte varints"
        );
        let Some((start, slen)) = pdec.assigned_range else {
            core::mem::forget(patched);
            assert!(false, "E2f: Assigned Client Identifier preserved");
            return;
        };
        let idx: usize = kani::any();
        kani::assume(idx < 106);
        assert!(
            slen == 106 && pslice[start + idx] == LONG_CONNACK_ID[idx],
            "E2h: every byte of Assigned Client Identifier untouched by announcing"
        );
        core::mem::forget(patched);

        kani::cover!(session_present, "E2b-announcing-2B-2B-sp1");
        kani::cover!(!session_present, "E2b-announcing-2B-2B-sp0");
    }

    #[inline(always)]
    fn verify_control_encoded(
        slice: &[u8],
        is_v5: bool,
        kind: u8,
        raw_id: u16,
        exp_first: u8,
        exp_reason: Option<u8>,
    ) {
        let Some((first, remaining, body)) = read_whole_packet(slice) else {
            assert!(false, "E3h: independent frame reader accepts control frame");
            return;
        };
        assert!(
            wire_size(remaining) == slice.len(),
            "E3i: wire_size(remaining) equals total bytes written"
        );
        assert!(
            first == exp_first,
            "E3j: packet type and fixed-header flags exact (PUBREL 0x62)"
        );
        match kind {
            0 => {
                assert!(
                    remaining == 0 && body.is_empty(),
                    "E3k: PINGRESP has zero Remaining Length and empty body"
                );
            }
            1 => {
                assert!(
                    remaining == 2
                        && body.len() == 2
                        && u16::from_be_bytes([body[0], body[1]]) == raw_id,
                    "E3l: PUBREL carries exact Packet ID and omitted success reason"
                );
            }
            _ => {
                let wire_code = exp_reason.unwrap_or(0);
                assert!(
                    body.len() >= 2 && u16::from_be_bytes([body[0], body[1]]) == raw_id,
                    "E3m: ACK carries exact Packet ID"
                );
                if wire_code == 0 {
                    assert!(
                        remaining == 2 && body.len() == 2,
                        "E3n: success ACK omits Reason Code and Property Length"
                    );
                } else {
                    assert!(
                        is_v5 && remaining == 3 && body.len() == 3 && body[2] == wire_code,
                        "E3o: V5 non-zero ACK emits exact 1-byte Reason Code"
                    );
                    let valid_code = if kind == 4 {
                        is_mqtt5_pubcomp_reason(body[2])
                    } else {
                        is_mqtt5_puback_or_pubrec_reason(body[2])
                    };
                    assert!(
                        valid_code,
                        "E3p: emitted ACK Reason Code belongs to its MQTT 5.0 table"
                    );
                }
            }
        }
    }

    #[inline(always)]
    fn check_control_call(
        version: Version,
        frame: OutboundFrame,
        via_encode_for: bool,
        is_v5: bool,
        kind: u8,
        raw_id: u16,
        expected: Result<(u8, Option<u8>), ErrorKind>,
    ) {
        if !via_encode_for {
            let res = encode_frame_bytes(version, frame);
            match expected {
                Err(exp_kind) => {
                    let Err(err) = res else {
                        if let Ok(fb) = res {
                            core::mem::forget(fb);
                        }
                        assert!(
                            false,
                            "E3a: invalid or unencodable outbound control reason rejected"
                        );
                        return;
                    };
                    assert!(
                        err.kind() == exp_kind,
                        "E3c: control rejection error kind matches version and spec"
                    );
                }
                Ok((exp_first, exp_reason)) => {
                    let Ok(fb) = res else {
                        assert!(false, "E3d: valid outbound control frame encodes");
                        return;
                    };
                    verify_control_encoded(
                        fb.as_slice(),
                        is_v5,
                        kind,
                        raw_id,
                        exp_first,
                        exp_reason,
                    );
                    core::mem::forget(fb);
                }
            }
        } else {
            let res = encode_for(version, frame);
            match expected {
                Err(exp_kind) => {
                    let Err(err) = res else {
                        if let Ok(v) = res {
                            core::mem::forget(v);
                        }
                        assert!(
                            false,
                            "E3a: invalid or unencodable outbound control reason rejected"
                        );
                        return;
                    };
                    assert!(
                        err.kind() == exp_kind,
                        "E3c: control rejection error kind matches version and spec"
                    );
                }
                Ok((exp_first, exp_reason)) => {
                    let Ok(vec) = res else {
                        assert!(false, "E3d: valid outbound control frame encodes");
                        return;
                    };
                    verify_control_encoded(&vec, is_v5, kind, raw_id, exp_first, exp_reason);
                    core::mem::forget(vec);
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Harness 3: `encode_frame_bytes` and `encode_for` for PUBACK, PUBREC,
    // PUBREL, PUBCOMP, and PINGRESP in both V3.1.1 and V5.0.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(4)]
    fn encode_control_acks_and_pingresp_exact() {
        let is_v5: bool = kani::any();
        let version = if is_v5 { Version::V5 } else { Version::V311 };
        let via_encode_for: bool = kani::any();
        let kind: u8 = kani::any();
        kani::assume(kind <= 4);

        let raw_id: u16 = kani::any();
        kani::assume(raw_id != 0);
        let in_id = InboundPacketId::new(raw_id).unwrap();
        let out_id = OutboundPacketId::new(raw_id).unwrap();

        let reason_idx: u8 = kani::any();
        kani::assume(reason_idx <= 5);

        match kind {
            0 => check_control_call(
                version,
                OutboundFrame::Pingresp,
                via_encode_for,
                is_v5,
                0,
                raw_id,
                Ok((0xd0, None)),
            ),
            1 => check_control_call(
                version,
                OutboundFrame::Pubrel { packet_id: out_id },
                via_encode_for,
                is_v5,
                1,
                raw_id,
                Ok((0x62, None)),
            ),
            2 => {
                let reason = puback_reason_from_index(reason_idx);
                let expected = if is_v5 {
                    let code = match reason {
                        PubackReason::Success => 0x00,
                        PubackReason::NoMatchingSubscribers => 0x10,
                        PubackReason::QuotaExceeded | PubackReason::OverSizeLimit => 0x97,
                        PubackReason::ImplementationSpecificError => 0x83,
                        PubackReason::NotAuthorized => 0x87,
                    };
                    Ok((0x40, Some(code)))
                } else if matches!(
                    reason,
                    PubackReason::Success
                        | PubackReason::NoMatchingSubscribers
                        | PubackReason::NotAuthorized
                        | PubackReason::OverSizeLimit
                ) {
                    Ok((0x40, Some(0x00)))
                } else {
                    Err(ErrorKind::Unsupported)
                };
                check_control_call(
                    version,
                    OutboundFrame::Puback {
                        packet_id: in_id,
                        reason,
                    },
                    via_encode_for,
                    is_v5,
                    2,
                    raw_id,
                    expected,
                );
            }
            3 => {
                let reason = ack_reason_from_index(reason_idx);
                let expected = if is_v5 {
                    match reason {
                        AckReason::Success => Ok((0x50, Some(0x00))),
                        AckReason::PacketIdentifierNotFound => Err(ErrorKind::Protocol),
                        AckReason::QuotaExceeded | AckReason::OverSizeLimit => {
                            Ok((0x50, Some(0x97)))
                        }
                        AckReason::ImplementationSpecificError => Ok((0x50, Some(0x83))),
                        AckReason::NotAuthorized => Ok((0x50, Some(0x87))),
                    }
                } else if matches!(
                    reason,
                    AckReason::Success | AckReason::NotAuthorized | AckReason::OverSizeLimit
                ) {
                    Ok((0x50, Some(0x00)))
                } else {
                    Err(ErrorKind::Unsupported)
                };
                check_control_call(
                    version,
                    OutboundFrame::Pubrec {
                        packet_id: in_id,
                        reason,
                    },
                    via_encode_for,
                    is_v5,
                    3,
                    raw_id,
                    expected,
                );
            }
            _ => {
                let reason = ack_reason_from_index(reason_idx);
                let expected = if is_v5 {
                    match reason {
                        AckReason::Success => Ok((0x70, Some(0x00))),
                        AckReason::PacketIdentifierNotFound => Ok((0x70, Some(0x92))),
                        _ => Err(ErrorKind::Protocol),
                    }
                } else if matches!(
                    reason,
                    AckReason::Success | AckReason::PacketIdentifierNotFound
                ) {
                    Ok((0x70, Some(0x00)))
                } else {
                    Err(ErrorKind::Unsupported)
                };
                check_control_call(
                    version,
                    OutboundFrame::Pubcomp {
                        packet_id: in_id,
                        reason,
                    },
                    via_encode_for,
                    is_v5,
                    4,
                    raw_id,
                    expected,
                );
            }
        }

        kani::cover!(kind == 1 && is_v5 && !via_encode_for, "E3-v5-pubrel-0x62");
        kani::cover!(
            kind == 3 && is_v5 && reason_idx == 1,
            "E3-v5-pubrec-rejects-0x92"
        );
        kani::cover!(
            kind == 4 && is_v5 && reason_idx == 2,
            "E3-v5-pubcomp-rejects-0x97"
        );
        kani::cover!(
            kind == 2 && !is_v5 && reason_idx == 2 && via_encode_for,
            "E3-v311-puback-rejects-quota-encode-for"
        );
        kani::cover!(kind == 0 && !is_v5, "E3-v311-pingresp");
    }

    #[inline(always)]
    fn verify_filter_ack_case(
        version: Version,
        pid: InboundPacketId,
        unsubscribe: bool,
        codes: &[u8],
        check_slice_helper: bool,
    ) {
        let Ok(bytes) = encode_filter_ack(version, pid, unsubscribe, codes) else {
            assert!(false, "E4a: bounded encode_filter_ack always succeeds");
            return;
        };
        let expected_rem = match (version, unsubscribe) {
            (Version::V5, _) => 3 + codes.len(),
            (Version::V311, true) => 2,
            (Version::V311, false) => 2 + codes.len(),
        };
        assert!(
            wire_size(expected_rem) == bytes.len(),
            "E4b: announced wire_size equals exact bytes written"
        );
        let Some((remaining, got_pid, payload)) =
            read_filter_ack_wire(version, unsubscribe, &bytes)
        else {
            core::mem::forget(bytes);
            assert!(
                false,
                "E4c: independent SUBACK/UNSUBACK reader accepts frame"
            );
            return;
        };
        assert!(
            remaining == expected_rem && got_pid == pid.get(),
            "E4d: Remaining Length and Packet Identifier exact"
        );
        if version == Version::V311 && unsubscribe {
            assert!(
                payload.is_empty(),
                "E4e: V3.1.1 UNSUBACK writes no payload codes"
            );
        } else {
            assert!(
                payload.len() == codes.len(),
                "E4f: filter ACK payload carries exact code count"
            );
            let idx: usize = kani::any();
            kani::assume(idx < codes.len());
            assert!(
                payload[idx] == codes[idx],
                "E4g: every code preserved in wire order"
            );
        }
        if check_slice_helper {
            let sliced = filter_ack_codes(version, &bytes);
            assert!(
                slices_eq_4(sliced, payload),
                "E4h: filter_ack_codes matches decoded wire payload"
            );
        }
        core::mem::forget(bytes);
    }

    // -------------------------------------------------------------------------
    // Harness 4a: `encode_filter_ack` and `filter_ack_codes` across V3.1.1 and
    // V5.0 SUBACK/UNSUBACK on arbitrary `1..=4`-byte code slices (concrete
    // `(version, unsubscribe, len)` per arm so CBMC constant-folds capacity).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(2)]
    fn encode_filter_ack_short_exact() {
        let raw_id: u16 = kani::any();
        kani::assume(raw_id != 0);
        let pid = InboundPacketId::new(raw_id).unwrap();
        let short_raw: [u8; 4] = kani::any();

        let pick: u8 = kani::any();
        kani::assume(pick <= 5);
        match pick {
            0 => verify_filter_ack_case(Version::V5, pid, false, &short_raw[..1], true),
            1 => verify_filter_ack_case(Version::V5, pid, false, &short_raw[..4], true),
            2 => verify_filter_ack_case(Version::V5, pid, true, &short_raw[..3], true),
            3 => verify_filter_ack_case(Version::V311, pid, false, &short_raw[..2], true),
            4 => verify_filter_ack_case(Version::V311, pid, false, &short_raw[..4], true),
            _ => verify_filter_ack_case(Version::V311, pid, true, &short_raw[..3], true),
        }

        kani::cover!(pick == 5, "E4a-v311-unsuback-no-payload");
        kani::cover!(pick == 1, "E4a-v5-suback-4-codes");
        kani::cover!(pick == 3, "E4a-v311-suback-2-codes");
    }

    // -------------------------------------------------------------------------
    // Harness 4b: `encode_filter_ack` across the 1-byte -> 2-byte Remaining
    // Length varint boundary (`124..=126` codes) with concrete `(version,
    // unsubscribe, len)` per arm so CBMC constant-folds `try_reserve_exact`.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(3)]
    fn encode_filter_ack_varint_boundary_exact() {
        static LONG_CODES: [u8; 126] = [
            0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1,
            2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2,
            0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80,
            0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87,
            0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97,
            0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97, 0, 1,
            2, 0x80, 0x87, 0x97, 0, 1, 2, 0x80, 0x87, 0x97,
        ];

        let raw_id: u16 = kani::any();
        kani::assume(raw_id != 0);
        let pid = InboundPacketId::new(raw_id).unwrap();

        let pick: u8 = kani::any();
        kani::assume(pick <= 5);
        match pick {
            // V5 SUBACK: rem = 127 (1B) -> 128 (2B)
            0 => verify_filter_ack_case(Version::V5, pid, false, &LONG_CODES[..124], false),
            1 => verify_filter_ack_case(Version::V5, pid, false, &LONG_CODES[..125], false),
            // V5 UNSUBACK: rem = 128 (2B)
            2 => verify_filter_ack_case(Version::V5, pid, true, &LONG_CODES[..125], false),
            // V3.1.1 SUBACK: rem = 127 (1B) -> 128 (2B)
            3 => verify_filter_ack_case(Version::V311, pid, false, &LONG_CODES[..125], false),
            4 => verify_filter_ack_case(Version::V311, pid, false, &LONG_CODES[..126], false),
            // V3.1.1 UNSUBACK: ignores 126 codes, rem = 2 (1B)
            _ => verify_filter_ack_case(Version::V311, pid, true, &LONG_CODES[..126], false),
        }

        kani::cover!(pick == 0, "E4b-v5-rem-127-1B");
        kani::cover!(pick == 1, "E4b-v5-rem-128-2B");
        kani::cover!(pick == 4, "E4b-v311-suback-rem-128-2B");
        kani::cover!(pick == 5, "E4b-v311-unsuback-drops-126-codes");
    }

    #[inline(always)]
    fn verify_suback_slice(
        slice: &[u8],
        version: Version,
        unsubscribe: bool,
        raw_id: u16,
        codes: &[u8],
    ) {
        let is_v5 = version == Version::V5;
        let len = codes.len();
        let Some((remaining, got_pid, payload)) = read_filter_ack_wire(version, unsubscribe, slice)
        else {
            assert!(false, "E5g: independent filter ACK reader accepts frame");
            return;
        };
        assert!(
            wire_size(remaining) == slice.len() && got_pid == raw_id,
            "E5h: wire_size and Packet ID exact"
        );
        if !is_v5 && unsubscribe {
            assert!(payload.is_empty(), "E5i: V3.1.1 UNSUBACK has empty payload");
        } else {
            assert!(payload.len() == len, "E5j: emitted code count exact");
            let idx: usize = kani::any();
            kani::assume(idx < len);
            let expected_code = if is_v5 {
                codes[idx]
            } else if codes[idx] <= 2 {
                codes[idx]
            } else {
                0x80
            };
            assert!(
                payload[idx] == expected_code,
                "E5k: emitted reason code matches version rules (V3.1.1 maps >2 to 0x80)"
            );
            if !is_v5 {
                assert!(
                    matches!(payload[idx], 0 | 1 | 2 | 0x80),
                    "E5l: V3.1.1 SUBACK emits only MQTT 3.1.1 §3.9.3 return codes"
                );
            }
        }
        assert!(
            slices_eq_4(filter_ack_codes(version, slice), payload),
            "E5m: filter_ack_codes matches decoded wire payload"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 5: `encode_frame_bytes` for `OutboundFrame::Suback` and
    // `OutboundFrame::Unsuback` in both V3.1.1 and V5.0 on empty (`0`) and
    // arbitrary 2-code lists (concrete `(version, unsubscribe, len)` per arm
    // and ONE unified assertion block at the bottom).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(4)]
    fn encode_frame_bytes_suback_unsuback_exact() {
        let raw_id: u16 = kani::any();
        kani::assume(raw_id != 0);
        let pid = InboundPacketId::new(raw_id).unwrap();
        let pair: [u8; 2] = kani::any();
        let empty = FilterResults::new(&[]).unwrap();
        let two = FilterResults::new(&pair).unwrap();

        let pick: u8 = kani::any();
        kani::assume(pick <= 5);
        let (res, version, unsubscribe, expect_err) = match pick {
            0 => (
                encode_frame_bytes(
                    Version::V5,
                    OutboundFrame::Suback {
                        packet_id: pid,
                        results: empty,
                    },
                ),
                Version::V5,
                false,
                Some(ErrorKind::Protocol),
            ),
            1 => {
                let ok = is_mqtt5_suback_reason(pair[0]) && is_mqtt5_suback_reason(pair[1]);
                (
                    encode_frame_bytes(
                        Version::V5,
                        OutboundFrame::Suback {
                            packet_id: pid,
                            results: two,
                        },
                    ),
                    Version::V5,
                    false,
                    if ok { None } else { Some(ErrorKind::Protocol) },
                )
            }
            2 => {
                let ok = is_mqtt5_unsuback_reason(pair[0]) && is_mqtt5_unsuback_reason(pair[1]);
                (
                    encode_frame_bytes(
                        Version::V5,
                        OutboundFrame::Unsuback {
                            packet_id: pid,
                            results: two,
                        },
                    ),
                    Version::V5,
                    true,
                    if ok { None } else { Some(ErrorKind::Protocol) },
                )
            }
            3 => (
                encode_frame_bytes(
                    Version::V311,
                    OutboundFrame::Suback {
                        packet_id: pid,
                        results: empty,
                    },
                ),
                Version::V311,
                false,
                Some(ErrorKind::Protocol),
            ),
            4 => (
                encode_frame_bytes(
                    Version::V311,
                    OutboundFrame::Suback {
                        packet_id: pid,
                        results: two,
                    },
                ),
                Version::V311,
                false,
                None,
            ),
            _ => {
                let ok = matches!(pair[0], 0 | 0x11 | 0x8f) && matches!(pair[1], 0 | 0x11 | 0x8f);
                (
                    encode_frame_bytes(
                        Version::V311,
                        OutboundFrame::Unsuback {
                            packet_id: pid,
                            results: two,
                        },
                    ),
                    Version::V311,
                    true,
                    if ok {
                        None
                    } else {
                        Some(ErrorKind::Unsupported)
                    },
                )
            }
        };

        if let Some(exp_kind) = expect_err {
            let Err(err) = res else {
                if let Ok(fb) = res {
                    core::mem::forget(fb);
                }
                assert!(false, "E5a: invalid SUBACK/UNSUBACK results rejected");
                return;
            };
            assert!(
                err.kind() == exp_kind,
                "E5c: filter ACK rejection error kind exact"
            );
        } else {
            let Ok(fb) = res else {
                assert!(false, "E5d: valid SUBACK/UNSUBACK frame encodes");
                return;
            };
            verify_suback_slice(fb.as_slice(), version, unsubscribe, raw_id, &pair);
            core::mem::forget(fb);
        }

        kani::cover!(
            pick == 4 && pair[0] == 1 && pair[1] == 0x97,
            "E5-v311-suback-maps-0x97-to-0x80"
        );
        kani::cover!(
            pick == 1 && pair[0] == 0x11,
            "E5-v5-suback-rejects-unsub-code"
        );
        kani::cover!(
            pick == 2 && pair[0] == 0 && pair[1] == 0x11,
            "E5-v5-unsuback-valid"
        );
        kani::cover!(
            pick == 5 && pair[0] == 0 && pair[1] == 0x11,
            "E5-v311-unsuback-valid"
        );
    }

    // -------------------------------------------------------------------------
    // Harness 6: `disconnect_reason`, `refusal`, `refusal_for`, and
    // `session_refusal_for` exhaustively over all 256 `reason: u8` values,
    // both versions, and `before_connack: bool`.
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::unwind(3)]
    fn disconnect_and_refusals_exact() {
        let raw_reason: u8 = kani::any();
        let is_v5: bool = kani::any();
        let version = if is_v5 { Version::V5 } else { Version::V311 };
        let before_connack: bool = kani::any();

        // 1. `disconnect_reason(raw_reason)`: exact 4-byte V5 DISCONNECT.
        let disc = disconnect_reason(raw_reason);
        let disc_reason = read_v5_disconnect_wire(&disc);
        let disc_len = disc.len();
        core::mem::forget(disc);
        let Some(got_disc_reason) = disc_reason else {
            assert!(
                false,
                "E6a: disconnect_reason emits valid 4-byte V5 DISCONNECT"
            );
            return;
        };
        assert!(
            got_disc_reason == raw_reason && disc_len == 4,
            "E6b: disconnect_reason preserves exact reason byte with no extra bytes"
        );

        // 2. `refusal` and `refusal_for`: every emitted code strictly in table,
        // SP == 0 on every refusal CONNACK, None for V3.1.1 after CONNACK.
        let mut err = connack_too_large(0);
        err.reason = raw_reason;
        let v5_refusal = refusal(err, before_connack);
        let ver_refusal = refusal_for(version, err, before_connack);

        let expected_v5_code = if before_connack {
            if is_mqtt5_connack_error(raw_reason) {
                raw_reason
            } else {
                0x83
            }
        } else if is_mqtt5_server_disconnect_error(raw_reason) {
            raw_reason
        } else {
            0x83
        };

        let v5_len = v5_refusal.len();
        let v5_code = if before_connack {
            read_refusal_connack_wire(Version::V5, &v5_refusal)
        } else {
            read_v5_disconnect_wire(&v5_refusal)
        };
        core::mem::forget(v5_refusal);

        if before_connack {
            let Some(got) = v5_code else {
                if let Some(v) = ver_refusal {
                    core::mem::forget(v);
                }
                assert!(
                    false,
                    "E6c: before-CONNACK V5 refusal is valid CONNACK with SP=0"
                );
                return;
            };
            assert!(
                got == expected_v5_code && is_mqtt5_connack_error(got) && v5_len == 5,
                "E6d: before-CONNACK V5 refusal carries Table 3-1 error code and SP=0"
            );
        } else {
            let Some(got) = v5_code else {
                if let Some(v) = ver_refusal {
                    core::mem::forget(v);
                }
                assert!(
                    false,
                    "E6e: post-CONNACK V5 refusal is valid 4-byte DISCONNECT"
                );
                return;
            };
            assert!(
                got == expected_v5_code && is_mqtt5_server_disconnect_error(got) && v5_len == 4,
                "E6f: post-CONNACK V5 refusal carries Table 3-13 server error code"
            );
        }

        match (is_v5, before_connack) {
            (true, _) => {
                let Some(got_vec) = ver_refusal else {
                    assert!(false, "E6g: refusal_for(V5) always returns Some");
                    return;
                };
                let got_len = got_vec.len();
                core::mem::forget(got_vec);
                assert!(
                    got_len == v5_len,
                    "E6h: refusal_for(V5) matches refusal length"
                );
            }
            (false, false) => {
                let is_none = ver_refusal.is_none();
                if let Some(v) = ver_refusal {
                    core::mem::forget(v);
                }
                assert!(
                    is_none,
                    "E6i: V3.1.1 has no post-CONNACK server refusal frame"
                );
            }
            (false, true) => {
                let Some(got_vec) = ver_refusal else {
                    assert!(false, "E6j: V3.1.1 before-CONNACK refusal returns Some");
                    return;
                };
                let got_code = read_refusal_connack_wire(Version::V311, &got_vec);
                let got_len = got_vec.len();
                core::mem::forget(got_vec);
                let Some(code) = got_code else {
                    assert!(
                        false,
                        "E6k: V3.1.1 refusal is valid 4-byte CONNACK with SP=0"
                    );
                    return;
                };
                let expected_legacy = match raw_reason {
                    0x84 => 1,
                    0x85 => 2,
                    0x86 => 4,
                    0x87 => 5,
                    _ => 3,
                };
                assert!(
                    code == expected_legacy && (1..=5).contains(&code) && got_len == 4,
                    "E6l: V3.1.1 refusal maps strictly into return codes 1..=5 with SP=0"
                );
            }
        }

        // 3. `session_refusal_for`: admits only the 8 documented CONNACK codes.
        let allowed_session_refusal =
            matches!(raw_reason, 0x80 | 0x82 | 0x83 | 0x86..=0x89 | 0x97);
        let sess_res = session_refusal_for(version, raw_reason);
        if !allowed_session_refusal {
            let Err(err) = sess_res else {
                if let Ok(b) = sess_res {
                    core::mem::forget(b);
                }
                assert!(
                    false,
                    "E6m: session_refusal_for rejects disallowed reason codes"
                );
                return;
            };
            assert!(
                err.kind() == ErrorKind::Protocol,
                "E6n: disallowed session refusal reason is ProtocolError"
            );
        } else {
            let Ok(bytes) = sess_res else {
                assert!(false, "E6o: allowed session refusal reason encodes");
                return;
            };
            let sess_code = read_refusal_connack_wire(version, &bytes);
            let sess_len = bytes.len();
            core::mem::forget(bytes);
            let Some(code) = sess_code else {
                assert!(
                    false,
                    "E6p: session refusal decodes as valid CONNACK with SP=0"
                );
                return;
            };
            if is_v5 {
                assert!(
                    code == raw_reason && is_mqtt5_connack_error(code) && sess_len == 5,
                    "E6q: V5 session refusal exact"
                );
            } else {
                let exp_legacy = match raw_reason {
                    0x86 => 4,
                    0x87 => 5,
                    _ => 3,
                };
                assert!(
                    code == exp_legacy && sess_len == 4,
                    "E6r: V3.1.1 session refusal exact"
                );
            }
        }

        kani::cover!(
            is_v5 && before_connack && raw_reason == 0x8b,
            "E6-v5-connack-filters-0x8b"
        );
        kani::cover!(
            is_v5 && !before_connack && raw_reason == 0x84,
            "E6-v5-disconnect-filters-0x84"
        );
        kani::cover!(
            !is_v5 && before_connack && raw_reason == 0x85,
            "E6-v311-refusal-code-2"
        );
        kani::cover!(!is_v5 && !before_connack, "E6-v311-post-connack-none");
        kani::cover!(is_v5 && raw_reason == 0x97, "E6-session-refusal-0x97");
    }

    // -------------------------------------------------------------------------
    // Harness 7: `acknowledgement(version, first, body)` exact against
    // independent MQTT 3.1.1 / 5.0 PUBACK/PUBREC/PUBCOMP decoding on both
    // versions, all 256 `first` bytes, and arbitrary `0..=4`-byte bodies
    // (composing directly with Harness 3's outbound PUBACK/PUBREC/PUBCOMP
    // encoding).
    // -------------------------------------------------------------------------
    #[kani::proof]
    #[kani::stub(mqttiumd_wire::codec::read_property, unreachable_read_property)]
    #[kani::unwind(2)]
    fn acknowledgement_decode_exact() {
        let is_v5: bool = kani::any();
        let version = if is_v5 { Version::V5 } else { Version::V311 };

        let first: u8 = kani::any();
        let raw: [u8; 4] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 4);
        let body = &raw[..len];

        let expected: Option<(Acknowledgement, u16, u8)> = (|| {
            let kind = match first {
                0x40 => Acknowledgement::Puback,
                0x50 => Acknowledgement::Pubrec,
                0x70 => Acknowledgement::Pubcomp,
                _ => return None,
            };
            if len < 2 {
                return None;
            }
            let pid = u16::from_be_bytes([body[0], body[1]]);
            if pid == 0 {
                return None;
            }
            if !is_v5 {
                if len != 2 {
                    return None;
                }
                return Some((kind, pid, 0));
            }
            let reason = if len == 2 { 0 } else { body[2] };
            let reason_ok = match kind {
                Acknowledgement::Puback | Acknowledgement::Pubrec => {
                    is_mqtt5_puback_or_pubrec_reason(reason)
                }
                Acknowledgement::Pubcomp => is_mqtt5_pubcomp_reason(reason),
            };
            if !reason_ok {
                return None;
            }
            if len == 4 && body[3] != 0 {
                return None;
            }
            Some((kind, pid, reason))
        })();

        let actual = acknowledgement(version, first, body);
        match (actual, expected) {
            (None, None) => {}
            (Some((a_kind, a_pid, a_reason)), Some((e_kind, e_pid, e_reason))) => {
                assert!(
                    a_kind == e_kind && a_pid.get() == e_pid && a_reason == e_reason,
                    "E7a: decoded acknowledgement kind, Packet ID, and reason exact"
                );
            }
            (Some(_), None) => {
                assert!(
                    false,
                    "E7b: invalid first byte, zero ID, bad reason, or trailing bytes rejected"
                );
            }
            (None, Some(_)) => {
                assert!(false, "E7c: valid PUBACK/PUBREC/PUBCOMP accepted");
            }
        }

        kani::cover!(first == 0x41 && len == 2, "E7-nonzero-flags-rejected");
        kani::cover!(
            is_v5 && first == 0x70 && len == 4 && raw[2] == 0x92 && raw[3] == 0,
            "E7-v5-pubcomp-0x92-empty-props"
        );
        kani::cover!(
            !is_v5 && first == 0x40 && len == 3,
            "E7-v311-trailing-byte-rejected"
        );
        kani::cover!(
            is_v5 && first == 0x50 && len == 3 && raw[2] == 0x92,
            "E7-v5-pubrec-rejects-0x92"
        );
    }
}
