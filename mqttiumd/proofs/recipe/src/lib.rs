//! Kani proofs of `mqttiumd_contract::command::Recipe` canonical header checks,
//! fixed-size recipe codecs (kinds 2, 4, 5, 6, 19), and `RetainMask`
//! canonicality.
//!
//! `Recipe::decode_up_to` validates the 7-byte header via `Recipe::check_header`
//! and dispatches the proved kinds (2, 4, 5, 6, 19) directly to each variant's
//! `decode_canonical_body`; `Recipe::encode_canonical`,
//! `FrozenRecipe::encode_canonical_into`, and `FrozenRecipe::canonical_arc`
//! share each proved variant's `encode_stack` helper with `encode_canonical`.
//! Proving those single-source-of-truth functions directly keeps every proof
//! bound to the production implementation without linking all 24 variants
//! (including `BTreeSet` and recursive wrappers) into every CBMC goto-program.
//!
//! No `unsafe` and no stubs are used anywhere in this crate.

#[cfg(kani)]
mod harnesses {
    use std::sync::Arc;

    use mqttiumd_contract::command::{
        ClaimDelivery, ConsumeDelivery, FinishDelivery, LAST_KIND, RECIPE_FORMAT, Recipe,
        RecipeError, ReleaseInbound,
    };
    use mqttiumd_contract::ids::{
        DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId, OperationId,
        OperationSeq, OutboundPacketId, PublicationId, PublicationSeq, Revision, RunEpoch,
        SessionId, StoreIncarnation,
    };
    use mqttiumd_contract::retained::RetainMask;

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /// Universal byte-for-byte slice equality using one symbolic index so CBMC
    /// verifies every position without unrolling a long compare loop or `memcmp`.
    fn bytes_eq(actual: &[u8], expected: &[u8]) -> bool {
        if actual.len() != expected.len() {
            return false;
        }
        if expected.is_empty() {
            return true;
        }
        let idx: usize = kani::any();
        kani::assume(idx < expected.len());
        actual[idx] == expected[idx]
    }

    fn has_canonical_encoding(out: &[u8], kind: u8, body: &[u8]) -> bool {
        out.len() == 7 + body.len()
            && out[0] == b'M'
            && out[1] == b'Q'
            && out[2] == b'D'
            && out[3] == b'R'
            && out[4] == 0
            && out[5] == 1
            && out[6] == kind
            && bytes_eq(&out[7..], body)
    }

    fn is_invalid_field<T>(res: &Result<T, RecipeError>, expected: &str) -> bool {
        let Err(RecipeError::InvalidField(actual)) = res else {
            return false;
        };
        bytes_eq(actual.as_bytes(), expected.as_bytes())
    }

    fn any_operation() -> OperationId {
        OperationId::new(
            StoreIncarnation::new(kani::any()),
            RunEpoch::new(kani::any()),
            LogicalOwnerId::new(kani::any()),
            OperationSeq::new(kani::any()),
        )
    }

    fn any_publication() -> PublicationId {
        PublicationId::new(
            StoreIncarnation::new(kani::any()),
            RunEpoch::new(kani::any()),
            LogicalOwnerId::new(kani::any()),
            PublicationSeq::new(kani::any()),
        )
    }

    fn any_delivery() -> DeliveryId {
        DeliveryId {
            publication: any_publication(),
            index: kani::any(),
        }
    }

    fn any_outbound_packet_id() -> OutboundPacketId {
        let raw: u16 = kani::any();
        kani::assume(raw != 0);
        OutboundPacketId::new(raw).unwrap()
    }

    fn any_inbound_packet_id() -> InboundPacketId {
        let raw: u16 = kani::any();
        kani::assume(raw != 0);
        InboundPacketId::new(raw).unwrap()
    }

    // -------------------------------------------------------------------------
    // Property 1: Recipe 7-byte header (magic, format, kind, last_kind)
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(4)]
    fn header_checks_magic_format_and_kind() {
        let buf: [u8; 8] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 8);
        let last_kind: u8 = kani::any();
        let slice = &buf[..len];

        let res = Recipe::check_header(last_kind, slice);
        if len < 4 {
            assert!(
                matches!(res, Err(RecipeError::Truncated)),
                "R1a: slices shorter than 4 bytes fail with Truncated"
            );
            kani::cover!(len == 0, "R1-empty");
        } else if buf[0] != b'M' || buf[1] != b'Q' || buf[2] != b'D' || buf[3] != b'R' {
            assert!(
                matches!(res, Err(RecipeError::BadMagic)),
                "R1b: wrong magic fails with BadMagic"
            );
            kani::cover!(true, "R1-bad-magic");
        } else if len < 6 {
            assert!(
                matches!(res, Err(RecipeError::Truncated)),
                "R1c: truncated format fails with Truncated"
            );
            kani::cover!(len == 5, "R1-trunc-format");
        } else {
            let format = u16::from_be_bytes([buf[4], buf[5]]);
            if format != RECIPE_FORMAT {
                assert!(
                    matches!(res, Err(RecipeError::UnknownFormat(f)) if f == format),
                    "R1d: format != 1 fails with UnknownFormat"
                );
                kani::cover!(true, "R1-bad-format");
            } else if len < 7 {
                assert!(
                    matches!(res, Err(RecipeError::Truncated)),
                    "R1e: missing kind fails with Truncated"
                );
                kani::cover!(true, "R1-trunc-kind");
            } else if buf[6] > last_kind {
                assert!(
                    matches!(res, Err(RecipeError::UnknownKind(k)) if k == buf[6]),
                    "R1f: kind above last_kind fails with UnknownKind"
                );
                kani::cover!(buf[6] == 26 && last_kind == 25, "R1-kind-above-last-kind");
            } else {
                let Ok((kind, body)) = res else {
                    panic!("R1g: valid 7-byte header must succeed");
                };
                assert!(
                    kind == buf[6] && body.len() == len - 7,
                    "R1g: valid header returns exact kind and body tail"
                );
                kani::cover!(len == 7, "R1-header-ok-7");
                kani::cover!(len == 8, "R1-header-ok-8");
            }
        }
    }

    // -------------------------------------------------------------------------
    // Property 2: Fixed-size tags (2, 4, 5, 6, 19)
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(4)]
    fn kind_2_release_inbound_decode_is_total_and_canonical() {
        let buf: [u8; 51] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 51);
        let body = &buf[..len];
        let pid = u16::from_be_bytes([buf[40], buf[41]]);

        let decoded = ReleaseInbound::decode_canonical_body(body);
        if len < 42 {
            assert!(
                matches!(decoded, Err(RecipeError::Truncated)),
                "R2a: truncated ReleaseInbound is rejected"
            );
            kani::cover!(len == 0, "R2-empty-body");
        } else if pid == 0 {
            assert!(
                is_invalid_field(&decoded, "packet_id"),
                "R2b: ReleaseInbound rejects zero packet_id"
            );
            kani::cover!(len == 50, "R2-zero-pid");
        } else if len < 50 {
            assert!(
                matches!(decoded, Err(RecipeError::Truncated)),
                "R2a: truncated ReleaseInbound is rejected"
            );
        } else if len > 50 {
            assert!(
                matches!(decoded, Err(RecipeError::TrailingBytes)),
                "R2c: ReleaseInbound rejects trailing bytes"
            );
            kani::cover!(true, "R2-trailing");
        } else {
            let Ok(value) = decoded else {
                panic!("R2d: well-formed 50-byte ReleaseInbound body must decode");
            };
            let mut out = Vec::with_capacity(57);
            assert!(
                value.encode_canonical(&mut out).is_ok(),
                "R2e: decoded ReleaseInbound re-encodes"
            );
            assert!(
                has_canonical_encoding(&out, 2, body),
                "R2f: ReleaseInbound canonical encoding is unique"
            );
            kani::cover!(true, "R2-ok");
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kind_2_release_inbound_roundtrips() {
        let source_session = SessionId::new(kani::any());
        let exchange_session = SessionId::new(kani::any());
        let inner = ReleaseInbound {
            operation: any_operation(),
            source_session,
            packet_id: any_inbound_packet_id(),
            exchange: ExchangeId {
                session: exchange_session,
                generation: ExchangeGeneration::new(kani::any()),
            },
        };
        let mut encoded = Vec::with_capacity(57);
        let enc = inner.encode_canonical(&mut encoded);
        if exchange_session != source_session {
            assert!(
                matches!(enc, Err(RecipeError::ForeignExchange)),
                "R2h: ReleaseInbound rejects foreign exchange session"
            );
            kani::cover!(true, "R2-foreign-exchange");
        } else {
            assert!(enc.is_ok() && encoded.len() == 57);
            let Ok((kind, enc_body)) = Recipe::check_header(LAST_KIND, &encoded) else {
                panic!("R2i: encoded ReleaseInbound header must validate");
            };
            assert!(kind == 2, "R2i: ReleaseInbound writes kind 2");
            let back = ReleaseInbound::decode_canonical_body(enc_body);
            assert!(
                matches!(back, Ok(r) if r == inner),
                "R2j: ReleaseInbound round-trips equal"
            );
            kani::cover!(true, "R2-roundtrip-ok");
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kind_4_claim_delivery_decode_is_total_and_canonical() {
        let buf: [u8; 87] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 87);
        let body = &buf[..len];
        let pid = u16::from_be_bytes([buf[84], buf[85]]);

        let decoded = ClaimDelivery::decode_canonical_body(body);
        if len < 86 {
            assert!(
                matches!(decoded, Err(RecipeError::Truncated)),
                "R4a: truncated ClaimDelivery is rejected"
            );
            kani::cover!(len == 85, "R4-truncated-85");
        } else if pid == 0 {
            assert!(
                is_invalid_field(&decoded, "outbound_packet_id"),
                "R4b: ClaimDelivery rejects zero outbound packet_id"
            );
            kani::cover!(len == 86, "R4-zero-pid");
        } else if len > 86 {
            assert!(
                matches!(decoded, Err(RecipeError::TrailingBytes)),
                "R4c: ClaimDelivery rejects trailing bytes"
            );
            kani::cover!(true, "R4-trailing");
        } else {
            let Ok(value) = decoded else {
                panic!("R4d: well-formed 86-byte ClaimDelivery body must decode");
            };
            let mut out = Vec::with_capacity(93);
            value.encode_canonical(&mut out);
            assert!(
                has_canonical_encoding(&out, 4, body),
                "R4e: ClaimDelivery canonical encoding is unique"
            );
            kani::cover!(true, "R4-ok");
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kind_4_claim_delivery_roundtrips() {
        let inner = ClaimDelivery {
            operation: any_operation(),
            delivery: any_delivery(),
            target: SessionId::new(kani::any()),
            target_revision: Revision::new(kani::any()),
            packet_id: any_outbound_packet_id(),
        };
        let mut encoded = Vec::with_capacity(93);
        inner.encode_canonical(&mut encoded);
        assert!(encoded.len() == 93);
        let Ok((kind, enc_body)) = Recipe::check_header(LAST_KIND, &encoded) else {
            panic!("R4f: encoded ClaimDelivery header must validate");
        };
        assert!(kind == 4, "R4f: ClaimDelivery writes kind 4");
        let back = ClaimDelivery::decode_canonical_body(enc_body);
        assert!(
            matches!(back, Ok(r) if r == inner),
            "R4f: ClaimDelivery round-trips equal"
        );
        kani::cover!(true, "R4-roundtrip-ok");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kinds_5_and_19_finish_delivery_decode_is_total_and_canonical() {
        let buf: [u8; 119] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 119);
        let body = &buf[..len];
        let pid = u16::from_be_bytes([buf[84], buf[85]]);

        let decoded = FinishDelivery::decode_canonical_body(body);
        if len < 86 {
            assert!(
                matches!(decoded, Err(RecipeError::Truncated)),
                "R5a: truncated FinishDelivery/PreparePubrel is rejected"
            );
        } else if pid == 0 {
            assert!(
                is_invalid_field(&decoded, "outbound_packet_id"),
                "R5b: FinishDelivery/PreparePubrel rejects zero outbound packet_id"
            );
            kani::cover!(len == 118, "R5-zero-pid");
        } else if len < 118 {
            assert!(
                matches!(decoded, Err(RecipeError::Truncated)),
                "R5a: truncated FinishDelivery/PreparePubrel is rejected"
            );
        } else if len > 118 {
            assert!(
                matches!(decoded, Err(RecipeError::TrailingBytes)),
                "R5c: FinishDelivery/PreparePubrel rejects trailing bytes"
            );
            kani::cover!(true, "R5-trailing");
        } else {
            let Ok(value) = decoded else {
                panic!("R5d: well-formed 118-byte FinishDelivery/PreparePubrel body must decode");
            };
            let is_prepare: bool = kani::any();
            let kind: u8 = if is_prepare { 19 } else { 5 };
            let mut out = Vec::with_capacity(125);
            value.encode_canonical(is_prepare, &mut out);
            assert!(
                has_canonical_encoding(&out, kind, body),
                "R5f: FinishDelivery and PreparePubrel canonical encodings are unique"
            );
            kani::cover!(!is_prepare, "R5-ok-kind5");
            kani::cover!(is_prepare, "R5-ok-kind19");
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kinds_5_and_19_finish_delivery_roundtrip() {
        let is_prepare: bool = kani::any();
        let kind: u8 = if is_prepare { 19 } else { 5 };
        let inner = FinishDelivery {
            operation: any_operation(),
            delivery: any_delivery(),
            target: SessionId::new(kani::any()),
            target_revision: Revision::new(kani::any()),
            packet_id: any_outbound_packet_id(),
            claim: any_operation(),
        };
        let mut encoded = Vec::with_capacity(125);
        inner.encode_canonical(is_prepare, &mut encoded);
        assert!(encoded.len() == 125);
        let Ok((got_kind, enc_body)) = Recipe::check_header(LAST_KIND, &encoded) else {
            panic!("R5g: encoded header must validate");
        };
        assert!(got_kind == kind, "R5g: writes matching kind tag");
        let back = FinishDelivery::decode_canonical_body(enc_body);
        assert!(
            matches!(back, Ok(r) if r == inner),
            "R5g: FinishDelivery/PreparePubrel round-trips equal"
        );
        kani::cover!(!is_prepare, "R5-rt-kind5");
        kani::cover!(is_prepare, "R5-rt-kind19");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kind_6_consume_delivery_decode_is_total_and_canonical() {
        let buf: [u8; 85] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 85);
        let body = &buf[..len];

        let decoded = ConsumeDelivery::decode_canonical_body(body);
        if len < 84 {
            assert!(
                matches!(decoded, Err(RecipeError::Truncated)),
                "R6a: truncated ConsumeDelivery fails with Truncated"
            );
            kani::cover!(len == 83, "R6-truncated-83");
        } else if len > 84 {
            assert!(
                matches!(decoded, Err(RecipeError::TrailingBytes)),
                "R6b: ConsumeDelivery rejects trailing bytes"
            );
            kani::cover!(true, "R6-trailing");
        } else {
            let Ok(value) = decoded else {
                panic!("R6c: any 84-byte ConsumeDelivery body must decode");
            };
            let mut out = Vec::with_capacity(91);
            value.encode_canonical(&mut out);
            assert!(
                has_canonical_encoding(&out, 6, body),
                "R6d: ConsumeDelivery canonical encoding is unique"
            );
            kani::cover!(true, "R6-ok");
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn kind_6_consume_delivery_roundtrips() {
        let inner = ConsumeDelivery {
            operation: any_operation(),
            delivery: any_delivery(),
            target: SessionId::new(kani::any()),
            target_revision: Revision::new(kani::any()),
        };
        let mut encoded = Vec::with_capacity(91);
        inner.encode_canonical(&mut encoded);
        assert!(encoded.len() == 91);
        let Ok((kind, enc_body)) = Recipe::check_header(LAST_KIND, &encoded) else {
            panic!("R6e: encoded header must validate");
        };
        assert!(kind == 6, "R6e: ConsumeDelivery writes kind 6");
        let back = ConsumeDelivery::decode_canonical_body(enc_body);
        assert!(
            matches!(back, Ok(r) if r == inner),
            "R6e: ConsumeDelivery round-trips equal"
        );
        kani::cover!(true, "R6-roundtrip-ok");
    }

    // -------------------------------------------------------------------------
    // Property 3: RetainMask canonicality and uniqueness (kinds 10, 11, 18, 20, 21, 22)
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(12)]
    fn retain_mask_wide_is_canonical_and_unique() {
        let raw: [u8; 10] = kani::any();
        let raw_len: usize = kani::any();
        kani::assume(raw_len <= 10);
        let target_count: usize = kani::any();
        kani::assume(target_count <= 80);

        // 1. Direct RetainMask::Wide with len <= 8 MUST always be rejected.
        let wide = RetainMask::Wide(Arc::from(&raw[..raw_len]));
        let checked = wide.check(target_count, "retain_targets");
        if raw_len <= 8 || raw[raw_len - 1] == 0 {
            assert!(
                matches!(checked, Err(RecipeError::InvalidField(_))),
                "RM1a: RetainMask::Wide rejects len <= 8 and trailing zero bytes"
            );
            kani::cover!(raw_len == 0, "RM1-wide-empty-rejected");
            kani::cover!(raw_len == 1 && raw[0] == 1, "RM1-wide-short-rejected");
            kani::cover!(
                raw_len == 9 && raw[8] == 0,
                "RM1-wide-trailing-zero-rejected"
            );
        } else {
            let highest_bit = (raw_len - 1) * 8 + (7 - raw[raw_len - 1].leading_zeros() as usize);
            assert!(
                checked.is_ok() == (highest_bit < target_count),
                "RM1e: canonical RetainMask::Wide accepted iff highest bit < target_count"
            );
            kani::cover!(checked.is_ok(), "RM1-wide-valid-accepted");
            kani::cover!(checked.is_err(), "RM1-wide-oob-rejected");
        }

        // 2. RetainMask::from_bytes produces only canonical Inline/Wide values,
        //    preserves every bit, and matches is_zero().
        let norm = RetainMask::from_bytes(&raw[..raw_len]);
        let bit: usize = kani::any();
        kani::assume(bit < 80);
        let expected_bit = (bit / 8) < raw_len && ((raw[bit / 8] >> (bit % 8)) & 1) != 0;
        assert!(
            norm.is_set(bit) == expected_bit,
            "RM1b: RetainMask::from_bytes preserves every bit"
        );
        let mut any_bit = false;
        for i in 0..raw_len {
            any_bit |= raw[i] != 0;
        }
        assert!(
            norm.is_zero() == !any_bit,
            "RM1c: RetainMask::is_zero agrees with all bits being zero"
        );
        match &norm {
            RetainMask::Inline(_) => {
                kani::cover!(any_bit, "RM1-inline-nonzero");
                kani::cover!(!any_bit, "RM1-inline-zero");
            }
            RetainMask::Wide(bytes) => {
                assert!(
                    bytes.len() > 8 && bytes[bytes.len() - 1] != 0,
                    "RM1d: RetainMask::from_bytes produces only canonical Wide slices"
                );
                kani::cover!(true, "RM1-wide-canonical");
            }
        }
    }
}
