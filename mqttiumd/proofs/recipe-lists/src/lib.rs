//! Kani proofs of the lists of the stored publications and of the recipes that
//! hold another one (`mqttiumd_contract::command`): targets, claims, kinds 23
//! and 30.
//!
//! The list is proved for its number and its order, an item for its bytes. The
//! README says what is proved of each kind, and what is read.

#[cfg(kani)]
mod bytes;

#[cfg(kani)]
mod harnesses {
    use core::mem::forget;

    use mqttiumd_contract::command::{
        AnnotatedPublication, DeliveryCause, InlineClaim, Reader, RecipeError, Sink, Target,
        WithClaims, encode_claims, encode_targets,
    };
    use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision, SessionId};
    use mqttiumd_contract::packet::Qos;

    use crate::bytes::{Written, any_publication, any_qos, every_part, round_trip};

    const MOST: usize = 2;

    // --- a target: 22 bytes ---

    #[kani::proof]
    #[kani::unwind(4)]
    fn target_is_canonical() {
        let publication = any_publication();
        let got = every_part::<22, _>(
            |reader| reader.target(publication, "cause"),
            |target, out| target.encode(out),
        );
        if let Some(target) = &got {
            assert!(
                target.delivery.publication == publication,
                "a target is one of the publication"
            );
        }
        kani::cover!(got.is_some());
        kani::cover!(got.is_none());
    }

    fn any_target(delivery: DeliveryId) -> Target {
        Target {
            session: SessionId::new(kani::any()),
            session_revision: Revision::new(kani::any()),
            delivery,
            effective_qos: any_qos(),
            cause: DeliveryCause::LiveExact,
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn target_round_trips() {
        let publication = any_publication();
        let target = any_target(DeliveryId {
            publication,
            index: kani::any(),
        });
        round_trip::<22, _>(
            &target,
            |target, out| target.encode(out),
            |reader| reader.target(publication, "cause"),
        );
    }

    // --- the list of the targets ---

    /// `COUNT` targets whose sessions and places are arbitrary. What a target
    /// holds is `target_is_canonical`; this is their number and their order.
    fn targets_of<const COUNT: usize, const SIZE: usize>() {
        let mut bytes = [0; SIZE];
        bytes[1] = COUNT as u8;
        for at in 0..COUNT {
            let target = 2 + 22 * at;
            bytes[target + 7] = kani::any();
            bytes[target + 19] = kani::any();
            bytes[target + 20] = 1;
            bytes[target + 21] = 1;
        }
        let publication = any_publication();
        let none = Target {
            session: SessionId::new(0),
            session_revision: Revision::new(0),
            delivery: DeliveryId {
                publication,
                index: 0,
            },
            effective_qos: Qos::AtMostOnce,
            cause: DeliveryCause::LiveExact,
        };
        let (mut targets, mut kept) = ([none; COUNT], 0);
        let mut reader = Reader { bytes: &bytes[2..] };
        let read = reader.each(
            COUNT,
            |reader| reader.target(publication, "cause"),
            |target| {
                targets[kept] = target;
                kept += 1;
                true
            },
        );
        assert!(
            read.is_ok() && reader.bytes.is_empty() && kept == COUNT,
            "every target is read"
        );
        let mut out = Written::<SIZE>::new();
        encode_targets(&targets, &mut out);
        assert!(
            out.is(&bytes),
            "targets are written again to the same bytes"
        );
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_number_of_targets_is_bounded() {
        let bytes: [u8; 48] = kani::any();
        let (len, most): (usize, usize) = (kani::any(), kani::any());
        kani::assume(len <= 48);
        let mut reader = Reader {
            bytes: &bytes[..len],
        };
        let got = reader.target_count(most);
        let count = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        assert!(
            got.is_ok() == (len >= 2 && count <= most && 22 * count <= len - 2),
            "as many targets as the bound and the bytes allow"
        );
        if let Ok(got) = got {
            assert!(
                got == count && reader.bytes.len() == len - 2,
                "the number of targets is the one that is written"
            );
        }
        kani::cover!(got.is_ok_and(|count| count == 0));
        kani::cover!(got.is_ok_and(|count| count == 2));
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn no_target_is_canonical() {
        targets_of::<0, 2>();
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn one_target_is_canonical() {
        targets_of::<1, 24>();
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn two_targets_are_canonical() {
        targets_of::<2, 46>();
    }

    // --- a claim: 4 bytes, and the list of them ---

    #[kani::proof]
    #[kani::unwind(4)]
    fn one_claim_is_canonical() {
        claims_of::<6>(1);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn two_claims_are_canonical() {
        claims_of::<10>(2);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn claims_are_bounded() {
        let got = Reader {
            bytes: &[0, 1, 0, 0, 0, 1],
        }
        .claims(0);
        assert!(got.is_err(), "no more claims than targets");
        forget(got);
    }

    fn claims_of<const SIZE: usize>(count: u8) {
        let mut bytes: [u8; SIZE] = kani::any();
        bytes[0] = 0;
        bytes[1] = count;
        let mut reader = Reader { bytes: &bytes };
        let got = reader.claims(MOST);
        if let Ok(claims) = &got {
            assert!(reader.bytes.is_empty(), "every claim is read");
            let mut out = Written::<SIZE>::new();
            encode_claims(claims.as_slice(), &mut out);
            assert!(out.is(&bytes), "claims are written again to the same bytes");
        }
        kani::cover!(got.is_ok());
        forget(got);
        let mut short = Reader {
            bytes: &bytes[..SIZE - 1],
        };
        assert!(short.claims(MOST).is_err(), "claims cut short are refused");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn claims_round_trip() {
        let any_claim = || {
            let packet_id = OutboundPacketId::new(kani::any());
            kani::assume(packet_id.is_some());
            InlineClaim {
                target_index: kani::any(),
                packet_id: packet_id.unwrap(),
            }
        };
        let claims = [any_claim(), any_claim()];
        let mut out = Written::<10>::new();
        encode_claims(&claims, &mut out);
        let got = out.reader().claims(MOST);
        let Ok(read) = &got else {
            panic!("claims are read")
        };
        let read = read.as_slice();
        assert!(
            read.len() == 2 && read[0] == claims[0] && read[1] == claims[1],
            "claims are read back in their order"
        );
        forget(got);
    }

    // --- the recipes within another one ---

    fn copy<const ROOM: usize>(
        bytes: &[u8],
    ) -> impl FnOnce(&mut Written<ROOM>) -> Result<(), RecipeError> {
        move |out| {
            out.extend_from_slice(bytes);
            Ok(())
        }
    }

    #[kani::proof]
    #[kani::unwind(13)]
    fn annotated_is_canonical() {
        let bytes: [u8; 20] = kani::any();
        let len: usize = kani::any();
        kani::assume(1 <= len && len <= 20 && bytes[0] == 23);
        let got = AnnotatedPublication::split_canonical_body(&bytes[1..len]);
        if let Ok((properties, nested)) = got {
            assert!(
                !properties.is_empty() && nested.len() >= 7,
                "neither part is empty"
            );
            assert!(
                matches!(nested[6], 1 | 10 | 11 | 13 | 20 | 21 | 24..=27 | 30),
                "the inner recipe is one that has properties"
            );
            let mut out = Written::<20>::new();
            let written =
                AnnotatedPublication::encode_around(copy(properties), &mut out, copy(nested));
            assert!(
                written.is_ok() && out.is(&bytes[..len]),
                "the parts are written again to the same bytes"
            );
        }
        kani::cover!(got.is_ok_and(|parts| parts.0.len() == 3));
        kani::cover!(got.is_ok_and(|parts| parts.1.len() == 9));
        kani::cover!(len == 20 && got.is_err());
    }

    #[kani::proof]
    #[kani::unwind(13)]
    fn annotated_round_trips() {
        let properties: [u8; 3] = kani::any();
        let nested: [u8; 9] = kani::any();
        let (first, second): (usize, usize) = (kani::any(), kani::any());
        kani::assume(1 <= first && first <= 3 && 7 <= second && second <= 9);
        kani::assume(matches!(
            nested[6],
            1 | 10 | 11 | 13 | 20 | 21 | 24..=27 | 30
        ));
        let (properties, nested) = (&properties[..first], &nested[..second]);
        let mut out = Written::<21>::new();
        assert!(
            AnnotatedPublication::encode_around(copy(properties), &mut out, copy(nested)).is_ok()
        );
        let got = AnnotatedPublication::split_canonical_body(&out.bytes[1..out.len]);
        let Ok(parts) = got else {
            panic!("the two parts are read")
        };
        let (one, two): (usize, usize) = (kani::any(), kani::any());
        kani::assume(one < first && two < second);
        assert!(
            parts.0.len() == first
                && parts.0[one] == properties[one]
                && parts.1.len() == second
                && parts.1[two] == nested[two],
            "the two parts are read back"
        );
    }

    fn with_claims_of<const SIZE: usize>() {
        let mut bytes: [u8; SIZE] = kani::any();
        let nested = SIZE - 11;
        (bytes[0], bytes[1], bytes[2]) = (30, 0, 1);
        bytes[7..11].copy_from_slice(&[0, 0, 0, nested as u8]);
        let got = WithClaims::split_canonical_body(&bytes[1..], MOST);
        if let Ok((claims, inner)) = &got {
            assert!(
                claims.len() == 1 && inner.len() == nested,
                "the claim and the recipe are read whole"
            );
            assert!(
                matches!(inner[6], 10 | 13 | 17 | 18 | 20 | 22),
                "the inner recipe is one that has claims"
            );
            let (claims, inner) = ([claims.as_slice()[0]], &inner[..nested]);
            let mut out = Written::<SIZE>::new();
            let written = WithClaims::encode_around(&claims, &mut out, copy(inner));
            assert!(
                written.is_ok() && out.is(&bytes),
                "the claims and the recipe are written again to the same bytes"
            );
        }
        kani::cover!(got.is_ok());
        kani::cover!(got.is_err());
        forget(got);
        let short = WithClaims::split_canonical_body(&bytes[1..SIZE - 1], MOST);
        assert!(short.is_err(), "a recipe cut short is refused");
        forget(short);
        bytes[10] -= 1;
        let more = WithClaims::split_canonical_body(&bytes[1..], MOST);
        assert!(more.is_err(), "a byte after the recipe is refused");
        forget(more);
    }

    #[kani::proof]
    #[kani::unwind(8)]
    fn with_claims_is_canonical() {
        with_claims_of::<19>();
    }
}
