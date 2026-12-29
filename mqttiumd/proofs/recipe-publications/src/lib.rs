//! Kani proofs of what the stored publications of a retained message, of a Will
//! and to many targets have of their own, and of the expiries and the replay
//! pages (`mqttiumd_contract::{retained, will, wide, message_expiry,
//! replay_page}`): kinds 10, 11, 13, 16 to 18, 20 to 22 and 26 to 29.

#[cfg(kani)]
#[path = "../../recipe-lists/src/bytes.rs"]
mod bytes;

#[cfg(kani)]
mod harnesses {
    use core::mem::forget;

    use mqttiumd_contract::command::{FinishDelivery, Reader, RecipeError, Sink};
    use mqttiumd_contract::ids::{
        ConnectionGeneration, DeliveryId, LogicalOwnerId, OutboundPacketId, RequestId, RequestSeq,
        Revision, RunEpoch, SessionId, StoreIncarnation,
    };
    use mqttiumd_contract::message_expiry::{
        ExpireDelivery, ExpiringPublication, MessageExpiry, MessageTime,
    };
    use mqttiumd_contract::packet::Qos;
    use mqttiumd_contract::replay_page::ReplayPage;
    use mqttiumd_contract::retained::{RetainMask, RetainedQos0Head};
    use mqttiumd_contract::wide::{WideTarget, check_entries};
    use mqttiumd_contract::will::WillHead;

    use crate::bytes::{Written, any_operation, any_publication, any_qos, every_part, round_trip};

    fn any_time() -> MessageTime {
        MessageTime {
            logical: kani::any(),
        }
    }

    // --- the head of a retained publication at QoS 0: 136 bytes ---

    fn write_retained(head: &RetainedQos0Head, out: &mut Written<136>) {
        head.encode(out);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn retained_head_is_canonical() {
        let got = every_part(RetainedQos0Head::decode, write_retained);
        assert!(got.is_some(), "no head is refused");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn retained_head_round_trips() {
        let head = RetainedQos0Head {
            operation: any_operation(),
            request: RequestId::new(
                StoreIncarnation::new(kani::any()),
                RunEpoch::new(kani::any()),
                LogicalOwnerId::new(kani::any()),
                RequestSeq::new(kani::any()),
            ),
            publication: any_publication(),
            session: SessionId::new(kani::any()),
            session_revision: Revision::new(kani::any()),
            connection: ConnectionGeneration::new(kani::any()),
            ingress_order: kani::any(),
            route_revision: Revision::new(kani::any()),
        };
        round_trip(&head, write_retained, RetainedQos0Head::decode);
    }

    // --- the head of the publication of a Will: 112 bytes ---

    fn write_will(head: &WillHead, out: &mut Written<112>) {
        head.encode(out);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn will_head_is_canonical() {
        let got = every_part(WillHead::decode, write_will);
        assert!(got.is_some(), "no head is refused");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn will_head_round_trips() {
        let head = WillHead {
            operation: any_operation(),
            will: any_operation(),
            now: any_time(),
            publication: any_publication(),
            route_revision: Revision::new(kani::any()),
        };
        round_trip(&head, write_will, WillHead::decode);
    }

    // --- the targets that keep RETAIN ---

    fn mask_of<const SIZE: usize>(targets: usize) {
        let mut bytes: [u8; SIZE] = kani::any();
        bytes[0] = 0;
        bytes[1] = (SIZE - 2) as u8;
        let mut reader = Reader { bytes: &bytes };
        let got = RetainMask::decode_wide(&mut reader, targets, "mask");
        let last = bytes[SIZE - 1];
        assert!(
            got.is_ok() == (targets.is_multiple_of(8) || last >> (targets % 8) == 0),
            "a mask marks no target that there is not"
        );
        if let Ok(mask) = &got {
            assert!(reader.bytes.is_empty(), "a mask is read whole");
            let mut out = Written::<SIZE>::new();
            mask.encode_wide(targets, &mut out);
            assert!(out.is(&bytes), "a mask is written again to the same bytes");
            assert!(mask.check(targets, "mask").is_ok(), "a mask read is valid");
            let at: usize = kani::any();
            kani::assume(at < targets);
            assert!(
                mask.is_set(at) == (bytes[2 + at / 8] >> (at % 8) & 1 == 1),
                "a mask marks the targets that its bytes mark"
            );
        }
        kani::cover!(got.is_ok());
        forget(got);
        let other = RetainMask::decode_wide(&mut Reader { bytes: &bytes }, targets + 8, "mask");
        assert!(other.is_err(), "a mask of another length is refused");
        forget(other);
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn mask_of_17_targets_is_canonical() {
        mask_of::<5>(17);
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn mask_of_72_targets_is_canonical() {
        mask_of::<11>(72);
    }

    // --- a target among many: 17 bytes ---

    #[kani::proof]
    #[kani::unwind(10)]
    fn many_targets_are_canonical() {
        let entries: [[u8; 17]; 2] = kani::any();
        let got = check_entries(&entries);
        let targets = [
            WideTarget::unpack(&entries[0]),
            WideTarget::unpack(&entries[1]),
        ];
        if let Ok((highest, retain)) = got {
            let at: usize = kani::any();
            kani::assume(at < 17);
            assert!(
                targets[0].pack()[at] == entries[0][at] && targets[1].pack()[at] == entries[1][at],
                "a target is written again to the same bytes"
            );
            assert!(
                targets[0].session <= targets[1].session,
                "targets come by session"
            );
            assert!(
                highest == targets[0].effective_qos.max(targets[1].effective_qos)
                    && retain == (targets[0].retain || targets[1].retain),
                "what is said of all the targets is true"
            );
        }
        kani::cover!(got.is_ok());
        kani::cover!(got.is_err());
    }

    #[kani::proof]
    #[kani::unwind(10)]
    fn a_target_among_many_round_trips() {
        let target = WideTarget {
            session: SessionId::new(kani::any()),
            session_revision: Revision::new(kani::any()),
            effective_qos: any_qos(),
            retain: kani::any(),
        };
        let entry = target.pack();
        assert!(
            check_entries(&[entry]) == Ok((target.effective_qos, target.retain)),
            "a target written is accepted"
        );
        assert!(
            WideTarget::unpack(&entry) == target,
            "a target is read back"
        );
    }

    // --- an expiry ---

    #[kani::proof]
    #[kani::unwind(10)]
    fn expiring_is_canonical() {
        let bytes: [u8; 26] = kani::any();
        let len: usize = kani::any();
        kani::assume(1 <= len && len <= 26 && bytes[0] == 13);
        let got = ExpiringPublication::split_canonical_body(&bytes[1..len]);
        if let Ok((nested, expiry)) = got {
            assert!(
                nested.len() >= 7 && matches!(nested[6], 1 | 10 | 11 | 20 | 21 | 26 | 27),
                "the inner recipe is one that has an expiry"
            );
            let mut out = Written::<26>::new();
            let inner = |out: &mut Written<26>| -> Result<(), RecipeError> {
                out.extend_from_slice(nested);
                Ok(())
            };
            let written = ExpiringPublication::encode_around(expiry, &mut out, inner);
            assert!(
                written.is_ok() && out.is(&bytes[..len]),
                "the parts are written again to the same bytes"
            );
        }
        kani::cover!(got.is_ok_and(|parts| parts.0.len() == 9));
        kani::cover!(got.is_err() && len == 26);
    }

    fn write_expire(expire: &ExpireDelivery, out: &mut Written<139>) {
        expire.encode(out);
    }

    fn read_expire(reader: &mut Reader<'_>) -> Result<ExpireDelivery, RecipeError> {
        if reader.bytes.first() != Some(&16) {
            return Err(RecipeError::Truncated);
        }
        reader.bytes = &reader.bytes[1..];
        ExpireDelivery::decode(reader)
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn expire_delivery_is_canonical() {
        let got = every_part(read_expire, write_expire);
        kani::cover!(got.is_some());
        kani::cover!(got.is_none());
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn expire_delivery_round_trips() {
        let packet_id = OutboundPacketId::new(kani::any());
        kani::assume(packet_id.is_some());
        let expire = ExpireDelivery {
            finish: FinishDelivery {
                operation: any_operation(),
                delivery: DeliveryId {
                    publication: any_publication(),
                    index: kani::any(),
                },
                target: SessionId::new(kani::any()),
                target_revision: Revision::new(kani::any()),
                packet_id: packet_id.unwrap(),
                claim: any_operation(),
            },
            expiry: MessageExpiry {
                observed: any_time(),
                interval: kani::any(),
            },
            observed: any_time(),
        };
        round_trip(&expire, write_expire, read_expire);
    }

    // --- a page of a replay: 99 bytes ---

    fn write_page(page: &ReplayPage, out: &mut Written<100>) {
        page.encode(out);
    }

    fn read_page(reader: &mut Reader<'_>) -> Result<ReplayPage, RecipeError> {
        if reader.bytes.first() != Some(&29) {
            return Err(RecipeError::Truncated);
        }
        reader.bytes = &reader.bytes[1..];
        ReplayPage::decode(reader)
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn replay_page_is_canonical() {
        let got = every_part(read_page, write_page);
        kani::cover!(got.is_some());
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn replay_page_round_trips() {
        let page = ReplayPage {
            operation: any_operation(),
            session: SessionId::new(kani::any()),
            session_revision: Revision::new(kani::any()),
            cutoff: Revision::new(kani::any()),
            change: kani::any(),
            first_publication: any_publication(),
            limit: kani::any(),
            observed: any_time(),
        };
        round_trip(&page, write_page, read_page);
    }
}
