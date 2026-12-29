//! Kani proofs of the fields that the stored recipes share
//! (`mqttiumd_contract::command`, `mqttiumd_contract::properties`): the head of
//! an admission, its payload and costs, a text, the properties of a message.
//!
//! Each is a function of its own, that the encoder and the decoder of a kind
//! call one after the other. It is read from the front of the bytes and leaves
//! the rest: what holds of each holds of their sequence. The README of
//! `recipe-lists` has the table of the kinds.

#[cfg(kani)]
#[path = "../../recipe-lists/src/bytes.rs"]
mod bytes;

#[cfg(kani)]
mod harnesses {
    use core::mem::forget;

    use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
    use mqttiumd_contract::command::{
        AdmitHead, Costs, PayloadRef, Reader, Sink, Source, encode_payload, encode_text,
    };
    use mqttiumd_contract::ids::{
        ExchangeGeneration, ExchangeId, InboundPacketId, LogicalOwnerId, PayloadId, PayloadSeq,
        RequestId, RequestSeq, Revision, RunEpoch, SessionId, StoreIncarnation,
    };
    use mqttiumd_contract::packet::SharedBytes;
    use mqttiumd_contract::properties::PublishProperties;

    use crate::bytes::{Written, any_operation, any_publication, any_qos, every_part, round_trip};

    const MOST: usize = 2;

    // --- the head of an admission: 132 bytes ---

    fn write_head(head: &AdmitHead, out: &mut Written<132>) {
        head.encode(out);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn head_is_canonical() {
        let got = every_part::<132, _>(AdmitHead::decode, write_head);
        if let Some(head) = &got {
            assert!(
                head.source.exchange.session == head.source.session,
                "the exchange is one of the source"
            );
        }
        kani::cover!(got.is_some());
        kani::cover!(got.is_none());
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn head_round_trips() {
        let session = SessionId::new(kani::any());
        let packet_id = InboundPacketId::new(kani::any());
        kani::assume(packet_id.is_some());
        let head = AdmitHead {
            operation: any_operation(),
            request: RequestId::new(
                StoreIncarnation::new(kani::any()),
                RunEpoch::new(kani::any()),
                LogicalOwnerId::new(kani::any()),
                RequestSeq::new(kani::any()),
            ),
            publication: any_publication(),
            source: Source {
                session,
                session_revision: Revision::new(kani::any()),
                packet_id: packet_id.unwrap(),
                exchange: ExchangeId {
                    session,
                    generation: ExchangeGeneration::new(kani::any()),
                },
            },
            route_revision: Revision::new(kani::any()),
            qos: any_qos(),
            retain: kani::any(),
        };
        round_trip(&head, write_head, AdmitHead::decode);
    }

    // --- the payload and what it costs: 72 bytes ---

    fn write_payload(value: &(PayloadRef, Costs), out: &mut Written<72>) {
        encode_payload(&value.0, &value.1, out);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn payload_is_canonical() {
        let got = every_part(|reader| reader.payload(), write_payload);
        assert!(got.is_some(), "no payload is refused");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn payload_round_trips() {
        let payload = PayloadRef {
            id: PayloadId::new(
                StoreIncarnation::new(kani::any()),
                RunEpoch::new(kani::any()),
                LogicalOwnerId::new(kani::any()),
                PayloadSeq::new(kani::any()),
            ),
            length: PayloadBytes::new(kani::any()),
        };
        let costs = Costs {
            payload_bytes: PayloadBytes::new(kani::any()),
            references: References::new(kani::any()),
            exchange_slots: ExchangeSlots::new(kani::any()),
            receipt_slots: ReceiptSlots::new(kani::any()),
        };
        round_trip(&(payload, costs), write_payload, |reader| reader.payload());
    }

    // --- a text ---

    fn text_of<const SIZE: usize>() {
        let mut bytes: [u8; SIZE] = kani::any();
        bytes[0] = 0;
        bytes[1] = (SIZE - 3) as u8;
        let mut reader = Reader { bytes: &bytes };
        let got = reader.text(MOST);
        let Ok(text) = &got else {
            panic!("a text within the bound is read")
        };
        assert!(reader.bytes.len() == 1, "a text leaves what follows it");
        let mut out = Written::<SIZE>::new();
        encode_text(text, &mut out);
        out.push(reader.bytes[0]);
        assert!(out.is(&bytes), "a text is written again to the same bytes");
        forget(got);
        let mut short = Reader {
            bytes: &bytes[..SIZE - 2],
        };
        assert!(short.text(MOST).is_err(), "a text cut short is refused");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn text_is_canonical() {
        text_of::<3>();
        text_of::<4>();
        text_of::<5>();
        let refused: [u8; 8] = kani::any();
        kani::assume(refused[0] != 0 || refused[1] > MOST as u8);
        assert!(
            Reader { bytes: &refused }.text(MOST).is_err(),
            "a text above the bound is refused"
        );
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn text_round_trips() {
        let given: [u8; 2] = kani::any();
        let text = SharedBytes::copy_from(&given, MOST).unwrap();
        let mut out = Written::<4>::new();
        encode_text(&text, &mut out);
        let got = out.reader().text(MOST);
        let Ok(read) = &got else {
            panic!("a text is read")
        };
        let read = read.as_slice();
        assert!(
            read.len() == 2 && read[0] == given[0] && read[1] == given[1],
            "a text is read back"
        );
        forget((got, text));
    }

    // --- the properties of a message ---

    /// Each text has one byte, the pairs of the user are one empty pair.
    fn properties_of(flags: u8) {
        let mut bytes: [u8; 24] = kani::any();
        let mut len = 1;
        bytes[0] = flags;
        if flags & 1 != 0 {
            bytes[1] = u8::from(kani::any::<bool>());
            len += 1;
        }
        for text in [2, 4, 8] {
            if flags & text != 0 {
                bytes[len] = 0;
                bytes[len + 1] = 1;
                len += 3;
            }
        }
        if flags & 16 != 0 {
            bytes[len..len + 9].copy_from_slice(&[0, 0, 0, 5, 0x26, 0, 0, 0, 0]);
            len += 9;
        }
        let got = PublishProperties::decode(&bytes[..len]);
        let Ok(properties) = &got else {
            panic!("properties are read")
        };
        assert!(
            properties.is_empty() == (flags == 0),
            "what is there is read"
        );
        let mut out = Written::<24>::new();
        properties.encode(&mut out);
        assert!(
            out.is(&bytes[..len]) && properties.canonical_len() == len,
            "properties are written again to the same bytes"
        );
        forget(got);
        let short = PublishProperties::decode(&bytes[..len - 1]);
        assert!(short.is_err(), "properties cut short are refused");
        forget(short);
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_format_is_canonical() {
        properties_of(0b00001);
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_content_type_is_canonical() {
        properties_of(0b00010);
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn a_response_topic_is_canonical() {
        properties_of(0b00100);
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn correlation_data_is_canonical() {
        properties_of(0b01000);
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn user_properties_are_canonical() {
        properties_of(0b10000);
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn all_properties_are_canonical() {
        properties_of(0b11111);
    }
}
