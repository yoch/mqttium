use mqttiumd_contract::{
    ids::OutboundPacketId,
    packet::{InboundPacket, Qos, SharedBytes},
};
use mqttiumd_wire::codec::{self, Bounds, Packet, Version};

#[test]
fn shared_segments_decode_in_both_versions() {
    let bounds = Bounds {
        max_packet: 64,
        max_client_id: 16,
        max_topic: 16,
        max_filters: 1,
        max_payload: 16,
        bridge: false,
    };
    let t = SharedBytes::copy_from(b"a/b", 16).unwrap();
    let p = SharedBytes::copy_from(b"\x00\xff", 16).unwrap();
    let id = OutboundPacketId::new(0x1234).unwrap();
    for v in [Version::V5, Version::V311] {
        let s = codec::encode_delivery_segments(
            v,
            (id, Qos::ExactlyOnce),
            &t,
            &p,
            true,
            true,
            Some(60),
            None,
        )
        .unwrap();
        let mut bytes = s.header.to_vec();
        bytes.extend_from_slice(p.as_slice());
        assert_eq!(s.total_len, bytes.len());
        let h = codec::header(&bytes, 64).unwrap().unwrap();
        let body = &bytes[h.encoded_len..];
        assert_eq!(h.remaining, body.len());
        let (message, interval) = match codec::decode_for(v, h.first, body, bounds).unwrap() {
            Packet::Core(packet) => (packet, None),
            Packet::TimedPublish { packet, interval } => (packet, Some(interval)),
            _ => panic!("expected PUBLISH"),
        };
        let InboundPacket::Publish {
            topic,
            qos,
            retain,
            dup,
            packet_id,
            expiry,
            payload,
            properties,
        } = message
        else {
            panic!("expected PUBLISH")
        };
        assert_eq!(topic, t);
        assert_eq!(payload, p);
        assert!(retain && dup);
        assert_eq!(qos, Qos::ExactlyOnce);
        assert_eq!(packet_id.unwrap().get(), id.get());
        assert!(expiry.is_none());
        assert_eq!(interval, (v == Version::V5).then_some(60));
        assert!(properties.is_none());
    }
}

#[test]
fn qos_zero_forms_follow_the_live_header() {
    let t = SharedBytes::copy_from(b"t", 1).unwrap();
    let p = SharedBytes::copy_from(b"\x00\xff", 2).unwrap();
    for v in [Version::V311, Version::V5] {
        for retain in [false, true] {
            for expiry in [None, Some(90)] {
                let s =
                    codec::encode_live_segments(v, Qos::AtMostOnce, &t, &p, retain, expiry, None)
                        .unwrap();
                let mut bytes = s.header.to_vec();
                bytes.extend_from_slice(p.as_slice());
                let a = codec::encode_qos0_for(v, &t, &p, retain, expiry).unwrap();
                assert_eq!(a.bytes, bytes);
                assert_eq!(a.expiry_value_offset, s.expiry_value_offset);
                assert_eq!(
                    a,
                    codec::encode_qos0_with_properties(v, &t, &p, retain, expiry, None).unwrap()
                );
                if v == Version::V5 {
                    assert_eq!(
                        a,
                        codec::encode_qos0_expiring(&t, &p, retain, expiry).unwrap()
                    );
                    if expiry.is_none() {
                        assert_eq!(bytes, codec::encode_qos0_retained(&t, &p, retain).unwrap());
                        if !retain {
                            assert_eq!(bytes, codec::encode_qos0(&t, &p).unwrap());
                        }
                    }
                }
            }
        }
    }
}
