//! Outbound PUBLISH proofs.
#[cfg(kani)]
use harnesses::FrameBytes;
#[cfg(kani)]
use mqttiumd_wire::{MAX_PACKET_BYTES, MAX_PAYLOAD};
#[cfg(kani)]
#[allow(unexpected_cfgs, private_interfaces, dead_code)]
mod harnesses {
    include!("model.rs");
    fn digits(n: usize) -> usize {
        1 + usize::from(n >= 128) + usize::from(n >= 16384) + usize::from(n >= 2097152)
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn shortest() {
        let n: usize = kani::any();
        kani::assume(n <= 268435455);
        let mut frame = FrameBytes::try_with_capacity(4).unwrap();
        push_varint_frame(&mut frame, n);
        let width = digits(n);
        assert!(frame.n == width, "S1: shortest length");
        if frame.at < width {
            let low = (n >> (7 * frame.at)) as u8 & 127;
            assert!(
                frame.byte == low + if frame.at + 1 < width { 128 } else { 0 },
                "S1: base 128 digit"
            );
        }
        kani::cover!(frame.at == 0 && n == 127, "one");
        kani::cover!(frame.at == 0 && n == 128, "two");
        kani::cover!(frame.at == 2 && n == 16384, "three");
        kani::cover!(frame.at == 3 && n == 2097152, "four");
        kani::cover!(frame.at == 3 && n == 268435455, "maximum");
    }

    fn version() -> Version {
        if kani::any() {
            Version::V5
        } else {
            Version::V311
        }
    }
    fn qos() -> Qos {
        match kani::any::<u8>() {
            0 => Qos::AtMostOnce,
            1 => Qos::AtLeastOnce,
            _ => Qos::ExactlyOnce,
        }
    }
    fn octet(b: u8) -> SharedBytes {
        SharedBytes {
            data: [b, 0, 0, 0, 0, 0, 0],
            n: 1,
        }
    }
    fn emit(
        v: Version,
        q: Qos,
        id: OutboundPacketId,
        t: &SharedBytes,
        p: &SharedBytes,
        dup: bool,
        r: bool,
        exp: Option<u32>,
        props: Option<&PublishProperties>,
    ) -> EncodedSegments {
        if q == Qos::AtMostOnce {
            encode_live_segments(v, q, t, p, r, exp, props)
        } else {
            encode_delivery_segments(v, (id, q), t, p, dup, r, exp, props)
        }
        .unwrap()
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn framing() {
        let (v, q) = (version(), qos());
        let dup = q != Qos::AtMostOnce && kani::any();
        let retain: bool = kani::any();
        let expiry: Option<u32> = kani::any();
        let topic = octet(b'a');
        let mut payload = octet(kani::any());
        payload.n = usize::from(kani::any::<bool>());
        let s = emit(
            v,
            q,
            OutboundPacketId::new(7).unwrap(),
            &topic,
            &payload,
            dup,
            retain,
            expiry,
            None,
        );
        let h = &s.header;
        let body = 3
            + payload.n
            + 2 * usize::from(q != Qos::AtMostOnce)
            + if v == Version::V311 {
                0
            } else if expiry.is_some() {
                6
            } else {
                1
            };
        let flags = 48 + u8::from(retain) + 2 * q as u8 + 8 * u8::from(dup);
        assert!(h.at != 0 || h.byte == flags, "S2: exact first byte");
        assert!(
            h.n + payload.n == body + 2
                && s.total_len == body + 2
                && (h.at != 1 || h.byte as usize == body),
            "S2: remaining length"
        );
        kani::cover!(
            h.at == 0 && flags == 61 && v == Version::V311,
            "retained duplicate"
        );
        kani::cover!(
            h.at == 1 && q == Qos::AtMostOnce && expiry.is_some() && v == Version::V5,
            "live"
        );
        kani::cover!(h.at == 0 && q == Qos::AtLeastOnce && !dup && retain, "QoS1");
    }

    fn forbidden(_: usize) -> Result<FrameBytes, ()> {
        panic!("S3: header reserved despite limit")
    }
    #[kani::proof]
    #[kani::unwind(5)]
    #[kani::stub(FrameBytes::try_with_capacity, forbidden)]
    fn limits() {
        let (v, q) = (version(), qos());
        let t = usize::from(kani::any::<u16>()) + 1;
        let p = kani::any::<u32>() as usize;
        let c = usize::from(kani::any::<u16>());
        let props = PublishProperties {
            content_type: Some(SharedBytes {
                n: c,
                ..Default::default()
            }),
            ..Default::default()
        };
        let body = 2u64
            + t as u64
            + p as u64
            + 2 * u64::from(q != Qos::AtMostOnce)
            + if v == Version::V5 {
                (digits(c + 3) + c + 3) as u64
            } else {
                0
            };
        // At the local cap Remaining Length already uses three bytes.
        let fields = t > 65535 || p > crate::MAX_PAYLOAD;
        kani::assume(fields || body + 4 > crate::MAX_PACKET_BYTES as u64);
        let r = encode_live_segments(
            v,
            q,
            &SharedBytes {
                n: t,
                ..Default::default()
            },
            &SharedBytes {
                n: p,
                ..Default::default()
            },
            false,
            None,
            Some(&props),
        );
        assert!(r.is_err(), "S3: oversized refused");
        kani::cover!(
            !fields && body + 4 == crate::MAX_PACKET_BYTES as u64 + 1,
            "one byte over cap"
        );
        kani::cover!(t == 65536 && p == 0, "topic overflow");
        kani::cover!(
            v == Version::V311 && p == crate::MAX_PAYLOAD + 1 && t == 1,
            "payload overflow"
        );
        kani::cover!(body == 268435456, "above protocol");
    }
    struct Size {
        total_len: usize,
    }
    struct Peer(u32);
    impl Peer {
        fn max_packet_bytes(&self) -> usize {
            self.0 as usize
        }
    }
    include!(concat!(env!("OUT_DIR"), "/guards.rs"));
    #[kani::proof]
    fn client_limit() {
        let v5: bool = kani::any();
        let topic = usize::from(kani::any::<u16>());
        let (payload, props, peer): (u32, u32, u32) = kani::any();
        kani::assume(
            topic > 0 && payload as usize <= crate::MAX_PAYLOAD && props <= 1_116_000 && peer > 0,
        );
        let (payload, props) = (payload as usize, props as usize);
        let (id, expiry): (bool, bool) = kani::any();
        let section = props + 5 * usize::from(expiry);
        let body = topic
            + payload
            + 2
            + 2 * usize::from(id)
            + if v5 { digits(section) + section } else { 0 };
        let wire = 1 + digits(body) + body;
        let (_, _, total_len) = publication_lengths(
            v5,
            topic,
            payload,
            id,
            v5 && expiry,
            if v5 { props } else { 0 },
        )
        .unwrap();
        let (a, b) = guards(Size { total_len }, Peer(peer));
        let fits = wire <= peer as usize;
        assert!(a == fits && b == fits, "S4: exact client cap");
        let estimate =
            mqttiumd_core::owner::publish_packet_size(topic, payload, id, expiry, props).unwrap();
        assert!(
            estimate >= wire && (!v5 || estimate == wire),
            "S4: safe preflight"
        );
        assert!(total_len > crate::MAX_PACKET_BYTES || body <= 268435455);
        kani::cover!(v5 && wire == peer as usize && a, "exact cap");
        kani::cover!(v5 && wire == peer as usize + 1 && !b, "one too large");
        kani::cover!(
            !v5 && fits && estimate > peer as usize,
            "conservative legacy"
        );
    }

    fn props(mask: u8, pfi: u8, c: u8) -> PublishProperties {
        PublishProperties {
            payload_format_indicator: (mask & 1 != 0).then_some(pfi),
            content_type: (mask & 2 != 0).then_some(octet(b'x')),
            response_topic: (mask & 4 != 0).then_some(octet(b'r')),
            correlation_data: (mask & 8 != 0).then_some(octet(c)),
            subscription_ids: (mask & 16 != 0).then_some(SharedBytes {
                data: [11, 1, 11, 128, 1, 0, 0],
                n: 5,
            }),
            user_properties: SharedBytes {
                data: [38, 0, 1, b'k', 0, 1, b'v'],
                n: if mask & 32 != 0 { 7 } else { 0 },
            },
        }
    }
    fn letter() -> u8 {
        b'a' + (kani::any::<u8>() & 15)
    }
    fn identifier() -> OutboundPacketId {
        let raw: u16 = kani::any();
        kani::assume(raw != 0);
        OutboundPacketId::new(raw).unwrap()
    }
    struct Reader<'a> {
        frame: &'a FrameBytes,
        pos: usize,
    }
    impl Reader<'_> {
        fn take(&mut self, want: &[u8]) {
            let end = self.pos + want.len();
            assert!(end <= self.frame.n);
            if (self.pos..end).contains(&self.frame.at) {
                assert!(
                    self.frame.byte == want[self.frame.at - self.pos],
                    "S5: field bytes"
                );
            }
            self.pos = end;
        }
    }
    #[kani::proof]
    #[kani::unwind(5)]
    fn read_back() {
        let (v, q, id) = (version(), qos(), identifier());
        let has_id = q != Qos::AtMostOnce;
        let (topic, payload) = (letter(), letter());
        let exp: u32 = kani::any();
        let pfi = u8::from(kani::any::<bool>());
        let correlation: u8 = kani::any();
        let properties = props(63, pfi, correlation);
        let dup = has_id && kani::any();
        let retain: bool = kani::any();
        let msg = encode_publication(
            v,
            has_id.then_some((id, q)),
            &octet(topic),
            &octet(payload),
            dup,
            retain,
            Some(exp),
            Some(&properties),
        )
        .unwrap();
        let f = &msg.bytes.out;
        let mut r = Reader { frame: f, pos: 0 };
        let v5 = v == Version::V5;
        let body = 4 + 2 * u8::from(has_id) + 32 * u8::from(v5);
        r.take(&[
            48 + 2 * q as u8 + 8 * u8::from(dup) + u8::from(retain),
            body,
            0,
            1,
            topic,
        ]);
        if has_id {
            r.take(&id.get().to_be_bytes());
        }
        if v5 {
            r.take(&[31, 2]);
            assert!(msg.expiry_value_offset == Some(r.pos));
            r.take(&exp.to_be_bytes());
            r.take(&[1, pfi, 3, 0, 1, b'x', 8, 0, 1, b'r', 9, 0, 1, correlation]);
            r.take(&[11, 1, 11, 128, 1, 38, 0, 1, b'k', 0, 1, b'v']);
        } else {
            assert!(msg.expiry_value_offset.is_none());
        }
        r.take(&[payload]);
        assert!(r.pos == f.n, "S5: no trailing bytes");
        kani::cover!(v5 && !has_id && f.at == 6, "expiry tag");
        kani::cover!(
            v5 && q == Qos::ExactlyOnce && f.at == 30 && id.get() == 65535,
            "second subscription"
        );
        kani::cover!(!v5 && has_id && f.at == 7, "legacy payload");
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn same_bytes() {
        let (v, q, id) = (version(), qos(), identifier());
        let dup = q != Qos::AtMostOnce && kani::any();
        let retain: bool = kani::any();
        let exp = Some(kani::any::<u32>());
        let t = octet(letter());
        let p = SharedBytes {
            data: [kani::any(), kani::any(), 0, 0, 0, 0, 0],
            n: usize::from(kani::any::<u8>()),
        };
        kani::assume(p.n <= 2);
        let block = props(17, 0, 0);
        let fields = kani::any::<bool>().then_some(&block);
        let s = emit(v, q, id, &t, &p, dup, retain, exp, fields);
        let joined = encode_publication(
            v,
            (q != Qos::AtMostOnce).then_some((id, q)),
            &t,
            &p,
            dup,
            retain,
            exp,
            fields,
        )
        .unwrap();
        let f = &joined.bytes.out;
        let h = &s.header;
        kani::assume(f.at == h.at);
        assert!(f.n == s.total_len && f.n == h.n + p.n, "S6: joined length");
        assert!(
            joined.expiry_value_offset == s.expiry_value_offset,
            "S6: expiry location"
        );
        if f.at < f.n {
            let expected = if f.at < h.n {
                h.byte
            } else {
                p.data[f.at - h.n]
            };
            assert!(f.byte == expected, "S6: joined bytes");
        }
        kani::cover!(f.at == 0 && p.n == 0 && fields.is_none(), "empty");
        kani::cover!(
            f.at == h.n - 1 && fields.is_some() && q == Qos::AtMostOnce && v == Version::V5,
            "last identifier byte"
        );
        kani::cover!(f.at == h.n + 1 && p.n == 2 && dup, "second payload byte");
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn combinations() {
        let mask = kani::any::<u8>() & 127;
        let (v, q) = (version(), qos());
        let v5 = v == Version::V5;
        let id = q != Qos::AtMostOnce;
        let exp = (mask & 64 != 0).then_some(1);
        let fields = props(mask, 0, 42);
        let t = octet(b't');
        let p = octet(b'p');
        let count = |bit: u8| usize::from(v5 && mask & bit != 0);
        let section = 2 * count(1)
            + 4 * count(2)
            + 4 * count(4)
            + 4 * count(8)
            + 5 * count(16)
            + 7 * count(32)
            + 5 * count(64);
        let body = 4 + 2 * usize::from(id) + usize::from(v5) + section;
        let actual = publication_lengths(
            v5,
            t.len(),
            p.len(),
            id,
            v5 && exp.is_some(),
            if v5 { fields.wire_len() } else { 0 },
        );
        assert!(
            actual == Some((section, body, body + 2)),
            "S7: declared sizes"
        );
        let s = encode_live_segments(v, q, &t, &p, false, exp, Some(&fields)).unwrap();
        let h = &s.header;
        let start = 5 + 2 * usize::from(id);
        assert!(
            s.total_len == body + 2 && h.n + p.n == body + 2,
            "S7: emitted size"
        );
        assert!(h.at != 1 || h.byte as usize == body);
        if id && (5..7).contains(&h.at) {
            assert!(h.byte == u8::from(h.at == 6));
        }
        if v5 && h.at == start {
            assert!(h.byte as usize == section);
        }
        assert!(s.expiry_value_offset == (v5 && exp.is_some()).then_some(start + 2));
        kani::cover!(v5 && mask == 0 && h.at == start, "empty property section");
        kani::cover!(v5 && mask == 127 && h.at == start, "all properties");
        kani::cover!(!v5 && mask == 127 && h.n == start, "legacy suppression");
        kani::cover!(v5 && mask == 16 && h.at == 6 && id, "live identifier");
    }
}
