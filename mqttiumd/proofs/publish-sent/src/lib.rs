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
}
