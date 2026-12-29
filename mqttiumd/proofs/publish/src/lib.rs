//! Kani proofs of the received PUBLISH.
#[cfg(kani)]
#[allow(dead_code, unexpected_cfgs)]
mod harnesses {
    include!("model.rs");
    fn same(a: &[u8], b: &[u8]) -> bool {
        a.len() == b.len()
            && (a.is_empty() || a[0] == b[0])
            && (a.len() < 2 || a[1] == b[1])
            && (a.len() < 3 || a[2] == b[2])
            && (a.len() < 4 || a[3] == b[3])
            && a.len() <= 4
    }
    fn bounds() -> Bounds {
        Bounds {
            max_packet: 64,
            max_client_id: 0,
            max_topic: 16,
            max_filters: 0,
            max_payload: 16,
            bridge: false,
        }
    }
    fn version() -> Version {
        if kani::any() {
            Version::V5
        } else {
            Version::V311
        }
    }

    // All partitions into scalar widths for the broker profile.
    fn valid_mqtt_utf8_3(bytes: &[u8]) -> bool {
        let ascii = |a: u8| (32..127).contains(&a);
        let tail = |a: u8| a & 192 == 128;
        let pair = |a: u8, b: u8| (0xc2..=0xdf).contains(&a) && tail(b) && (a != 0xc2 || b >= 0xa0);
        let triple = |a: u8, b: u8, c: u8| {
            (0xe0..=0xef).contains(&a)
                && tail(b)
                && tail(c)
                && (a != 0xe0 || b >= 0xa0)
                && (a != 0xed || b < 0xa0)
                && !(a == 0xef
                    && ((b == 0xb7 && (0x90..=0xaf).contains(&c)) || (b == 0xbf && c >= 0xbe)))
        };
        match *bytes {
            [] => true,
            [a] => ascii(a),
            [a, b] => ascii(a) && ascii(b) || pair(a, b),
            [a, b, c] => {
                ascii(a) && (ascii(b) && ascii(c) || pair(b, c))
                    || pair(a, b) && ascii(c)
                    || triple(a, b, c)
            }
            _ => false,
        }
    }
    fn spec(v: Version, f: u8, b: &[u8]) -> Option<usize> {
        if !matches!(f,0x30..=0x35|0x3a..=0x3d) || b.len() < 2 {
            return None;
        }
        let size = usize::from(b[0]) * 256 + usize::from(b[1]);
        let t = b.get(2..2 + size)?;
        if t.is_empty() || !valid_mqtt_utf8_3(t) || has_wildcard(t) {
            return None;
        }
        let mut start = 2 + size;
        if f & 6 != 0 {
            if *b.get(start)? == 0 && *b.get(start + 1)? == 0 {
                return None;
            }
            start += 2;
        }
        if v == Version::V5 {
            start += match b.get(start..)? {
                [0, ..] => 1,

                _ => return None,
            };
        }
        (start <= b.len()).then_some(start)
    }

    #[kani::proof]
    #[kani::unwind(1)]
    fn short_publish() {
        let a: [u8; 5] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= 5);
        let b = &a[..n];
        let v = version();
        let f: u8 = kani::any();
        let start = spec(v, f, b);
        let r = read(v, f, b, bounds(), None);
        assert!(r.is_ok() == start.is_some(), "P1: exact acceptance");
        if let Some(i) = start {
            let Ok(Packet::Core(InboundPacket::Publish { payload, .. })) = r else {
                panic!("P1: expected publish")
            };
            assert!(same(payload.as_slice(), &b[i..]), "P1: exact remainder");
            kani::cover!(v == Version::V311 && f == 0x3d, "V311 QoS2");
            kani::cover!(v == Version::V311 && f == 0x32 && i == n, "V311 QoS1");
            kani::cover!(v == Version::V5 && f == 0x30 && i < n, "V5 payload");
            kani::cover!(
                v == Version::V311 && f == 0x30 && b[1] == 1 && n == 5 && b[3] == 0 && b[4] == 0,
                "zero is data"
            );
        }
        kani::cover!(
            f == 0x32
                && n == 5
                && b[0] == 0
                && b[1] == 1
                && b[2] == 97
                && b[3] == 0
                && b[4] == 0
                && start.is_none(),
            "zero id"
        );
        kani::cover!(f == 0x38 && start.is_none(), "DUP QoS0");
        kani::cover!(f == 0x36 && start.is_none(), "QoS3");
    }
}
