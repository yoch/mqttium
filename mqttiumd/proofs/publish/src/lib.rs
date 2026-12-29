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

    #[kani::proof]
    #[kani::unwind(1)]
    fn fields() {
        let f: u8 = kani::any();
        kani::assume(matches!(f,0x30..=0x35|0x3a..=0x3d));
        let mut a: [u8; 8] = kani::any();
        a[0] = 0;
        a[1] = 1;
        kani::assume((32..127).contains(&a[2]) && !matches!(a[2], 35 | 43));
        let mut start = 3;
        let id = if f & 6 == 0 {
            None
        } else {
            let raw = u16::from(a[3]) * 256 + u16::from(a[4]);
            kani::assume(raw != 0);
            start += 2;
            Some(raw)
        };
        let v = version();
        if v == Version::V5 {
            a[start] = 0;
            start += 1;
        }
        let len: usize = kani::any();
        kani::assume(len <= 2);
        let b = &a[..start + len];
        let Ok(Packet::Core(InboundPacket::Publish {
            topic,
            qos,
            retain,
            dup,
            packet_id,
            payload,
            ..
        })) = read(v, f, b, bounds(), None)
        else {
            panic!("P2: accepted PUBLISH")
        };
        assert!(same(topic.as_slice(), &b[2..3]), "P2: topic bytes");
        assert!(
            qos as u8 == (f / 2) % 4 && retain == (f % 2 != 0) && dup == (f & 8 != 0),
            "P2: flags"
        );
        assert!(packet_id.map(|p| p.get()) == id, "P2: identifier bytes");
        assert!(
            same(payload.as_slice(), &b[start..]),
            "P2: exact payload start and bytes"
        );
        kani::cover!(
            v == Version::V311 && f == 0x3b && id == Some(0x1234),
            "asymmetric QoS1 id"
        );
        kani::cover!(
            v == Version::V5 && id == Some(65535) && f == 0x3d && len == 2,
            "largest id"
        );
        kani::cover!(
            v == Version::V5 && f == 0x30 && len == 0,
            "neither id nor payload"
        );
    }

    fn one_text(b: &[u8]) -> Result<(), Error> {
        assert!(b.len() == 1);
        if (32..127).contains(&b[0]) {
            Ok(())
        } else {
            Err(malformed("InvalidUtf8"))
        }
    }
    fn unexpected_properties(
        _: Version,
        _: &mut Cursor<'_>,
        _: Context,
    ) -> Result<Properties, Error> {
        panic!("P3: bypassed fast path")
    }
    fn general(_: Version, _: &mut Cursor<'_>) -> bool {
        false
    }
    // Same bytes and same oracle in both harnesses.
    fn empty_property_case() {
        let f: u8 = kani::any();
        kani::assume(matches!(f,0x30..=0x35|0x3a..=0x3d));
        let mut b: [u8; 7] = kani::any();
        b[0] = 0;
        b[1] = 1;
        let at = if f & 6 == 0 { 3 } else { 5 };
        b[at] = 0;
        let len: usize = kani::any();
        kani::assume(len <= 1);
        let body = &b[..at + 1 + len];
        let id = if at == 3 {
            None
        } else {
            Some(256 * u16::from(b[3]) + u16::from(b[4]))
        };
        let valid = matches!(b[2], 32..=126) && b[2] != 35 && b[2] != 43 && id != Some(0);
        let r = read(Version::V5, f, body, bounds(), None);
        assert!(r.is_ok() == valid, "P3: empty property acceptance");
        if valid {
            let Ok(Packet::Core(InboundPacket::Publish {
                topic,
                qos,
                retain,
                dup,
                packet_id,
                properties,
                expiry,
                payload,
            })) = r
            else {
                panic!("P3: packet kind")
            };
            assert!(same(topic.as_slice(), &b[2..3]) && properties.is_none() && expiry.is_none());
            assert!(
                qos as u8 == (f / 2) % 4
                    && retain == (f % 2 != 0)
                    && dup == (f & 8 != 0)
                    && packet_id.map(|p| p.get()) == id
            );
            assert!(
                same(payload.as_slice(), &body[at + 1..]),
                "P3: consume exactly the zero byte"
            );
        }
        kani::cover!(valid && len == 1 && f == 0x3d, "QoS2 one payload byte");
        kani::cover!(valid && len == 0 && f == 0x30, "QoS0 empty");
        kani::cover!(!valid && id == Some(0), "zero identifier");
    }

    #[kani::proof]
    #[kani::unwind(1)]
    #[kani::stub(versioned_properties, unexpected_properties)]
    #[kani::stub(utf8, one_text)]
    fn empty_fast() {
        empty_property_case()
    }

    #[kani::proof]
    #[kani::unwind(1)]
    #[kani::stub(no_properties, general)]
    #[kani::stub(utf8, one_text)]
    fn empty_general() {
        empty_property_case()
    }

    fn alias_text(b: &[u8]) -> Result<(), Error> {
        assert!(b.is_empty() || b.len() == 1 && (b[0] == b'b' || b[0] == b'+'));
        Ok(())
    }
    #[kani::proof]
    #[kani::stub(utf8, alias_text)]
    #[kani::unwind(1)]
    #[kani::stub(versioned_properties, projection)]
    fn aliases() {
        let max: u16 = kani::any();
        let alias: u16 = kani::any();
        let known = alias != 0 && alias <= max && kani::any();
        let mut table = TopicAliases {
            maximum: max,
            key: alias,
            existing: known.then(|| SharedBytes::copy_from(b"a", 1).unwrap()),
            given: None,
        };
        let [hi, lo] = alias.to_be_bytes();
        let empty: bool = kani::any();
        let name = if kani::any() { b'b' } else { b'+' };
        let payload: u8 = kani::any();
        let tag = 1 | (kani::any::<u8>() & 14);
        let named = [0, 1, name, tag, hi, lo, payload];
        let omitted = [0, 0, tag, hi, lo, payload];
        let b = if empty { &omitted[..] } else { &named[..] };
        let allowed = alias <= max
            && (if empty { known } else { name == b'b' })
            && tag & 10 == 0
            && (tag & 4 == 0 || payload < 128);
        let r = read(Version::V5, 0x30, b, bounds(), Some(&mut table));
        assert!(r.is_ok() == allowed, "P4: alias acceptance");
        if alias > max {
            assert!(matches!(&r,Err(e) if e.reason==0x94));
        }
        if let Ok(packet) = r {
            let Packet::Core(InboundPacket::Publish { topic, .. }) = packet else {
                panic!("P4: publish")
            };
            assert!(
                same(topic.as_slice(), if empty { b"a" } else { b"b" }),
                "P4: resolved topic"
            );
        }
        assert!(
            table.given.is_some() == (allowed && !empty && alias != 0),
            "P4: update on accepted definition only"
        );
        if let Some((id, value)) = table.given {
            assert!(id == alias && same(value.as_slice(), b"b"));
        }
        kani::cover!(empty && allowed, "lookup");
        kani::cover!(empty && alias == 0 && max > 0 && tag == 1, "missing");
        kani::cover!(
            empty && alias == 2 && max == 2 && !known && tag == 1,
            "unknown"
        );
        kani::cover!(
            alias > max && name == b'b' && !empty && tag == 1,
            "above maximum"
        );
        kani::cover!(!empty && known && alias == 1 && allowed, "reassignment");
        kani::cover!(alias == 65535 && !known && allowed, "new alias");
        kani::cover!(
            !empty && name == b'b' && known && tag == 5 && payload == 255,
            "bad payload leaves old topic"
        );
        kani::cover!(
            !empty && name == b'b' && known && tag == 9,
            "materialization refused"
        );
    }

    fn no_copy(_: &[u8], _: usize) -> Result<SharedBytes, ()> {
        panic!("P5: premature copy")
    }
    fn no_give(_: &mut TopicAliases, _: NonZeroU16, _: SharedBytes) {
        panic!("P5: premature alias")
    }
    fn no_materialization(_: &Properties) -> Result<Option<Arc<PublishProperties>>, Error> {
        panic!("P5: premature properties")
    }

    fn limit_text(b: &[u8]) -> Result<(), Error> {
        assert!(b.len() == 2 && b[0] == b'a' && b[1] == b'b');
        Ok(())
    }
    #[kani::proof]
    #[kani::stub(utf8, limit_text)]
    #[kani::unwind(1)]
    #[kani::stub(versioned_properties, projection)]
    #[kani::stub(SharedBytes::copy_from, no_copy)]
    #[kani::stub(TopicAliases::give, no_give)]
    #[kani::stub(Properties::of_message, no_materialization)]
    fn over_limit() {
        let v = version();
        let with_alias = v == Version::V5 && kani::any();
        let mut table = TopicAliases {
            maximum: 1,
            key: 1,
            existing: None,
            given: None,
        };
        let limit = Bounds {
            max_topic: kani::any(),
            max_payload: kani::any(),
            ..bounds()
        };
        let v3 = [0, 2, b'a', b'b', 42, 17];
        let fast = [0, 2, b'a', b'b', 0, 42, 17];
        let general = [0, 2, b'a', b'b', 1, 0, 1, 42, 17];
        let b = if with_alias {
            &general[..]
        } else if v == Version::V5 {
            &fast[..]
        } else {
            &v3[..]
        };
        kani::assume(limit.max_topic < 2 || limit.max_payload < 2);
        let r = read(v, 0x30, b, limit, Some(&mut table));
        let Err(e) = r else { panic!("P5: refused") };
        assert!(
            e.reason == if limit.max_topic < 2 { 0x90 } else { 0x95 },
            "P5: exact refusal"
        );
        kani::cover!(
            v == Version::V311 && limit.max_payload == 1 && limit.max_topic == 2,
            "311 payload"
        );
        kani::cover!(
            v == Version::V5 && !with_alias && limit.max_topic == 1 && limit.max_payload == 2,
            "fast topic"
        );
        kani::cover!(
            with_alias && limit.max_topic == 1 && limit.max_payload == 2,
            "alias topic"
        );
        kani::cover!(
            with_alias && limit.max_topic == 2 && limit.max_payload == 1,
            "alias payload"
        );
    }
}
