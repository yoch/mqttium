//! Kani proofs of the stored openings of a session with an instant, a Will or an
//! owner (`mqttiumd_contract::session`, `mqttiumd_contract::will`): the tags 2,
//! 5, 7, 8 and 9 of the kind 8.

#[cfg(kani)]
#[path = "../../recipe-lists/src/bytes.rs"]
mod bytes;

#[cfg(kani)]
mod harnesses {
    use core::mem::forget;

    use mqttiumd_contract::command::{Reader, Sink};
    use mqttiumd_contract::packet::{Qos, SharedBytes};
    use mqttiumd_contract::session::{
        SessionExpiry, SessionGuard, armed_tag, check_armed, encode_armed, encode_opening,
        encode_owner, read_armed, read_opening, read_owner,
    };
    use mqttiumd_contract::will::{WillProperties, WillSpec};

    use crate::bytes::{Written, any_qos};

    fn unguarded(expected: Option<SessionGuard>) -> Option<SessionGuard> {
        assert!(expected.is_none(), "no guard is read where there is none");
        None
    }

    /// The parts of the tags 2, 5, 7, 8 and 9 before the Will, with an expiry of
    /// this tag.
    fn opening_of<const SIZE: usize>(expiry: u8) {
        let mut bytes: [u8; SIZE] = kani::any();
        bytes[1] = expiry;
        bytes[SIZE - 12] = 0;
        (bytes[SIZE - 11], bytes[SIZE - 10]) = (0, 1);
        let mut rest = &bytes[..];
        let got = read_opening(&mut rest);
        kani::cover!(got.is_ok());
        kani::cover!(got.is_err());
        if let Ok((clean_start, expiry, expected, client_id, now)) = got {
            assert!(rest.is_empty(), "an opening is read whole");
            let mut out = Written::<SIZE>::new();
            let expected = unguarded(expected);
            encode_opening(&mut out, clean_start, expiry, expected, &client_id, now);
            assert!(
                out.is(&bytes),
                "an opening is written again to the same bytes"
            );
            forget(client_id);
        }
        let short = read_opening(&mut &bytes[..SIZE - 1]);
        assert!(short.is_err(), "an opening cut short is refused");
        forget(short);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn opening_is_canonical() {
        opening_of::<14>(1);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn opening_with_an_expiry_is_canonical() {
        opening_of::<18>(2);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn owner_is_canonical() {
        let bytes = [1, 0, 1, b(), b()];
        let mut rest = &bytes[..];
        let got = read_owner(&mut rest);
        let Ok(Some(owner)) = &got else {
            panic!("an owner is read")
        };
        assert!(rest.len() == 1, "an owner leaves what follows it");
        let mut out = Written::<5>::new();
        encode_owner(&mut out, Some(owner));
        out.push(rest[0]);
        assert!(
            out.is(&bytes),
            "an owner is written again to the same bytes"
        );
        forget(got);
        let short = read_owner(&mut &bytes[..3]);
        assert!(short.is_err(), "an owner cut short is refused");
        forget(short);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn no_owner_is_canonical() {
        let bytes: [u8; 2] = [0, b()];
        let mut rest = &bytes[..];
        let got = read_owner(&mut rest);
        assert!(
            matches!(got, Ok(None)) && rest.len() == 1,
            "no owner is read where there is none"
        );
        forget(got);
        let mut out = Written::<1>::new();
        encode_owner(&mut out, None);
        assert!(out.is(&bytes[..1]), "no owner is written as one byte");
    }

    /// The Will of an opening of this `tag`, without an owner. The topic and the
    /// payload have one byte.
    fn armed_of<const SIZE: usize>(tag: u8, bytes: [u8; SIZE]) {
        let mut rest = &bytes[..];
        let got = read_armed(&mut rest, tag);
        kani::cover!(got.is_ok());
        if let Ok((will, owner)) = got {
            let Some(will) = will else {
                panic!("a Will is read where there is one")
            };
            assert!(rest.is_empty(), "a Will is read whole");
            assert!(owner.is_none(), "no owner is read where there is none");
            assert!(
                will.properties == WillProperties::default(),
                "no property is read where there is none"
            );
            // The solver would lose that there is a Will, and no property.
            let will = WillSpec {
                retain: will.retain,
                qos: will.qos,
                topic: will.topic,
                payload: will.payload,
                properties: WillProperties::default(),
            };
            let mut out = Written::<SIZE>::new();
            encode_armed(&mut out, tag, Some(&will), None);
            assert!(out.is(&bytes), "a Will is written again to the same bytes");
            forget(will);
        }
        let short = read_armed(&mut &bytes[..SIZE - 1], tag);
        assert!(short.is_err(), "what is cut short is refused");
        forget(short);
    }

    fn b() -> u8 {
        kani::any()
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn tag_5_with_a_will_is_canonical() {
        armed_of(5, [1, 0, 1, b(), 0, 0, 0, 1, b()]);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn tag_7_is_canonical() {
        armed_of(7, [1, 0, 1, b(), 0, 0, 0, 1, b()]);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn tag_8_with_a_will_is_canonical() {
        armed_of(8, [0, 1, b(), b(), 0, 1, b(), 0, 0, 0, 1, b()]);
    }

    /// Whatever an opening holds that can be read under a tag, it is accepted if
    /// and only if the encoder gives it this tag.
    #[kani::proof]
    #[kani::unwind(4)]
    fn an_opening_has_one_tag() {
        let tag: u8 = kani::any();
        kani::assume(matches!(tag, 5 | 7 | 8 | 9));
        let text = || SharedBytes::copy_from(b"", 0).unwrap();
        let owner = kani::any::<bool>().then(text);
        let will = kani::any::<bool>().then(|| WillSpec {
            retain: kani::any(),
            qos: any_qos(),
            topic: text(),
            payload: text(),
            properties: WillProperties {
                delay: kani::any(),
                expiry: kani::any(),
                message: None,
            },
        });
        // What `read_armed` gives under each tag.
        kani::assume(tag >= 8 || owner.is_none());
        kani::assume(tag != 7 || will.is_some());
        kani::assume(will.as_ref().is_none_or(|will| {
            (tag >= 8 || will.retain == (tag == 7) && will.qos == Qos::AtLeastOnce)
                && (tag == 9 || will.properties == WillProperties::default())
        }));
        let accepted = check_armed(tag, will.as_ref(), owner.as_ref()).is_ok();
        assert!(
            accepted == (armed_tag(will.as_ref(), owner.as_ref()) == tag),
            "an opening has one tag"
        );
        kani::cover!(accepted && tag == 5);
        kani::cover!(accepted && tag == 7);
        kani::cover!(accepted && tag == 8);
        kani::cover!(accepted && tag == 9);
        kani::cover!(!accepted);
        forget((will, owner));
    }

    fn text_of_one() -> SharedBytes {
        SharedBytes::copy_from(&[b()], 1).unwrap()
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn opening_round_trips() {
        let seconds = kani::any();
        kani::assume(seconds != 0 && seconds != u32::MAX);
        let (clean_start, now) = (kani::any(), kani::any());
        let client = text_of_one();
        let expiry = SessionExpiry::After(seconds);
        let mut out = Written::<18>::new();
        encode_opening(&mut out, clean_start, expiry, None, &client, now);
        let opening = (clean_start, expiry, None, client, now);
        let mut rest = &out.bytes[..];
        let got = read_opening(&mut rest);
        let Ok(got) = got else {
            panic!("an opening is read back")
        };
        assert!(
            rest.is_empty() && got == opening,
            "an opening is read back whole"
        );
        forget((got, opening));
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn owner_round_trips() {
        let owner = text_of_one();
        let mut out = Written::<4>::new();
        encode_owner(&mut out, Some(&owner));
        let mut rest = &out.bytes[..];
        let got = read_owner(&mut rest);
        let Ok(Some(got)) = got else {
            panic!("an owner is read back")
        };
        assert!(
            rest.is_empty() && got == owner,
            "an owner is read back whole"
        );
        forget((got, owner));
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn will_round_trips() {
        let will = WillSpec {
            retain: kani::any(),
            qos: any_qos(),
            topic: SharedBytes::copy_from(b"a", 1).unwrap(),
            payload: text_of_one(),
            properties: WillProperties::default(),
        };
        // Any but the Will that the tag 5 says.
        kani::assume(will.qos != Qos::AtLeastOnce);
        let mut out = Written::<12>::new();
        encode_armed(&mut out, 8, Some(&will), None);
        let mut rest = &out.bytes[..];
        let got = read_armed(&mut rest, 8);
        let Ok((Some(got), None)) = got else {
            panic!("a Will is read back")
        };
        assert!(rest.is_empty() && got == will, "a Will is read back whole");
        forget((got, will));
    }

    // --- a Will ---

    /// The delay and the expiry of a Will whose message has no property.
    #[kani::proof]
    #[kani::unwind(4)]
    fn will_times_are_canonical() {
        let mut bytes: [u8; 14] = kani::any();
        bytes[9] = 0;
        bytes[10..14].copy_from_slice(&[0; 4]);
        let mut reader = Reader { bytes: &bytes };
        let got = WillProperties::decode(&mut reader);
        kani::cover!(got.is_ok());
        kani::cover!(got.is_err());
        if let Ok(properties) = got {
            assert!(
                reader.bytes.is_empty() && properties.message.is_none(),
                "the times are read whole"
            );
            let properties = WillProperties {
                delay: properties.delay,
                expiry: properties.expiry,
                message: None,
            };
            let mut out = Written::<14>::new();
            properties.encode(&mut out);
            assert!(
                out.is(&bytes),
                "the times are written again to the same bytes"
            );
            forget(properties);
        }
        let short = WillProperties::decode(&mut Reader {
            bytes: &bytes[..13],
        });
        assert!(short.is_err(), "times cut short are refused");
        forget(short);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn will_is_canonical() {
        let mut bytes: [u8; 8] = kani::any();
        bytes[..2].copy_from_slice(&[0, 1]);
        bytes[3..7].copy_from_slice(&[0, 0, 0, 1]);
        let mut reader = Reader { bytes: &bytes };
        let got = WillSpec::decode(&mut reader, false, false);
        if let Ok(will) = &got {
            assert!(reader.bytes.is_empty(), "a Will is read whole");
            let mut out = Written::<8>::new();
            will.encode(&mut out, false);
            assert!(out.is(&bytes), "a Will is written again to the same bytes");
        }
        kani::cover!(got.is_ok());
        kani::cover!(got.is_err());
        forget(got);
    }
}
