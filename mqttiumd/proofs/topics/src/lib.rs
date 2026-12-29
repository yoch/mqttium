//! Kani proofs of `mqttiumd_contract::topic`: `valid_name`, `valid_filter`,
//! `shared` and `matched` accept and give what MQTT 5.0, 4.7 and 4.8.2 say,
//! and `matches` says what 4.7.1 and 4.7.2 say.
//!
//! The rules are written here a second time, from the text of the standard,
//! in another shape than the code: a grammar is a walk through a table of
//! states, and matching is a table filled from the ends of both texts.

pub mod standard;

#[cfg(kani)]
mod harnesses {
    use core::str::Utf8Error;

    use mqttiumd_contract::topic::{matched, matches, shared, valid_filter, valid_name};

    use crate::standard::{self, any_filter, any_name};

    /// The longest name, and the longest filter.
    const LONGEST: usize = 8;

    fn any_length(most: usize) -> usize {
        let length: usize = kani::any();
        kani::assume(length <= most);
        length
    }

    #[allow(dead_code, invalid_from_utf8)]
    const NOT_UTF8: Utf8Error = match core::str::from_utf8(&[0xff]) {
        Err(error) => error,
        Ok(_) => unreachable!(),
    };

    /// Stands for `core::str::from_utf8`, of which the code asks only whether
    /// it succeeds: so the text that it gives back is an empty one.
    #[allow(dead_code)]
    fn from_utf8_model(bytes: &[u8]) -> Result<&str, Utf8Error> {
        if standard::utf8(bytes) {
            Ok("")
        } else {
            Err(NOT_UTF8)
        }
    }

    /// Whether the model and the library agree on these bytes, and accept them.
    /// The length is a constant: the solver then sees that the library does not
    /// take its path of sixteen bytes at once.
    fn utf8_agrees<const LENGTH: usize>(bytes: [u8; LENGTH]) -> bool {
        let valid = core::str::from_utf8(&bytes).is_ok();
        assert!(
            valid == standard::utf8(&bytes),
            "U1: the model accepts what the library accepts"
        );
        valid
    }

    #[kani::proof]
    #[kani::unwind(8)]
    fn the_model_of_utf8_is_that_of_the_library() {
        utf8_agrees::<0>([]);
        utf8_agrees::<1>(kani::any());
        utf8_agrees::<2>(kani::any());
        utf8_agrees::<3>(kani::any());
        utf8_agrees::<4>(kani::any());
        utf8_agrees::<5>(kani::any());
        let bytes: [u8; 6] = kani::any();
        let valid = utf8_agrees(bytes);
        kani::cover!(valid && bytes[0] >= 0xf0 && bytes[4] >= 0xc2);
        kani::cover!(!valid && bytes[5] < 0x80);
    }

    #[kani::proof]
    #[kani::unwind(10)]
    #[kani::stub(core::str::from_utf8, from_utf8_model)]
    fn a_name_is_valid_as_the_standard_says() {
        let bytes: [u8; LONGEST] = kani::any();
        let name = &bytes[..any_length(LONGEST)];
        let valid = valid_name(name);
        assert!(
            valid == standard::name(name),
            "N1: a name is valid when 4.7 says so"
        );
        kani::cover!(valid && name.len() == LONGEST && name[0] == b'$');
        kani::cover!(valid && name.len() == 1 && name[0] == b'/');
        kani::cover!(valid && name.len() == 4 && name[0] >= 0xf0);
    }

    #[kani::proof]
    #[kani::unwind(10)]
    #[kani::stub(core::str::from_utf8, from_utf8_model)]
    fn a_filter_is_valid_as_the_standard_says() {
        let bytes: [u8; LONGEST] = kani::any();
        let length = any_length(LONGEST);
        let filter = &bytes[..length];
        let valid = valid_filter(filter);
        assert!(
            valid == standard::filter(filter),
            "F1: a filter is valid when 4.7 and 4.8.2 say so"
        );
        kani::cover!(valid && length == LONGEST && bytes[0] == b'+' && bytes[7] == b'#');
        kani::cover!(!valid && length > 6 && standard::levels(filter) && bytes[0] == b'$');
    }

    /// `$share/`, any five bytes, and the length of a text that begins so.
    fn any_after_share() -> ([u8; 12], usize) {
        let mut bytes: [u8; 12] = kani::any();
        bytes[0] = b'$';
        bytes[1] = b's';
        bytes[2] = b'h';
        bytes[3] = b'a';
        bytes[4] = b'r';
        bytes[5] = b'e';
        bytes[6] = b'/';
        let length = any_length(bytes.len());
        kani::assume(length >= 7);
        (bytes, length)
    }

    #[kani::proof]
    #[kani::unwind(14)]
    fn a_shared_filter_is_cut_as_the_standard_says() {
        let (bytes, length) = any_after_share();
        let whole = &bytes[..length];
        let within = standard::within_share(whole);
        match (shared(whole), within) {
            (Some(filter), Some(start)) => assert!(
                core::ptr::eq(filter, &whole[start..]),
                "S1: the filter is what follows the ShareName"
            ),
            (None, None) => {}
            _ => {
                assert!(false, "S2: it has a ShareName, then a filter");
            }
        }
        assert!(
            core::ptr::eq(matched(whole), &whole[within.unwrap_or(0)..]),
            "S3: topics are matched with the filter within"
        );
        kani::cover!(within == Some(9) && length == 12);
        kani::cover!(within == Some(11));
        kani::cover!(within.is_none() && bytes[7] == b'/' && length == 12);
        kani::cover!(within.is_none() && bytes[9] == b'/' && length == 10);
    }

    #[kani::proof]
    #[kani::unwind(14)]
    #[kani::stub(core::str::from_utf8, from_utf8_model)]
    fn a_shared_filter_is_valid_as_the_standard_says() {
        let (bytes, length) = any_after_share();
        let whole = &bytes[..length];
        let valid = valid_filter(whole);
        assert!(
            valid == standard::filter(whole),
            "S4: a shared filter is valid when 4.8.2 says so"
        );
        let within = standard::within_share(whole);
        kani::cover!(valid && within == Some(9) && length == 12);
        kani::cover!(!valid && within.is_some());
    }

    #[kani::proof]
    #[kani::unwind(8)]
    fn a_topic_is_matched_as_the_standard_says() {
        let (filter, topic) = (any_filter::<5>(), any_name::<5>());
        let is_matched = matches(filter.bytes(), topic.bytes());
        assert!(
            is_matched == standard::matches(&filter, &topic),
            "M1: a filter matches the topics that 4.7.1 and 4.7.2 say"
        );
        kani::cover!(is_matched && filter.length == topic.length + 2);
    }
}
