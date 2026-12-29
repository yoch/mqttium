//! Kani proofs of the stored changes of subscriptions and of the Subscription
//! Identifiers of a stored publication (`mqttiumd_contract::command`,
//! `mqttiumd_contract::subscription_id`): kinds 3, 7, 9, 31 and 32.

#[cfg(kani)]
#[path = "../../recipe-lists/src/bytes.rs"]
mod bytes;

#[cfg(kani)]
mod harnesses {
    use core::mem::forget;

    use mqttiumd_contract::command::{
        Reader, RecipeError, Sink, SubscriptionHead, UpdateSubscriptions, WithIdentifiers,
    };
    use mqttiumd_contract::ids::{Revision, SessionId};
    use mqttiumd_contract::message_expiry::encode_nested;
    use mqttiumd_contract::packet::SharedBytes;
    use mqttiumd_contract::pubsub::{
        GrantedSubscriptionChange, SubscriptionChange, SubscriptionOptions,
    };
    use mqttiumd_contract::subscription_id::{MAX_SUBSCRIPTION_ID, SubscriptionId};

    use crate::bytes::{Written, any_operation, any_qos, every_part, round_trip};

    const MOST: usize = 2;

    // --- the head of a change: 56 bytes, then the number of the filters ---

    fn write_head(head: &SubscriptionHead, out: &mut Written<56>) {
        head.encode(out);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn head_is_canonical() {
        let got = every_part(SubscriptionHead::decode, write_head);
        assert!(got.is_some(), "no head is refused");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn head_round_trips() {
        let head = SubscriptionHead {
            operation: any_operation(),
            session: SessionId::new(kani::any()),
            session_revision: Revision::new(kani::any()),
            route_revision: Revision::new(kani::any()),
        };
        round_trip(&head, write_head, SubscriptionHead::decode);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_number_of_filters_is_bounded() {
        let bytes: [u8; 48] = kani::any();
        let (len, least): (usize, usize) = (kani::any(), kani::any());
        kani::assume(1 <= len && len <= 48 && 1 <= least && least <= 5);
        let mut reader = Reader {
            bytes: &bytes[..len],
        };
        let got = reader.filter_count(least);
        let count = usize::from(bytes[0]);
        assert!(
            got.is_ok() == (1 <= count && count <= 8 && count * least < len),
            "one filter to eight, and no more than the bytes allow"
        );
        if let Ok(got) = got {
            assert!(
                got == count && reader.bytes.len() == len - 1,
                "the number of filters is the one that is written"
            );
        }
        kani::cover!(got.is_ok_and(|count| count == 1));
        kani::cover!(got.is_ok_and(|count| count == 8));
    }

    // --- a filter: its text has one byte ---

    /// What `read` accepts of `bytes`, the last of which is not of the filter.
    fn filter_of<const SIZE: usize, T>(
        bytes: &[u8; SIZE],
        read: impl Fn(&mut Reader<'_>) -> Result<T, RecipeError>,
        write: impl Fn(&T, &mut Written<SIZE>),
    ) {
        let mut reader = Reader { bytes };
        let got = read(&mut reader);
        if let Ok(filter) = &got {
            assert!(reader.bytes.len() == 1, "a filter leaves what follows it");
            let mut out = Written::new();
            write(filter, &mut out);
            out.push(bytes[SIZE - 1]);
            assert!(out.is(bytes), "a filter is written again to the same bytes");
        }
        kani::cover!(got.is_ok());
        kani::cover!(got.is_err());
        forget(got);
        let short = read(&mut Reader {
            bytes: &bytes[..SIZE - 2],
        });
        assert!(short.is_err(), "a filter cut short is refused");
        forget(short);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_filter_of_kind_3_is_canonical() {
        let bytes = [kani::any(), 0, 1, kani::any(), kani::any()];
        filter_of(
            &bytes,
            |reader| SubscriptionChange::decode(reader, MOST),
            |filter, out| filter.encode(out),
        );
    }

    fn granted_of<const SIZE: usize>(kind: u8) {
        let mut bytes: [u8; SIZE] = kani::any();
        bytes[SIZE - 4] = 0;
        bytes[SIZE - 3] = 1;
        filter_of(
            &bytes,
            |reader| {
                let got = GrantedSubscriptionChange::decode(kind, reader, MOST);
                if let Ok(filter) = &got {
                    assert!(
                        (kind == 32 || filter.identifier.is_none())
                            && (kind != 7 || filter.options == SubscriptionOptions::DEFAULT),
                        "a kind gives nothing that it does not say"
                    );
                }
                got
            },
            |filter, out| filter.encode(kind, out),
        );
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_filter_of_kind_7_is_canonical() {
        granted_of::<5>(7);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_filter_of_kind_9_is_canonical() {
        granted_of::<6>(9);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_filter_of_kind_32_is_canonical() {
        granted_of::<10>(32);
    }

    fn any_granted(topic: &[u8]) -> GrantedSubscriptionChange {
        let options = SubscriptionOptions::from_bits(kani::any());
        kani::assume(options.is_some());
        GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(topic, MOST).unwrap(),
            granted: kani::any::<bool>().then(any_qos),
            options: options.unwrap(),
            identifier: SubscriptionId::new(kani::any()),
        }
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_filter_of_kind_32_round_trips() {
        let given: [u8; 1] = kani::any();
        let filter = any_granted(&given);
        let mut out = Written::<9>::new();
        filter.encode(32, &mut out);
        let got = GrantedSubscriptionChange::decode(32, &mut out.reader(), MOST);
        let Ok(read) = &got else {
            panic!("a filter is read")
        };
        assert!(
            read.granted == filter.granted
                && read.options == filter.options
                && read.identifier == filter.identifier
                && read.topic.as_slice() == given,
            "a filter is read back"
        );
        forget((got, filter));
    }

    // --- which kind says it ---

    /// Two filters that a recipe of `kind` can hold are accepted only if `kind`
    /// is the one that they are written with.
    #[kani::proof]
    #[kani::unwind(4)]
    fn one_kind_says_a_change() {
        let filters = [any_granted(b""), any_granted(b"")];
        let kind: u8 = kani::any();
        kani::assume(matches!(kind, 7 | 9 | 32));
        kani::assume(filters.iter().all(|filter| {
            (kind == 32 || filter.identifier.is_none())
                && (kind != 7 || filter.options == SubscriptionOptions::DEFAULT)
        }));
        let accepted = UpdateSubscriptions::check_kind(kind, &filters).is_ok();
        assert!(
            accepted == (UpdateSubscriptions::kind_of(&filters) == kind),
            "a change has one kind"
        );
        kani::cover!(accepted && kind == 7);
        kani::cover!(accepted && kind == 9);
        kani::cover!(accepted && kind == 32);
        kani::cover!(!accepted);
        forget(filters);
    }

    // --- an identifier, as in a packet ---

    #[kani::proof]
    #[kani::unwind(6)]
    fn identifier_is_canonical() {
        let bytes: [u8; 6] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 6);
        let mut rest = &bytes[..len];
        let got = SubscriptionId::take(&mut rest);
        if let Some(id) = got {
            let mut out = Written::<6>::new();
            id.encode(&mut out);
            assert!(
                out.is(&bytes[..len - rest.len()]),
                "an identifier is written again to the same bytes"
            );
        }
        kani::cover!(got.is_some() && rest.is_empty() && len == 2);
        kani::cover!(got.is_some() && rest.is_empty() && len == 5);
        kani::cover!(got.is_none() && len == 6);
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn identifier_round_trips() {
        let value: u32 = kani::any();
        let id = SubscriptionId::new(value);
        assert!(
            id.is_some() == (value != 0 && value <= MAX_SUBSCRIPTION_ID),
            "an identifier is from 1 to the greatest"
        );
        kani::assume(id.is_some());
        let mut out = Written::<5>::new();
        id.unwrap().encode(&mut out);
        let mut rest = &out.bytes[..out.len];
        assert!(
            SubscriptionId::take(&mut rest) == id && rest.is_empty(),
            "an identifier is read back"
        );
    }

    // --- the recipe within one of the kind 31 ---

    #[kani::proof]
    #[kani::unwind(10)]
    fn identified_recipe_is_canonical() {
        let bytes: [u8; 13] = kani::any();
        let len: usize = kani::any();
        kani::assume(1 <= len && len <= 13);
        let got = WithIdentifiers::nested(&mut Reader {
            bytes: &bytes[..len],
        });
        if let Ok(nested) = got {
            assert!(
                nested.len() < 7 || nested[6] != 31,
                "it holds no recipe of its own kind"
            );
            let mut out = Written::<13>::new();
            let written = encode_nested(&mut out, |out: &mut Written<13>| {
                out.extend_from_slice(nested);
                Ok(())
            });
            assert!(
                written.is_ok() && out.is(&bytes[..len]),
                "it is written again to the same bytes"
            );
        }
        kani::cover!(got.is_ok_and(|nested| nested.len() == 9));
        kani::cover!(got.is_err() && len == 13);
    }
}
