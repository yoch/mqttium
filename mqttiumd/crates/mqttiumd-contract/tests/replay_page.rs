//! Byte-level and adversarial checks of the page of a retained replay.
use mqttiumd_contract::command::{FrozenRecipe, LAST_KIND, Recipe, RecipeError};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OperationId, OperationSeq, PublicationId, PublicationSeq, Revision, RunEpoch,
    SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::receipts::ReceiptClass;
use mqttiumd_contract::replay_page::ReplayPage;

fn page() -> ReplayPage {
    let (incarnation, epoch, owner) = (
        StoreIncarnation::new(1),
        RunEpoch::new(2),
        LogicalOwnerId::new(3),
    );
    ReplayPage {
        operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(4)),
        session: SessionId::new(8),
        session_revision: Revision::new(9),
        filter: SharedBytes::copy_from(b"a/+", 3).unwrap(),
        expected_cutoff_rev: Revision::new(10),
        first_publication: PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(5)),
        limit: 64,
        observed: MessageTime {
            domain: [7; 32],
            tick: 11,
        },
    }
}
fn encode(page: ReplayPage) -> Vec<u8> {
    let mut bytes = Vec::new();
    Recipe::ReplayPage(page)
        .encode_canonical(&mut bytes)
        .unwrap();
    bytes
}
fn decode(bytes: &[u8]) -> Result<Recipe, RecipeError> {
    Recipe::decode_up_to(LAST_KIND, bytes, 0, 65_535)
}

const FILTER: usize = 7 + 48;
const CUTOFF: usize = FILTER + 2 + 3;
const FIRST: usize = CUTOFF + 8;
const LIMIT: usize = FIRST + 32;
const OBSERVED: usize = LIMIT + 2;

#[test]
fn a_page_has_the_bytes_of_its_layout() {
    let mut bytes = b"MQDR\0\x01\x1d".to_vec();
    for number in [1u64, 2, 3, 4, 8, 9] {
        bytes.extend_from_slice(&number.to_be_bytes());
    }
    bytes.extend_from_slice(b"\0\x03a/+");
    for number in [10u64, 1, 2, 3, 5] {
        bytes.extend_from_slice(&number.to_be_bytes());
    }
    bytes.extend_from_slice(&[0, 64]);
    bytes.extend_from_slice(&[7; 32]);
    bytes.extend_from_slice(&11u64.to_be_bytes());
    assert_eq!(encode(page()), bytes);
    let recipe = Recipe::ReplayPage(page());
    assert_eq!(recipe.operation(), page().operation);
    assert_eq!(ReceiptClass::of(&recipe), ReceiptClass::Business);
}

#[test]
fn a_reader_that_does_not_know_the_kind_refuses_it() {
    assert!(Recipe::ReplayPage(page()).is_wide_or_paged());
    assert_eq!(
        Recipe::decode_canonical(&encode(page()), 0, 65_535),
        Err(RecipeError::UnknownKind(29))
    );
}

#[test]
fn no_part_of_an_encoding_and_nothing_longer_is_one() {
    let mut bytes = encode(page());
    for cut in 0..bytes.len() {
        assert_eq!(decode(&bytes[..cut]), Err(RecipeError::Truncated));
    }
    bytes.push(0);
    assert_eq!(decode(&bytes), Err(RecipeError::TrailingBytes));
}

#[test]
fn generated_pages_round_trip() {
    let mut state = 0x9e37_79b9u64;
    let mut next = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        state >> 33
    };
    let ids = page();
    for _ in 0..1_000 {
        let filter = vec![b'a' + (next() % 26) as u8; 1 + (next() % 300) as usize];
        let value = ReplayPage {
            session: SessionId::new(next()),
            session_revision: Revision::new(next()),
            filter: SharedBytes::copy_from(&filter, filter.len()).unwrap(),
            expected_cutoff_rev: Revision::new(1 + next()),
            first_publication: PublicationId::new(
                ids.first_publication.incarnation(),
                ids.first_publication.epoch(),
                ids.first_publication.owner(),
                PublicationSeq::new(1 + next()),
            ),
            limit: 1 + (next() % 64) as u16,
            observed: MessageTime {
                domain: [1 + (next() % 255) as u8; 32],
                tick: next(),
            },
            ..page()
        };
        let recipe = Recipe::ReplayPage(value);
        let frozen = FrozenRecipe::freeze(recipe).unwrap();
        let bytes = frozen.to_canonical_bytes();
        assert_eq!(decode(&bytes).as_ref(), Ok(frozen.get()));
        assert!(bytes.len() <= Recipe::max_canonical_len(0, filter.len()));
        assert!(bytes.len() <= frozen.get().receipt_most());
    }
}

#[test]
fn a_page_is_refused_outside_its_domain() {
    let field = RecipeError::InvalidField;
    // An identity that starts at the last sequence has no second one.
    let last = u64::MAX.to_be_bytes();
    for (at, bytes, expected) in [
        (FILTER + 2, b"a+b".as_slice(), field("topic_filter")),
        (FILTER + 2, b"a/\0", field("topic_filter")),
        (FILTER + 2, b"a/\xff", field("topic_filter")),
        (CUTOFF, &[0; 8], field("replay_cutoff")),
        (LIMIT, &[0, 0], field("replay_limit")),
        (LIMIT, &[0, 65], field("replay_limit")),
        (LIMIT, &[1, 0], field("replay_limit")),
        (OBSERVED, &[0; 32], field("replay_clock_domain")),
        // Another incarnation, another epoch, another owner, no sequence.
        (FIRST + 7, &[9], field("replay_identity_range")),
        (FIRST + 15, &[9], field("replay_identity_range")),
        (FIRST + 23, &[9], field("replay_identity_range")),
        (FIRST + 31, &[0], field("replay_identity_range")),
        (FIRST + 24, &last, field("replay_identity_range")),
    ] {
        let mut encoded = encode(page());
        encoded[at..at + bytes.len()].copy_from_slice(bytes);
        assert_eq!(decode(&encoded), Err(expected));
    }
    let bytes = encode(page());
    assert_eq!(
        Recipe::decode_up_to(LAST_KIND, &bytes, 0, 2),
        Err(RecipeError::TopicTooLong(3))
    );
    let mut without_filter = bytes;
    without_filter.splice(FILTER..CUTOFF, [0, 0]);
    assert_eq!(decode(&without_filter), Err(field("topic_filter")));
}

/// The last sequence can serve a page of one message.
#[test]
fn the_last_identities_can_be_reserved() {
    let ids = page().first_publication;
    let ending = |sequence: u64, limit: u16| ReplayPage {
        first_publication: PublicationId::new(
            ids.incarnation(),
            ids.epoch(),
            ids.owner(),
            PublicationSeq::new(sequence),
        ),
        limit,
        ..page()
    };
    assert_eq!(Recipe::ReplayPage(ending(u64::MAX, 1)).check(), Ok(()));
    assert_eq!(
        Recipe::ReplayPage(ending(u64::MAX - 63, 64)).check(),
        Ok(())
    );
    assert!(
        Recipe::ReplayPage(ending(u64::MAX - 62, 64))
            .check()
            .is_err()
    );
}
