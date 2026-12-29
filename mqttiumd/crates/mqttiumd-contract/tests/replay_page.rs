//! Byte-level and adversarial checks of the page of a retained replay.
use mqttiumd_contract::command::{FrozenRecipe, LAST_KIND, Recipe, RecipeError};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OperationId, OperationSeq, PublicationId, PublicationSeq, Revision, RunEpoch,
    SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_contract::receipts::ReceiptClass;
use mqttiumd_contract::replay_page::{self, ReplayPage};
use mqttiumd_contract::retained_trie::{RetainedTrie, both};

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
        cutoff: Revision::new(10),
        change: 7,
        first_publication: PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(5)),
        limit: 64,
        observed: MessageTime { logical: 11 },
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

const CUTOFF: usize = 7 + 48;
const CHANGE: usize = CUTOFF + 8;
const FIRST: usize = CHANGE + 1;
const LIMIT: usize = FIRST + 32;

#[test]
fn a_page_has_the_bytes_of_its_layout() {
    let mut bytes = b"MQDR\0\x01\x1d".to_vec();
    for number in [1u64, 2, 3, 4, 8, 9, 10] {
        bytes.extend_from_slice(&number.to_be_bytes());
    }
    bytes.push(7);
    for number in [1u64, 2, 3, 5] {
        bytes.extend_from_slice(&number.to_be_bytes());
    }
    bytes.extend_from_slice(&[0, 64]);
    bytes.extend_from_slice(&11u64.to_be_bytes());
    assert_eq!(encode(page()), bytes);
    let recipe = Recipe::ReplayPage(page());
    assert_eq!(recipe.operation(), page().operation);
    assert_eq!(ReceiptClass::of(&recipe), ReceiptClass::Business);
}

#[test]
fn a_reader_that_does_not_know_the_kind_refuses_it() {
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
        let value = ReplayPage {
            session: SessionId::new(next()),
            session_revision: Revision::new(next()),
            cutoff: Revision::new(1 + next()),
            change: (next() % 8) as u8,
            first_publication: PublicationId::new(
                ids.first_publication.incarnation(),
                ids.first_publication.epoch(),
                ids.first_publication.owner(),
                PublicationSeq::new(1 + next()),
            ),
            limit: 1 + (next() % 64) as u16,
            observed: MessageTime { logical: next() },
            ..page()
        };
        let recipe = Recipe::ReplayPage(value);
        let frozen = FrozenRecipe::freeze(recipe).unwrap();
        let bytes = frozen.to_canonical_bytes();
        assert_eq!(decode(&bytes).as_ref(), Ok(frozen.get()));
        assert!(bytes.len() <= Recipe::max_canonical_len(0, 0));
        assert!(bytes.len() <= frozen.get().receipt_most());
    }
}

#[test]
fn a_page_is_refused_outside_its_domain() {
    let field = RecipeError::InvalidField;
    // An identity that starts at the last sequence has no second one.
    let last = u64::MAX.to_be_bytes();
    for (at, bytes, expected) in [
        (CUTOFF, [0; 8].as_slice(), field("replay_cutoff")),
        (CHANGE, &[8], field("replay_change")),
        (LIMIT, &[0, 0], field("replay_limit")),
        (LIMIT, &[0, 65], field("replay_limit")),
        (LIMIT, &[1, 0], field("replay_limit")),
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

/// What a session that holds `held` is owed of `changes`: filter, QoS or
/// removal, Retain Handling.
fn owed(held: &[u8], changes: &[(&[u8], Option<Qos>, u8)]) -> Vec<Option<Qos>> {
    let changes: Vec<_> = changes
        .iter()
        .map(|&(filter, granted, handling)| GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(filter, filter.len()).unwrap(),
            granted,
            options: SubscriptionOptions::from_bits(handling << 4).unwrap(),
            identifier: None,
        })
        .collect();
    replay_page::replays(&changes, |filter| Ok::<_, ()>(filter.as_slice() == held)).unwrap()
}

#[test]
fn a_change_is_owed_a_replay_by_its_retain_handling() {
    let qos = Some(Qos::AtLeastOnce);
    for (handling, new, again) in [(0, qos, qos), (1, qos, None), (2, None, None)] {
        assert_eq!(owed(b"a", &[(b"b", qos, handling)]), [new]);
        assert_eq!(owed(b"a", &[(b"a", qos, handling)]), [again]);
    }
}

/// A shared subscription gets no retained message when it is made, whatever its
/// Retain Handling (MQTT 5.0, 4.8.2); one that only looks like it does.
#[test]
fn a_shared_subscription_is_owed_no_replay() {
    let qos = Some(Qos::AtLeastOnce);
    for handling in [0, 1, 2] {
        assert_eq!(owed(b"a", &[(b"$share/g/a", qos, handling)]), [None]);
    }
    let changes: [(&[u8], _, _); 3] =
        [(b"$share", qos, 0), (b"$share/g/b", qos, 0), (b"b", qos, 0)];
    assert_eq!(owed(b"a", &changes), [qos, None, qos]);
}

/// A change finds what the ones before it in the packet have done, not what
/// they leave at the end.
#[test]
fn a_change_finds_what_the_ones_before_it_did() {
    let (low, high) = (Some(Qos::AtMostOnce), Some(Qos::ExactlyOnce));
    let changes: [(&[u8], _, _); 6] = [
        (b"a", low, 1),
        (b"a", None, 0),
        (b"a", high, 1),
        (b"a", low, 1),
        (b"b", low, 1),
        (b"b", high, 0),
    ];
    assert_eq!(owed(b"a", &changes), [None, None, high, None, low, high]);
}

fn topics(names: impl IntoIterator<Item = String>) -> RetainedTrie<()> {
    let mut topics = RetainedTrie::default();
    for name in names {
        topics.insert(name.as_bytes(), ());
    }
    topics
}

/// A replay is opened for the messages that a filter matches, and for a filter
/// whose first 64 levels hold none: the pages look further.
#[test]
fn a_replay_is_opened_for_what_a_filter_may_match() {
    let opens =
        |topics: &RetainedTrie<()>, filter: &[u8]| replay_page::opens(topics.walk(filter, None));
    let some = topics(["a/b".to_owned(), "c".to_owned()]);
    for (filter, opened) in [
        (b"#".as_slice(), true),
        (b"a/+", true),
        (b"+", true),
        (b"a", false),
        (b"b/#", false),
    ] {
        assert_eq!(opens(&some, filter), opened, "{filter:?}");
    }
    let levels = |count| topics((0..count).map(|k| format!("{k:02}/x")));
    assert!(!opens(&levels(64), b"+"));
    assert!(opens(&levels(65), b"+"));
}

/// The walks of two trees make one, in which each path comes once, with what
/// both hold there, from any place.
#[test]
fn two_trees_are_walked_as_one() {
    let names = |from: usize, step: usize| (from..60).step_by(step).map(|k| format!("a/{k:02}/b"));
    let (one, other) = (topics(names(0, 2)), topics(names(0, 3)));
    for after in [None, Some(b"a/09".as_slice()), Some(b"a/12/b"), Some(b"b")] {
        for filter in [b"#".as_slice(), b"a/+/b", b"+/12/#", b"a/+"] {
            let found: Vec<_> = both(one.walk(filter, after), other.walk(filter, after)).collect();
            let mut all: Vec<_> = one.walk(filter, after).map(|node| node.path).collect();
            let mut more: Vec<_> = other.walk(filter, after).map(|node| node.path).collect();
            more.retain(|path| !all.contains(path));
            all.append(&mut more);
            all.sort_unstable();
            let paths: Vec<_> = found.iter().map(|(path, ..)| *path).collect();
            assert_eq!(paths, all);
            for (path, first, second) in found {
                let matched = filter != b"a/+";
                assert_eq!(first.is_some(), matched && one.get(path).is_some());
                assert_eq!(second.is_some(), matched && other.get(path).is_some());
            }
        }
    }
}

/// The messages of each page of the replay of `filter`, of `limit` at most.
fn pages(topics: &RetainedTrie<()>, filter: &[u8], limit: u16) -> Vec<Vec<Vec<u8>>> {
    let mut pages = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let walk = topics.walk(filter, after.as_deref());
        let page = replay_page::page(walk, limit, |_, ()| Ok::<_, ()>(true)).expect("a page");
        pages.push(
            page.served
                .iter()
                .map(|(topic, ())| topic.to_vec())
                .collect(),
        );
        let Some(last) = page.after else { return pages };
        after = Some(last.to_vec());
    }
}

/// Pages follow each other without a gap nor a message twice, and the last one
/// knows that it is.
#[test]
fn pages_serve_each_message_once() {
    let topics = topics((0..200).map(|k| format!("a/{k:03}")));
    let whole: Vec<Vec<u8>> = topics.iter().map(|(topic, ())| topic.to_vec()).collect();
    for limit in [1, 7, 64] {
        let pages = pages(&topics, b"a/#", limit);
        assert_eq!(pages.len(), 200usize.div_ceil(usize::from(limit)));
        assert_eq!(pages.concat(), whole);
    }
    assert_eq!(pages(&topics, b"a/100", 1), [[b"a/100".to_vec()]]);
    assert_eq!(pages(&topics, b"b/#", 64), [Vec::<Vec<u8>>::new()]);
}

/// A page ends at 256 nodes once it has a message, and at 4,096 before that.
#[test]
fn a_page_visits_no_more_than_its_budget() {
    // `a/+` visits `a` and the 9,999 levels below it; two of them hold a value.
    let mut topics = topics((0..9_999).map(|k| format!("a/{k:04}/x")));
    topics.insert(b"a/4100", ());
    topics.insert(b"a/4500", ());
    let visited = core::cell::Cell::new(0);
    let mut after: Option<Vec<u8>> = None;
    let mut pages = Vec::new();
    loop {
        visited.set(0);
        let walk = topics.walk(b"a/+", after.as_deref());
        let walk = walk.inspect(|_| visited.set(visited.get() + 1));
        let page = replay_page::page(walk, 64, |_, ()| Ok::<_, ()>(true)).expect("a page");
        // The node that a full page leaves to the next one has been looked at.
        let left = usize::from(page.after.is_some());
        pages.push((visited.get() - left, page.served.len()));
        let Some(last) = page.after else { break };
        after = Some(last.to_vec());
    }
    assert_eq!(
        pages,
        [(4_096, 0), (256, 1), (256, 1), (4_096, 0), (1_296, 0)]
    );
}

/// A message its reader may not have is passed over, and not asked for again.
#[test]
fn a_page_passes_over_what_it_does_not_serve() {
    let topics = topics((0..10).map(|k| k.to_string()));
    let page = replay_page::page(topics.walk(b"+", None), 2, |topic, ()| {
        Ok::<_, ()>(topic >= b"5".as_slice())
    })
    .expect("a page");
    let served: Vec<&[u8]> = page.served.iter().map(|(topic, ())| *topic).collect();
    assert_eq!(served, [b"5", b"6"]);
    assert_eq!(page.after, Some(b"6".as_slice()));
}
