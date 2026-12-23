//! The walk of a filter over the retained topics, against a tree built level
//! by level and the matcher of filters.
use std::collections::{BTreeMap, BTreeSet};

use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::topic::{matches, valid_filter};

/// `!` and U+0001 sort before `/`, `$` begins the names a wildcard does not
/// reach and `%` follows it.
const LEVELS: [&str; 10] = ["", "a", "a!", "a\u{1}", "b", "$", "$S", "%", "é", "ab"];

type Path = Vec<Vec<u8>>;

fn split(path: &[u8]) -> Path {
    path.split(|b| *b == b'/').map(<[u8]>::to_vec).collect()
}

struct Random(u64);
impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 33) as usize % bound
    }
    fn topic(&mut self) -> Vec<u8> {
        loop {
            let levels: Vec<&str> = (0..1 + self.below(4))
                .map(|_| LEVELS[self.below(LEVELS.len())])
                .collect();
            let topic = levels.join("/");
            if !topic.is_empty() {
                return topic.into_bytes();
            }
        }
    }
    fn filter(&mut self) -> Vec<u8> {
        let mut levels: Vec<Vec<u8>> = split(&self.topic());
        for level in &mut levels {
            if self.below(3) == 0 {
                *level = b"+".to_vec();
            }
        }
        if self.below(3) == 0 {
            *levels.last_mut().unwrap() = b"#".to_vec();
        }
        let filter = levels.join(&b'/');
        assert!(valid_filter(&filter));
        filter
    }
}

/// The nodes `filter` reaches among all the beginnings of `topics`, and the
/// values it matches.
fn reached(topics: &BTreeMap<Path, u32>, filter: &[u8]) -> Vec<(Path, Option<u32>)> {
    let nodes: BTreeSet<Path> = topics
        .keys()
        .flat_map(|topic| (1..=topic.len()).map(|count| topic[..count].to_vec()))
        .collect();
    let mut levels = split(filter);
    let many = levels.last().unwrap() == b"#";
    if many {
        levels.pop();
    }
    nodes
        .into_iter()
        .filter(|node| {
            let path = node.join(&b'/');
            let reaches = if node.len() <= levels.len() {
                matches(&levels[..node.len()].join(&b'/'), &path)
            } else {
                many && matches(filter, &path)
            };
            reaches && !path.is_empty()
        })
        .map(|node| {
            let value = topics.get(&node).copied();
            let matched = matches(filter, &node.join(&b'/'));
            (node, value.filter(|_| matched))
        })
        .collect()
}

fn walked(
    trie: &RetainedTrie<u32>,
    filter: &[u8],
    after: Option<&[u8]>,
) -> Vec<(Path, Option<u32>)> {
    trie.walk(filter, after)
        .map(|node| (split(node.path), node.value.copied()))
        .collect()
}

#[test]
fn a_walk_reaches_what_a_naive_match_finds_and_resumes_anywhere() {
    let mut random = Random(0x9e37_79b9);
    let (mut nodes, mut values) = (0, 0);
    for _ in 0..400 {
        let mut trie = RetainedTrie::default();
        let mut topics = BTreeMap::new();
        for value in 0..random.below(60) as u32 {
            let topic = random.topic();
            assert_eq!(
                trie.insert(&topic, value),
                topics.insert(split(&topic), value)
            );
        }
        for _ in 0..20 {
            let filter = random.filter();
            let expected = reached(&topics, &filter);
            assert_eq!(walked(&trie, &filter, None), expected, "{filter:?}");
            nodes += expected.len();
            values += expected.iter().filter(|(_, value)| value.is_some()).count();
            // Stopped after each node in turn.
            for (stop, (path, _)) in expected.iter().enumerate() {
                let path = path.join(&b'/');
                assert_eq!(
                    walked(&trie, &filter, Some(&path)),
                    expected[stop + 1..],
                    "{filter:?} after {path:?}"
                );
            }
            // After a place that is no node, or that the filter does not
            // reach.
            let place = random.topic();
            let rest: Vec<_> = expected
                .iter()
                .filter(|(path, _)| *path > split(&place))
                .cloned()
                .collect();
            assert_eq!(
                walked(&trie, &filter, Some(&place)),
                rest,
                "{filter:?} after {place:?}"
            );
        }
    }
    assert!(nodes > 20_000 && values > 5_000, "{nodes} {values}");
}

#[test]
fn a_walk_goes_on_when_the_topics_change_between_its_parts() {
    let mut random = Random(0x51_7cc1);
    for _ in 0..200 {
        let mut trie = RetainedTrie::default();
        let mut topics = BTreeMap::new();
        let filter = random.filter();
        for value in 0..40 {
            let topic = random.topic();
            trie.insert(&topic, value);
            topics.insert(split(&topic), value);
        }
        let mut after: Option<Vec<u8>> = None;
        loop {
            let last = trie
                .walk(&filter, after.as_deref())
                .take(3)
                .last()
                .map(|node| node.path.to_vec());
            let Some(last) = last else { break };
            // The place where the walk stopped goes with all that is below it.
            let place = split(&last);
            topics.retain(|topic, _| {
                let kept = !topic.starts_with(&place);
                if !kept {
                    trie.remove(&topic.join(&b'/'));
                }
                kept
            });
            let topic = random.topic();
            trie.insert(&topic, 99);
            topics.insert(split(&topic), 99);
            let rest: Vec<_> = reached(&topics, &filter)
                .into_iter()
                .filter(|(path, _)| *path > place)
                .collect();
            assert_eq!(walked(&trie, &filter, Some(&last)), rest);
            after = Some(last);
        }
    }
}

#[test]
fn removals_leave_nothing_behind() {
    let mut random = Random(0xdead_beef);
    let mut trie = RetainedTrie::default();
    let mut topics = BTreeMap::new();
    for step in 0..20_000 {
        let topic = random.topic();
        let path = split(&topic);
        // As many removals as insertions, then removals alone.
        if step < 10_000 && random.below(2) == 0 {
            assert_eq!(trie.insert(&topic, step), topics.insert(path, step));
        } else {
            assert_eq!(trie.remove(&topic), topics.remove(&path));
        }
        assert_eq!(trie.len(), topics.len());
        let probe = random.topic();
        assert_eq!(trie.get(&probe), topics.get(&split(&probe)));
    }
    assert!(
        trie.iter()
            .map(|(topic, value)| (split(topic), *value))
            .eq(topics.clone())
    );
    for topic in topics.keys() {
        trie.remove(&topic.join(&b'/'));
    }
    assert!(trie.is_empty());
    for filter in ["#", "+/#", "$S/#", "$/#"] {
        assert_eq!(trie.walk(filter.as_bytes(), None).count(), 0);
    }
}

#[test]
fn the_order_is_that_of_the_levels() {
    let mut trie = RetainedTrie::default();
    let ordered = [
        "/a", "$S/a", "a", "a/", "a/b", "a/b/c", "a\u{1}", "a!", "ab",
    ];
    for topic in ordered.iter().rev() {
        trie.insert(topic.as_bytes(), ());
    }
    assert!(
        trie.iter()
            .map(|(topic, ())| topic)
            .eq(ordered.map(str::as_bytes))
    );
}

/// The longest topic has 65,536 levels: it is stored, walked, left and
/// dropped without a stack as deep.
#[test]
fn the_deepest_topic_is_walked_and_left() {
    let deepest = vec![b'/'; 65_535];
    let mut trie = RetainedTrie::default();
    trie.insert(&deepest, 1);
    trie.insert(b"b", 2);
    let filter = b"/#";
    assert_eq!(trie.walk(filter, None).count(), 65_535);
    let half = &deepest[..30_000];
    assert_eq!(trie.walk(filter, Some(half)).count(), 35_535);
    let wildcards = vec![b"+".as_slice(); 32_768].join(&b'/');
    let last = trie.walk(&wildcards, Some(half)).last().unwrap();
    assert_eq!((last.path, last.value), (b"b".as_slice(), None));
    assert_eq!(trie.remove(&deepest), Some(1));
    assert_eq!(trie.walk(b"#", None).count(), 1);
}
