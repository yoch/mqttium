//! The retained topics by level, and the walk of a filter over them.
//!
//! Topics form a tree: `a/b/c` is below `a/b`, which is below `a`, whether or
//! not these hold a value themselves. The nodes of this tree are the paths
//! that begin a retained topic, and they are not stored. One ordered map
//! holds the topics in the order that visits the tree, each node before those
//! below it and siblings by the bytes of their level, so a node is read off
//! the first topic at or below it. A node exists exactly as long as such a
//! topic does, and nothing recurses, however many levels a topic has.
//!
//! This order compares topics level by level. It is not the order of their
//! bytes: `a/b` comes before `a!`, although `!` sorts before `/`.
//!
//! A topic costs an entry of the map, 16 bytes beside its value, and its name,
//! which it may share with the message it is the topic of
//! ([`RetainedTrie::insert_shared`]). A clone shares the entries
//! ([`OrderedMap`]).

use alloc::vec::Vec;
use core::borrow::Borrow;
use core::cmp::Ordering;
use core::ops::Bound;

use crate::ordered_map::{OrderedMap, Rows};
use crate::packet::SharedBytes;

fn is_separator(byte: &u8) -> bool {
    *byte == b'/'
}

/// Values by topic name, in the order of the levels.
#[derive(Clone, Debug)]
pub struct RetainedTrie<V> {
    topics: OrderedMap<Topic, V>,
}

impl<V> Default for RetainedTrie<V> {
    fn default() -> Self {
        Self {
            topics: OrderedMap::default(),
        }
    }
}

impl<V: Clone> RetainedTrie<V> {
    /// Sets the value of `topic`, a valid topic name, and returns the one it
    /// had.
    pub fn insert(&mut self, topic: &[u8], value: V) -> Option<V> {
        // Most publications replace a value: the topic is copied only when it
        // is new.
        if let Some(held) = self.topics.get_mut(&Place::at(topic) as &dyn Placed) {
            return Some(core::mem::replace(held, value));
        }
        let topic = SharedBytes::copy_from(topic, topic.len()).expect("its own length");
        self.insert_shared(topic, value)
    }

    /// [`insert`](Self::insert) without a copy of the topic: the tree holds
    /// `topic` itself, in place of the one it had.
    pub fn insert_shared(&mut self, topic: SharedBytes, value: V) -> Option<V> {
        self.topics.insert(Topic(topic), value)
    }

    /// The value of `topic`, to change.
    pub fn get_mut(&mut self, topic: &[u8]) -> Option<&mut V> {
        self.topics.get_mut(&Place::at(topic) as &dyn Placed)
    }

    pub fn remove(&mut self, topic: &[u8]) -> Option<V> {
        self.topics.remove(&Place::at(topic) as &dyn Placed)
    }
}

impl<V> RetainedTrie<V> {
    /// How many topics hold a value.
    #[must_use]
    pub fn len(&self) -> usize {
        self.topics.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.topics.is_empty()
    }

    #[must_use]
    pub fn get(&self, topic: &[u8]) -> Option<&V> {
        self.topics.get(&Place::at(topic) as &dyn Placed)
    }

    /// Every topic and its value, in the order of the levels.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.topics
            .iter()
            .map(|(Topic(topic), value)| (topic.as_slice(), value))
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.topics.values()
    }

    /// The nodes `filter` reaches, in the order of the levels, those strictly
    /// after `after` if it is given.
    ///
    /// The walk reaches a node when the filter accepts each of its levels, so
    /// it returns the nodes on the way to a match beside the matches: a filter
    /// `+/x` reaches every first level, with or without an `x` below it. A
    /// caller that bounds its work counts the nodes, stops where it wants and
    /// goes on later after the path of the last one. That path may have been
    /// removed in between.
    ///
    /// A wildcard in first place does not reach the names that begin with `$`.
    #[must_use]
    pub fn walk<'a>(&'a self, filter: &'a [u8], after: Option<&'a [u8]>) -> Walk<'a, V> {
        let mut levels: Vec<&[u8]> = filter.split(is_separator).collect();
        let many = levels.last() == Some(&b"#".as_slice());
        if many {
            levels.pop();
        }
        let mut walk = Walk {
            topics: &self.topics,
            levels,
            many,
            path: None,
            next: None,
            ahead: Rows::default(),
        };
        match after {
            None => walk.seek(Bound::Unbounded),
            Some(after) => {
                let accepted = after
                    .split(is_separator)
                    .enumerate()
                    .take_while(|(depth, level)| walk.accepts(*depth, level))
                    .count();
                walk.path = (accepted > 0).then(|| first_levels(after, accepted));
                walk.seek(Bound::Excluded(Place::at(after)));
            }
        }
        walk
    }
}

/// A node that a filter reaches.
#[derive(Debug)]
pub struct Node<'a, V> {
    /// Its path, a valid topic name.
    pub path: &'a [u8],
    /// Its value, if it holds one and the whole filter matches it.
    pub value: Option<&'a V>,
}

/// The walk of a filter over the retained topics: see [`RetainedTrie::walk`].
///
/// It holds no more than the levels of the filter. Before a node it looks up
/// the topics at most once for each level that it leaves, and twice more.
#[derive(Debug)]
pub struct Walk<'a, V> {
    topics: &'a OrderedMap<Topic, V>,
    /// The levels of the filter, without its `#`.
    levels: Vec<&'a [u8]>,
    /// Whether the filter ends with `#`.
    many: bool,
    /// The last node reached; none at the root.
    path: Option<&'a [u8]>,
    /// The first topic after the place the walk has come to.
    next: Option<Ahead<'a, V>>,
    /// The topics after that one.
    ahead: Rows<'a, Topic, V>,
}

#[derive(Debug)]
struct Ahead<'a, V> {
    topic: &'a [u8],
    value: &'a V,
    /// How many levels it shares with the last node, all of which the filter
    /// accepts, and where the next one starts in it.
    depth: usize,
    start: usize,
}

/// The names a filter accepts at one level.
enum Accepted<'a> {
    Any,
    Only(&'a [u8]),
    None,
}

impl<'a, V> Walk<'a, V> {
    fn accepted(&self, depth: usize) -> Accepted<'a> {
        match self.levels.get(depth).copied() {
            Some(b"+") => Accepted::Any,
            Some(level) => Accepted::Only(level),
            None if self.many => Accepted::Any,
            None => Accepted::None,
        }
    }

    fn accepts(&self, depth: usize, level: &[u8]) -> bool {
        match self.accepted(depth) {
            Accepted::Any => depth > 0 || !level.starts_with(b"$"),
            Accepted::Only(name) => level == name,
            Accepted::None => false,
        }
    }

    fn seek(&mut self, from: Bound<Place<'_>>) {
        let from = from.as_ref().map(|place| place as &dyn Placed);
        self.ahead = self.topics.from(from);
        self.advance();
    }

    fn advance(&mut self) {
        self.next = self.ahead.next().map(|(Topic(topic), value)| {
            let topic = topic.as_slice();
            let (depth, start) = shared_levels(self.path, topic);
            Ahead {
                topic,
                value,
                depth,
                start,
            }
        });
    }

    /// Goes past the nodes that the filter does not reach, from `topic`, whose
    /// level at `depth`, the name from byte `start`, it does not accept.
    fn skip(&mut self, topic: &[u8], depth: usize, start: usize) {
        match self.accepted(depth) {
            // Only the names in `$` are refused here: `%` follows `$`.
            Accepted::Any => self.seek(Bound::Included(Place::at(b"%"))),
            Accepted::Only(name) if first_levels(&topic[start..], 1) < name => {
                let path = [&topic[..start], name].concat();
                self.seek(Bound::Included(Place::at(&path)));
            }
            // Nothing more is accepted at this depth. The next node is beside
            // the deepest one of the path that a wildcard accepted.
            _ => match (0..depth)
                .rev()
                .find(|depth| matches!(self.accepted(*depth), Accepted::Any))
            {
                Some(depth) => {
                    let path = first_levels(topic, depth + 1);
                    self.seek(Bound::Included(Place::after_all_below(path)));
                }
                None => self.next = None,
            },
        }
    }
}

impl<'a, V> Iterator for Walk<'a, V> {
    type Item = Node<'a, V>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // The next node of the tree is one level below what the next topic
            // shares with the last node.
            let Ahead {
                topic,
                value,
                depth,
                start,
            } = *self.next.as_ref()?;
            let level = first_levels(&topic[start..], 1);
            let end = start + level.len();
            if !self.accepts(depth, level) {
                self.skip(topic, depth, start);
                continue;
            }
            let path = &topic[..end];
            self.path = Some(path);
            let is_topic = end == topic.len();
            if is_topic {
                self.advance();
            } else {
                self.next = Some(Ahead {
                    topic,
                    value,
                    depth: depth + 1,
                    start: end + 1,
                });
            }
            // The empty level that begins `/a` is a node, but no path names
            // it: the walk cannot stop there.
            if path.is_empty() {
                continue;
            }
            let matches = depth + 1 >= self.levels.len();
            return Some(Node {
                path,
                value: (is_topic && matches).then_some(value),
            });
        }
    }
}

/// A node that one of two walks comes to, or both: what each holds there.
pub type InBoth<'a, V, W> = (&'a [u8], Option<&'a V>, Option<&'a W>);

/// The nodes of two walks of one filter over two trees, from one place, each
/// path once, in the order of the levels.
pub fn both<'a, V, W>(
    one: Walk<'a, V>,
    other: Walk<'a, W>,
) -> impl Iterator<Item = InBoth<'a, V, W>> {
    let (mut one, mut other) = (one.peekable(), other.peekable());
    core::iter::from_fn(move || {
        let order = match (one.peek(), other.peek()) {
            (Some(one), Some(other)) => Place::at(one.path).cmp(&Place::at(other.path)),
            (Some(_), None) => Ordering::Less,
            (None, _) => Ordering::Greater,
        };
        let first = order.is_le().then(|| one.next()).flatten();
        let second = order.is_ge().then(|| other.next()).flatten();
        let path = (first.as_ref().map(|node| node.path))
            .or_else(|| second.as_ref().map(|node| node.path))?;
        let values = (
            first.and_then(|node| node.value),
            second.and_then(|node| node.value),
        );
        Some((path, values.0, values.1))
    })
}

/// The path of the first `count` levels of `path`, at least one.
fn first_levels(path: &[u8], count: usize) -> &[u8] {
    let end = path
        .iter()
        .enumerate()
        .filter(|(_, byte)| is_separator(byte))
        .nth(count - 1);
    &path[..end.map_or(path.len(), |(end, _)| end)]
}

/// How many levels `topic` shares with `path`, and where the next one starts
/// in it.
fn shared_levels(path: Option<&[u8]>, topic: &[u8]) -> (usize, usize) {
    let (mut depth, mut start) = (0, 0);
    if let Some(path) = path {
        for (level, other) in topic.split(is_separator).zip(path.split(is_separator)) {
            if level != other {
                break;
            }
            depth += 1;
            start += level.len() + 1;
        }
    }
    (depth, start)
}

/// How many bytes `a` and `b` have in common before they differ.
fn shared_bytes(a: &[u8], b: &[u8]) -> usize {
    // Eight at a time, then the last ones.
    let (a_words, _) = a.as_chunks::<8>();
    let (b_words, _) = b.as_chunks::<8>();
    let words = a_words.iter().zip(b_words).take_while(|(a, b)| a == b);
    let shared = 8 * words.count();
    let rest = a[shared..].iter().zip(&b[shared..]);
    shared + rest.take_while(|(a, b)| a == b).count()
}

/// A stored topic name.
#[derive(Clone, Debug)]
struct Topic(SharedBytes);

/// A place in the order of the levels: a path, or the place that follows all
/// that is below it.
#[derive(Clone, Copy)]
struct Place<'p> {
    path: &'p [u8],
    after_all_below: bool,
}

impl<'p> Place<'p> {
    fn at(path: &'p [u8]) -> Self {
        Self {
            path,
            after_all_below: false,
        }
    }

    fn after_all_below(path: &'p [u8]) -> Self {
        Self {
            path,
            after_all_below: true,
        }
    }
}

impl Ord for Place<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let shared = shared_bytes(self.path, other.path);
        // A level that ends comes before one that goes on.
        let rank = |byte: &u8| {
            if is_separator(byte) {
                0
            } else {
                1 + u16::from(*byte)
            }
        };
        match (self.path.get(shared), other.path.get(shared)) {
            (Some(a), Some(b)) => rank(a).cmp(&rank(b)),
            (None, None) => self.after_all_below.cmp(&other.after_all_below),
            (None, Some(b)) if self.after_all_below && is_separator(b) => Ordering::Greater,
            (None, Some(_)) => Ordering::Less,
            (Some(a), None) if other.after_all_below && is_separator(a) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
        }
    }
}

/// What the map compares: a topic it holds, or a place looked up in it without
/// a copy.
trait Placed {
    fn place(&self) -> Place<'_>;
}

impl Placed for Place<'_> {
    fn place(&self) -> Place<'_> {
        *self
    }
}

impl Placed for Topic {
    fn place(&self) -> Place<'_> {
        Place::at(self.0.as_slice())
    }
}

impl<'p> Borrow<dyn Placed + 'p> for Topic {
    fn borrow(&self) -> &(dyn Placed + 'p) {
        self
    }
}

macro_rules! ordered_by_place {
    ($($type:ty),*) => {$(
        impl PartialEq for $type {
            fn eq(&self, other: &Self) -> bool {
                self.cmp(other).is_eq()
            }
        }
        impl Eq for $type {}
        impl PartialOrd for $type {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }
    )*};
}
ordered_by_place!(Topic, Place<'_>, dyn Placed + '_);

impl Ord for Topic {
    fn cmp(&self, other: &Self) -> Ordering {
        self.place().cmp(&other.place())
    }
}

impl Ord for dyn Placed + '_ {
    fn cmp(&self, other: &Self) -> Ordering {
        self.place().cmp(&other.place())
    }
}
