//! The filters with a wildcard, by level.
//!
//! A node of the tree holds all the levels up to the next place where a filter
//! ends or two filters part. A filter adds two nodes at most, whatever its
//! number of levels, and a node names its levels as a part of the text of a
//! filter, which it shares with the routes: a filter costs a constant beside
//! the text they hold. The tree depends on the filters it holds, not on the
//! order they came in, nor on those that left, whose text it does not keep.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use crate::contract::packet::SharedBytes;
use crate::filter_hash::{FilterHash, FilterKey};

/// The routes of each filter, as indices of the table of the routes.
#[derive(Debug)]
pub(super) struct FilterTree {
    key: FilterKey,
    ways: Ways,
    /// The routes of `#`.
    multi_wildcard: Vec<usize>,
}

/// The ways on from a place in the filters.
#[derive(Debug, Default)]
struct Ways {
    /// Those by a name, under its hash and a number that tells apart the names
    /// of one hash.
    named: BTreeMap<(FilterHash, u32), Box<Node>>,
    plus: Option<Box<Node>>,
}

/// The place in the filters after some levels.
#[derive(Debug)]
struct Node {
    /// The text of a filter that ends here or goes on from here.
    text: SharedBytes,
    /// Its levels between the place before and this one: from `begin`, where
    /// the name of the way to here is, to `end`.
    begin: u32,
    end: u32,
    ways: Ways,
    /// The routes of the filter that ends here.
    terminal: Vec<usize>,
    /// The routes of the one that goes on with `#`.
    multi_wildcard: Vec<usize>,
}

/// The first level of `text`.
fn first_level(text: &[u8]) -> &[u8] {
    let end = text.iter().position(|&byte| byte == b'/');
    &text[..end.unwrap_or(text.len())]
}

/// The end of the levels of `filter` before its `#`, none for `#` itself, and
/// whether it ends with one.
fn without_multi_wildcard(filter: &[u8]) -> (Option<usize>, bool) {
    match filter.strip_suffix(b"#") {
        Some(path) => (path.strip_suffix(b"/").map(<[u8]>::len), true),
        None => (Some(filter.len()), false),
    }
}

/// The length of the levels that begin both `run` and `left`, which have the
/// first one in common.
fn shared_levels(run: &[u8], left: &[u8]) -> usize {
    let pairs = run.iter().zip(left);
    let shared = pairs.take_while(|(run, left)| run == left).count();
    let is_end = |text: &[u8]| text.get(shared).is_none_or(|&byte| byte == b'/');
    if is_end(run) && is_end(left) {
        return shared;
    }
    let level = run[..shared].iter().rposition(|&byte| byte == b'/');
    level.expect("a level in common")
}

/// A place in the text of a filter.
fn place(at: usize) -> u32 {
    u32::try_from(at).expect("a filter is a string of MQTT")
}

/// What an edit has left of a filter.
struct Edited<R> {
    result: R,
    /// The filter has no route any more: its text goes.
    gone: bool,
}

impl FilterTree {
    pub(super) fn new(key: FilterKey) -> Self {
        Self {
            key,
            ways: Ways::default(),
            multi_wildcard: Vec::new(),
        }
    }

    /// Lets `edit` change the routes of `filter`, none if the tree does not
    /// hold it. The tree then holds it if it has a route. `text` gives the
    /// text of the filter of a route, one for all its routes.
    pub(super) fn edit<'t, R>(
        &mut self,
        filter: &SharedBytes,
        text: impl Fn(usize) -> &'t SharedBytes,
        edit: impl FnOnce(&mut Vec<usize>) -> R,
    ) -> R {
        let (end, multi_wildcard) = without_multi_wildcard(filter.as_slice());
        let edit = |routes: &mut Vec<usize>| {
            let result = edit(routes);
            let gone = routes.is_empty();
            if gone {
                *routes = Vec::new();
            }
            Edited { result, gone }
        };
        let Some(end) = end else {
            return edit(&mut self.multi_wildcard).result;
        };
        let edit = |node: &mut Node| {
            edit(if multi_wildcard {
                &mut node.multi_wildcard
            } else {
                &mut node.terminal
            })
        };
        let path = Path {
            key: self.key,
            filter,
            end,
            text: &text,
        };
        self.ways.edit(&path, 0, edit).result
    }

    /// Calls `f` with the routes of each filter that matches the topic of
    /// `levels`.
    pub(super) fn visit<'a, F>(&'a self, levels: &[&[u8]], f: &mut F)
    where
        F: FnMut(&'a [usize]),
    {
        // A wildcard in first place does not match the names that begin
        // with `$`.
        let wildcards = !levels.first().is_some_and(|level| level.starts_with(b"$"));
        if wildcards && !self.multi_wildcard.is_empty() {
            f(&self.multi_wildcard);
        }
        self.ways.visit(self.key, levels, wildcards, f);
    }
}

/// The levels of a filter that an edit follows.
struct Path<'p, T> {
    key: FilterKey,
    filter: &'p SharedBytes,
    /// Their end in the text of the filter.
    end: usize,
    text: &'p T,
}

impl Ways {
    /// Those by a name of hash `hash`, each with the number of its name.
    fn of(&self, hash: FilterHash) -> impl Iterator<Item = (u32, &Node)> {
        let from = self.named.range((hash, 0)..);
        from.map_while(move |(&(other, number), node)| (other == hash).then_some((number, &**node)))
    }

    /// The ways on that match the first of `levels`, `+` among them if
    /// `wildcards`.
    fn visit<'a, F>(&'a self, key: FilterKey, levels: &[&[u8]], wildcards: bool, f: &mut F)
    where
        F: FnMut(&'a [usize]),
    {
        let Some(level) = levels.first() else {
            return;
        };
        // Each checks the name.
        if self.named.len() > 1 {
            for (_, node) in self.of(key.hash(level)) {
                node.visit(key, levels, f);
            }
        } else if let Some((_, only)) = self.named.first_key_value() {
            only.visit(key, levels, f);
        }
        if wildcards && let Some(plus) = &self.plus {
            plus.visit(key, levels, f);
        }
    }

    /// Lets `edit` change the node at the end of `path`, whose levels from
    /// `begin` on go on from here. On the way back, a node without a route
    /// goes if it leads nowhere, and becomes one with the next if there is
    /// only one.
    fn edit<'t, R, T: Fn(usize) -> &'t SharedBytes>(
        &mut self,
        path: &Path<'_, T>,
        begin: usize,
        edit: impl FnOnce(&mut Node) -> Edited<R>,
    ) -> Edited<R> {
        let left = &path.filter.as_slice()[begin..path.end];
        let level = first_level(left);
        let new = || {
            Box::new(Node {
                text: path.filter.clone(),
                begin: place(begin),
                end: place(path.end),
                ways: Self::default(),
                terminal: Vec::new(),
                multi_wildcard: Vec::new(),
            })
        };
        let mut name = None;
        let node = if level == b"+" {
            self.plus.get_or_insert_with(new)
        } else {
            let hash = path.key.hash(level);
            let mut free = 0;
            for (number, node) in self.of(hash) {
                if first_level(node.levels()) == level {
                    name = Some((hash, number));
                    break;
                }
                free = number + 1;
            }
            let name = *name.get_or_insert((hash, free));
            self.named.entry(name).or_insert_with(new)
        };
        let shared = shared_levels(node.levels(), left);
        if shared < node.levels().len() {
            node.cut(path.key, shared);
        }
        let edited = if shared < left.len() {
            node.ways.edit(path, begin + shared + 1, edit)
        } else {
            edit(node)
        };
        if edited.gone && node.text.shares_storage_with(path.filter) {
            node.take_another_text(path.text);
        }
        if node.terminal.is_empty() && node.multi_wildcard.is_empty() {
            match node.ways.named.len() + usize::from(node.ways.plus.is_some()) {
                0 => match name {
                    None => self.plus = None,
                    Some(name) => {
                        self.named.remove(&name);
                        // A map that was emptied keeps a block.
                        if self.named.is_empty() {
                            self.named = BTreeMap::new();
                        }
                    }
                },
                1 => node.join(),
                _ => {}
            }
        }
        edited
    }
}

impl Node {
    fn levels(&self) -> &[u8] {
        &self.text.as_slice()[self.begin as usize..self.end as usize]
    }

    /// The routes of the filters that go through this node and match the topic
    /// that goes on with `levels`.
    fn visit<'a, F>(&'a self, key: FilterKey, levels: &[&[u8]], f: &mut F)
    where
        F: FnMut(&'a [usize]),
    {
        let Some(levels) = self.pass(levels) else {
            return;
        };
        if !self.multi_wildcard.is_empty() {
            f(&self.multi_wildcard);
        }
        if levels.is_empty() && !self.terminal.is_empty() {
            f(&self.terminal);
        }
        self.ways.visit(key, levels, true, f);
    }

    /// The `levels` after those of this node, if it matches them.
    fn pass<'l, 't>(&self, mut levels: &'l [&'t [u8]]) -> Option<&'l [&'t [u8]]> {
        let mut run = self.levels();
        loop {
            let (level, after) = levels.split_first()?;
            let left = match run.strip_prefix(b"+") {
                Some(left) => left,
                None => run.strip_prefix(*level)?,
            };
            levels = after;
            match left.split_first() {
                None => return Some(levels),
                Some((b'/', left)) => run = left,
                Some(_) => return None,
            }
        }
    }

    /// Takes the text of a filter that ends here, or else of one that goes on:
    /// up to here it is the same.
    fn take_another_text<'t>(&mut self, text: impl Fn(usize) -> &'t SharedBytes) {
        let ends = self.terminal.first().or(self.multi_wildcard.first());
        let goes_on = || {
            let named = self.ways.named.first_key_value().map(|(_, node)| node);
            named.or(self.ways.plus.as_ref()).map(|node| &node.text)
        };
        if let Some(text) = ends.map(|&route| text(route)).or_else(goes_on) {
            self.text = text.clone();
        }
    }

    /// Ends this node after `kept` bytes of its levels, the end of one. A node
    /// after it takes the others, and all that this one led to.
    fn cut(&mut self, key: FilterKey, kept: usize) {
        let kept = self.begin + place(kept);
        let node = Box::new(Self {
            text: self.text.clone(),
            begin: kept + 1,
            end: core::mem::replace(&mut self.end, kept),
            ways: core::mem::take(&mut self.ways),
            terminal: core::mem::take(&mut self.terminal),
            multi_wildcard: core::mem::take(&mut self.multi_wildcard),
        });
        let level = first_level(node.levels());
        if level == b"+" {
            self.ways.plus = Some(node);
        } else {
            self.ways.named.insert((key.hash(level), 0), node);
        }
    }

    /// Becomes one with the only node after it.
    fn join(&mut self) {
        let named = || self.ways.named.pop_first().map(|(_, node)| node);
        let node = self.ways.plus.take().or_else(named).expect("one way on");
        *self = Self {
            begin: self.begin,
            ..*node
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::topic::{MAX_SEPARATORS, matches};
    use alloc::format;
    use alloc::string::String;

    /// Under this key the tree tells most names apart by their bytes.
    const KEY: FilterKey = FilterKey::CLASHING;

    impl FilterTree {
        /// The filter of each node and the one with `#` after it, with their
        /// routes.
        pub(in crate::owner) fn listed(&self) -> Vec<(Vec<u8>, Vec<usize>)> {
            fn walk(ways: &Ways, path: &[u8], all: &mut Vec<(Vec<u8>, Vec<usize>)>) {
                for node in ways.named.values().chain(&ways.plus) {
                    let path = [path, node.levels()].concat();
                    let below = [&path[..], b"/"].concat();
                    all.push(([&below[..], b"#"].concat(), node.multi_wildcard.clone()));
                    walk(&node.ways, &below, all);
                    all.push((path, node.terminal.clone()));
                }
            }
            let mut all = alloc::vec![(b"#".to_vec(), self.multi_wildcard.clone())];
            walk(&self.ways, b"", &mut all);
            all.sort_unstable();
            all
        }

        fn matching(&self, topic: &str) -> Vec<usize> {
            let mut routes = Vec::new();
            let levels: Vec<&[u8]> = topic.as_bytes().split(|&byte| byte == b'/').collect();
            self.visit(&levels, &mut |found| routes.extend(found));
            routes.sort_unstable();
            routes
        }
    }

    /// A tree, and the table of its routes: the text of the filter of each,
    /// one for all those of a filter.
    struct Table {
        tree: FilterTree,
        texts: Vec<Option<SharedBytes>>,
    }

    impl Table {
        fn new() -> Self {
            Self {
                tree: FilterTree::new(KEY),
                texts: Vec::new(),
            }
        }

        /// One route for each of `filters`.
        fn of(filters: &[String]) -> Self {
            let mut table = Self::new();
            for filter in filters {
                table.add(bytes(filter));
            }
            table
        }

        fn add(&mut self, filter: SharedBytes) {
            let route = self.texts.len();
            self.texts.push(Some(filter.clone()));
            self.edit(&filter, |routes| routes.push(route));
        }

        fn remove(&mut self, route: usize) -> SharedBytes {
            let filter = self.texts[route].clone().unwrap();
            self.edit(&filter, |routes| routes.retain(|&held| held != route));
            self.texts[route] = None;
            filter
        }

        fn edit(&mut self, filter: &SharedBytes, edit: impl FnOnce(&mut Vec<usize>)) {
            let text = |route: usize| self.texts[route].as_ref().unwrap();
            self.tree.edit(filter, text, edit);
        }
    }

    fn bytes(filter: &str) -> SharedBytes {
        SharedBytes::copy_from(filter.as_bytes(), filter.len()).unwrap()
    }

    impl Ways {
        /// The bytes that these ways take, or a little more, without the text
        /// of the filters.
        fn held(&self) -> usize {
            // A map is made of blocks of 11 entries, with 14 words beside in
            // the largest. All but one have 5 entries at least.
            let entry = size_of::<((FilterHash, u32), Box<Node>)>();
            let block = 11 * entry + 14 * size_of::<usize>();
            let nodes = self.named.values().chain(&self.plus).map(|node| {
                let routes = node.terminal.capacity() + node.multi_wildcard.capacity();
                size_of::<Node>() + routes * size_of::<usize>() + node.ways.held()
            });
            self.named.len().div_ceil(4) * block + nodes.sum::<usize>()
        }
    }

    /// Beside its text a filter costs a constant, whatever its levels, whether the filters differ
    /// at the first one, two by two at the last, or each goes on from another.
    #[test]
    fn a_filter_costs_its_text_and_a_constant() {
        let long = "/a".repeat(MAX_SEPARATORS - 2);
        let thousand = |filter: &dyn Fn(usize) -> String| (0..1_000).map(filter).collect();
        let shapes: [(&str, Vec<String>); 4] = [
            ("alone", thousand(&|n| format!("{n}{long}/a/#"))),
            (
                "in pairs",
                thousand(&|n| format!("{}{long}/+/{}", n / 2, n % 2)),
            ),
            (
                "one after the other",
                (0..MAX_SEPARATORS)
                    .map(|levels| format!("a{}/#", "/a".repeat(levels)))
                    .collect(),
            ),
            ("ordinary", thousand(&|n| format!("site/{n}/+/state"))),
        ];
        for (shape, filters) in shapes {
            let held = Table::of(&filters).tree.ways.held();
            let most = 640 * filters.len();
            assert!(held <= most, "{shape}: {held} bytes, {most} at most");
        }
    }

    /// One to seven of `levels`, but the last one of `ends`.
    fn path(next: &mut impl FnMut(usize) -> usize, levels: &[&str], ends: &[&str]) -> String {
        let mut path: Vec<&str> = (0..next(7)).map(|_| levels[next(levels.len())]).collect();
        path.push(ends[next(ends.len())]);
        path.join("/")
    }

    /// Filters come and go at random. All along, a topic finds those that
    /// match it, the tree is the one that they alone make, and it lets go the
    /// text of one that has left.
    #[test]
    fn the_tree_is_the_one_its_filters_make() {
        let mut seed = 0x9e37_79b9_u32;
        let mut next = move |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as usize % below
        };
        let levels = ["", "a", "a", "a", "ab", "b", "$a", "+", "+"];
        let ends = ["", "a", "ab", "b", "+", "#", "#"];
        let names = ["", "a", "a", "a", "ab", "b", "$a", "c"];
        let mut table = Table::new();
        let mut live: Vec<(String, usize)> = Vec::new();
        let (mut most, mut met) = (0, 0);
        for step in 0..2_000 {
            // Now more of them, now fewer.
            let more = step / 250 % 2 == 0;
            if live.is_empty() || (next(10) < 7) == more {
                let filter = path(&mut next, &levels, &ends);
                let same = live.iter().find(|(live, _)| *live == filter);
                let text = same.map_or_else(
                    || bytes(&filter),
                    |&(_, route)| table.texts[route].clone().unwrap(),
                );
                live.push((filter, table.texts.len()));
                table.add(text);
            } else {
                let (filter, route) = live.remove(next(live.len()));
                let text = table.remove(route);
                if live.iter().all(|(live, _)| *live != filter) {
                    assert_eq!(text.holders(), 1, "{filter} left {live:?}");
                }
            }
            most = most.max(live.len());
            let mut made = FilterTree::new(KEY);
            for &(_, route) in &live {
                let text = |route: usize| table.texts[route].as_ref().unwrap();
                made.edit(text(route), text, |routes| routes.push(route));
            }
            assert_eq!(table.tree.listed(), made.listed());
            for _ in 0..4 {
                let topic = path(&mut next, &names, &names);
                let expected: Vec<usize> = live
                    .iter()
                    .filter(|(filter, _)| matches(filter.as_bytes(), topic.as_bytes()))
                    .map(|&(_, route)| route)
                    .collect();
                met += expected.len();
                assert_eq!(table.tree.matching(&topic), expected, "{topic} of {live:?}");
            }
        }
        assert!(most > 90 && met > 25_000, "{most} filters, {met} matches");
        for (_, route) in live {
            table.remove(route);
        }
        assert_eq!(table.tree.listed(), FilterTree::new(KEY).listed());
    }

    /// The tree is walked, changed and freed by recursion, one call for each
    /// node on the way. The deepest one, where a filter ends at each level,
    /// takes little of the 2 MiB a thread has.
    #[test]
    fn the_deepest_tree_takes_little_of_the_stack() {
        let walked = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                for level in ["/a", "/+"] {
                    let filters: Vec<String> = (0..MAX_SEPARATORS)
                        .map(|levels| format!("+{}/#", level.repeat(levels)))
                        .collect();
                    let topic = ["a"; MAX_SEPARATORS + 1].join("/");
                    let mut table = Table::of(&filters);
                    assert_eq!(table.tree.matching(&topic).len(), filters.len());
                    for route in (0..filters.len()).rev() {
                        table.remove(route);
                    }
                    assert!(table.tree.ways.plus.is_none());
                    drop(Table::of(&filters));
                }
            });
        walked.unwrap().join().unwrap();
    }

    #[test]
    fn a_run_is_cut_between_levels() {
        for (run, left, shared) in [
            ("", "", ""),
            ("a", "a/a", "a"),
            ("a/a", "a", "a"),
            ("a/b", "a/b", "a/b"),
            ("a/b", "a/b/c", "a/b"),
            ("a/b/c", "a/b", "a/b"),
            ("a/bc", "a/b", "a"),
            ("a/b", "a/bc", "a"),
            ("a/bc/d", "a/bd/d", "a"),
            ("/", "/a", ""),
            ("//", "/", "/"),
            ("+/a", "+/b", "+"),
        ] {
            let length = shared_levels(run.as_bytes(), left.as_bytes());
            assert_eq!(&run[..length], shared, "{run} and {left}");
        }
    }
}
