//! The filters with a wildcard, by level.
//!
//! A node of the tree holds all the levels up to the next place where a filter
//! ends or two filters part. A filter adds two nodes at most, so it costs its
//! text and a constant, whatever its number of levels. The tree depends on the
//! filters it holds, not on the order they came in, nor on those that left.
//! A filter that comes cuts one node at most, and one that leaves joins two at
//! most: either copies no more than the text of the longest filter.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

/// The routes of each filter, or its groups, as indices of their table.
#[derive(Debug, Default)]
pub(super) struct FilterTree {
    /// The place before the first level.
    root: Node,
}

/// The place in the filters after the level that names it and those of `run`.
#[derive(Debug, Default)]
struct Node {
    /// A piece of the text of the filters below: levels with a `/` before
    /// each, so that an empty level is not the same as none.
    run: Box<[u8]>,
    /// The ways on, by the name of the next level.
    children: BTreeMap<Box<[u8]>, Box<Node>>,
    plus: Option<Box<Node>>,
    /// The routes of the filter that ends here.
    terminal: Vec<usize>,
    /// The routes of the one that goes on with `#`.
    multi_wildcard: Vec<usize>,
}

/// The first level of `text`, and what follows it: nothing, or a `/` and more
/// levels.
fn first_level(text: &[u8]) -> (&[u8], &[u8]) {
    let end = text.iter().position(|&byte| byte == b'/');
    text.split_at(end.unwrap_or(text.len()))
}

/// The levels of `filter` before its `#`, none for `#` itself, and whether it
/// ends with one.
fn without_multi_wildcard(filter: &[u8]) -> (Option<&[u8]>, bool) {
    match filter.strip_suffix(b"#") {
        Some(path) => (path.strip_suffix(b"/"), true),
        None => (Some(filter), false),
    }
}

/// The length of the levels that begin both `run` and `left`, two texts like
/// `Node::run`.
fn shared_levels(run: &[u8], left: &[u8]) -> usize {
    let pairs = run.iter().zip(left);
    let shared = pairs.take_while(|(run, left)| run == left).count();
    let is_end = |text: &[u8]| text.get(shared).is_none_or(|&byte| byte == b'/');
    if is_end(run) && is_end(left) {
        return shared;
    }
    let level = run[..shared].iter().rposition(|&byte| byte == b'/');
    level.unwrap_or(0)
}

impl FilterTree {
    /// Lets `edit` change the routes of `filter`, none if the tree does not
    /// hold it. The tree then holds it if it has a route.
    pub(super) fn edit<R>(&mut self, filter: &[u8], edit: impl FnOnce(&mut Vec<usize>) -> R) -> R {
        let (path, multi_wildcard) = without_multi_wildcard(filter);
        let edit = |node: &mut Node| {
            let routes = if multi_wildcard {
                &mut node.multi_wildcard
            } else {
                &mut node.terminal
            };
            let result = edit(routes);
            if routes.is_empty() {
                *routes = Vec::new();
            }
            result
        };
        match path {
            Some(path) => self.root.edit_below(path, edit),
            None => edit(&mut self.root),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        let root = &self.root;
        root.children.is_empty() && root.plus.is_none() && root.multi_wildcard.is_empty()
    }

    /// How many filters of the tree match one topic that `filter` matches too, for
    /// the topic that has the most: never too few, and too many where they come
    /// from ways that part again.
    pub(super) fn most_beside(&self, filter: &[u8]) -> usize {
        let (path, further) = without_multi_wildcard(filter);
        let levels: Vec<&[u8]> = path
            .into_iter()
            .flat_map(|path| path.split(|&byte| byte == b'/'))
            .collect();
        self.root.most(Beside {
            levels: &levels,
            further,
        })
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
        if wildcards && !self.root.multi_wildcard.is_empty() {
            f(&self.root.multi_wildcard);
        }
        self.root.visit_below(levels, wildcards, f);
    }
}

/// The topics that a filter matches, after some of its levels.
#[derive(Clone, Copy)]
struct Beside<'l, 't> {
    /// The next levels of the filter, `+` among them.
    levels: &'l [&'t [u8]],
    /// Whether the topics may go on after these: a `#` ends the filter.
    further: bool,
}

impl<'t> Beside<'_, 't> {
    /// The name of the next level, `+` for any, and what follows it. None if the
    /// topics end here.
    fn next(self) -> Option<(&'t [u8], Self)> {
        match self.levels.split_first() {
            Some((&level, levels)) => Some((level, Self { levels, ..self })),
            None => self.further.then_some((&b"+"[..], self)),
        }
    }

    /// Those that go through `run`, after it.
    fn pass(mut self, mut run: &[u8]) -> Option<Self> {
        while let Some((_, names)) = run.split_first() {
            let (name, left) = first_level(names);
            let (level, after) = self.next()?;
            if level != name && level != b"+" && name != b"+" {
                return None;
            }
            (run, self) = (left, after);
        }
        Some(self)
    }
}

impl Node {
    /// `most_beside`, for the filters that go through this node and the topics
    /// of `beside`, which begins after the level that names it.
    fn most(&self, beside: Beside<'_, '_>) -> usize {
        let Some(beside) = beside.pass(&self.run) else {
            return 0;
        };
        let ends = if beside.levels.is_empty() {
            usize::from(!self.terminal.is_empty())
        } else {
            0
        };
        let goes_on = beside.next().map_or(0, |(level, after)| {
            let named = if level == b"+" {
                let all = self.children.values().map(|child| child.most(after));
                all.max().unwrap_or(0)
            } else {
                self.children
                    .get(level)
                    .map_or(0, |child| child.most(after))
            };
            named + self.plus.as_ref().map_or(0, |plus| plus.most(after))
        });
        usize::from(!self.multi_wildcard.is_empty()) + ends.max(goes_on)
    }

    /// `visit`, for the filters that go through this node; `levels` are those
    /// after the one that names it.
    fn visit<'a, F>(&'a self, levels: &[&[u8]], f: &mut F)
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
        self.visit_below(levels, true, f);
    }

    /// The ways on that match the first of `levels`, `+` among them if
    /// `wildcards`.
    fn visit_below<'a, F>(&'a self, levels: &[&[u8]], wildcards: bool, f: &mut F)
    where
        F: FnMut(&'a [usize]),
    {
        let Some((level, levels)) = levels.split_first() else {
            return;
        };
        if let Some(child) = self.children.get(*level) {
            child.visit(levels, f);
        }
        if wildcards && let Some(plus) = &self.plus {
            plus.visit(levels, f);
        }
    }

    /// The `levels` after those of the run, if it matches them.
    fn pass<'l, 't>(&self, mut levels: &'l [&'t [u8]]) -> Option<&'l [&'t [u8]]> {
        let mut run = &*self.run;
        while let Some((_, names)) = run.split_first() {
            let (level, after) = levels.split_first()?;
            run = match names.strip_prefix(b"+") {
                Some(run) => run,
                None => names.strip_prefix(*level)?,
            };
            if run.first().is_some_and(|&byte| byte != b'/') {
                return None;
            }
            levels = after;
        }
        Some(levels)
    }

    /// Lets `edit` change the node at the end of the levels `path` after this
    /// one. On the way back, a node without a route goes if it leads nowhere,
    /// and becomes one with its child if it has only one.
    fn edit_below<R>(&mut self, path: &[u8], edit: impl FnOnce(&mut Self) -> R) -> R {
        let (level, left) = first_level(path);
        let new = || {
            Box::new(Self {
                run: left.into(),
                ..Self::default()
            })
        };
        let child = if level == b"+" {
            self.plus.get_or_insert_with(new)
        } else {
            match self.children.get_mut(level) {
                Some(child) => child,
                None => self.children.entry(level.into()).or_insert_with(new),
            }
        };
        let shared = shared_levels(&child.run, left);
        if shared < child.run.len() {
            child.cut(shared);
        }
        let result = match left[shared..].split_first() {
            Some((_, path)) => child.edit_below(path, edit),
            None => edit(child),
        };
        if child.terminal.is_empty() && child.multi_wildcard.is_empty() {
            match child.children.len() + usize::from(child.plus.is_some()) {
                0 if level == b"+" => self.plus = None,
                0 => {
                    self.children.remove(level);
                    // A map that was emptied keeps a block.
                    if self.children.is_empty() {
                        self.children = BTreeMap::new();
                    }
                }
                1 => child.join(),
                _ => {}
            }
        }
        result
    }

    /// Ends this node after `kept` bytes of its run, the end of a level. A
    /// child takes the levels after it, and all that the node led to.
    fn cut(&mut self, kept: usize) {
        let mut child = Box::new(core::mem::take(self));
        self.run = child.run[..kept].into();
        let (level, left) = first_level(&child.run[kept + 1..]);
        let level: Box<[u8]> = level.into();
        child.run = left.into();
        if *level == *b"+" {
            self.plus = Some(child);
        } else {
            self.children.insert(level, child);
        }
    }

    /// Takes the place of its only child, whose levels end the run.
    fn join(&mut self) {
        let (level, child) = match self.plus.take() {
            Some(plus) => (Box::from(*b"+"), plus),
            None => self.children.pop_first().expect("one way on"),
        };
        let run = [&*self.run, b"/", &*level, &*child.run].concat();
        *self = *child;
        self.run = run.into();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::topic::{MAX_SEPARATORS, matches};
    use alloc::format;
    use alloc::string::String;

    impl FilterTree {
        /// The filter of each node and the one with `#` after it, with their
        /// routes.
        pub(in crate::owner) fn listed(&self) -> Vec<(Vec<u8>, Vec<usize>)> {
            fn walk(node: &Node, path: &[u8], all: &mut Vec<(Vec<u8>, Vec<usize>)>) {
                let path = [path, &node.run].concat();
                all.push(([&path[..], b"/#"].concat(), node.multi_wildcard.clone()));
                if let Some(plus) = &node.plus {
                    walk(plus, &[&path[..], b"/+"].concat(), all);
                }
                for (level, child) in &node.children {
                    walk(child, &[&path[..], b"/", level].concat(), all);
                }
                all.push((path, node.terminal.clone()));
            }
            let mut all = Vec::new();
            walk(&self.root, b"", &mut all);
            all
        }

        /// A tree of `filters`, each with its place as its route.
        fn of(filters: &[String]) -> Self {
            let mut tree = Self::default();
            for (route, filter) in filters.iter().enumerate() {
                tree.edit(filter.as_bytes(), |routes| routes.push(route));
            }
            tree
        }

        fn matching(&self, topic: &str) -> Vec<usize> {
            let mut routes = Vec::new();
            let levels: Vec<&[u8]> = topic.as_bytes().split(|&byte| byte == b'/').collect();
            self.visit(&levels, &mut |found| routes.extend(found));
            routes.sort_unstable();
            routes
        }

        fn remove(&mut self, filter: &str, route: usize) {
            self.edit(filter.as_bytes(), |routes| {
                routes.retain(|&held| held != route);
            });
        }
    }

    impl Node {
        /// The bytes that what this node leads to takes, or a little more.
        fn held(&self) -> usize {
            // A map is made of blocks of 11 entries, with 14 words beside in
            // the largest. All but one have 5 entries at least.
            let entry = size_of::<(Box<[u8]>, Box<Self>)>();
            let block = 11 * entry + 14 * size_of::<usize>();
            let routes = self.terminal.capacity() + self.multi_wildcard.capacity();
            let children = self
                .children
                .iter()
                .map(|(level, child)| level.len() + size_of::<Self>() + child.held());
            let plus = self.plus.as_ref();
            self.run.len()
                + self.children.len().div_ceil(4) * block
                + routes * size_of::<usize>()
                + children.sum::<usize>()
                + plus.map_or(0, |plus| size_of::<Self>() + plus.held())
        }
    }

    /// Many levels cost nothing beside their text, whether the filters differ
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
            let text: usize = filters.iter().map(String::len).sum();
            let held = FilterTree::of(&filters).root.held();
            let most = text + 640 * filters.len();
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
    /// match it, and the tree is the one that they alone make.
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
        let mut tree = FilterTree::default();
        let mut live: Vec<(String, usize)> = Vec::new();
        let (mut most, mut met) = (0, 0);
        for route in 0..2_000 {
            // Now more of them, now fewer.
            let more = route / 250 % 2 == 0;
            if live.is_empty() || (next(10) < 7) == more {
                let filter = path(&mut next, &levels, &ends);
                tree.edit(filter.as_bytes(), |routes| routes.push(route));
                live.push((filter, route));
            } else {
                let (filter, route) = live.remove(next(live.len()));
                tree.remove(&filter, route);
            }
            most = most.max(live.len());
            let mut made = FilterTree::default();
            for (filter, route) in &live {
                made.edit(filter.as_bytes(), |routes| routes.push(*route));
            }
            assert_eq!(tree.listed(), made.listed());
            for _ in 0..4 {
                let topic = path(&mut next, &names, &names);
                let expected: Vec<usize> = live
                    .iter()
                    .filter(|(filter, _)| matches(filter.as_bytes(), topic.as_bytes()))
                    .map(|&(_, route)| route)
                    .collect();
                met += expected.len();
                assert_eq!(tree.matching(&topic), expected, "{topic} of {live:?}");
            }
        }
        assert!(most > 90 && met > 25_000, "{most} filters, {met} matches");
        for (filter, route) in live {
            tree.remove(&filter, route);
        }
        assert_eq!(tree.listed(), FilterTree::default().listed());
    }

    /// Never fewer than match one topic together, and mostly no more: where some
    /// filters have a name and others a `+`, the most of each are counted,
    /// whether one topic has them all or not.
    #[test]
    fn the_most_beside_a_filter_is_never_too_few() {
        let mut seed = 0x1234_5679_u32;
        let mut next = move |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as usize % below
        };
        let levels = ["", "a", "a", "b", "+", "+"];
        let ends = ["", "a", "b", "+", "#", "#"];
        // Every topic of one to four levels of these names.
        let names = ["", "a", "b", "c"];
        let mut topics: Vec<String> = names.map(String::from).to_vec();
        for from in [0, 4, 20] {
            let longer = topics[from..].iter();
            let longer = longer.flat_map(|topic| names.map(|name| format!("{topic}/{name}")));
            let longer: Vec<String> = longer.collect();
            topics.extend(longer);
        }
        assert_eq!(topics.len(), 4 + 16 + 64 + 256);
        let short = |next: &mut dyn FnMut(usize) -> usize| {
            let mut path: Vec<&str> = (0..next(4)).map(|_| levels[next(levels.len())]).collect();
            path.push(ends[next(ends.len())]);
            path.join("/")
        };
        let (mut exact, mut met) = (0, 0);
        for _ in 0..400 {
            let mut filters: Vec<String> = (0..next(12)).map(|_| short(&mut next)).collect();
            filters.sort_unstable();
            filters.dedup();
            let tree = FilterTree::of(&filters);
            let filter = short(&mut next);
            let matching = |topic: &&String| matches(filter.as_bytes(), topic.as_bytes());
            let most = topics
                .iter()
                .filter(matching)
                .map(|topic| tree.matching(topic).len())
                .max()
                .unwrap_or(0);
            let said = tree.most_beside(filter.as_bytes());
            assert!(
                said >= most,
                "{said} for {most}: {filter} beside {filters:?}"
            );
            exact += usize::from(said == most);
            met += most;
        }
        assert!(exact > 350 && met > 400, "{exact} exact, {met} met");

        let of = |filters: &[&str]| {
            let filters: Vec<String> = filters.iter().copied().map(String::from).collect();
            FilterTree::of(&filters)
        };
        // Those that part are not added up, those of one topic are.
        let tree = of(&["a/+", "b/+", "c/#", "+/x", "#"]);
        for (filter, most) in [
            ("a/#", 3),
            ("a/x", 3),
            ("d/#", 2),
            ("c", 2),
            ("+/+/+/+", 2),
            ("#", 3),
            ("a/x/y", 1),
        ] {
            assert_eq!(tree.most_beside(filter.as_bytes()), most, "{filter}");
        }
        // No topic is that of both.
        assert_eq!(of(&["+/a", "b/c"]).most_beside(b"b/+"), 2);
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
                    let mut tree = FilterTree::of(&filters);
                    assert_eq!(tree.matching(&topic).len(), filters.len());
                    for (route, filter) in filters.iter().enumerate().rev() {
                        tree.remove(filter, route);
                    }
                    assert!(tree.root.plus.is_none());
                    drop(FilterTree::of(&filters));
                }
            });
        walked.unwrap().join().unwrap();
    }

    #[test]
    fn a_run_is_cut_between_levels() {
        for (run, left, shared) in [
            ("", "", ""),
            ("", "/a", ""),
            ("/a", "", ""),
            ("/a/b", "/a/b", "/a/b"),
            ("/a/b", "/a/b/c", "/a/b"),
            ("/a/b/c", "/a/b", "/a/b"),
            ("/a/bc", "/a/b", "/a"),
            ("/a/b", "/a/bc", "/a"),
            ("/a/bc/d", "/a/bd/d", "/a"),
            ("/", "/a", ""),
            ("//", "/", "/"),
            ("/+/a", "/+/b", "/+"),
        ] {
            let length = shared_levels(run.as_bytes(), left.as_bytes());
            assert_eq!(&run[..length], shared, "{run} and {left}");
        }
    }
}
