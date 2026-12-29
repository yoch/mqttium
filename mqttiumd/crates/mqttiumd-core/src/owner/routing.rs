//! Indexed per-destination routing projection, shared by durable and volatile
//! admission (ADR 0051).
use super::filter_tree::FilterTree;
use super::groups::Groups;
use super::*;
use crate::contract::subscription_id::GroupCopy;
use crate::contract::topic::{matched, shared};
use crate::filter_hash::FilterHash;
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use alloc::vec::Vec;

/// The receivers of one message unless the configuration says more. Every grant
/// covers the choice of as many (`max_selection_work`).
pub(super) const DEFAULT_TARGETS: usize = 1_024;
const INLINE_TARGETS: usize = 8;

/// The work a selection is charged (`Owner::selection_work`): per target,
/// more when wildcard filters may overlap on it; per wildcard filter, and per
/// member of a group; per session whose read right is asked; for the route table.
const TARGET_WORK: u64 = 8;
const WILDCARD_TARGET_WORK: u64 = 16;
const WILDCARD_WORK: u64 = 2;
const READ_CHECK_WORK: u64 = 4;
const TABLE_WORK: u64 = 16;
/// The most a selection is charged by an owner that holds `sessions` and
/// `routes` at most, for a message to `receivers` at most: every subscription
/// is a wildcard filter the access rules do not cover, and every session has
/// one.
pub(super) const fn max_selection_work(sessions: u32, routes: u32, receivers: u32) -> u64 {
    let targets = if receivers as usize > DEFAULT_TARGETS {
        receivers as u64
    } else {
        DEFAULT_TARGETS as u64
    };
    targets * WILDCARD_TARGET_WORK
        + routes as u64 * WILDCARD_WORK
        + sessions as u64 * READ_CHECK_WORK
        + TABLE_WORK
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Selected {
    pub(super) session: SessionId,
    pub(super) revision: Revision,
    /// Where its session was in the table when it was chosen: read it by
    /// [`Owner::chosen`].
    pub(super) row: usize,
    pub(super) qos: Qos,
    pub(super) rap: bool,
    /// None: the copy is for its own subscriptions, all together.
    pub(super) group: Option<GroupCopy>,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Refusal {
    Capacity,
    Revision,
}
#[derive(Debug)]
pub(super) struct Selection {
    inline: [Option<Selected>; INLINE_TARGETS],
    wide: Option<Vec<Selected>>,
    count: usize,
    /// The Subscription Identifiers that the receivers get for their own
    /// subscriptions: also of those that `retain` left out.
    identifiers: Option<ReceiverIds<SessionId>>,
    /// A copy was chosen for a group, even if `retain` left it out: the bytes of
    /// the longest identifier that such a one has.
    of_groups: Option<usize>,
}
impl Selection {
    pub(super) const fn empty() -> Self {
        Self {
            inline: [None; INLINE_TARGETS],
            wide: None,
            count: 0,
            identifiers: None,
            of_groups: None,
        }
    }
    pub(super) fn len(&self) -> usize {
        self.count
    }
    pub(super) fn identifiers(&self) -> Option<&ReceiverIds<SessionId>> {
        self.identifiers.as_ref()
    }
    /// The identifiers of the copies, by their places.
    pub(super) fn identifiers_by_place(&self) -> Result<Option<ReceiverIds<u32>>, Stop> {
        if self.identifiers.is_none() && self.of_groups.is_none() {
            return Ok(None);
        }
        receivers::by_place(self.iter(), self.identifiers())
    }
    /// Those of the copies that are the only one of their session here, by
    /// session.
    pub(super) fn identifiers_by_session(&self) -> Result<Option<ReceiverIds<SessionId>>, Stop> {
        if self.of_groups.is_none() {
            return Ok(self.identifiers.clone());
        }
        receivers::named(self.iter(), self.identifiers(), |place| {
            let only = self.get(place).filter(|_| !self.has_another(place));
            only.map(|to| to.session)
        })
    }
    fn get(&self, place: usize) -> Option<&Selected> {
        match &self.wide {
            Some(items) => items.get(place),
            None => self.inline.get(place)?.as_ref(),
        }
    }
    /// Whether the session of the copy at `place` has another one here: it is a
    /// member of a group, or of several, that chose it.
    pub(super) fn has_another(&self, place: usize) -> bool {
        self.of_groups.is_some() && {
            let session = |place| self.get(place).map(|to| to.session);
            let of = session(place);
            session(place + 1) == of || (place > 0 && session(place - 1) == of)
        }
    }
    /// The properties of the copies of a message that has those of `message`.
    pub(super) fn copies(&self, message: Option<Arc<PublishProperties>>) -> CopyProperties {
        CopyProperties {
            message,
            identifiers: self.identifiers.clone(),
            of_groups: self.of_groups.unwrap_or(0),
        }
    }
    pub(super) fn iter(&self) -> SelectionIter<'_> {
        match &self.wide {
            Some(items) => SelectionIter::Wide(items.iter()),
            None => SelectionIter::Inline(self.inline[..self.count].iter()),
        }
    }
    fn push(&mut self, item: Selected) {
        if let Some(items) = &mut self.wide {
            items.push(item);
            self.count = items.len();
        } else if self.count < INLINE_TARGETS {
            self.inline[self.count] = Some(item);
            self.count += 1;
        } else {
            let mut items = Vec::with_capacity(INLINE_TARGETS * 2);
            for existing in self.inline.into_iter().flatten() {
                items.push(existing);
            }
            items.push(item);
            self.count = items.len();
            self.wide = Some(items);
        }
    }
    /// How many copies above QoS 0 `session` gets. The first `own` receivers are by
    /// session.
    pub(super) fn copies_for(&self, session: SessionId, own: usize) -> u32 {
        let counts = |item: &Selected| item.session == session && item.qos != Qos::AtMostOnce;
        let (of_itself, of_groups) = match &self.wide {
            Some(items) => {
                let (own, others) = items.split_at(own);
                let at = own.binary_search_by_key(&session, |item| item.session);
                let others = others.iter().filter(|item| counts(item)).count();
                (at.is_ok_and(|at| counts(&own[at])), others)
            }
            None => {
                let (own, others) = self.inline.split_at(own);
                let others = others.iter().flatten().filter(|item| counts(item)).count();
                (own.iter().flatten().any(counts), others)
            }
        };
        u32::from(of_itself) + of_groups as u32
    }
    /// Adds the copy of a group. The receivers have no order then
    /// (`sort_copies`).
    pub(super) fn push_for_group(&mut self, item: Selected) {
        let bytes = item.group.map_or(0, GroupCopy::wire_len);
        self.of_groups = self.of_groups.max(Some(bytes));
        self.push(item);
    }
    /// Keeps the receivers `keep` accepts, in their order.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&Selected) -> bool) {
        if let Some(items) = &mut self.wide {
            items.retain(|item| keep(item));
            self.count = items.len();
            return;
        }
        let mut kept = 0;
        for i in 0..self.count {
            if let Some(item) = self.inline[i]
                && keep(&item)
            {
                self.inline[kept] = Some(item);
                kept += 1;
            }
        }
        for slot in &mut self.inline[kept..self.count] {
            *slot = None;
        }
        self.count = kept;
    }
    fn sort_canonical(&mut self) {
        if self.count <= 1 {
            return;
        }
        if let Some(items) = &mut self.wide {
            items.sort_unstable_by_key(|item| item.session);
        } else {
            self.inline[..self.count]
                .sort_unstable_by_key(|item| item.map(|target| target.session));
        }
    }
    /// By session, the copy for its own subscriptions before those for groups.
    pub(super) fn sort_copies(&mut self) {
        if self.of_groups.is_none() {
            return;
        }
        let key = |item: &Selected| (item.session, item.group);
        match &mut self.wide {
            Some(items) => items.sort_unstable_by_key(key),
            None => self.inline[..self.count].sort_unstable_by_key(|item| item.as_ref().map(key)),
        }
    }
}

#[derive(Clone)]
pub(super) enum SelectionIter<'a> {
    Inline(core::slice::Iter<'a, Option<Selected>>),
    Wide(core::slice::Iter<'a, Selected>),
}

impl<'a> Iterator for SelectionIter<'a> {
    type Item = &'a Selected;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline(iter) => loop {
                match iter.next()? {
                    Some(item) => return Some(item),
                    None => continue,
                }
            },
            Self::Wide(iter) => iter.next(),
        }
    }
}

/// What the exact filters of one hash lead to. The filter is compared in
/// full: one that shares the hash of another has its own routes.
#[derive(Debug)]
enum ExactBucket {
    Single(SharedBytes, Vec<usize>),
    Collision(Vec<(SharedBytes, Vec<usize>)>),
}

impl ExactBucket {
    fn get(&self, topic: &[u8]) -> Option<&[usize]> {
        match self {
            Self::Single(key, indices) => (key.as_slice() == topic).then_some(indices.as_slice()),
            Self::Collision(entries) => entries
                .iter()
                .find(|(key, _)| key.as_slice() == topic)
                .map(|(_, indices)| indices.as_slice()),
        }
    }

    /// What `topic` leads to, in an entry made where it is missing.
    fn bucket(&mut self, topic: &SharedBytes) -> &mut Vec<usize> {
        if let Self::Single(key, indices) = self
            && key != topic
        {
            let first = (key.clone(), core::mem::take(indices));
            *self = Self::Collision(alloc::vec![first]);
        }
        match self {
            Self::Single(_, indices) => indices,
            Self::Collision(entries) => {
                let at = entries
                    .iter()
                    .position(|(key, _)| key == topic)
                    .unwrap_or_else(|| {
                        entries.push((topic.clone(), Vec::new()));
                        entries.len() - 1
                    });
                &mut entries[at].1
            }
        }
    }

    /// Removes the topics without a route. Returns whether none is left.
    fn prune(&mut self) -> bool {
        match self {
            Self::Single(_, indices) => indices.is_empty(),
            Self::Collision(entries) => {
                entries.retain(|(_, indices)| !indices.is_empty());
                entries.is_empty()
            }
        }
    }
}

/// The access policy the selection reads: allow-all until the runtime
/// sets one (`Owner::set_access`). With it, whether it lets every client write every topic
/// (`AccessCheck::writes_everything`), read once from the immutable
/// snapshot by `Access::new`, through which every policy is installed.
pub(super) struct Access(crate::contract::access::SharedAccess, bool);

impl Access {
    fn new(policy: crate::contract::access::SharedAccess) -> Self {
        let writes_everything = policy.writes_everything();
        Self(policy, writes_everything)
    }
}

impl Default for Access {
    fn default() -> Self {
        Self::new(alloc::sync::Arc::new(crate::contract::access::AllowAll))
    }
}

impl core::fmt::Debug for Access {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("Access")
    }
}

/// The answers of the access policy during one selection. The right to read
/// a topic is the client's, whatever filter matched it: each session is asked
/// about once, for its first route that is not fully covered. The first
/// sessions are kept in place, the others in a map.
#[derive(Default)]
pub(super) struct ReadRights {
    first: [Option<(SessionId, bool)>; INLINE_TARGETS],
    others: FlatMap<SessionId, bool>,
}

impl ReadRights {
    pub(super) fn of(&mut self, session: SessionId, ask: impl FnOnce() -> bool) -> bool {
        for place in &mut self.first {
            match place {
                Some((asked, answer)) if *asked == session => return *answer,
                Some(_) => {}
                None => return place.insert((session, ask())).1,
            }
        }
        *self.others.get_or_insert_with(session, ask)
    }
}

/// Deterministic hash-indexed exact-map + tree of the wildcard filters, each
/// with a list of numbers: its routes or its groups, by their places.
#[derive(Debug)]
pub(super) struct FilterIndex {
    /// Under the hash of their filter by `key`; only looked up, never
    /// walked, so that nothing depends on the key.
    exact: SegmentedMap<FilterHash, ExactBucket>,
    key: FilterKey,
    wildcard: FilterTree,
}

impl FilterIndex {
    pub(super) fn new(key: FilterKey, limit: usize) -> Self {
        Self {
            exact: SegmentedMap::with_limit(limit),
            key,
            wildcard: FilterTree::default(),
        }
    }

    /// Lets `edit` change the list of `filter`, empty if the index does not
    /// hold it. The index then holds it if its list is not.
    pub(super) fn edit<R>(
        &mut self,
        filter: &SharedBytes,
        edit: impl FnOnce(&mut Vec<usize>) -> R,
    ) -> R {
        let bytes = filter.as_slice();
        if has_wildcard(bytes) {
            return self.wildcard.edit(bytes, edit);
        }
        let hash = self.key.hash(bytes);
        let entry = self.exact.get_or_insert_with(hash, || {
            ExactBucket::Single(filter.clone(), Vec::with_capacity(1))
        });
        let list = entry.bucket(filter);
        let result = edit(list);
        if list.is_empty() && entry.prune() {
            self.exact.remove(&hash);
        }
        result
    }

    /// Calls `f` with the list of each filter that matches `topic`.
    pub(super) fn visit<'a, F>(&'a self, topic: &[u8], f: &mut F)
    where
        F: FnMut(&'a [usize]),
    {
        if let Some(exact) = self
            .exact
            .get(&self.key.hash(topic))
            .and_then(|bucket| bucket.get(topic))
        {
            f(exact);
        }
        if self.wildcard.is_empty() {
            return;
        }
        let mut stack_levels: [&[u8]; 32] = [&[]; 32];
        let mut level_count = 0usize;
        let mut overflow_levels: Option<Vec<&[u8]>> = None;
        for seg in topic.split(|&b| b == b'/') {
            if let Some(v) = &mut overflow_levels {
                v.push(seg);
            } else if level_count < stack_levels.len() {
                stack_levels[level_count] = seg;
                level_count += 1;
            } else {
                let mut v = Vec::with_capacity(64);
                v.extend_from_slice(&stack_levels);
                v.push(seg);
                overflow_levels = Some(v);
            }
        }
        let levels = match &overflow_levels {
            Some(v) => v.as_slice(),
            None => &stack_levels[..level_count],
        };
        self.wildcard.visit(levels, f);
    }
}

/// The routes of `Owner::routes`, by their places there: those of shared
/// subscriptions in their groups, the others under their filters.
#[derive(Debug)]
pub(super) struct RouteIndex {
    filters: FilterIndex,
    pub(super) groups: Groups,
    /// How many routes have a filter with a wildcard, and how many are in a
    /// group: none is both.
    wildcard_count: usize,
    /// The routes to the topics of the broker (`broker_topics::reads`).
    broker_count: usize,
    grouped_count: usize,
    /// Where each route of the table stands among the routes of its filter, or
    /// of its group: a removal finds its own entry, however many share it.
    places: Vec<usize>,
    /// The policy every selection asks for the sessions of the routes that
    /// are not fully covered, and how many indexed routes are not.
    access: Access,
    uncovered: usize,
    /// How many times the policy was replaced: a live message that waits
    /// keeps the one its receivers were chosen under
    /// (`LiveMessage::access_revision`).
    access_revision: u64,
    /// `message_size_limit`: the largest payload a PUBLISH may carry; a
    /// larger one is refused before admission (`Owner::publish_refusal`).
    payload_limit: Option<u32>,
}

/// Whether a filter has a wildcard: it is indexed by its levels.
pub(super) fn has_wildcard(filter: &[u8]) -> bool {
    filter.contains(&b'+') || filter.contains(&b'#')
}

impl RouteIndex {
    pub(super) fn new(key: FilterKey, max_routes: usize) -> Self {
        Self {
            filters: FilterIndex::new(key, max_routes),
            groups: Groups::new(key, max_routes),
            wildcard_count: 0,
            broker_count: 0,
            grouped_count: 0,
            places: Vec::new(),
            access: Access::default(),
            uncovered: 0,
            access_revision: 0,
            payload_limit: None,
        }
    }

    pub(super) fn uncovered(&self) -> usize {
        self.uncovered
    }

    pub(super) fn has_wildcards(&self) -> bool {
        self.wildcard_count > 0
    }

    /// Whether the client of `session` may read `topic`.
    pub(super) fn can_read(&self, session: &Session, topic: &[u8]) -> bool {
        self.access.0.can_read(
            session.owner.as_ref().map(SharedBytes::as_slice),
            session.client_id.as_slice(),
            topic,
        )
    }

    pub(super) fn broker_count(&self) -> usize {
        self.broker_count
    }

    /// Lets `edit` change the routes of `filter`, or those of the group that it
    /// names, none if the index does not hold it. The index then holds it if it
    /// has a route.
    fn edit<R>(&mut self, filter: &SharedBytes, edit: impl FnOnce(&mut Vec<usize>) -> R) -> R {
        if shared(filter.as_slice()).is_some() {
            self.groups.edit(filter, edit)
        } else {
            self.filters.edit(filter, edit)
        }
    }

    /// The counts of the routes like those of `filter`.
    fn counts_of(&mut self, filter: &SharedBytes) -> impl Iterator<Item = &mut usize> {
        let broker = super::broker_topics::reads(filter).then_some(&mut self.broker_count);
        let filter = filter.as_slice();
        let of_kind = if shared(filter).is_some() {
            Some(&mut self.grouped_count)
        } else {
            has_wildcard(filter).then_some(&mut self.wildcard_count)
        };
        broker.into_iter().chain(of_kind)
    }

    /// Adds the route the table just took at its end. Another route of its
    /// filter, if there is one.
    fn push(&mut self, route: &Route) -> Option<usize> {
        self.uncovered += usize::from(!route.fully_covered);
        for count in self.counts_of(&route.topic) {
            *count += 1;
        }
        let index = self.places.len();
        let (place, other) = self.edit(&route.topic, |bucket| {
            let other = bucket.first().copied();
            bucket.push(index);
            (bucket.len() - 1, other)
        });
        self.places.push(place);
        other
    }

    /// Removes the route at `index` of `routes`, where the last one is
    /// about to take its place.
    fn swap_remove(&mut self, routes: &[Route], index: usize) {
        let filter = &routes[index].topic;
        self.uncovered -= usize::from(!routes[index].fully_covered);
        for count in self.counts_of(filter) {
            *count -= 1;
        }
        let place = self.places[index];
        let moved = self.edit(filter, |bucket| {
            bucket.swap_remove(place);
            // The room of a crowd that left is given back.
            if bucket.len() < bucket.capacity() / 4 {
                bucket.shrink_to(2 * bucket.len());
            }
            bucket.get(place).copied()
        });
        if let Some(moved) = moved {
            self.places[moved] = place;
        }
        self.places.swap_remove(index);
        if let Some(&place) = self.places.get(index) {
            let last = &routes[routes.len() - 1].topic;
            self.edit(last, |bucket| bucket[place] = index);
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "shared indexed selector accepts read-only owner tables without cloning"
    )]
    #[cfg(test)]
    pub(super) fn select_client(
        &self,
        routes: &[Route],
        sessions: &[Session],
        session_by_id: &SegmentedMap<SessionId, usize>,
        source: Option<&[u8]>,
        topic: &[u8],
        qos: Qos,
        maximum: u32,
    ) -> Result<Selection, Refusal> {
        let mut selected = Selection::empty();
        self.select_client_into(
            routes,
            sessions,
            session_by_id,
            source,
            topic,
            qos,
            maximum,
            &mut ReadRights::default(),
            &mut selected,
        )
        .map(|()| selected)
    }

    /// The sessions whose own subscriptions match `topic`, into the empty
    /// `selected` of the caller, where the selection is built: it is not moved
    /// out of a return value.
    #[expect(
        clippy::too_many_arguments,
        reason = "shared indexed selector accepts read-only owner tables without cloning"
    )]
    pub(super) fn select_client_into(
        &self,
        routes: &[Route],
        sessions: &[Session],
        session_by_id: &SegmentedMap<SessionId, usize>,
        source: Option<&[u8]>,
        topic: &[u8],
        qos: Qos,
        maximum: u32,
        read_rights: &mut ReadRights,
        selected: &mut Selection,
    ) -> Result<(), Refusal> {
        let limit = usize::try_from(maximum).unwrap_or(usize::MAX);
        let mut wide_positions: Option<BTreeMap<SessionId, usize>> = None;
        let mut identifiers = Vec::new();
        let mut refusal: Option<Refusal> = None;

        let mut apply_bucket = |indices: &[usize]| {
            if refusal.is_some() {
                return;
            }
            for &route_idx in indices {
                let Some(route) = routes.get(route_idx) else {
                    refusal = Some(Refusal::Revision);
                    return;
                };
                let Some((row, target_session)) = session_by_id
                    .get(&route.target)
                    .and_then(|&row| Some((row, sessions.get(row)?)))
                    .filter(|(_, s)| s.id == route.target && s.revision == route.target_revision)
                else {
                    refusal = Some(Refusal::Revision);
                    return;
                };
                if route.options.no_local() && source == Some(target_session.client_id.as_slice()) {
                    continue;
                }
                // The read right, against the target's current rights; a
                // fully covered route (every route under allow-all) pays
                // this one branch.
                if !route.fully_covered
                    && !read_rights.of(route.target, || self.can_read(target_session, topic))
                {
                    continue;
                }
                if let Some(id) = route.identifier {
                    identifiers.push((route.target, id));
                }
                let effective = route.max_qos.min(qos);
                let existing = if let Some(positions) = &wide_positions {
                    positions.get(&route.target).copied()
                } else {
                    selected.inline[..selected.count]
                        .iter()
                        .position(|item| item.is_some_and(|h| h.session == route.target))
                };
                if let Some(pos) = existing {
                    let held = match &mut selected.wide {
                        Some(items) => &mut items[pos],
                        None => selected.inline[pos].as_mut().expect("present"),
                    };
                    if held.revision != route.target_revision {
                        refusal = Some(Refusal::Revision);
                        return;
                    }
                    held.qos = held.qos.max(effective);
                    held.rap |= route.options.retain_as_published();
                } else {
                    if selected.count == limit {
                        refusal = Some(Refusal::Capacity);
                        return;
                    }
                    let pos = selected.count;
                    if pos == INLINE_TARGETS && wide_positions.is_none() {
                        let mut map = BTreeMap::new();
                        for (i, item) in selected.inline.iter().enumerate() {
                            if let Some(entry) = item {
                                map.insert(entry.session, i);
                            }
                        }
                        wide_positions = Some(map);
                    }
                    selected.push(Selected {
                        session: route.target,
                        revision: route.target_revision,
                        row,
                        qos: effective,
                        rap: route.options.retain_as_published(),
                        group: None,
                    });
                    if let Some(map) = &mut wide_positions {
                        map.insert(route.target, pos);
                    }
                }
            }
        };

        self.filters.visit(topic, &mut apply_bucket);
        if let Some(err) = refusal {
            return Err(err);
        }
        // No session has more than a copy takes (`identified`).
        selected.identifiers = ReceiverIds::new(identifiers).map_err(|_| Refusal::Revision)?;
        selected.sort_canonical();
        Ok(())
    }
}

#[cfg(test)]
mod reference {
    use super::*;

    /// Linear reference selector kept for tests and differential verification.
    pub(super) fn select(
        routes: &[Route],
        sessions: &[Session],
        source: SessionId,
        topic: &[u8],
        qos: Qos,
        maximum: u32,
    ) -> Result<Selection, Refusal> {
        let source = sessions
            .iter()
            .find(|session| session.id == source)
            .map(|session| session.client_id.as_slice());
        select_client(routes, sessions, source, topic, qos, maximum)
    }

    /// Linear reference selector kept for tests and differential verification.
    pub(super) fn select_client(
        routes: &[Route],
        sessions: &[Session],
        source: Option<&[u8]>,
        topic: &[u8],
        qos: Qos,
        maximum: u32,
    ) -> Result<Selection, Refusal> {
        let mut selected = Selection::empty();
        let mut wide_positions: Option<BTreeMap<SessionId, usize>> = None;
        let mut identifiers = Vec::new();
        let limit = usize::try_from(maximum).unwrap_or(usize::MAX);
        for route in routes {
            if !crate::contract::topic::matches(route.topic.as_slice(), topic) {
                continue;
            }
            let Some(row) = sessions
                .iter()
                .position(|s| s.id == route.target && s.revision == route.target_revision)
            else {
                return Err(Refusal::Revision);
            };
            let target_session = &sessions[row];
            if route.options.no_local() && source == Some(target_session.client_id.as_slice()) {
                continue;
            }
            if let Some(id) = route.identifier {
                identifiers.push((route.target, id));
            }
            let effective = route.max_qos.min(qos);
            let existing = if let Some(positions) = &wide_positions {
                positions.get(&route.target).copied()
            } else {
                selected.inline[..selected.count]
                    .iter()
                    .position(|item| item.is_some_and(|h| h.session == route.target))
            };
            if let Some(pos) = existing {
                let held = match &mut selected.wide {
                    Some(items) => &mut items[pos],
                    None => selected.inline[pos].as_mut().expect("present"),
                };
                if held.revision != route.target_revision {
                    return Err(Refusal::Revision);
                }
                held.qos = held.qos.max(effective);
                held.rap |= route.options.retain_as_published();
            } else {
                if selected.count == limit {
                    return Err(Refusal::Capacity);
                }
                let pos = selected.count;
                if pos == INLINE_TARGETS && wide_positions.is_none() {
                    let mut map = BTreeMap::new();
                    for (i, item) in selected.inline.iter().enumerate() {
                        if let Some(entry) = item {
                            map.insert(entry.session, i);
                        }
                    }
                    wide_positions = Some(map);
                }
                selected.push(Selected {
                    session: route.target,
                    revision: route.target_revision,
                    row,
                    qos: effective,
                    rap: route.options.retain_as_published(),
                    group: None,
                });
                if let Some(map) = &mut wide_positions {
                    map.insert(route.target, pos);
                }
            }
        }
        selected.identifiers = ReceiverIds::new(identifiers).map_err(|_| Refusal::Revision)?;
        selected.sort_canonical();
        Ok(selected)
    }
}

/// Why a PUBLISH is refused before any admission: answered, routed to
/// nobody, its connection kept.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PublishRefusal {
    /// Its client may not write on its topic (MQTT 5 reason code 0x87).
    NotAuthorized,
    /// Its payload exceeds `message_size_limit` (MQTT 5 reason code 0x97:
    /// Mosquitto answers 0x95, which MQTT 5 does not list for a PUBACK or
    /// a PUBREC).
    OverSizeLimit,
}

/// A PUBLISH refused before any admission, for whoever tells of it.
#[derive(Clone, Debug)]
pub struct RefusedPublish {
    pub connection: ConnectionGeneration,
    pub qos: Qos,
    pub topic: SharedBytes,
    pub payload_bytes: usize,
    pub refusal: PublishRefusal,
}

impl PublishRefusal {
    const fn puback(self) -> PubackReason {
        match self {
            Self::NotAuthorized => PubackReason::NotAuthorized,
            Self::OverSizeLimit => PubackReason::OverSizeLimit,
        }
    }

    const fn pubrec(self) -> AckReason {
        match self {
            Self::NotAuthorized => AckReason::NotAuthorized,
            Self::OverSizeLimit => AckReason::OverSizeLimit,
        }
    }
}

/// Whether a client may never publish on `topic`, whatever the policy and
/// with or without access rules: a topic starting with `$SYS` (the bridge
/// state topics `$SYS/broker/connection/+/state` excepted, which the policy
/// then decides) or with `$share`.
#[must_use]
pub fn reserved_for_broker(topic: &[u8]) -> bool {
    if topic.starts_with(b"$SYS") {
        return !crate::contract::topic::matches(b"$SYS/broker/connection/+/state", topic);
    }
    topic.starts_with(b"$share")
}

impl Owner {
    /// Where the session of `target` is in the table, and its row. It is where it
    /// was when `target` was chosen, unless a session left the table since.
    pub(super) fn chosen(&self, target: &Selected) -> Option<(usize, &Session)> {
        let rows = self.sessions.as_slice();
        let held = |row: usize| Some((row, rows.get(row)?));
        held(target.row)
            .filter(|(_, session)| session.id == target.session)
            .or_else(|| held(*self.session_by_id.get(&target.session)?))
    }

    /// Sets `message_size_limit`: a PUBLISH whose payload exceeds it is
    /// answered (0x97 in MQTT 5, plainly in 3.1.1), not admitted, and its
    /// connection stays.
    pub fn set_message_size_limit(&mut self, limit: Option<u32>) {
        self.route_index.payload_limit = limit;
    }

    /// The refusal of a PUBLISH of `session` on `topic`, decided against the
    /// client's current rights when the PUBLISH arrives. The one decision
    /// point of a refusal before admission.
    pub(super) fn publish_refusal(
        &self,
        session: &Session,
        topic: &[u8],
        payload_len: usize,
    ) -> Option<PublishRefusal> {
        // No size limit and every write allowed: only a topic reserved for
        // the broker (`reserved_for_broker`, which starts with `$`) can be
        // refused.
        if self.route_index.payload_limit.is_none()
            && self.route_index.access.1
            && topic.first() != Some(&b'$')
        {
            return None;
        }
        // The size first, as Mosquitto checks it before the access rules.
        if self
            .route_index
            .payload_limit
            .is_some_and(|limit| u32::try_from(payload_len).map_or(true, |len| len > limit))
        {
            return Some(PublishRefusal::OverSizeLimit);
        }
        let allowed = self.may_write(
            session.owner.as_ref().map(SharedBytes::as_slice),
            session.client_id.as_slice(),
            topic,
        );
        (!allowed).then_some(PublishRefusal::NotAuthorized)
    }

    /// Whether `principal` (with ClientID `client`) may publish on `topic`
    /// now: never on a topic reserved for the broker, otherwise as the
    /// policy in force says. A PUBLISH and a Will at its firing both ask.
    /// Whether `principal` is still admitted on some listener under the
    /// policy in force (`AccessCheck::admits`).
    pub(super) fn admits(&self, principal: Option<&[u8]>) -> bool {
        self.route_index.access.0.admits(principal)
    }

    pub(super) fn may_write(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        !reserved_for_broker(topic)
            && self
                .route_index
                .access
                .0
                .can_write(principal, client, topic)
    }

    /// Answers a refused PUBLISH: nothing is admitted, stored or routed and
    /// the connection stays. QoS 0 is answered by nothing; QoS 1 by a
    /// PUBACK, QoS 2 by a PUBREC carrying `reason`, which ends the
    /// exchange. The answer leaves after the answers of the publications
    /// the connection sent before it: until then the PUBLISH waits,
    /// unconsumed, and any applied step tries it again.
    pub(super) fn plan_refused_publish(
        &self,
        session: usize,
        publish_origin: (ConnectionGeneration, u64),
        packet: &InboundPacket,
        reason: PublishRefusal,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        let InboundPacket::Publish {
            qos,
            packet_id,
            topic,
            payload,
            ..
        } = packet
        else {
            return Err(IMPOSSIBLE);
        };
        let (generation, order) = publish_origin;
        let refused = Change::Refused(RefusedPublish {
            connection: generation,
            qos: *qos,
            topic: topic.clone(),
            payload_bytes: payload.len(),
            refusal: reason,
        });
        let Some(packet_id) = *packet_id else {
            return Ok(refused);
        };
        let id = self.sessions.as_slice()[session].id;
        if self.answer_owed_before(id, order) {
            return Err(Stop::Need(CapacityNeed {
                resource: Resource::ResultSlots,
                amount: 1,
                wake: WakeCondition::ResultDelivered,
            }));
        }
        let frame = if *qos == Qos::AtLeastOnce {
            OutboundFrame::Puback {
                packet_id,
                reason: reason.puback(),
            }
        } else {
            OutboundFrame::Pubrec {
                packet_id,
                reason: reason.pubrec(),
            }
        };
        let connection = ConnectionKey {
            session: id,
            generation,
        };
        draft.publish_frame(connection, frame, Some(order))?;
        Ok(refused)
    }

    /// Whether a publication `session` sent on its connection before
    /// `order` has no answer yet (its admission pending or its answer
    /// held): an answer made now would overtake it. Unlike
    /// [`Owner::preceded`], the asker holds no exchange of its own.
    pub(super) fn answer_owed_before(&self, session: SessionId, order: u64) -> bool {
        if self.unanswered_slots == 0 {
            return false;
        }
        let (Some(indices), Some(generation)) = (
            self.slots_by_session.get(&session),
            self.connection_of(session),
        ) else {
            return false;
        };
        indices.iter().any(|index| {
            let slot = &self.slots[index];
            matches!(
                slot.state,
                SlotState::AdmissionPending(..) | SlotState::AnswerHeld { .. }
            ) && slot
                .place_origin
                .is_some_and(|(origin, earlier)| origin == generation && earlier < order)
        })
    }

    /// Installs the access policy: the coordinator calls it at start-up and
    /// at each swap of the policy. Every route's coverage is computed again
    /// under it before the next selection.
    pub fn set_access(&mut self, policy: crate::contract::access::SharedAccess) {
        self.route_index.access = Access::new(policy);
        self.route_index.access_revision += 1;
        self.recompute_coverage();
        self.judge_lines();
    }

    /// The revision of the policy in force.
    #[must_use]
    pub fn access_revision(&self) -> u64 {
        self.route_index.access_revision
    }

    /// Whether `session` is held and may read `topic` under the policy in
    /// force.
    #[must_use]
    pub fn may_read(&self, session: SessionId, topic: &[u8]) -> bool {
        self.session_by_id
            .get(&session)
            .and_then(|&index| self.sessions.as_slice().get(index))
            .is_some_and(|session| self.route_index.can_read(session, topic))
    }

    /// How `session` subscribes to `topic` now, but for a group: `None`, no filter
    /// it holds matches it; otherwise whether one of them asks for RETAIN as
    /// published. No topic begins as a shared filter does (`reserved_for_broker`).
    /// `ids` gets the identifiers of those that match.
    pub(super) fn subscribed(
        &self,
        session: SessionId,
        topic: &[u8],
        ids: &mut Vec<(SessionId, SubscriptionId)>,
    ) -> Option<bool> {
        let least = (session, SharedBytes::copy_from(&[], 0).expect("empty"));
        self.route_by_key
            .range(&least..)
            .take_while(|((target, _), _)| *target == session)
            .filter(|((_, filter), _)| crate::contract::topic::matches(filter.as_slice(), topic))
            .map(|(_, &index)| {
                let route = &self.routes.as_slice()[index];
                ids.extend(route.identifier.map(|id| (session, id)));
                route.options.retain_as_published()
            })
            .reduce(|one, other| one || other)
    }

    /// Adds a route its target does not hold yet.
    pub(super) fn push_route(&mut self, mut route: Route) -> Result<(), CoreFault> {
        route.fully_covered = self.route_covered(&route);
        let index = self.routes.len();
        self.routes
            .try_push(route)
            .map_err(|_| CoreFault::StalePlan)?;
        let other = self.route_index.push(&self.routes.as_slice()[index]);
        let routes = self.routes.as_mut_slice();
        if let Some(other) = other {
            // One text for all the routes of a filter.
            routes[index].topic = routes[other].topic.clone();
        }
        let key = (routes[index].target, routes[index].topic.clone());
        self.route_by_key.insert(key, index);
        self.identified_route(index, false);
        Ok(())
    }

    /// Sets the route at `index` to `route`, of the same target and filter:
    /// the indexes name it already.
    pub(super) fn replace_route(&mut self, index: usize, route: Route) {
        let fully_covered = self.route_covered(&route);
        let identified = self.is_identified(index);
        let held = &mut self.routes.as_mut_slice()[index];
        self.route_index.uncovered += usize::from(held.fully_covered);
        self.route_index.uncovered -= usize::from(fully_covered);
        *held = Route {
            // The allocation the indexes share.
            topic: held.topic.clone(),
            fully_covered,
            ..route
        };
        self.identified_route(index, identified);
    }

    /// Removes the route at `index`. The last one takes its place: nothing
    /// reads an order in the table, a selection sorts its receivers.
    pub(super) fn remove_route(&mut self, index: usize) {
        self.work.note(crate::work::Work::RouteInspected, 1);
        if self.is_identified(index) {
            let route = &self.routes.as_slice()[index];
            self.identified.left(route.target, &route.topic);
        }
        self.route_index.swap_remove(self.routes.as_slice(), index);
        let last = self.routes.len() - 1;
        self.routes.as_mut_slice().swap(index, last);
        if let Some(removed) = self.routes.pop() {
            self.route_by_key.remove(&(removed.target, removed.topic));
        }
        if let Some(moved) = self.routes.as_slice().get(index) {
            self.work.note(crate::work::Work::RouteMoved, 1);
            self.route_by_key
                .insert((moved.target, moved.topic.clone()), index);
        }
    }

    /// The first route of `session`: they follow one another in
    /// `route_by_key`.
    pub(super) fn route_of(&self, session: SessionId) -> Option<usize> {
        let least = (session, SharedBytes::copy_from(&[], 0).expect("empty"));
        (self.route_by_key.range(&least..).next())
            .filter(|((target, _), _)| *target == session)
            .map(|(_, &index)| index)
    }

    /// Removes the routes of `session`.
    pub(super) fn remove_routes_of(&mut self, session: SessionId) {
        while let Some(index) = self.route_of(session) {
            self.remove_route(index);
        }
    }

    /// Whether the route's target may read every topic its filter matches
    /// under the policy in force. A route whose target is not (yet) known
    /// is not covered: it is checked per message until recomputed.
    pub(super) fn route_covered(&self, route: &Route) -> bool {
        self.session_by_id
            .get(&route.target)
            .and_then(|&index| self.sessions.as_slice().get(index))
            .filter(|session| session.revision == route.target_revision)
            .is_some_and(|session| {
                self.route_index.access.0.covers(
                    session.owner.as_ref().map(SharedBytes::as_slice),
                    session.client_id.as_slice(),
                    matched(route.topic.as_slice()),
                )
            })
    }

    /// Computes `fully_covered` of every route again: at the end of
    /// recovery (routes are recovered before their sessions) and at a swap.
    pub(super) fn recompute_coverage(&mut self) {
        let mut uncovered = 0;
        for index in 0..self.routes.len() {
            let covered = self.route_covered(&self.routes.as_slice()[index]);
            self.routes.as_mut_slice()[index].fully_covered = covered;
            uncovered += usize::from(!covered);
        }
        self.route_index.uncovered = uncovered;
    }

    pub(super) fn routing_work_bound(&self, input: &Input) -> u64 {
        if !matches!(
            input,
            Input::Packet {
                packet: InboundPacket::Publish { .. },
                ..
            }
        ) {
            return 0;
        }
        // Historical S0 exact/default fixtures retain their one-transition
        // work abstraction. Product registration or hierarchical options opt
        // into the additional bounded selection work, as for pub/sub work.
        if !self.lifecycle_enabled
            && self.pubsub.connections.is_empty()
            && !self.route_index.has_wildcards()
            && self.route_index.groups.is_empty()
            && self.route_index.uncovered() == 0
            && self
                .routes
                .as_slice()
                .iter()
                .all(|route| route.options == crate::contract::pubsub::SubscriptionOptions::DEFAULT)
        {
            return 0;
        }
        self.selection_work()
    }

    /// The most work one selection of receivers does now, for a PUBLISH as
    /// for a Will: both are charged it.
    pub(super) fn selection_work(&self) -> u64 {
        // Indexed exact lookup plus bounded wildcard trie walk (which may visit
        // up to `wildcard_count` overlapping filters that deduplicate onto a
        // single subscriber), one pass over each group at most, per-target
        // O(log S) session verification, and O(T log T) canonical sort (ADR 0051).
        let targets = self
            .limits
            .map_or(0, |limits| u64::from(limits.max_targets))
            .min(capacity_of(self.routes.capacity()));
        let index = &self.route_index;
        let visited = index.wildcard_count + index.grouped_count;
        let wildcard_work = capacity_of(visited).saturating_mul(WILDCARD_WORK);
        let per_target = if self.route_index.has_wildcards() {
            WILDCARD_TARGET_WORK
        } else {
            TARGET_WORK
        };
        // One read check per session with a matched route that is not fully
        // covered (`ReadRights`), those it refuses included: they are no
        // targets.
        let read_checks = capacity_of(self.route_index.uncovered())
            .min(capacity_of(self.sessions.len()))
            .saturating_mul(READ_CHECK_WORK);
        targets
            .saturating_mul(per_target)
            .saturating_add(wildcard_work)
            .saturating_add(read_checks)
            .saturating_add(capacity_of(self.routes.capacity()).min(TABLE_WORK))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Default for RouteIndex {
        fn default() -> Self {
            Self::new(FilterKey::new([7; 16]), 0)
        }
    }

    impl RouteIndex {
        /// Indexes the whole table `routes`.
        pub(in crate::owner) fn rebuild(&mut self, routes: &[Route]) {
            for route in routes {
                self.push(route);
            }
        }

        /// [`Self::select_client`] for the session `source`.
        #[expect(
            clippy::too_many_arguments,
            reason = "shared indexed selector accepts read-only owner tables without cloning"
        )]
        pub(in crate::owner) fn select(
            &self,
            routes: &[Route],
            sessions: &[Session],
            session_by_id: &SegmentedMap<SessionId, usize>,
            source: SessionId,
            topic: &[u8],
            qos: Qos,
            maximum: u32,
        ) -> Result<Selection, Refusal> {
            let client = session_by_id
                .get(&source)
                .and_then(|&idx| sessions.get(idx))
                .map(|session| session.client_id.as_slice());
            self.select_client(routes, sessions, session_by_id, client, topic, qos, maximum)
        }

        /// An index of no route under the same access policy.
        pub(in crate::owner) fn empty(&self) -> Self {
            Self {
                access: Access::new(self.access.0.clone()),
                ..Self::new(self.filters.key, 0)
            }
        }

        /// Everything indexed: the routes of each filter, of each node of the
        /// tree and of each group, in the order of the table, and the counts.
        /// Each route stands where `places` says, and each group where its
        /// filter does.
        pub(in crate::owner) fn listed(&self) -> (BTreeMap<Vec<u8>, Vec<usize>>, [usize; 5]) {
            let mut all = self.filters.listed();
            all.extend(self.groups.listed());
            for (filter, routes) in &mut all {
                for (place, &route) in routes.iter().enumerate() {
                    assert_eq!(self.places[route], place, "{filter:?}");
                }
                routes.sort_unstable();
            }
            let counts = [
                self.wildcard_count,
                self.broker_count,
                self.grouped_count,
                self.uncovered,
                self.places.len(),
            ];
            (all.into_iter().collect(), counts)
        }
    }

    impl FilterIndex {
        /// The list of each filter and of each node of the tree.
        pub(in crate::owner) fn listed(&self) -> Vec<(Vec<u8>, Vec<usize>)> {
            let mut all = Vec::new();
            for (filter, list) in self.wildcard.listed() {
                all.push(([b"tree:", &filter[..]].concat(), list));
            }
            for (_, bucket) in self.exact.iter() {
                let entries = match bucket {
                    ExactBucket::Single(topic, list) => alloc::vec![(topic, list)],
                    ExactBucket::Collision(entries) => {
                        entries.iter().map(|(t, r)| (t, r)).collect()
                    }
                };
                for (topic, list) in entries {
                    all.push(([b"exact:", topic.as_slice()].concat(), list.clone()));
                }
            }
            all
        }
    }

    #[test]
    fn a_client_never_publishes_on_broker_topics() {
        for topic in [
            "$SYS/x",
            "$SYS",
            "$SYSTEM/x",
            "$SYS/broker/version",
            "$share/g/t",
            "$sharex",
        ] {
            assert!(reserved_for_broker(topic.as_bytes()), "{topic}");
        }
        for topic in [
            "$SYS/broker/connection/b1/state",
            "$SY",
            "a/$SYS",
            "$x/y",
            "share/x",
        ] {
            assert!(!reserved_for_broker(topic.as_bytes()), "{topic}");
        }
    }
    use crate::contract::effects::SubmitResult;
    use crate::contract::pubsub::SubscriptionOptions;
    use alloc::vec;

    /// The routes of a filter share one text, that of the first of them, which
    /// goes with the last, whatever the order, live and after a start.
    #[test]
    fn a_filter_has_one_text_that_goes_with_its_last_route() {
        const ORDERS: [[u64; 3]; 6] = [
            [1, 2, 3],
            [1, 3, 2],
            [2, 1, 3],
            [2, 3, 1],
            [3, 1, 2],
            [3, 2, 1],
        ];
        // The exact index holds the filters without a wildcard once more.
        for (filter, index) in [
            (&b"site/device/+/state"[..], 0),
            (b"site/device/1/state", 1),
        ] {
            for (order, start) in ORDERS.into_iter().flat_map(|o| [(o, false), (o, true)]) {
                let of = |session| route(filter, session, Qos::AtLeastOnce, false);
                let given = [of(1), of(2), of(3)];
                let mut owner = bounded_owner(if start { &given } else { &[] }, 3);
                if !start {
                    for route in &given {
                        owner.push_route(route.clone()).unwrap();
                    }
                }
                drop(given);
                let text = owner.routes.as_slice()[0].topic.clone();
                for (left, session) in [3, 2, 1].into_iter().zip(order) {
                    // Each route has a row and a key.
                    assert_eq!(text.holders(), 1 + 2 * left + index, "{order:?}");
                    owner.remove_routes_of(SessionId::new(session));
                }
                assert_eq!(text.holders(), 1, "{order:?}");
            }
        }
    }

    /// Two topics of one hash share an entry of the map, and each leaves it
    /// with its last route.
    #[test]
    fn topics_of_one_hash_leave_the_index_one_by_one() {
        let (one, two) = (bytes(b"one"), bytes(b"two"));
        let mut entry = ExactBucket::Single(one.clone(), vec![4]);
        entry.bucket(&two).push(7);
        assert_eq!(
            (entry.get(b"one"), entry.get(b"two")),
            (Some(&[4][..]), Some(&[7][..]))
        );
        entry.bucket(&one).clear();
        assert!(!entry.prune());
        assert_eq!(
            (entry.get(b"one"), entry.get(b"two")),
            (None, Some(&[7][..]))
        );
        entry.bucket(&two).clear();
        assert!(entry.prune());
    }

    /// The FNV-1a hash of `bytes`, which anyone can compute.
    fn public_hash(bytes: &[u8]) -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        })
    }

    fn numbered(prefix: &str, n: u32) -> SharedBytes {
        use core::fmt::Write;
        let mut name = alloc::string::String::new();
        write!(name, "{prefix}{n}").expect("written");
        bytes(name.as_bytes())
    }

    /// The routes of 512 filters picked to land, under `hash`, in the first
    /// place of a table of 1,024, hence of a smaller one too.
    fn picked(hash: impl Fn(&[u8]) -> u64) -> Vec<Route> {
        (0..)
            .map(|n| numbered("p/", n))
            .filter(|filter| hash(filter.as_slice()).is_multiple_of(1_024))
            .take(512)
            .map(|filter| route(filter.as_slice(), 1, Qos::AtMostOnce, false))
            .collect()
    }

    /// With 32, 128 and 512 of `routes` indexed under `key`: the mean of the
    /// places visited for a topic without a route.
    fn visited(key: FilterKey, routes: &[Route]) -> [usize; 3] {
        let topics: Vec<SharedBytes> = (0..1_000).map(|n| numbered("sensor/", n)).collect();
        [32, 128, 512].map(|filters| {
            let mut index = RouteIndex::new(key, filters);
            index.rebuild(&routes[..filters]);
            let all: usize = topics
                .iter()
                .map(|topic| {
                    let FilterIndex { exact, key, .. } = &index.filters;
                    exact.visited(&key.hash(topic.as_slice()))
                })
                .sum();
            all / topics.len()
        })
    }

    /// A client that knows a hash picks filters it sends to one place of
    /// the table. The topics of the others then cost no more than among as
    /// many ordinary filters, however many it subscribes.
    #[test]
    fn a_lookup_visits_no_more_places_for_the_filters_a_client_picks() {
        let visited = visited(FilterKey::new([7; 16]), &picked(public_hash));
        assert!(visited.iter().all(|&mean| mean < 4), "{visited:?}");
    }

    /// Only the key of the run says where a filter lands: filters picked
    /// for one key are ordinary filters under another.
    #[test]
    fn filters_picked_for_one_key_are_ordinary_under_another() {
        use crate::contract::flat_map::FlatKey;
        let known = FilterKey::new([1; 16]);
        let routes = picked(|filter| known.hash(filter).flat_hash());
        let grown = visited(known, &routes);
        assert!(grown[0] > 4 && grown[2] > 100, "{grown:?}");
        for other in [2, 3] {
            let visited = visited(FilterKey::new([other; 16]), &routes);
            assert!(visited.iter().all(|&mean| mean < 4), "{visited:?}");
        }
    }

    /// The routes a filter had take no room once they are gone.
    #[test]
    fn a_filter_gives_back_the_room_of_the_routes_it_lost() {
        for filter in [&b"all"[..], b"all/+", b"all/#"] {
            let mut routes: Vec<Route> = (1..=1_000)
                .map(|n| route(filter, n, Qos::AtLeastOnce, false))
                .collect();
            let mut index = RouteIndex::default();
            index.rebuild(&routes);
            while routes.len() > 1 {
                index.swap_remove(&routes, 0);
                routes.swap_remove(0);
            }
            index.edit(&bytes(filter), |bucket| {
                assert_eq!(bucket.as_slice(), [0]);
                assert!(bucket.capacity() <= 8);
            });
        }
    }

    /// The selection the product makes: the tests of this module state
    /// their rules of the route index, not of the linear selector of
    /// `mod reference`, which only
    /// `route_index_matches_linear_reference_across_wildcards_options_and_revisions`
    /// reads, to compare the two.
    fn select(
        routes: &[Route],
        sessions: &[Session],
        source: SessionId,
        topic: &[u8],
        qos: Qos,
        maximum: u32,
    ) -> Result<Selection, Refusal> {
        let mut index = RouteIndex::default();
        index.rebuild(routes);
        let mut session_by_id = SegmentedMap::default();
        for (position, session) in sessions.iter().enumerate() {
            session_by_id.insert(session.id, position);
        }
        index.select(
            routes,
            sessions,
            &session_by_id,
            source,
            topic,
            qos,
            maximum,
        )
    }
    fn bytes(value: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(value, 128).unwrap()
    }
    fn route(filter: &[u8], target: u64, qos: Qos, no_local: bool) -> Route {
        Route {
            fully_covered: true,
            topic: bytes(filter),
            target: SessionId::new(target),
            target_revision: Revision::new(1),
            max_qos: qos,
            options: SubscriptionOptions::from_bits(if no_local { 4 } else { 0 }).unwrap(),
            identifier: None,
        }
    }
    fn session(id: u64) -> Session {
        Session {
            owner: None,
            queued_messages: 0,
            in_memory: false,
            id: SessionId::new(id),
            client_id: bytes(alloc::string::ToString::to_string(&id).as_bytes()),
            revision: Revision::new(1),
            connection: None,
            expiry: crate::contract::session::SessionExpiry::Never,
            opened_by: None,
            detached: None,
            will_managed: false,
            will_delay: None,
            acks: Default::default(),
        }
    }
    #[test]
    fn wildcard_contributions_aggregate_before_the_destination_budget() {
        let routes = [
            route(b"a/#", 1, Qos::AtLeastOnce, false),
            route(b"a/+", 1, Qos::AtMostOnce, false),
        ];
        let sessions = [session(1)];
        let selected = select(
            &routes,
            &sessions,
            SessionId::new(2),
            b"a/x",
            Qos::ExactlyOnce,
            1,
        )
        .unwrap_or_else(|reason| panic!("wildcard_routes_not_aggregated: {reason:?}"));
        assert_eq!(selected.len(), 1, "wildcard_routes_not_aggregated");
        assert_eq!(selected.iter().next().unwrap().qos, Qos::AtLeastOnce);
    }
    #[test]
    fn independent_filter_table_reaches_the_shared_routing_selector() {
        for (filter, topic, expected) in [
            ("a/#", "a", true),
            ("a/#", "a/", true),
            ("a/+", "a", false),
            ("a/+", "a/", true),
            ("+/+", "/", true),
            ("a/+/", "a//", true),
            ("a/+/#", "a/x", true),
            ("#", "$SYS/x", false),
            ("+/x", "$SYS/x", false),
            ("$SYS/#", "$SYS/x", true),
            ("温度/+/é", "温度//é", true),
            ("é/#", "e/x", false),
            ("a/+", "a/x/y", false),
            ("a", "A", false),
        ] {
            let routes = [route(filter.as_bytes(), 1, Qos::AtLeastOnce, false)];
            let sessions = [session(1)];
            let selected = select(
                &routes,
                &sessions,
                SessionId::new(2),
                topic.as_bytes(),
                Qos::AtLeastOnce,
                16,
            )
            .unwrap();
            assert_eq!(
                selected.len(),
                usize::from(expected),
                "selector_filter_table_disagrees: {filter} -> {topic}"
            );
        }
    }
    #[test]
    fn eligible_overlap_uses_maximum_qos_before_publish_cap() {
        let sessions = [session(1)];
        for order in [false, true] {
            let mut routes = [
                route(b"a/#", 1, Qos::AtLeastOnce, false),
                route(b"a/+", 1, Qos::AtMostOnce, false),
            ];
            if order {
                routes.reverse();
            }
            for published in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
                let selected =
                    select(&routes, &sessions, SessionId::new(2), b"a/x", published, 16).unwrap();
                assert_eq!(selected.len(), 1, "wildcard_routes_not_aggregated");
                assert_eq!(
                    selected.iter().next().unwrap().qos,
                    published.min(Qos::AtLeastOnce),
                    "wildcard_maximum_qos_lost"
                );
            }
        }
    }
    #[test]
    fn no_local_excludes_only_its_matching_contribution() {
        let sessions = [session(1), session(2)];
        let mut routes = [
            route(b"a/#", 1, Qos::AtLeastOnce, true),
            route(b"a/+", 1, Qos::AtMostOnce, false),
            route(b"a/#", 2, Qos::AtLeastOnce, true),
        ];
        for _ in 0..routes.len() {
            let selected = select(
                &routes,
                &sessions,
                SessionId::new(1),
                b"a/x",
                Qos::ExactlyOnce,
                16,
            )
            .unwrap();
            let actual: Vec<_> = selected.iter().map(|s| (s.session.get(), s.qos)).collect();
            assert_eq!(
                actual,
                [(1, Qos::AtMostOnce), (2, Qos::AtLeastOnce)],
                "no_local_applied_after_aggregation"
            );
            routes.rotate_left(1);
        }
    }
    #[test]
    fn target_order_is_canonical_for_every_filter_insertion_permutation() {
        fn permute(routes: &mut [Route], index: usize, sessions: &[Session]) {
            if index == routes.len() {
                let selected = select(
                    routes,
                    sessions,
                    SessionId::new(1),
                    b"a/x",
                    Qos::ExactlyOnce,
                    16,
                )
                .unwrap();
                let actual: Vec<_> = selected.iter().map(|s| (s.session.get(), s.qos)).collect();
                assert_eq!(
                    actual,
                    [
                        (1, Qos::AtMostOnce),
                        (2, Qos::AtLeastOnce),
                        (3, Qos::AtLeastOnce)
                    ],
                    "routing_depended_on_filter_insertion_order"
                );
                return;
            }
            for other in index..routes.len() {
                routes.swap(index, other);
                permute(routes, index + 1, sessions);
                routes.swap(index, other);
            }
        }
        let sessions = [session(1), session(2), session(3)];
        let mut routes = [
            route(b"a/+", 3, Qos::AtLeastOnce, false),
            route(b"a/#", 1, Qos::AtLeastOnce, true),
            route(b"a/x", 1, Qos::AtMostOnce, false),
            route(b"a/+", 2, Qos::AtMostOnce, false),
            route(b"a/#", 2, Qos::AtLeastOnce, false),
        ];
        permute(&mut routes, 0, &sessions);
    }
    #[test]
    fn a_revision_conflict_is_not_a_second_destination_or_a_different_incarnation() {
        let sessions = [session(1)];
        let mut stale = route(b"a/+", 1, Qos::AtLeastOnce, false);
        stale.target_revision = Revision::new(2);
        for routes in [
            [route(b"a/#", 1, Qos::AtMostOnce, false), stale.clone()],
            [stale.clone(), route(b"a/#", 1, Qos::AtMostOnce, false)],
        ] {
            assert!(
                matches!(
                    select(
                        &routes,
                        &sessions,
                        SessionId::new(2),
                        b"a/x",
                        Qos::ExactlyOnce,
                        16
                    ),
                    Err(Refusal::Revision)
                ),
                "routing_revision_conflict_ignored"
            );
        }
    }

    const TURN: TurnGrant = TurnGrant {
        work_limit: WorkUnits::new(100_000),
    };
    struct Taking(Vec<OwnedEffect>);
    impl EffectSink for Taking {
        fn offer<'o>(
            &mut self,
            offer: crate::contract::effects::EffectOffer<'o>,
        ) -> crate::contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
            self.0.push(effect);
            SubmitResult::Accepted
        })
        }
    }
    fn drain(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
        let mut taking = Taking(Vec::new());
        owner.dispatch(&mut taking);
        taking.0.into_iter().map(OwnedEffect::into_parts).collect()
    }
    fn apply(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
        let outcome = owner.step_checked(input, TURN);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        drain(owner)
    }
    fn bounded_owner(routes: &[Route], session_count: u32) -> Owner {
        use crate::contract::opening::{
            EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, StartupNonce,
        };
        let bound = |n| NonZeroU32::new(n).unwrap();
        let incarnation = StoreIncarnation::new(1);
        let epoch = RunEpoch::new(2);
        let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
        let command = opening.submit(RunEpoch::new(1)).unwrap();
        let _ = opening
            .observe(OpeningReply {
                command,
                outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
            })
            .unwrap();
        let mut authority =
            OwnerAuthority::from_grant(opening.hand_over().unwrap(), bound(1)).unwrap();
        let outbox = authority
            .create_outbox(
                LogicalOwnerId::new(0),
                NonZeroUsize::new(128).unwrap(),
                bound(128),
            )
            .unwrap();
        let mut owner = Owner::new(
            OwnerConfig {
                max_sessions: bound(128),
                max_routes: bound(u32::try_from(routes.len()).unwrap().max(128)),
                max_exchanges: bound(128),
                max_deliveries: bound(128),
                session_qos2_exchanges: NonZeroU32::MAX,
                account: AccountId::new(1),
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(4 * 1024 * 1024),
                resolution_delay: LogicalDuration::new(10000),
                retained_operations: bound(128),
                remembered_connections: bound(8),
                filter_key: FilterKey::new([7; 16]),
            },
            outbox,
        )
        .unwrap();
        let mut facts = vec![
            RecoveredFact::Epoch { incarnation, epoch },
            RecoveredFact::Limits {
                max_targets_per_admission: 16,
                max_topic_bytes: 128,
                max_payload_bytes: PayloadBytes::new(32768),
            },
            RecoveredFact::RouteTable {
                revision: Revision::new(0),
            },
        ];
        let mut routes = routes.to_vec();
        routes.sort_by(|a, b| a.topic.as_slice().cmp(b.topic.as_slice()));
        for r in routes {
            facts.push(RecoveredFact::Route {
                topic: r.topic,
                target: r.target,
                target_revision: r.target_revision,
                max_qos: r.max_qos,
                options: r.options,
                identifier: r.identifier,
            });
        }
        for id in 1..=session_count {
            let s = session(u64::from(id));
            facts.push(RecoveredFact::Session {
                session: s.id,
                client_id: s.client_id,
                revision: s.revision,
                expiry: s.expiry,
                opened_by: None,
                detached: None,
                owner: None,
            });
        }
        // A recovery is granted the work of its batch, as the runtime does.
        let outcome = owner.step_checked(
            Input::Recovery {
                facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                last: true,
            },
            TurnGrant {
                work_limit: WorkUnits::new(u64::MAX),
            },
        );
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        assert!(drain(&mut owner).is_empty());
        owner
    }
    fn connect_source(owner: &mut Owner, id: u64, generation: u64) {
        apply(
            owner,
            Input::Packet {
                connection: ConnectionGeneration::new(generation),
                ingress_order: 0,
                packet: InboundPacket::ConnectResume {
                    client_id: bytes(alloc::string::ToString::to_string(&id).as_bytes()),
                },
            },
        );
        apply(
            owner,
            Input::ConnectionSettings {
                connection: ConnectionGeneration::new(generation),
                receive_maximum: 8,
                maximum_packet_size: 65536,
            },
        );
    }
    fn publish(qos: Qos, generation: u64, order: u64) -> Input {
        Input::Packet {
            connection: ConnectionGeneration::new(generation),
            ingress_order: order,
            packet: InboundPacket::Publish {
                expiry: None,
                properties: None,
                qos,
                topic: bytes(b"a/x"),
                payload: bytes(b"payload"),
                packet_id: (qos != Qos::AtMostOnce).then(|| InboundPacketId::new(1).unwrap()),
                dup: false,
                retain: false,
            },
        }
    }
    #[test]
    fn sixteen_destinations_fit_even_when_more_filters_match() {
        let mut routes: Vec<_> = (1..=16)
            .map(|id| route(b"a/#", id, Qos::AtLeastOnce, false))
            .collect();
        routes.push(route(b"a/+", 1, Qos::AtMostOnce, false));
        routes.push(route(b"a/x", 1, Qos::AtLeastOnce, false));
        for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
            let mut owner = bounded_owner(&routes, 17);
            connect_source(&mut owner, 17, 1);
            let effects = apply(&mut owner, publish(qos, 1, 1));
            if qos == Qos::AtMostOnce {
                assert_eq!(
                    owner.pubsub.volatile.len(),
                    16,
                    "routing_budget_counted_filters_instead_of_destinations"
                );
                assert!(
                    effects
                        .iter()
                        .any(|(_, e)| matches!(e, Effect::Continue { .. }))
                );
                assert!(!effects.iter().any(|(_, e)| matches!(
                    e,
                    Effect::Qos0Dropped { .. } | Effect::Persist { .. }
                )));
            } else {
                let admission = effects
                    .iter()
                    .find_map(|(_, e)| match e {
                        Effect::Persist { command } => match command.recipe.get() {
                            Recipe::AdmitPublication(admission) => Some(admission),
                            _ => None,
                        },
                        _ => None,
                    })
                    .unwrap();
                assert_eq!(
                    admission.targets.len(),
                    16,
                    "routing_budget_counted_filters_instead_of_destinations"
                );
                assert_eq!(admission.costs.references, References::new(16));
                assert_eq!(
                    admission
                        .targets
                        .as_slice()
                        .iter()
                        .map(|t| t.session.get())
                        .collect::<Vec<_>>(),
                    (1..=16).collect::<Vec<_>>()
                );
                for (index, target) in admission.targets.as_slice().iter().enumerate() {
                    assert_eq!(target.delivery.index, index as u32);
                    assert_eq!(target.effective_qos, Qos::AtLeastOnce);
                }
            }
        }
    }
    #[test]
    fn seventeenth_destination_refuses_the_complete_durable_and_volatile_fanout() {
        let routes: Vec<_> = (1..=17)
            .map(|id| route(b"a/#", id, Qos::AtLeastOnce, false))
            .collect();
        for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
            let mut owner = bounded_owner(&routes, 18);
            connect_source(&mut owner, 18, 1);
            let effects = apply(&mut owner, publish(qos, 1, 1));
            if qos == Qos::AtMostOnce {
                assert!(
                    matches!(
                        effects.as_slice(),
                        [(
                            _,
                            Effect::Qos0Dropped {
                                target: None,
                                reason: crate::contract::pubsub::Qos0DropReason::CapacityExceeded,
                                ..
                            }
                        )]
                    ),
                    "wildcard_fanout_truncated"
                );
            } else {
                assert!(
                    matches!(
                        effects.as_slice(),
                        [(
                            _,
                            Effect::CloseConnection {
                                reason: CloseReason::CapacityExceeded,
                                ..
                            }
                        )]
                    ),
                    "wildcard_fanout_truncated"
                );
            }
            assert!(
                owner.pubsub.volatile.is_empty(),
                "wildcard_fanout_truncated"
            );
            assert!(owner.slots.is_empty());
            assert_eq!(owner.leases.held(), 0);
        }
    }
    fn subscription(
        generation: u64,
        packet_id: u16,
        filters: &[(Qos, SubscriptionOptions)],
    ) -> Input {
        let filters: Vec<_> = filters
            .iter()
            .map(
                |(qos, options)| crate::contract::pubsub::SubscriptionFilter {
                    filter: bytes(b"a/#"),
                    qos: *qos,
                    options: *options,
                    identifier: None,
                },
            )
            .collect();
        Input::Packet {
            connection: ConnectionGeneration::new(generation),
            ingress_order: 1,
            packet: InboundPacket::Subscribe {
                denied: 0,
                packet_id: InboundPacketId::new(packet_id).unwrap(),
                filters: crate::contract::pubsub::FilterList::copy_from(&filters).unwrap(),
            },
        }
    }
    fn answer_control(owner: &mut Owner, reply: StoreOutcome) -> Vec<(EffectId, Effect)> {
        let (effect, operation) = {
            let flight = &owner.pubsub.changes.iter().next().unwrap().in_flight;
            (flight.answers.persist_id(), flight.operation)
        };
        apply(
            owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(reply),
            },
        )
    }
    #[test]
    fn duplicate_filter_last_options_win_only_after_known_commit_and_before_suback() {
        let initial = route(b"a/#", 1, Qos::AtLeastOnce, false);
        let mut owner = bounded_owner(core::slice::from_ref(&initial), 2);
        connect_source(&mut owner, 1, 1);
        let options = SubscriptionOptions::from_bits(0x2c).unwrap();
        let effects = apply(
            &mut owner,
            subscription(
                1,
                2,
                &[
                    (Qos::ExactlyOnce, SubscriptionOptions::DEFAULT),
                    (Qos::AtMostOnce, options),
                ],
            ),
        );
        let command = effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::Persist { command } => Some(command),
                _ => None,
            })
            .unwrap();
        let Recipe::UpdateSubscriptions(recipe) = command.recipe.get() else {
            panic!("subscription recipe")
        };
        assert_eq!(recipe.changes.len(), 2);
        assert_eq!(recipe.changes.as_slice()[0].granted, Some(Qos::ExactlyOnce));
        assert_eq!(recipe.changes.as_slice()[1].granted, Some(Qos::AtMostOnce));
        assert_eq!(recipe.changes.as_slice()[1].options, options);
        assert_eq!(owner.routes.as_slice(), core::slice::from_ref(&initial));
        assert!(answer_control(&mut owner, StoreOutcome::PendingOrUnknown).is_empty());
        for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
            assert!(
                matches!(
                    owner.step(publish(qos, 1, 2), TURN),
                    StepOutcome::NeedCapacity {
                        need: CapacityNeed {
                            resource: Resource::ResultSlots,
                            ..
                        },
                        ..
                    }
                ),
                "publication_crossed_unresolved_subscription_cut"
            );
        }
        assert_eq!(owner.routes.as_slice(), [initial]);
        let effects = answer_control(
            &mut owner,
            StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
                session: SessionId::new(1),
                route_revision: Revision::new(1),
                replays: None,
            }),
        );
        assert!(
            matches!(effects.as_slice(),[(_,Effect::EmitFrame {frame:OutboundFrame::Suback {results,..},..})] if results.as_slice()==Some(&[2,0][..]))
        );
        assert_eq!(
            owner.routes.len(),
            1,
            "duplicate_filter_installed_two_routes"
        );
        assert_eq!(
            owner.routes.as_slice()[0].options,
            options,
            "last_filter_options_lost"
        );
        assert_eq!(owner.routes.as_slice()[0].max_qos, Qos::AtMostOnce);
        // The committed projection is in force when the positive SUBACK is
        // available. No Local now excludes this source's sole contribution.
        let effects = apply(&mut owner, publish(Qos::AtMostOnce, 1, 3));
        assert!(
            matches!(
                effects.as_slice(),
                [(
                    _,
                    Effect::Qos0Dropped {
                        reason: crate::contract::pubsub::Qos0DropReason::NoSubscribers,
                        ..
                    }
                )]
            ),
            "suback_preceded_routing_projection"
        );
        let remove = Input::Packet {
            connection: ConnectionGeneration::new(1),
            ingress_order: 4,
            packet: InboundPacket::Unsubscribe {
                packet_id: InboundPacketId::new(3).unwrap(),
                filters: crate::contract::pubsub::FilterList::copy_from(&[bytes(b"a/+")]).unwrap(),
            },
        };
        let effects = apply(&mut owner, remove);
        assert!(
            matches!(effects.as_slice(),[(_,Effect::EmitFrame {frame:OutboundFrame::Unsuback {results,..},..})] if results.as_slice()==Some(&[0x11][..]))
        );
        assert_eq!(
            owner.routes.len(),
            1,
            "unsubscribe_removed_a_matching_instead_of_literal_filter"
        );
        apply(
            &mut owner,
            Input::Packet {
                connection: ConnectionGeneration::new(1),
                ingress_order: 5,
                packet: InboundPacket::Unsubscribe {
                    packet_id: InboundPacketId::new(4).unwrap(),
                    filters: crate::contract::pubsub::FilterList::copy_from(&[bytes(b"a/#")])
                        .unwrap(),
                },
            },
        );
        answer_control(
            &mut owner,
            StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
                session: SessionId::new(1),
                route_revision: Revision::new(2),
                replays: None,
            }),
        );
        assert!(owner.routes.is_empty());
    }
    #[test]
    fn an_unknown_admission_keeps_its_original_destinations_across_a_route_cut() {
        let mut owner = bounded_owner(&[route(b"a/#", 1, Qos::AtLeastOnce, false)], 3);
        connect_source(&mut owner, 3, 1);
        let effects = apply(&mut owner, publish(Qos::AtLeastOnce, 1, 1));
        let command = effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::Persist { command } => Some(command.clone()),
                _ => None,
            })
            .unwrap();
        let (effect, operation) = effects
            .iter()
            .find_map(|(effect, e)| match e {
                Effect::Persist { command } => Some((*effect, command.recipe.operation())),
                _ => None,
            })
            .unwrap();
        let deadline = effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::ArmDeadline { token, .. } => Some(*token),
                _ => None,
            })
            .unwrap();
        apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
            },
        );
        apply(
            &mut owner,
            subscription(1, 2, &[(Qos::AtLeastOnce, SubscriptionOptions::DEFAULT)]),
        );
        answer_control(
            &mut owner,
            StoreOutcome::Committed(CommitFacts::SubscriptionsChanged {
                session: SessionId::new(3),
                route_revision: Revision::new(1),
                replays: None,
            }),
        );
        assert_eq!(owner.routes.len(), 2);
        let resolved = apply(
            &mut owner,
            Input::Deadline {
                token: deadline,
                now: crate::contract::ids::LogicalTime::new(10000),
            },
        );
        assert!(resolved.iter().any(
            |(_, e)| matches!(e,Effect::ResolveAndFence {operation:actual} if *actual==operation)
        ));
        assert!(
            !resolved
                .iter()
                .any(|(_, e)| matches!(e, Effect::Persist { .. })),
            "unknown_admission_rerouted_under_a_new_operation"
        );
        let Recipe::AdmitPublication(admission) = command.recipe.get() else {
            panic!("admission recipe")
        };
        assert_eq!(
            admission.targets.len(),
            1,
            "unknown_admission_recomputed_targets"
        );
        assert_eq!(admission.targets.as_slice()[0].session, SessionId::new(1));
        assert_eq!(admission.route_revision, Revision::new(0));
        assert_eq!(
            select(
                owner.routes.as_slice(),
                owner.sessions.as_slice(),
                SessionId::new(3),
                b"a/x",
                Qos::AtLeastOnce,
                16
            )
            .unwrap()
            .len(),
            2
        );
    }
    #[test]
    fn no_local_eliminates_a_destination_before_the_sixteen_target_limit() {
        let sessions: Vec<_> = (1..=17).map(session).collect();
        let mut routes: Vec<_> = (1..=16)
            .map(|id| route(b"a/#", id, Qos::AtLeastOnce, false))
            .collect();
        routes.push(route(b"a/+", 17, Qos::AtLeastOnce, true));
        for _ in 0..routes.len() {
            let selected = select(
                &routes,
                &sessions,
                SessionId::new(17),
                b"a/x",
                Qos::AtLeastOnce,
                16,
            )
            .unwrap();
            assert_eq!(
                selected.len(),
                16,
                "routing_capacity_preceded_no_local_filtering"
            );
            assert!(selected.iter().all(|s| s.session != SessionId::new(17)));
            routes.rotate_left(1);
        }
    }
    #[test]
    fn live_rap_is_or_of_eligible_contributions_only() {
        let sessions = [session(1)];
        let mut excluded = route(b"a/#", 1, Qos::AtLeastOnce, true);
        excluded.options = SubscriptionOptions::from_bits(12).unwrap();
        let eligible = route(b"a/+", 1, Qos::AtMostOnce, false);
        for routes in [
            [excluded.clone(), eligible.clone()],
            [eligible.clone(), excluded],
        ] {
            let selected = select(
                &routes,
                &sessions,
                SessionId::new(1),
                b"a/x",
                Qos::ExactlyOnce,
                16,
            )
            .unwrap();
            assert!(
                !selected.iter().next().unwrap().rap,
                "excluded_no_local_contribution_preserved_retain_flag"
            );
        }
        let mut rap = eligible.clone();
        rap.options = SubscriptionOptions::from_bits(8).unwrap();
        let ordinary = route(b"a/#", 1, Qos::AtLeastOnce, false);
        for routes in [[rap.clone(), ordinary.clone()], [ordinary, rap]] {
            let selected = select(
                &routes,
                &sessions,
                SessionId::new(2),
                b"a/x",
                Qos::ExactlyOnce,
                16,
            )
            .unwrap();
            let selected = selected.iter().next().unwrap();
            assert!(selected.rap, "live_overlap_lost_retain_as_published");
            assert_eq!(selected.qos, Qos::AtLeastOnce);
        }
    }

    #[test]
    fn route_index_matches_linear_reference_across_wildcards_options_and_revisions() {
        let filters: &[&[u8]] = &[
            b"a",
            b"a/b",
            b"a/b/c",
            b"a/#",
            b"a/+",
            b"a/+/c",
            b"+/+",
            b"a/+/",
            b"a/+/#",
            b"#",
            b"+",
            b"/#",
            b"+/x",
            b"$SYS/#",
            b"$SYS/broker/+",
            b"$SYS/broker/load",
            "温度/+/é".as_bytes(),
            "é/#".as_bytes(),
        ];
        let topics: &[&[u8]] = &[
            b"a",
            b"a/",
            b"a/b",
            b"a/b/c",
            b"a//",
            b"a/x",
            b"a/x/c",
            b"a/x/y",
            b"/",
            b"/a",
            b"x/y",
            b"$SYS",
            b"$SYS/",
            b"$SYS/x",
            b"$SYS/broker/load",
            b"$SYS/broker/other",
            "温度//é".as_bytes(),
            "e/x".as_bytes(),
            b"A",
        ];
        let mut sessions = Vec::new();
        let mut session_by_id = SegmentedMap::default();
        for id in 1..=20u64 {
            session_by_id.insert(SessionId::new(id), sessions.len());
            sessions.push(session(id));
        }
        let mut routes = Vec::new();
        for (i, filter) in filters.iter().enumerate() {
            let sid = (i as u64 % 16) + 1;
            let qos = match i % 3 {
                0 => Qos::AtMostOnce,
                1 => Qos::AtLeastOnce,
                _ => Qos::ExactlyOnce,
            };
            let bits = match i % 4 {
                0 => 0,
                1 => 4,
                2 => 8,
                _ => 12,
            };
            let mut r = route(filter, sid, qos, false);
            r.options = SubscriptionOptions::from_bits(bits).unwrap();
            r.identifier = SubscriptionId::new(i as u32 % 3);
            routes.push(r);
            // Add overlapping route on same session with different filter/options
            let mut overlap = route(b"a/#", sid, Qos::AtLeastOnce, i % 2 == 0);
            overlap.options =
                SubscriptionOptions::from_bits(if i % 3 == 0 { 8 } else { 0 }).unwrap();
            overlap.identifier = SubscriptionId::new(i as u32 % 4);
            routes.push(overlap);
        }
        let mut index = RouteIndex::default();
        index.rebuild(&routes);
        let listed = |selected: Selection| {
            let targets: Vec<_> = selected.iter().copied().collect();
            (targets, selected.identifiers)
        };
        for &topic in topics {
            for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
                for source in [SessionId::new(1), SessionId::new(2), SessionId::new(19)] {
                    for limit in [1u32, 4, 8, 16, 64] {
                        let expected =
                            super::reference::select(&routes, &sessions, source, topic, qos, limit)
                                .map(listed);
                        let actual = index
                            .select(
                                &routes,
                                &sessions,
                                &session_by_id,
                                source,
                                topic,
                                qos,
                                limit,
                            )
                            .map(listed);
                        assert_eq!(
                            actual,
                            expected,
                            "route_index_mismatch topic={:?} qos={qos:?} source={source:?} limit={limit}",
                            core::str::from_utf8(topic)
                        );
                    }
                }
            }
        }
    }

    /// The limit alone bounds a selection, above the default too.
    #[test]
    fn a_selection_takes_as_many_receivers_as_its_limit() {
        for count in [DEFAULT_TARGETS, DEFAULT_TARGETS + 1] {
            selects_in_canonical_order(count);
        }
    }

    fn selects_in_canonical_order(count: usize) {
        let mut sessions = Vec::with_capacity(count);
        let mut session_by_id = SegmentedMap::default();
        let mut routes = Vec::with_capacity(count);
        for i in (1..=count as u64).rev() {
            session_by_id.insert(SessionId::new(i), sessions.len());
            sessions.push(session(i));
            let filter: &[u8] = if i % 2 == 0 {
                b"fanout/topic"
            } else {
                b"fanout/+"
            };
            let mut r = route(filter, i, Qos::AtLeastOnce, false);
            if i % 3 == 0 {
                r.options = SubscriptionOptions::from_bits(8).unwrap();
            }
            routes.push(r);
        }
        let mut index = RouteIndex::default();
        index.rebuild(&routes);
        let selected = index
            .select(
                &routes,
                &sessions,
                &session_by_id,
                SessionId::new(9999),
                b"fanout/topic",
                Qos::AtLeastOnce,
                count as u32,
            )
            .unwrap();
        assert_eq!(selected.len(), count);
        let ids: Vec<u64> = selected.iter().map(|s| s.session.get()).collect();
        let expected: Vec<u64> = (1..=count as u64).collect();
        assert_eq!(ids, expected);
        // Exceeding limit by 1 refuses cleanly without truncation.
        assert_eq!(
            index
                .select(
                    &routes,
                    &sessions,
                    &session_by_id,
                    SessionId::new(9999),
                    b"fanout/topic",
                    Qos::AtLeastOnce,
                    (count - 1) as u32,
                )
                .err(),
            Some(Refusal::Capacity)
        );
    }

    /// The work a PUBLISH is charged at the product's largest bounds fits
    /// the grant the runtime gives every ordinary input
    /// (`Runtime::drain_inputs`): an input refused for work by that grant
    /// would be refused for ever, as no turn grants more. The routing term
    /// is the largest: with `MAX_SUBSCRIPTIONS` filters the access rules do
    /// not cover, two units per wildcard filter, four per session for its
    /// read check, eight per target (sixteen with wildcard filters) for the most
    /// receivers a message may have, and sixteen for the route table.
    #[test]
    fn a_publication_at_the_largest_bounds_fits_the_runtime_turn_grant() {
        use core::fmt::Write;
        let subscriptions = crate::contract::pubsub::MAX_SUBSCRIPTIONS;
        for (receivers, last_level, per_filter, per_target) in [
            (DEFAULT_TARGETS, "x", 0, 8),
            (DEFAULT_TARGETS, "+", 2, 16),
            (4 * DEFAULT_TARGETS, "+", 2, 16),
        ] {
            let turn = turn_work(4_096, subscriptions as u32, receivers as u32);
            let routes: Vec<Route> = (0..subscriptions)
                .map(|n| {
                    let mut topic = alloc::string::String::new();
                    write!(topic, "w/{n}/{last_level}").unwrap();
                    route(topic.as_bytes(), 2, Qos::AtLeastOnce, false)
                })
                .collect();
            let mut owner = bounded_owner(&routes, 2);
            owner.limits.as_mut().unwrap().max_targets = receivers as u32;
            owner.set_access(rules(b"w/", &[], None));
            connect_source(&mut owner, 1, 1);
            owner.lifecycle_enabled = true;
            assert_eq!(owner.route_index.uncovered(), subscriptions);
            let publish = || publish_on(b"w/1/x", Qos::ExactlyOnce, 1, 1);
            assert_eq!(
                owner.routing_work_bound(&publish()),
                per_filter * subscriptions as u64
                    + 4 * owner.sessions.len() as u64
                    + per_target * receivers as u64
                    + 16,
                "w/N/{last_level}"
            );
            let charged = owner.cost(&publish()).get();
            assert!(
                charged <= turn.get(),
                "w/N/{last_level}: {charged} units for a PUBLISH exceed the turn grant"
            );
            let outcome = owner.step(publish(), TurnGrant { work_limit: turn });
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "w/N/{last_level}: {outcome:?}"
            );
            assert_eq!(admitted_targets(&drain(&mut owner)), 1);
        }
    }

    #[test]
    fn routing_work_bound_accounts_for_many_wildcard_filters_matching_one_subscriber() {
        // Generate 64 distinct 6-level wildcard filters matching `a/b/c/d/e/f`
        // (every non-exact combination of exact level vs `+` plus `#` prefixes),
        // all belonging to a SINGLE subscriber (session 2) while `max_targets = 1`.
        let levels = ["a", "b", "c", "d", "e", "f"];
        let mut wildcard_routes = Vec::new();
        for mask in 1u32..64 {
            let filter: alloc::string::String = levels
                .iter()
                .enumerate()
                .map(|(i, lvl)| if (mask & (1 << i)) != 0 { "+" } else { *lvl })
                .collect::<Vec<_>>()
                .join("/");
            wildcard_routes.push(route(
                filter.as_bytes(),
                2,
                if mask == 63 {
                    Qos::AtLeastOnce
                } else {
                    Qos::AtMostOnce
                },
                false,
            ));
        }
        wildcard_routes.push(route(b"#", 2, Qos::AtMostOnce, false));
        assert_eq!(wildcard_routes.len(), 64);

        let exact_only = [route(b"a/b/c/d/e/f", 2, Qos::AtLeastOnce, false)];

        let mut owner_exact = bounded_owner(&exact_only, 2);
        let mut owner_wild = bounded_owner(&wildcard_routes, 2);
        // Set max_targets = 1 on both owners so destination count alone is 1.
        owner_exact.limits.as_mut().unwrap().max_targets = 1;
        owner_wild.limits.as_mut().unwrap().max_targets = 1;

        let make_publish = |ingress_order: u64| Input::Packet {
            connection: ConnectionGeneration::new(1),
            ingress_order,
            packet: InboundPacket::Publish {
                topic: bytes(b"a/b/c/d/e/f"),
                qos: Qos::AtLeastOnce,
                retain: false,
                dup: false,
                packet_id: Some(InboundPacketId::new(1).unwrap()),
                expiry: None,
                properties: None,
                payload: bytes(b"ok"),
            },
        };

        // Connect session 1 (publisher) on both owners.
        for owner in [&mut owner_exact, &mut owner_wild] {
            let _ = apply(
                owner,
                Input::Packet {
                    connection: ConnectionGeneration::new(1),
                    ingress_order: 1,
                    packet: InboundPacket::ConnectResume {
                        client_id: bytes(b"1"),
                    },
                },
            );
        }

        let publish_probe = make_publish(2);
        let exact_bound = owner_exact.routing_work_bound(&publish_probe);
        let wild_bound = owner_wild.routing_work_bound(&publish_probe);
        assert!(
            wild_bound >= exact_bound + 64 * 2,
            "routing_work_bound must charge for all 64 matching wildcard filters on 1 subscriber (exact={exact_bound}, wild={wild_bound})"
        );

        // Verify select deduplicates all 64 matching filters onto 1 target.
        let selected = owner_wild
            .route_index
            .select(
                owner_wild.routes.as_slice(),
                owner_wild.sessions.as_slice(),
                &owner_wild.session_by_id,
                SessionId::new(1),
                b"a/b/c/d/e/f",
                Qos::AtLeastOnce,
                1,
            )
            .unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected.iter().next().unwrap().session, SessionId::new(2));
        assert_eq!(selected.iter().next().unwrap().qos, Qos::AtLeastOnce);

        // Step with work_limit strictly below the wildcard bound MUST return
        // NeedCapacity(Work) without mutating state; stepping with sufficient grant succeeds.
        let too_small = TurnGrant {
            work_limit: WorkUnits::new(wild_bound),
        };
        assert!(
            matches!(
                owner_wild.step(publish_probe, too_small),
                StepOutcome::NeedCapacity {
                    need: crate::contract::capacity::CapacityNeed {
                        resource: crate::contract::capacity::Resource::Work,
                        ..
                    },
                    ..
                }
            ),
            "insufficient work budget must block before scanning 64 overlapping wildcard filters"
        );
        let sufficient = TurnGrant {
            work_limit: WorkUnits::new(wild_bound + 1_000),
        };
        assert!(matches!(
            owner_wild.step(make_publish(2), sufficient),
            StepOutcome::Applied { .. }
        ));
    }

    /// A business `Persist` and a resolution are emitted only with room
    /// for their answer, beside the business answers already waiting in the
    /// box (`ReplyRoom`): without room the step is handed back whole,
    /// before any effect, and waits for a business answer's disposition.
    #[test]
    fn a_business_answer_is_admitted_before_its_emission() {
        let waits = |outcome: &StepOutcome| {
            matches!(outcome, StepOutcome::NeedCapacity { need, .. }
                if need.resource == crate::contract::capacity::Resource::ResultSlots
                    && need.wake == crate::contract::capacity::WakeCondition::ResourceReleased)
        };
        let second = || Input::Packet {
            connection: ConnectionGeneration::new(1),
            ingress_order: 2,
            packet: InboundPacket::Publish {
                expiry: None,
                properties: None,
                qos: Qos::AtLeastOnce,
                topic: bytes(b"a/x"),
                payload: bytes(b"payload"),
                packet_id: Some(InboundPacketId::new(2).unwrap()),
                dup: false,
                retain: false,
            },
        };
        let mut owner = bounded_owner(&[route(b"a/#", 1, Qos::AtLeastOnce, false)], 2);
        connect_source(&mut owner, 2, 1);
        owner.set_reply_room(ReplyRoom { free: 0 });
        let outcome = owner.step_checked(publish(Qos::AtLeastOnce, 1, 1), TURN);
        assert!(waits(&outcome), "{outcome:?}");
        assert!(owner.outbox().is_empty(), "nothing published without room");
        owner.set_reply_room(ReplyRoom { free: 1 });
        let outcome = owner.step_checked(publish(Qos::AtLeastOnce, 1, 1), TURN);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        assert_eq!(owner.outbox().business_replies(), 1);
        // The second one's room is the first one's, waiting in the box.
        let outcome = owner.step_checked(second(), TURN);
        assert!(waits(&outcome), "{outcome:?}");
        owner.set_reply_room(ReplyRoom { free: 2 });
        let outcome = owner.step_checked(second(), TURN);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        assert_eq!(owner.waiting_business_replies(), 2);
        let effects = drain(&mut owner);
        assert_eq!(owner.waiting_business_replies(), 0);
        // The first admission's deadline asks for a resolution: its answer
        // needs room too.
        let token = effects
            .iter()
            .find_map(|(_, effect)| match effect {
                Effect::ArmDeadline { token, .. } => Some(*token),
                _ => None,
            })
            .expect("a deadline");
        let deadline = || Input::Deadline {
            token,
            now: crate::contract::ids::LogicalTime::new(10000),
        };
        owner.set_reply_room(ReplyRoom { free: 0 });
        let outcome = owner.step_checked(deadline(), TURN);
        assert!(waits(&outcome), "{outcome:?}");
        assert!(owner.outbox().is_empty(), "no resolution without room");
        owner.set_reply_room(ReplyRoom { free: 1 });
        let resolved = apply(&mut owner, deadline());
        assert!(
            resolved
                .iter()
                .any(|(_, effect)| matches!(effect, Effect::ResolveAndFence { .. }))
        );
    }

    /// A plain QoS 0 publication (not retained) and the continuations that
    /// serve it emit no effect whose answer needs reply room: its step
    /// needs no room set (`ReplyRoom`), and the runtime sets none for it.
    #[test]
    fn a_plain_qos0_publication_needs_no_reply_room() {
        let mut owner = bounded_owner(
            &[
                route(b"a/#", 1, Qos::AtMostOnce, false),
                route(b"a/#", 2, Qos::AtLeastOnce, false),
            ],
            2,
        );
        connect_source(&mut owner, 2, 1);
        connect_source(&mut owner, 1, 3);
        owner.set_reply_room(ReplyRoom { free: 0 });
        let mut effects = apply(&mut owner, publish(Qos::AtMostOnce, 1, 1));
        let mut seen = Vec::new();
        while let Some(continuation) = effects.iter().find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        }) {
            seen.append(&mut effects);
            effects = apply(
                &mut owner,
                Input::Continue {
                    continuation,
                    budget: WorkUnits::new(65536),
                },
            );
        }
        seen.append(&mut effects);
        assert!(
            seen.iter()
                .any(|(_, effect)| matches!(effect, Effect::EmitQos0 { .. })),
            "{seen:?}"
        );
        assert!(
            !seen.iter().any(|(_, effect)| matches!(
                effect,
                Effect::Persist { .. } | Effect::LoadWills { .. } | Effect::ResolveAndFence { .. }
            )),
            "{seen:?}"
        );
    }

    // --- L17 slice B: access rules at receiver selection, refused PUBLISH ---

    use crate::contract::access::{AccessCheck, AllowAll};
    use core::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    /// A policy for these tests: reads the topics that start with `read`,
    /// covers exactly the filters of `covered`, writes everything but the
    /// topics that start with `unwritable`. Counts its read checks.
    struct Rules {
        read: &'static [u8],
        covered: &'static [&'static [u8]],
        unwritable: Option<&'static [u8]>,
        reads: AtomicUsize,
    }
    impl AccessCheck for Rules {
        fn can_read(&self, _: Option<&[u8]>, _: &[u8], topic: &[u8]) -> bool {
            self.reads.fetch_add(1, Relaxed);
            topic.starts_with(self.read)
        }
        fn can_write(&self, _: Option<&[u8]>, _: &[u8], topic: &[u8]) -> bool {
            !self
                .unwritable
                .is_some_and(|prefix| topic.starts_with(prefix))
        }
        fn covers(&self, _: Option<&[u8]>, _: &[u8], filter: &[u8]) -> bool {
            self.covered.contains(&filter)
        }
    }
    fn rules(
        read: &'static [u8],
        covered: &'static [&'static [u8]],
        unwritable: Option<&'static [u8]>,
    ) -> alloc::sync::Arc<Rules> {
        alloc::sync::Arc::new(Rules {
            read,
            covered,
            unwritable,
            reads: AtomicUsize::new(0),
        })
    }
    /// A policy keyed on the whole identity: the principal `u<n>` with the
    /// ClientID `<n>` reads (and covers) what starts with its prefix; any
    /// other pair, the same principal with another ClientID included, reads
    /// nothing. The publisher (session 1) may read everything; the targets 2
    /// and 3 read different subtrees. Counts its read checks.
    struct ByIdentity {
        reads: AtomicUsize,
    }
    const IDENTITY_RIGHTS: [(&[u8], &[u8], &[u8]); 3] = [
        (b"u1", b"1", b""),
        (b"u2", b"2", b"a/two"),
        (b"u3", b"3", b"a/three"),
    ];
    impl ByIdentity {
        fn prefix(principal: Option<&[u8]>, client: &[u8]) -> Option<&'static [u8]> {
            IDENTITY_RIGHTS
                .iter()
                .find(|(user, id, _)| principal == Some(*user) && client == *id)
                .map(|(_, _, prefix)| *prefix)
        }
    }
    impl AccessCheck for ByIdentity {
        fn can_read(&self, principal: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
            self.reads.fetch_add(1, Relaxed);
            Self::prefix(principal, client).is_some_and(|p| topic.starts_with(p))
        }
        fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            true
        }
        fn covers(&self, principal: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool {
            Self::prefix(principal, client).is_some_and(|p| filter.starts_with(p))
        }
    }
    fn by_identity() -> alloc::sync::Arc<ByIdentity> {
        alloc::sync::Arc::new(ByIdentity {
            reads: AtomicUsize::new(0),
        })
    }
    /// Names the owner of each session `<n>` `u<n>`: the principal differs
    /// from the ClientID.
    fn name_owners(owner: &mut Owner) {
        for session in owner.sessions.as_mut_slice() {
            let name = [b"u".as_slice(), session.client_id.as_slice()].concat();
            session.owner = Some(bytes(&name));
        }
    }
    /// The sessions targeted by the one admission among `effects`.
    fn admitted_sessions(effects: &[(EffectId, Effect)]) -> Vec<u64> {
        effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::AdmitPublication(admission) => Some(
                        admission
                            .targets
                            .as_slice()
                            .iter()
                            .map(|t| t.session.get())
                            .collect(),
                    ),
                    _ => None,
                },
                _ => None,
            })
            .expect("an admission")
    }
    fn publish_on(topic: &[u8], qos: Qos, id: u16, order: u64) -> Input {
        Input::Packet {
            connection: ConnectionGeneration::new(1),
            ingress_order: order,
            packet: InboundPacket::Publish {
                expiry: None,
                properties: None,
                qos,
                topic: bytes(topic),
                payload: bytes(b"payload"),
                packet_id: (qos != Qos::AtMostOnce).then(|| InboundPacketId::new(id).unwrap()),
                dup: false,
                retain: false,
            },
        }
    }
    /// The targets of the one admission among `effects`.
    fn admitted_targets(effects: &[(EffectId, Effect)]) -> usize {
        effects
            .iter()
            .find_map(|(_, e)| match e {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::AdmitPublication(admission) => Some(admission.targets.len()),
                    _ => None,
                },
                _ => None,
            })
            .expect("an admission")
    }
    fn frames(effects: &[(EffectId, Effect)]) -> Vec<OutboundFrame> {
        effects
            .iter()
            .filter_map(|(_, e)| match e {
                Effect::EmitFrame { frame, .. } => Some(*frame),
                _ => None,
            })
            .collect()
    }
    fn covered_flags(owner: &Owner) -> Vec<bool> {
        owner
            .routes
            .as_slice()
            .iter()
            .map(|r| r.fully_covered)
            .collect()
    }

    #[test]
    fn covered_route_pays_no_check() {
        let routes = [route(b"a/#", 2, Qos::AtLeastOnce, false)];
        // Without access rules every recovered route is covered.
        let owner = bounded_owner(&routes, 2);
        assert_eq!(covered_flags(&owner), [true]);
        assert_eq!(owner.route_index.uncovered(), 0);
        // Under rules that cover the filter (and would refuse the topic if
        // asked), QoS 1 and QoS 0 selections ask nothing.
        for qos in [Qos::AtLeastOnce, Qos::AtMostOnce] {
            let mut owner = bounded_owner(&routes, 2);
            let policy = rules(b"nothing", &[b"a/#"], None);
            owner.set_access(policy.clone());
            connect_source(&mut owner, 1, 1);
            let effects = apply(&mut owner, publish_on(b"a/x", qos, 1, 1));
            if qos == Qos::AtMostOnce {
                assert_eq!(owner.pubsub.volatile.len(), 1);
            } else {
                assert_eq!(admitted_targets(&effects), 1);
            }
            assert_eq!(policy.reads.load(Relaxed), 0, "{qos:?}");
        }
    }

    #[test]
    fn wide_route_filtered_per_message() {
        let routes = [
            route(b"a/#", 2, Qos::AtLeastOnce, false),
            route(b"a/+", 3, Qos::AtLeastOnce, false),
        ];
        // QoS 1/2 admission and QoS 0 (whose delegated batch is built from
        // the same selection): only readable topics reach the targets, each
        // judged by its own principal and ClientID, never the publisher's
        // (who may read everything).
        let cases: [(&[u8], &[u64]); 3] = [(b"a/two", &[2]), (b"a/three", &[3]), (b"a/no", &[])];
        for qos in [Qos::AtLeastOnce, Qos::ExactlyOnce, Qos::AtMostOnce] {
            for (topic, expected) in cases {
                let mut owner = bounded_owner(&routes, 3);
                name_owners(&mut owner);
                let policy = by_identity();
                owner.set_access(policy.clone());
                assert_eq!(owner.route_index.uncovered(), 2);
                connect_source(&mut owner, 1, 1);
                let effects = apply(&mut owner, publish_on(topic, qos, 1, 1));
                if qos == Qos::AtMostOnce {
                    assert_eq!(owner.pubsub.volatile.len(), expected.len(), "{topic:?}");
                } else if qos == Qos::AtLeastOnce && expected.is_empty() {
                    let answer = OutboundFrame::Puback {
                        packet_id: InboundPacketId::new(1).unwrap(),
                        reason: PubackReason::NoMatchingSubscribers,
                    };
                    assert_eq!(frames(&effects), [answer], "{topic:?}");
                } else {
                    assert_eq!(admitted_sessions(&effects), expected, "{qos:?} {topic:?}");
                }
                assert_eq!(policy.reads.load(Relaxed), 2, "one check per matched route");
            }
        }
        // The Will's selection (by ClientID) passes the same check.
        let mut owner = bounded_owner(&routes, 3);
        name_owners(&mut owner);
        owner.set_access(by_identity());
        for (topic, expected) in cases {
            let selected = owner
                .route_index
                .select_client(
                    owner.routes.as_slice(),
                    owner.sessions.as_slice(),
                    &owner.session_by_id,
                    Some(b"1"),
                    topic,
                    Qos::AtLeastOnce,
                    16,
                )
                .unwrap();
            let sessions: Vec<u64> = selected.iter().map(|s| s.session.get()).collect();
            assert_eq!(sessions, expected, "{topic:?}");
        }
    }

    #[test]
    fn fully_covered_recomputed() {
        // Two targets with different rights on the same filters.
        let routes = [
            route(b"a/three/#", 2, Qos::AtLeastOnce, false),
            route(b"a/three/#", 3, Qos::AtLeastOnce, false),
            route(b"a/two/#", 2, Qos::AtLeastOnce, false),
            route(b"a/two/#", 3, Qos::AtLeastOnce, false),
        ];
        // Recovery: routes come before their sessions; the end of recovery
        // computes them under the policy in force.
        let mut owner = bounded_owner(&routes, 3);
        name_owners(&mut owner);
        assert_eq!(covered_flags(&owner), [true; 4]);
        // A swap recomputes every route, each under its own target's
        // principal and ClientID.
        owner.set_access(by_identity());
        assert_eq!(covered_flags(&owner), [false, true, true, false]);
        assert_eq!(owner.route_index.uncovered(), 2);
        // A SUBSCRIBE computes its route under the policy in force.
        owner
            .push_route(route(b"a/two/x", 3, Qos::AtLeastOnce, false))
            .unwrap();
        owner
            .push_route(route(b"a/three/x", 3, Qos::AtLeastOnce, false))
            .unwrap();
        assert_eq!(
            covered_flags(&owner),
            [false, true, true, false, false, true]
        );
        assert_eq!(owner.route_index.uncovered(), 3);
        // A route whose target is unknown is checked per message.
        owner
            .push_route(route(b"a/two/#", 9, Qos::AtLeastOnce, false))
            .unwrap();
        assert_eq!(owner.route_index.uncovered(), 4);
        // Removing routes recounts; swapping back covers everything known.
        owner.remove_routes_of(SessionId::new(9));
        assert_eq!(owner.route_index.uncovered(), 3);
        owner.set_access(alloc::sync::Arc::new(AllowAll));
        assert_eq!(covered_flags(&owner), [true; 6]);
        assert_eq!(owner.route_index.uncovered(), 0);
    }

    #[test]
    fn overlapping_filters_within_work_bound() {
        // 64 filters of one subscriber all match `a/b/c/d/e/f`.
        let levels = ["a", "b", "c", "d", "e", "f"];
        let mut routes = Vec::new();
        for mask in 1u32..64 {
            let filter: alloc::string::String = levels
                .iter()
                .enumerate()
                .map(|(i, l)| if (mask & (1 << i)) != 0 { "+" } else { *l })
                .collect::<Vec<_>>()
                .join("/");
            routes.push(route(filter.as_bytes(), 2, Qos::AtLeastOnce, false));
        }
        routes.push(route(b"#", 2, Qos::AtLeastOnce, false));
        let probe = publish_on(b"a/b/c/d/e/f", Qos::AtLeastOnce, 1, 2);
        let mut allow = bounded_owner(&routes, 2);
        connect_source(&mut allow, 1, 1);
        let mut wide = bounded_owner(&routes, 2);
        let policy = rules(b"a/", &[], None);
        wide.set_access(policy.clone());
        connect_source(&mut wide, 1, 1);
        let (before, after) = (
            allow.routing_work_bound(&probe),
            wide.routing_work_bound(&probe),
        );
        // One read check for each session, not for each filter.
        assert_eq!(after, before + 2 * 4);
        let outcome = wide.step(
            probe,
            TurnGrant {
                work_limit: WorkUnits::new(after + 1_000),
            },
        );
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        assert_eq!(policy.reads.load(Relaxed), 1);
        assert_eq!(admitted_targets(&drain(&mut wide)), 1);
    }

    /// The sessions whose ClientID ends with an even digit read every topic,
    /// the others none; counts the calls and covers the filters it is told.
    struct EvenClients {
        covered: fn(&[u8]) -> bool,
        reads: AtomicUsize,
    }
    impl EvenClients {
        fn reads(client: &[u8]) -> bool {
            client.last().is_some_and(|digit| digit % 2 == 0)
        }
    }
    impl AccessCheck for EvenClients {
        fn can_read(&self, _: Option<&[u8]>, client: &[u8], _: &[u8]) -> bool {
            self.reads.fetch_add(1, Relaxed);
            Self::reads(client)
        }
        fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            true
        }
        fn covers(&self, _: Option<&[u8]>, client: &[u8], filter: &[u8]) -> bool {
            Self::reads(client) && (self.covered)(filter)
        }
    }

    /// The policy is asked once for each session that has a matched filter
    /// not fully covered, however many of its filters match: as many as a
    /// broker holds, of one session or shared among more than the selection
    /// keeps in place, some of the filters covered or none. What is selected
    /// is what the linear selector gives for the routes of the sessions that
    /// may read: the same receivers, at the same QoS, retain flag included.
    #[test]
    fn a_session_is_asked_about_once_whatever_the_filters_that_match() {
        const LEVELS: usize = 14;
        let topic = b"a/a/a/a/a/a/a/a/a/a/a/a/a/a/x";
        // Every choice of `a` or `+` at each level, then `#`.
        let filters: Vec<Vec<u8>> = (0..crate::contract::pubsub::MAX_SUBSCRIPTIONS)
            .map(|mask| {
                let mut filter = Vec::new();
                for level in 0..LEVELS {
                    filter.push(if mask & (1 << level) == 0 { b'a' } else { b'+' });
                    filter.push(b'/');
                }
                filter.push(b'#');
                filter
            })
            .collect();
        let nothing: fn(&[u8]) -> bool = |_| false;
        // Half of the filters of each session below.
        let some: fn(&[u8]) -> bool = |filter| filter[8] == b'a';
        // The first session of the routes, how many hold them, the filters
        // covered for those that may read, and the calls expected.
        for (first, holders, covered, asked) in [
            (2, 1, nothing, 1),
            (3, 1, nothing, 1),
            (2, 40, nothing, 40),
            (2, 1, some, 1),
            (2, 40, some, 40),
        ] {
            let sessions: Vec<Session> = (1..first + holders).map(session).collect();
            let policy = alloc::sync::Arc::new(EvenClients {
                covered,
                reads: AtomicUsize::new(0),
            });
            let routes: Vec<Route> = filters
                .iter()
                .enumerate()
                .map(|(n, filter)| {
                    let target = first + n as u64 % holders;
                    let client = &sessions[target as usize - 1].client_id;
                    let mut route = route(filter, target, Qos::AtMostOnce, false);
                    // Few routes ask for the highest QoS and for the retain
                    // flag, and not the first of their session.
                    if n / holders as usize % 97 == 50 {
                        route.max_qos = Qos::ExactlyOnce;
                        route.options = SubscriptionOptions::from_bits(8).unwrap();
                    }
                    route.fully_covered = policy.covers(None, client.as_slice(), filter);
                    route
                })
                .collect();
            let mut index = RouteIndex {
                access: Access::new(policy.clone()),
                ..RouteIndex::default()
            };
            index.rebuild(&routes);
            let mut session_by_id = SegmentedMap::default();
            for (position, session) in sessions.iter().enumerate() {
                session_by_id.insert(session.id, position);
            }
            let source = SessionId::new(1);
            let qos = Qos::ExactlyOnce;
            let selected = index
                .select(
                    &routes,
                    &sessions,
                    &session_by_id,
                    source,
                    topic,
                    qos,
                    1_024,
                )
                .unwrap();
            let case = (first, holders, asked);
            assert_eq!(policy.reads.load(Relaxed), asked, "{case:?}");
            let readable: Vec<Route> = routes
                .iter()
                .filter(|route| route.target.get() % 2 == 0)
                .cloned()
                .collect();
            let expected =
                reference::select(&readable, &sessions, source, topic, qos, 1_024).unwrap();
            assert_eq!(
                selected.iter().collect::<Vec<_>>(),
                expected.iter().collect::<Vec<_>>(),
                "{case:?}"
            );
            assert!(
                selected
                    .iter()
                    .all(|target| target.qos == Qos::ExactlyOnce && target.rap),
                "{case:?}"
            );
        }
    }

    /// A Will's page is charged the selection a PUBLISH is charged.
    #[test]
    fn a_will_page_is_charged_the_selection_of_a_publish() {
        let mut owner = bounded_owner(&[route(b"a/+", 2, Qos::AtLeastOnce, false)], 2);
        owner.set_access(rules(b"a/", &[], None));
        connect_source(&mut owner, 1, 1);
        let publish = owner
            .cost(&publish_on(b"a/x", Qos::AtLeastOnce, 1, 1))
            .get();
        let page = Input::WillPage {
            effect: EffectId {
                epoch: RunEpoch::new(2),
                owner: LogicalOwnerId::new(0),
                sequence: EffectSeq::new(1),
            },
            items: BoundedVec::from_slice(&[], 0).unwrap(),
            next: None,
            next_due: None,
        };
        assert_eq!(owner.cost(&page).get(), publish + will::PAGE_WORK);
    }

    #[test]
    fn publish_without_write_answered_not_routed_not_closed() {
        let routes = [route(b"#", 2, Qos::AtLeastOnce, false)];
        for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
            let mut owner = bounded_owner(&routes, 2);
            owner.set_access(rules(b"", &[b"#"], Some(b"a/")));
            connect_source(&mut owner, 1, 1);
            let effects = apply(&mut owner, publish_on(b"a/x", qos, 7, 1));
            let id = InboundPacketId::new(7).unwrap();
            // Nothing admitted, stored or routed, and no close.
            assert!(
                effects
                    .iter()
                    .all(|(_, e)| matches!(e, Effect::EmitFrame { .. })),
                "{qos:?}: {effects:?}"
            );
            assert!(owner.pubsub.volatile.is_empty());
            let expected = match qos {
                Qos::AtMostOnce => vec![],
                Qos::AtLeastOnce => vec![OutboundFrame::Puback {
                    packet_id: id,
                    reason: PubackReason::NotAuthorized,
                }],
                Qos::ExactlyOnce => vec![OutboundFrame::Pubrec {
                    packet_id: id,
                    reason: AckReason::NotAuthorized,
                }],
            };
            assert_eq!(frames(&effects), expected, "{qos:?}");
            // A refused QoS 2 PUBLISH leaves no exchange: a PUBREL is
            // answered as for an identifier not in use.
            assert!(owner.slot_of(SessionId::new(1), id).is_none(), "{qos:?}");
            // The connection goes on: an allowed PUBLISH is admitted.
            let effects = apply(&mut owner, publish_on(b"b/x", Qos::AtLeastOnce, 8, 2));
            assert_eq!(admitted_targets(&effects), 1);
        }
    }

    // --- L17 slice E ---

    /// `message_size_limit`: a payload above it is answered (QoS 1 PUBACK,
    /// QoS 2 PUBREC), dropped at QoS 0, never admitted or routed;
    /// the connection goes on. A payload at the limit is admitted.
    #[test]
    fn a_payload_over_message_size_limit_is_answered_not_routed_not_closed() {
        let routes = [route(b"#", 2, Qos::AtLeastOnce, false)];
        // `publish_on` carries the 7 bytes `payload`.
        for qos in [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce] {
            let mut owner = bounded_owner(&routes, 2);
            owner.set_message_size_limit(Some(6));
            connect_source(&mut owner, 1, 1);
            let effects = apply(&mut owner, publish_on(b"a/x", qos, 7, 1));
            let id = InboundPacketId::new(7).unwrap();
            assert!(
                effects
                    .iter()
                    .all(|(_, e)| matches!(e, Effect::EmitFrame { .. })),
                "{qos:?}: {effects:?}"
            );
            assert!(owner.pubsub.volatile.is_empty());
            let expected = match qos {
                Qos::AtMostOnce => vec![],
                Qos::AtLeastOnce => vec![OutboundFrame::Puback {
                    packet_id: id,
                    reason: PubackReason::OverSizeLimit,
                }],
                Qos::ExactlyOnce => vec![OutboundFrame::Pubrec {
                    packet_id: id,
                    reason: AckReason::OverSizeLimit,
                }],
            };
            assert_eq!(frames(&effects), expected, "{qos:?}");
            assert!(owner.slot_of(SessionId::new(1), id).is_none(), "{qos:?}");
            owner.set_message_size_limit(Some(7));
            let effects = apply(&mut owner, publish_on(b"b/x", Qos::AtLeastOnce, 8, 2));
            assert_eq!(admitted_targets(&effects), 1, "{qos:?}");
        }
    }

    #[test]
    fn publish_to_broker_topics_refused_without_rules() {
        let routes = [route(b"$SYS/#", 2, Qos::AtLeastOnce, false)];
        for topic in [&b"$SYS/x"[..], b"$share/g/t"] {
            let mut owner = bounded_owner(&routes, 2);
            connect_source(&mut owner, 1, 1);
            let effects = apply(&mut owner, publish_on(topic, Qos::AtLeastOnce, 3, 1));
            assert_eq!(
                frames(&effects),
                [OutboundFrame::Puback {
                    packet_id: InboundPacketId::new(3).unwrap(),
                    reason: PubackReason::NotAuthorized,
                }],
                "{topic:?}"
            );
        }
    }

    #[test]
    fn refused_answer_waits_for_earlier_answers() {
        let routes = [route(b"#", 2, Qos::AtLeastOnce, false)];
        let mut owner = bounded_owner(&routes, 2);
        owner.set_access(rules(b"", &[b"#"], Some(b"a/")));
        connect_source(&mut owner, 1, 1);
        // An allowed QoS 1 PUBLISH whose admission is not answered yet.
        let effects = apply(&mut owner, publish_on(b"b/x", Qos::AtLeastOnce, 1, 1));
        assert_eq!(admitted_targets(&effects), 1);
        assert!(frames(&effects).is_empty());
        // The refused one behind it waits, unconsumed: its answer would
        // overtake the first.
        let outcome = owner.step_checked(publish_on(b"a/x", Qos::AtLeastOnce, 2, 2), TURN);
        assert!(
            matches!(
                outcome,
                StepOutcome::NeedCapacity {
                    need: CapacityNeed {
                        resource: Resource::ResultSlots,
                        wake: WakeCondition::ResultDelivered,
                        ..
                    },
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert!(drain(&mut owner).is_empty());
    }

    #[test]
    fn a_copy_of_an_open_exchange_follows_its_exchange() {
        let routes = [route(b"#", 2, Qos::AtLeastOnce, false)];
        let mut owner = bounded_owner(&routes, 2);
        connect_source(&mut owner, 1, 1);
        let effects = apply(&mut owner, publish_on(b"b/x", Qos::ExactlyOnce, 1, 1));
        assert_eq!(admitted_targets(&effects), 1);
        // The right is withdrawn while the exchange is open: the copy the
        // client sends again is the same exchange, not a new refusal.
        owner.set_access(rules(b"", &[b"#"], Some(b"b/")));
        let outcome = owner.step_checked(publish_on(b"b/x", Qos::ExactlyOnce, 1, 2), TURN);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{outcome:?}"
        );
        let effects = drain(&mut owner);
        assert!(!frames(&effects).iter().any(|f| matches!(
            f,
            OutboundFrame::Pubrec {
                reason: AckReason::NotAuthorized,
                ..
            }
        )));
        assert!(
            owner
                .slot_of(SessionId::new(1), InboundPacketId::new(1).unwrap())
                .is_some()
        );
    }

    // --- The write check skipped under a policy that allows every write ---

    /// Whether every write is allowed is read from each policy installed:
    /// allow-all, then rules that refuse a topic, then allow-all again. A
    /// PUBLISH is judged under the policy in force when it arrives; a topic
    /// reserved for the broker is refused under every policy.
    #[test]
    fn each_installed_policy_decides_whether_writes_are_checked() {
        let routes = [route(b"#", 2, Qos::AtLeastOnce, false)];
        let mut owner = bounded_owner(&routes, 2);
        connect_source(&mut owner, 1, 1);
        let refusal = |owner: &Owner, topic: &[u8]| {
            let index = owner.session_by_id[&SessionId::new(1)];
            owner.publish_refusal(&owner.sessions.as_slice()[index], topic, 7)
        };
        let not_authorized = Some(PublishRefusal::NotAuthorized);
        owner.set_access(alloc::sync::Arc::new(AllowAll));
        assert_eq!(refusal(&owner, b"a/x"), None);
        assert_eq!(refusal(&owner, b"$SYS/x"), not_authorized);
        owner.set_access(rules(b"", &[b"#"], Some(b"a/")));
        assert_eq!(refusal(&owner, b"a/x"), not_authorized);
        assert_eq!(refusal(&owner, b"b/x"), None);
        owner.set_access(alloc::sync::Arc::new(AllowAll));
        assert_eq!(refusal(&owner, b"a/x"), None);
        assert_eq!(refusal(&owner, b"$share/g/t"), not_authorized);
        // The size limit is read at each PUBLISH, under any policy.
        owner.set_message_size_limit(Some(6));
        assert_eq!(refusal(&owner, b"a/x"), Some(PublishRefusal::OverSizeLimit));
        // A PUBLISH goes through the same decision.
        owner.set_message_size_limit(None);
        owner.set_access(rules(b"", &[b"#"], Some(b"a/")));
        let effects = apply(&mut owner, publish_on(b"a/x", Qos::AtLeastOnce, 2, 1));
        assert_eq!(
            frames(&effects),
            [OutboundFrame::Puback {
                packet_id: InboundPacketId::new(2).unwrap(),
                reason: PubackReason::NotAuthorized,
            }]
        );
    }
}
