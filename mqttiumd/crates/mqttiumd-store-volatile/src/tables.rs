//! O(1) deterministic internal tables for `VolatileStore`.

use std::collections::{BTreeSet, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use mqttiumd_contract::command::{FrozenRecipe, Recipe};
use mqttiumd_contract::flat_map::SegmentedMap;
use mqttiumd_contract::flat_map::shared::{SharedPlaces, View};
use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OperationSeq, Revision, RunEpoch, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_contract::session::{SessionDetachment, SessionExpiry};
use mqttiumd_store_api::{Decision, ReadError, RouteTarget, SessionRecord, SessionState};

use crate::note_end_visited;
use crate::witness::{self, IdentityBounds};

/// Stored receipt recipe: live commits retain the immutable [`FrozenRecipe`]
/// directly without serializing canonical bytes, except for a wide
/// publication, whose targets are in its deliveries: its receipt is retained.
/// Reopened snapshots retain the verified bytes of either.
#[derive(Clone, Debug)]
pub(crate) enum VRecipe {
    Frozen(FrozenRecipe),
    Raw(Arc<[u8]>),
}

impl VRecipe {
    /// What the store keeps of the command `frozen` beside its decision.
    #[inline]
    pub(crate) fn of(frozen: FrozenRecipe) -> Self {
        if frozen.get().is_wide() {
            Self::Raw(Arc::from(witness::receipt_of(&frozen)))
        } else {
            Self::Frozen(frozen)
        }
    }

    #[inline]
    pub(crate) fn is_open_will(&self) -> bool {
        match self {
            Self::Frozen(frozen) => witness::is_open_will_recipe_obj(frozen.get()),
            Self::Raw(bytes) => witness::is_open_will_recipe(bytes),
        }
    }

    #[inline]
    pub(crate) fn canonical_len(&self) -> usize {
        match self {
            Self::Frozen(frozen) => frozen.canonical_len(),
            Self::Raw(bytes) => bytes.len(),
        }
    }

    #[inline]
    pub(crate) fn matches_frozen(&self, other: &FrozenRecipe) -> bool {
        match self {
            Self::Frozen(stored) => stored == other,
            Self::Raw(bytes) => bytes.as_ref() == witness::receipt_of(other).as_slice(),
        }
    }

    pub(crate) fn to_canonical_vec(&self) -> Vec<u8> {
        match self {
            Self::Frozen(frozen) => frozen.to_canonical_bytes(),
            Self::Raw(bytes) => bytes.to_vec(),
        }
    }

    pub(crate) fn receipt_bounds(
        &self,
        operation: OperationId,
        decision: Decision,
    ) -> Result<Option<IdentityBounds>, ReadError> {
        match self {
            Self::Frozen(frozen) => {
                witness::receipt_bounds(operation, &frozen.to_canonical_bytes(), decision)
            }
            Self::Raw(bytes) => witness::receipt_bounds(operation, bytes, decision),
        }
    }
}

const OPENED_NONE: u8 = 0;
const OPENED_HOT: u8 = 1;
const OPENED_FOREIGN: u8 = 2;

/// Compact in-memory session record sharing immutable `client_id` bytes,
/// prefix-stripping active-origin `opened_by` to 8 bytes, and boxing cold
/// detachment metadata (56 B vs 88 B).
#[derive(Clone, Debug)]
pub(crate) struct VSession {
    pub client_id: SharedBytes,
    /// The user the session belongs to; None is the shared anonymous
    /// principal.
    pub owner: Option<SharedBytes>,
    pub revision: Revision,
    pub expiry: SessionExpiry,
    pub detached: Option<Box<SessionDetachment>>,
    opened_by_seq: u64,
    pub state: SessionState,
    opened_by_kind: u8,
}

impl VSession {
    #[inline]
    pub(crate) fn new(
        client_id: SharedBytes,
        owner: Option<SharedBytes>,
        revision: Revision,
        state: SessionState,
        expiry: SessionExpiry,
        detached: Option<Box<SessionDetachment>>,
    ) -> Self {
        Self {
            client_id,
            owner,
            revision,
            expiry,
            detached,
            opened_by_seq: 0,
            state,
            opened_by_kind: OPENED_NONE,
        }
    }

    #[inline]
    pub(crate) fn detached(&self) -> Option<SessionDetachment> {
        self.detached.as_deref().copied()
    }

    #[inline]
    pub(crate) fn has_opened_by(&self) -> bool {
        self.opened_by_kind != OPENED_NONE
    }
}

/// The operation that opened each session.
#[derive(Clone, Debug, Default)]
struct OpenedBy {
    /// The run and owner of most: a row then keeps the sequence only.
    hot_scope: Option<(StoreIncarnation, RunEpoch, LogicalOwnerId)>,
    foreign: OrderedMap<SessionId, OperationId>,
}

impl OpenedBy {
    #[inline]
    fn get(&self, id: SessionId, row: &VSession) -> Option<OperationId> {
        match row.opened_by_kind {
            OPENED_NONE => None,
            OPENED_HOT => {
                let (inc, ep, own) = self.hot_scope?;
                Some(OperationId::new(
                    inc,
                    ep,
                    own,
                    OperationSeq::new(row.opened_by_seq),
                ))
            }
            _ => self.foreign.get(&id).copied(),
        }
    }

    fn record(&self, id: SessionId, row: &VSession) -> SessionRecord {
        SessionRecord {
            client_id: row.client_id.as_slice().to_vec(),
            revision: row.revision,
            state: row.state,
            expiry: row.expiry,
            opened_by: self.get(id, row),
            detached: row.detached(),
            owner: row.owner.as_ref().map(|owner| owner.as_slice().to_vec()),
        }
    }
}

/// Dense session storage indexed by a compact `SegmentedMap<SessionId, u32>` so
/// empty hash slots cost 16 B instead of `size_of::<VSession>()`.
#[derive(Debug)]
pub(crate) struct SessionTable {
    entries: SharedPlaces<(SessionId, VSession)>,
    free: Vec<u32>,
    index: SegmentedMap<SessionId, u32>,
    len: usize,
    opened_by: OpenedBy,
}

impl SessionTable {
    pub(crate) fn new(max_sessions: usize) -> Self {
        Self {
            entries: SharedPlaces::new(),
            free: Vec::new(),
            index: SegmentedMap::with_limit(max_sessions),
            len: 0,
            opened_by: OpenedBy::default(),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(crate) fn get(&self, id: &SessionId) -> Option<&VSession> {
        let &slot = self.index.get(id)?;
        self.entries.get(slot as usize).map(|(_, v)| v)
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, id: &SessionId) -> Option<&mut VSession> {
        let &slot = self.index.get(id)?;
        self.entries.get_mut(slot as usize).map(|(_, v)| v)
    }

    #[inline]
    pub(crate) fn opened_by(&self, id: SessionId, row: &VSession) -> Option<OperationId> {
        self.opened_by.get(id, row)
    }

    #[inline]
    fn encode_opened_by(&mut self, id: SessionId, op: Option<OperationId>) -> (u8, u64) {
        let opened = &mut self.opened_by;
        let Some(op) = op else {
            opened.foreign.remove(&id);
            return (OPENED_NONE, 0);
        };
        let scope = op.scope();
        if scope == *opened.hot_scope.get_or_insert(scope) {
            opened.foreign.remove(&id);
            (OPENED_HOT, op.sequence().get())
        } else {
            opened.foreign.insert(id, op);
            (OPENED_FOREIGN, 0)
        }
    }

    #[inline]
    pub(crate) fn set_opened_by(&mut self, id: SessionId, op: Option<OperationId>) {
        let (kind, seq) = self.encode_opened_by(id, op);
        if let Some(row) = self.get_mut(&id) {
            row.opened_by_kind = kind;
            row.opened_by_seq = seq;
        }
    }

    pub(crate) fn insert(
        &mut self,
        id: SessionId,
        mut row: VSession,
        opened_by: Option<OperationId>,
    ) {
        let (kind, seq) = self.encode_opened_by(id, opened_by);
        row.opened_by_kind = kind;
        row.opened_by_seq = seq;
        if let Some(&slot) = self.index.get(&id) {
            self.entries.put(slot as usize, (id, row));
            return;
        }
        let slot = if let Some(free) = self.free.pop() {
            self.entries.put(free as usize, (id, row));
            free
        } else {
            let slot = self.entries.len() as u32;
            self.entries.push(Some((id, row)));
            slot
        };
        self.index.insert(id, slot);
        self.len += 1;
    }

    pub(crate) fn insert_record(&mut self, id: SessionId, record: &SessionRecord) {
        let client_id = SharedBytes::copy_from(&record.client_id, record.client_id.len())
            .expect("in-memory client_id fits its own length");
        let owner = record.owner.as_ref().map(|owner| {
            SharedBytes::copy_from(owner, owner.len()).expect("in-memory owner fits its own length")
        });
        let row = VSession::new(
            client_id,
            owner,
            record.revision,
            record.state,
            record.expiry,
            record.detached.map(Box::new),
        );
        self.insert(id, row, record.opened_by);
    }

    pub(crate) fn to_record(&self, id: SessionId, row: &VSession) -> SessionRecord {
        self.opened_by.record(id, row)
    }

    pub(crate) fn remove(&mut self, id: &SessionId) -> Option<VSession> {
        let slot = self.index.remove(id)?;
        let (_, removed) = self.entries.take(slot as usize)?;
        if removed.opened_by_kind == OPENED_FOREIGN {
            self.opened_by.foreign.remove(id);
        }
        self.len -= 1;
        if self.len == 0 {
            self.entries.trim();
            self.free.clear();
        } else {
            self.free.push(slot);
        }
        Some(removed)
    }

    #[inline]
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&SessionId, &VSession)> + '_ {
        self.entries.iter().map(|(_, (id, row))| (id, row))
    }

    #[inline]
    pub(crate) fn values(&self) -> impl Iterator<Item = &VSession> + '_ {
        self.iter().map(|(_, row)| row)
    }

    /// The sessions, to read.
    #[inline]
    pub(crate) fn rows(&self) -> SessionRows<'_> {
        SessionRows {
            entries: &self.entries,
            places: &self.index,
            opened_by: &self.opened_by,
            len: self.len,
        }
    }

    /// The same sessions, for the image.
    pub(crate) fn share(&mut self) -> SessionsView {
        SessionsView {
            entries: self.entries.share(),
            len: self.len,
            opened_by: self.opened_by.clone(),
        }
    }
}

/// Sessions to read: those of a [`SessionTable`], or of a [`SessionsView`]
/// and the places found for it.
pub(crate) struct SessionRows<'a> {
    entries: &'a SharedPlaces<(SessionId, VSession)>,
    places: &'a SegmentedMap<SessionId, u32>,
    opened_by: &'a OpenedBy,
    pub(crate) len: usize,
}

impl<'a> SessionRows<'a> {
    #[inline]
    pub(crate) fn get(&self, id: &SessionId) -> Option<&'a VSession> {
        let &slot = self.places.get(id)?;
        self.entries.get(slot as usize).map(|(_, row)| row)
    }

    /// In no order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (SessionId, &'a VSession)> + use<'a> {
        self.entries.iter().map(|(_, (id, row))| (*id, row))
    }

    #[inline]
    pub(crate) fn opened_by(&self, id: SessionId, row: &VSession) -> Option<OperationId> {
        self.opened_by.get(id, row)
    }
}

/// The sessions a [`SessionTable`] had when it was shared.
pub(crate) struct SessionsView {
    entries: View<SharedPlaces<(SessionId, VSession)>>,
    len: usize,
    opened_by: OpenedBy,
}

impl SessionsView {
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    /// The place of each session, for [`rows`](Self::rows): the index of the
    /// table is not shared.
    pub(crate) fn places(&self) -> SegmentedMap<SessionId, u32> {
        let mut places = SegmentedMap::with_limit(self.len);
        for (place, (id, _)) in self.entries.iter() {
            places.insert(*id, place as u32);
        }
        places
    }

    pub(crate) fn rows<'a>(&'a self, places: &'a SegmentedMap<SessionId, u32>) -> SessionRows<'a> {
        SessionRows {
            entries: &self.entries,
            places,
            opened_by: &self.opened_by,
            len: self.len,
        }
    }

    /// In no order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (SessionId, &VSession)> + '_ {
        self.entries.iter().map(|(_, (id, row))| (*id, row))
    }

    pub(crate) fn record(&self, id: SessionId, row: &VSession) -> SessionRecord {
        self.opened_by.record(id, row)
    }
}

/// The subscribers of one filter, each session once, in the order they
/// subscribed, which is the order they are read in. One subscriber is found
/// or leaves whatever number the others are: a list of at most `FEW` is
/// searched, a longer one knows the place of each session.
#[derive(Clone, Debug)]
pub(crate) enum RouteTargets {
    Few(Vec<RouteTarget>),
    Many(Box<PlacedTargets>),
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PlacedTargets {
    /// The subscribers, by the place each took.
    order: OrderedMap<u64, RouteTarget>,
    places: OrderedMap<SessionId, u64>,
    next: u64,
}

impl PlacedTargets {
    fn push(&mut self, target: RouteTarget) {
        self.places.insert(target.session, self.next);
        self.order.insert(self.next, target);
        self.next += 1;
    }
}

impl Default for RouteTargets {
    fn default() -> Self {
        Self::Few(Vec::new())
    }
}

impl FromIterator<RouteTarget> for RouteTargets {
    fn from_iter<T: IntoIterator<Item = RouteTarget>>(targets: T) -> Self {
        let mut list = Self::default();
        for target in targets {
            list.push(target);
        }
        list
    }
}

impl RouteTargets {
    pub(crate) const FEW: usize = 32;

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Few(list) => list.len(),
            Self::Many(placed) => placed.order.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &RouteTarget> + '_ {
        let (few, many) = match self {
            Self::Few(list) => (Some(list.iter()), None),
            Self::Many(placed) => (None, Some(placed.order.values())),
        };
        few.into_iter().flatten().chain(many.into_iter().flatten())
    }

    pub(crate) fn get(&self, session: SessionId) -> Option<&RouteTarget> {
        match self {
            Self::Few(list) => list.iter().find(|target| target.session == session),
            Self::Many(placed) => placed.order.get(placed.places.get(&session)?),
        }
    }

    /// `target`, whose session has no place, takes the last one.
    pub(crate) fn push(&mut self, target: RouteTarget) {
        match self {
            Self::Few(list) if list.len() < Self::FEW => list.push(target),
            Self::Few(list) => {
                let mut placed = PlacedTargets::default();
                for target in list.drain(..).chain([target]) {
                    placed.push(target);
                }
                *self = Self::Many(Box::new(placed));
            }
            Self::Many(placed) => placed.push(target),
        }
    }

    /// `target` in the place its session has, or in the last one.
    pub(crate) fn set(&mut self, target: RouteTarget) {
        let held = match self {
            Self::Few(list) => list.iter_mut().find(|held| held.session == target.session),
            Self::Many(placed) => placed
                .places
                .get(&target.session)
                .and_then(|place| placed.order.get_mut(place)),
        };
        match held {
            Some(held) => *held = target,
            None => self.push(target),
        }
    }

    /// `session`, if it has a place, leaves it. Whether it had one.
    pub(crate) fn remove(&mut self, session: SessionId) -> bool {
        match self {
            Self::Few(list) => {
                note_end_visited(list.len());
                let place = list.iter().position(|target| target.session == session);
                place.map(|place| list.remove(place)).is_some()
            }
            Self::Many(placed) => {
                note_end_visited(1);
                let place = placed.places.remove(&session);
                place
                    .and_then(|place| placed.order.remove(&place))
                    .is_some()
            }
        }
    }
}

/// The pending deliveries of a session, in the order it is served
/// (`WorkCursor`).
///
/// Live traffic, whose deliveries commit one after the other, stays in
/// `Small(VecDeque)` with O(1) push-back and O(1) pop-front and zero
/// allocations after warm-up, spilling cleanly to `Large(BTreeSet)` only when
/// a session accumulates more than `PROMOTE_THRESHOLD` obligations.
#[derive(Clone, Debug)]
pub(crate) enum SessionObligations {
    Small(VecDeque<WorkCursor>),
    Large(BTreeSet<WorkCursor>),
}

impl Default for SessionObligations {
    #[inline]
    fn default() -> Self {
        Self::Small(VecDeque::new())
    }
}

impl SessionObligations {
    const PROMOTE_THRESHOLD: usize = 128;

    #[inline]
    pub(crate) fn insert(&mut self, place: WorkCursor) {
        match self {
            Self::Small(q) => {
                if q.back().is_none_or(|b| *b < place) {
                    q.push_back(place);
                } else if q.back() == Some(&place) {
                    return;
                } else {
                    let pos = q.partition_point(|x| *x < place);
                    if q.get(pos) == Some(&place) {
                        return;
                    }
                    q.insert(pos, place);
                }
                if q.len() > Self::PROMOTE_THRESHOLD {
                    let set: BTreeSet<WorkCursor> = q.drain(..).collect();
                    *self = Self::Large(set);
                }
            }
            Self::Large(set) => {
                set.insert(place);
            }
        }
    }

    #[inline]
    pub(crate) fn remove(&mut self, place: &WorkCursor) -> bool {
        match self {
            Self::Small(q) => {
                if q.front() == Some(place) {
                    q.pop_front();
                    return true;
                }
                if q.back() == Some(place) {
                    q.pop_back();
                    return true;
                }
                let pos = q.partition_point(|x| x < place);
                if q.get(pos) == Some(place) {
                    q.remove(pos);
                    true
                } else {
                    false
                }
            }
            Self::Large(set) => set.remove(place),
        }
    }

    pub(crate) fn deliveries(&self) -> Vec<DeliveryId> {
        match self {
            Self::Small(q) => q.iter().map(|place| place.delivery).collect(),
            Self::Large(set) => set.iter().map(|place| place.delivery).collect(),
        }
    }

    pub(crate) fn iter_after(&self, after: Option<WorkCursor>) -> SessionObligationIter<'_> {
        match self {
            Self::Small(q) => {
                let start = match after {
                    None => 0,
                    Some(prev) => q.partition_point(|x| *x <= prev),
                };
                SessionObligationIter::Small(q, start)
            }
            Self::Large(set) => {
                let range = match after {
                    None => (Bound::Unbounded, Bound::Unbounded),
                    Some(prev) => (Bound::Excluded(prev), Bound::Unbounded),
                };
                SessionObligationIter::Large(set.range(range))
            }
        }
    }
}

pub(crate) enum SessionObligationIter<'a> {
    Small(&'a VecDeque<WorkCursor>, usize),
    Large(std::collections::btree_set::Range<'a, WorkCursor>),
}

impl Iterator for SessionObligationIter<'_> {
    type Item = WorkCursor;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        #[cfg(test)]
        crate::order::STEPS.with(|steps| steps.set(steps.get() + 1));
        match self {
            Self::Small(q, idx) => {
                let item = q.get(*idx).copied()?;
                *idx += 1;
                Some(item)
            }
            Self::Large(range) => range.next().copied(),
        }
    }
}

/// What comes before the sequence of an operation.
type Scope = (StoreIncarnation, RunEpoch, LogicalOwnerId);

/// The entries of `ring`, whose first place is `base`, from the sequence
/// `first` to `last`.
fn entries<V>(
    (incarnation, epoch, owner): Scope,
    base: u64,
    ring: &SharedPlaces<V>,
    (first, last): (u64, u64),
) -> impl Iterator<Item = (OperationId, &V)> {
    let last = last.min(base.saturating_add(ring.len() as u64));
    (first.max(base)..=last).filter_map(move |seq| {
        let id = OperationId::new(incarnation, epoch, owner, OperationSeq::new(seq));
        Some((id, ring.get((seq - base) as usize)?))
    })
}

/// One active owner's direct-indexed ring slice inside [`OriginOpTable`].
/// The first place, if there is one, has an entry.
#[derive(Debug)]
struct OwnerRing<V> {
    scope: Scope,
    base: u64,
    ring: SharedPlaces<V>,
}

impl<V> OwnerRing<V> {
    /// The place of `seq`, if it is one of the ring.
    #[inline]
    fn place(&self, seq: u64) -> Option<usize> {
        // Compared in u64 before it is narrowed: on a 32-bit target a
        // sequence 2^32 past an entry must not reach that entry.
        let place = seq.checked_sub(self.base)?;
        (place < self.ring.len() as u64).then_some(place as usize)
    }

    #[inline]
    fn get(&self, seq: u64) -> Option<&V> {
        self.ring.get(self.place(seq)?)
    }

    /// The sequence after the last place.
    #[inline]
    fn end(&self) -> u64 {
        self.base.saturating_add(self.ring.len() as u64)
    }

    /// Removes the entry of `seq`, read by `f` where it is and dropped there
    /// rather than moved out; `false` when there is none.
    #[inline]
    fn discard_with(&mut self, seq: u64, f: impl FnOnce(&V)) -> bool {
        let Some(place) = self.place(seq) else {
            return false;
        };
        let Some(value) = self.ring.get(place) else {
            return false;
        };
        f(value);
        self.ring.clear(place);
        self.base = self.base.saturating_add(self.ring.trim() as u64);
        true
    }
}

/// Active-origin direct-indexed ring table for `VolatileStore::operations`
/// keyed by `LogicalOwnerId`, with an ordered map for historical or
/// non-contiguous sequences.
#[derive(Debug)]
pub(crate) struct OriginOpTable<V> {
    hot: Vec<OwnerRing<V>>,
    hot_len: usize,
    cold: OrderedMap<OperationId, V>,
}

impl<V> OriginOpTable<V> {
    const MAX_GAP_PAD: u64 = 64;
    const MAX_HOT_OWNERS: usize = 32;

    pub(crate) fn new() -> Self {
        Self {
            hot: Vec::new(),
            hot_len: 0,
            cold: OrderedMap::default(),
        }
    }

    #[inline]
    fn find_hot(&self, scope: Scope) -> Option<usize> {
        // Common case: a few owners, scanned linearly.
        self.hot.iter().position(|r| r.scope == scope)
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.hot_len + self.cold.len()
    }

    #[inline]
    pub(crate) fn get(&self, key: &OperationId) -> Option<&V> {
        if let Some(idx) = self.find_hot(key.scope())
            && let Some(value) = self.hot[idx].get(key.sequence().get())
        {
            return Some(value);
        }
        if self.cold.is_empty() {
            None
        } else {
            self.get_cold(key)
        }
    }

    #[cold]
    #[inline(never)]
    fn get_cold(&self, key: &OperationId) -> Option<&V> {
        self.cold.get(key)
    }

    #[inline]
    pub(crate) fn contains_key(&self, key: &OperationId) -> bool {
        self.get(key).is_some()
    }

    pub(crate) fn for_each_in_scope_range<E>(
        &self,
        scope: Scope,
        start: OperationSeq,
        end: OperationSeq,
        mut f: impl FnMut(OperationId, &V) -> Result<(), E>,
    ) -> Result<(), E> {
        if start > end {
            return Ok(());
        }
        let owner = self.find_hot(scope).map(|idx| &self.hot[idx]);
        let mut hot = owner.into_iter().flat_map(|owner| {
            let span = (start.get(), end.get());
            entries(owner.scope, owner.base, &owner.ring, span)
        });
        if self.cold.is_empty() {
            return hot.try_for_each(|(id, value)| f(id, value));
        }
        let (incarnation, epoch, logical) = scope;
        let at = |seq| OperationId::new(incarnation, epoch, logical, seq);
        let cold = self.cold.between(at(start), at(end));
        let mut items: Vec<_> = hot.chain(cold).collect();
        items.sort_unstable_by_key(|(id, _)| *id);
        items.into_iter().try_for_each(|(id, value)| f(id, value))
    }

    pub(crate) fn keys(&self) -> Vec<OperationId> {
        self.iter_ordered().into_iter().map(|(id, _)| id).collect()
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> + '_ {
        let hot = self.hot.iter().flat_map(|owner| owner.ring.iter());
        hot.map(|(_, value)| value).chain(self.cold.values())
    }

    pub(crate) fn iter_ordered(&self) -> Vec<(OperationId, &V)> {
        let hot = self.hot.iter().map(|r| (r.scope, r.base, &r.ring));
        ordered(self.len(), hot, &self.cold)
    }
}

/// Every operation, in order.
fn ordered<'a, V: 'a>(
    len: usize,
    hot: impl Iterator<Item = (Scope, u64, &'a SharedPlaces<V>)>,
    cold: &'a OrderedMap<OperationId, V>,
) -> Vec<(OperationId, &'a V)> {
    let mut out = Vec::with_capacity(len);
    for (scope, base, ring) in hot {
        out.extend(entries(scope, base, ring, (0, u64::MAX)));
    }
    out.extend(cold.iter().map(|(id, value)| (*id, value)));
    if !out.is_sorted_by_key(|(id, _)| *id) {
        out.sort_unstable_by_key(|(id, _)| *id);
    }
    out
}

impl<V: Clone> OriginOpTable<V> {
    /// The common insertion appends the next sequence of a hot owner while
    /// nothing is cold; every other case is `insert_slow`.
    #[inline]
    pub(crate) fn insert(&mut self, key: OperationId, value: V) -> Option<V> {
        if self.cold.is_empty()
            && let Some(idx) = self.find_hot(key.scope())
            && self.hot[idx].end() == key.sequence().get()
        {
            self.hot[idx].ring.push(Some(value));
            self.hot_len += 1;
            return None;
        }
        self.insert_slow(key, value)
    }

    #[cold]
    #[inline(never)]
    fn insert_slow(&mut self, key: OperationId, value: V) -> Option<V> {
        let scope = key.scope();
        let seq = key.sequence().get();
        let idx = match self.find_hot(scope) {
            Some(idx) => idx,
            None if self.hot.len() < Self::MAX_HOT_OWNERS => {
                self.hot.push(OwnerRing {
                    scope,
                    base: seq,
                    ring: SharedPlaces::new(),
                });
                self.hot.len() - 1
            }
            None => return self.cold.insert(key, value),
        };
        let owner = &mut self.hot[idx];
        if owner.ring.is_empty() {
            owner.base = seq;
        }
        if let Some(place) = owner.place(seq) {
            let prev = owner.ring.put(place, value);
            if prev.is_some() {
                return prev;
            }
            self.hot_len += 1;
            return self.cold.remove(&key);
        }
        let end = owner.end();
        if seq < end || seq - end > Self::MAX_GAP_PAD {
            return self.cold.insert(key, value);
        }
        for gap in end..seq {
            let gap = OperationId::new(scope.0, scope.1, scope.2, OperationSeq::new(gap));
            let promoted = self.cold.remove(&gap);
            self.hot_len += usize::from(promoted.is_some());
            owner.ring.push(promoted);
        }
        owner.ring.push(Some(value));
        self.hot_len += 1;
        self.cold.remove(&key)
    }

    /// Removes the entry of `key`, read by `f` first: a hot entry is read
    /// in place and dropped there, never moved out; `false` when there is
    /// none.
    #[inline]
    pub(crate) fn discard_with(&mut self, key: &OperationId, f: impl FnOnce(&V)) -> bool {
        let mut f = Some(f);
        let mut read = |value: &V| {
            if let Some(f) = f.take() {
                f(value);
            }
        };
        if let Some(idx) = self.find_hot(key.scope())
            && self.hot[idx].discard_with(key.sequence().get(), &mut read)
        {
            self.hot_len -= 1;
            return true;
        }
        if self.cold.is_empty() {
            return false;
        }
        let removed = self.cold.remove(key);
        removed.as_ref().map(read).is_some()
    }

    /// The same operations, for the image.
    pub(crate) fn share(&mut self) -> OperationsView<V> {
        let share = |owner: &mut OwnerRing<V>| (owner.scope, owner.base, owner.ring.share());
        OperationsView {
            hot: self.hot.iter_mut().map(share).collect(),
            cold: self.cold.clone(),
            len: self.len(),
        }
    }
}

/// The operations an [`OriginOpTable`] had when it was shared.
pub(crate) struct OperationsView<V> {
    hot: Vec<(Scope, u64, View<SharedPlaces<V>>)>,
    cold: OrderedMap<OperationId, V>,
    pub(crate) len: usize,
}

impl<V> OperationsView<V> {
    pub(crate) fn values(&self) -> impl Iterator<Item = &V> + '_ {
        let hot = self.hot.iter().flat_map(|(_, _, ring)| ring.iter());
        hot.map(|(_, value)| value).chain(self.cold.values())
    }

    pub(crate) fn iter_ordered(&self) -> Vec<(OperationId, &V)> {
        let hot = self
            .hot
            .iter()
            .map(|(scope, base, ring)| (*scope, *base, &**ring));
        ordered(self.len, hot, &self.cold)
    }
}

/// Helper to check whether a recipe is an open-will lifecycle command.
#[inline]
pub(crate) fn is_open_will(recipe: &Recipe) -> bool {
    witness::is_open_will_recipe_obj(recipe)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mqttiumd_contract::ids::{PublicationId, PublicationSeq};
    use mqttiumd_contract::packet::Qos;
    use mqttiumd_contract::pubsub::SubscriptionOptions;

    use super::*;

    /// What `discard_with` read of the entry it removed.
    fn discarded<V: Copy>(table: &mut OriginOpTable<V>, key: &OperationId) -> Option<V> {
        let mut read = None;
        table.discard_with(key, |value| read = Some(*value));
        read
    }

    fn op(epoch: u64, seq: u64) -> OperationId {
        OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(epoch),
            LogicalOwnerId::new(0),
            OperationSeq::new(seq),
        )
    }

    /// Against an ordered set: a row that does not go last, as one of a
    /// replay, takes its place among the others, in both forms of the table.
    #[test]
    fn the_deliveries_of_a_session_are_those_of_an_ordered_set() {
        let place = |order_rev, publication| WorkCursor {
            order_rev: Revision::new(order_rev),
            delivery: DeliveryId {
                publication: PublicationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(1),
                    LogicalOwnerId::new(0),
                    PublicationSeq::new(publication),
                ),
                index: 0,
            },
        };
        let mut rows = SessionObligations::default();
        let mut model = BTreeSet::new();
        for step in 0..2 * SessionObligations::PROMOTE_THRESHOLD as u64 {
            // The live ones go last; every third is of an earlier revision.
            let row = place(if step % 3 == 2 { step / 2 } else { step }, 1_000 - step);
            rows.insert(row);
            model.insert(row);
            if step % 4 == 3 {
                let gone = *model.iter().nth(model.len() / 2).expect("a row");
                assert!(model.remove(&gone) && rows.remove(&gone) && !rows.remove(&gone));
            }
            assert!(rows.iter_after(None).eq(model.iter().copied()));
            let after = (Bound::Excluded(row), Bound::Unbounded);
            assert!(rows.iter_after(Some(row)).eq(model.range(after).copied()));
        }
        assert!(matches!(rows, SessionObligations::Large(_)));
    }

    /// Against a plain list searched from end to end: the same subscribers,
    /// in the same order, whatever joins, changes, leaves or comes back.
    #[test]
    fn the_subscribers_of_a_filter_are_those_of_a_plain_list() {
        let mut targets = RouteTargets::default();
        let mut list: Vec<RouteTarget> = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut longest = 0;
        for step in 0..40_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let target = RouteTarget {
                session: SessionId::new(state >> 32 & 63),
                qos: [Qos::AtMostOnce, Qos::AtLeastOnce][usize::from(state & 1 << 40 != 0)],
                options: SubscriptionOptions::DEFAULT,
            };
            let held = list.iter().position(|t| t.session == target.session);
            assert_eq!(targets.get(target.session), held.map(|n| &list[n]));
            if state % 8 < 5 {
                targets.set(target);
                match held {
                    Some(n) => list[n] = target,
                    None => list.push(target),
                }
            } else {
                assert_eq!(targets.remove(target.session), held.is_some());
                held.map(|n| list.remove(n));
            }
            assert!(targets.iter().eq(&list), "{targets:?} for {list:?}");
            assert_eq!(
                (targets.len(), targets.is_empty()),
                (list.len(), list.is_empty())
            );
            longest = longest.max(list.len());
            if step % 1_000 == 0 {
                targets = list.iter().copied().collect();
            }
            if step % 7_000 == 0 {
                (targets, list) = Default::default();
            }
        }
        assert!(longest > RouteTargets::FEW);
    }

    /// Audit B6: two sequences of one scope 2^32 apart, the first hot, the
    /// second cold. Removing the second reads and removes it only. On a
    /// 64-bit target this holds by construction (no narrowing truncates);
    /// on a 32-bit one it discriminates the narrowing of the offset.
    #[test]
    fn a_removal_does_not_reach_an_entry_two_to_the_32_before_it() {
        let mut table = OriginOpTable::new();
        let near = op(1, 5);
        let far = op(1, 5 + (1u64 << 32));
        assert_eq!(table.insert(near, 1u32), None);
        assert_eq!(table.insert(far, 2u32), None);
        assert_eq!(table.len(), 2);
        assert_eq!(discarded(&mut table, &far), Some(2));
        assert_eq!(table.get(&near), Some(&1));
        assert_eq!(table.get(&far), None);
        assert_eq!(table.len(), 1);
    }

    #[test]
    fn origin_op_table_cold_entry_not_shadowed_when_ring_pads_across_it() {
        let mut table = OriginOpTable::new();
        for s in 1..=559 {
            assert_eq!(table.insert(op(1, s), s), None);
        }
        // Control-lane op arrives > MAX_GAP_PAD (64) ahead of ring end -> spills into cold.
        assert_eq!(table.insert(op(1, 624), 624), None);
        assert_eq!(table.get(&op(1, 624)), Some(&624));

        // Ordinary lane catches up to 623, then 625 arrives padding across slot 624.
        for s in 560..=623 {
            assert_eq!(table.insert(op(1, s), s), None);
        }
        assert_eq!(table.insert(op(1, 625), 625), None);

        // 624 must remain visible, removable, and present in range scans without duplicates.
        assert_eq!(table.get(&op(1, 624)), Some(&624));
        assert_eq!(table.len(), 625);
        let mut range_seqs = Vec::new();
        let _ = table.for_each_in_scope_range(
            op(1, 1).scope(),
            OperationSeq::new(620),
            OperationSeq::new(625),
            |id, &v| -> Result<(), ()> {
                range_seqs.push((id.sequence().get(), v));
                Ok(())
            },
        );
        assert_eq!(
            range_seqs,
            vec![
                (620, 620),
                (621, 621),
                (622, 622),
                (623, 623),
                (624, 624),
                (625, 625)
            ]
        );
        assert_eq!(discarded(&mut table, &op(1, 624)), Some(624));
        assert_eq!(table.get(&op(1, 624)), None);
        assert_eq!(table.len(), 624);
    }

    #[test]
    fn origin_op_table_matches_btreemap_under_out_of_order_gaps() {
        let mut table = OriginOpTable::new();
        let mut oracle = BTreeMap::new();
        let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng
        };
        let mut frontier = 1u64;
        for step in 0..10_000u64 {
            let mode = next() % 10;
            if mode < 6 {
                // Insert near frontier or with an out-of-order jump up to 160.
                let jump = if next() % 5 == 0 {
                    (next() % 160) + 1
                } else {
                    next() % 16
                };
                let seq = frontier + jump;
                let k = op(1, seq);
                assert_eq!(table.insert(k, step), oracle.insert(k, step));
            } else if mode < 9 {
                // Remove from frontier or random recent key.
                let seq = frontier + (next() % 128);
                let k = op(1, seq);
                assert_eq!(discarded(&mut table, &k), oracle.remove(&k));
                if next() % 4 == 0 {
                    for s in frontier..frontier + 8 {
                        let fk = op(1, s);
                        assert_eq!(discarded(&mut table, &fk), oracle.remove(&fk));
                    }
                    frontier += 8;
                }
            } else {
                let seq = frontier + (next() % 180);
                let k = op(1, seq);
                assert_eq!(table.get(&k), oracle.get(&k));
            }
            assert_eq!(table.len(), oracle.len());
            if step % 500 == 0 {
                let ordered: Vec<_> = table
                    .iter_ordered()
                    .into_iter()
                    .map(|(k, &v)| (k, v))
                    .collect();
                let expected: Vec<_> = oracle.iter().map(|(&k, &v)| (k, v)).collect();
                assert_eq!(ordered, expected);
            }
        }
        let ordered: Vec<_> = table
            .iter_ordered()
            .into_iter()
            .map(|(k, &v)| (k, v))
            .collect();
        let expected: Vec<_> = oracle.iter().map(|(&k, &v)| (k, v)).collect();
        assert_eq!(ordered, expected);
    }

    #[test]
    fn origin_op_table_multi_owner_matches_btreemap_under_concurrent_gaps() {
        let mut table = OriginOpTable::new();
        let mut oracle = BTreeMap::new();
        let mut rng: u64 = 0x517c_c1b7_2722_0a95;
        let mut next = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            rng
        };
        let make_op = |owner: u64, seq: u64| {
            OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(owner),
                OperationSeq::new(seq),
            )
        };
        let mut frontiers = [1u64; 4];
        for step in 0..10_000u64 {
            let owner = (next() % 4) as usize;
            let mode = next() % 10;
            if mode < 6 {
                let jump = if next() % 6 == 0 {
                    (next() % 140) + 1
                } else {
                    next() % 12
                };
                let k = make_op(owner as u64, frontiers[owner] + jump);
                assert_eq!(table.insert(k, step), oracle.insert(k, step));
            } else if mode < 9 {
                let k = make_op(owner as u64, frontiers[owner] + (next() % 100));
                assert_eq!(discarded(&mut table, &k), oracle.remove(&k));
                if next() % 4 == 0 {
                    for s in frontiers[owner]..frontiers[owner] + 6 {
                        let fk = make_op(owner as u64, s);
                        assert_eq!(discarded(&mut table, &fk), oracle.remove(&fk));
                    }
                    frontiers[owner] += 6;
                }
            } else {
                let lo = frontiers[owner];
                let hi = lo + 40;
                let mut got = Vec::new();
                let _ = table.for_each_in_scope_range(
                    make_op(owner as u64, 1).scope(),
                    OperationSeq::new(lo),
                    OperationSeq::new(hi),
                    |id, &v| -> Result<(), ()> {
                        got.push((id, v));
                        Ok(())
                    },
                );
                let want: Vec<_> = oracle
                    .iter()
                    .filter(|(id, _)| {
                        id.owner() == LogicalOwnerId::new(owner as u64)
                            && id.sequence().get() >= lo
                            && id.sequence().get() <= hi
                    })
                    .map(|(&id, &v)| (id, v))
                    .collect();
                assert_eq!(got, want);
            }
            assert_eq!(table.len(), oracle.len());
        }
        let ordered: Vec<_> = table
            .iter_ordered()
            .into_iter()
            .map(|(k, &v)| (k, v))
            .collect();
        let expected: Vec<_> = oracle.iter().map(|(&k, &v)| (k, v)).collect();
        assert_eq!(ordered, expected);
    }
}
