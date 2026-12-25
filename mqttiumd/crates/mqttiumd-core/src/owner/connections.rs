//! Online connections receiving outgoing deliveries, indexed by generation,
//! active work-page read, and sparse pagination watermarks.
use super::pubsub::carried_bytes;
use crate::contract::capacity::{AllocationFailed, BoundedVec};
use crate::contract::flat_map::{ScopedSeqMap, SegmentedMap};
use crate::contract::ids::{
    ConnectionGeneration, DeliveryId, EffectId, LogicalOwnerId, PublicationId, PublicationSeq,
    Revision, RunEpoch, SessionId, StoreIncarnation,
};
use crate::contract::pubsub::{WORK_PAGE_LIMIT, WorkCursor, WorkItem};
use crate::contract::step::CoreFault;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::num::NonZeroU32;

/// Upper bound on distinct dirty publications tracked per active `LoadWork`.
/// Strictly exceeds `WORK_PAGE_LIMIT` (8): when more than `DIRTY_SET_CAP`
/// distinct publications commit during one load and every kept publication
/// `<= bound` appears in `items`, the pigeonhole principle guarantees at least
/// one kept publication lies strictly above `bound`, hence every elided
/// (larger) publication also lies strictly above `bound`.
const DIRTY_SET_CAP: usize = 16;

/// Dirty notifications observed while a `LoadWork` read is in flight.
#[derive(Clone, Debug)]
enum DirtyDuringLoad {
    /// Unbounded invalidation (retained replay, Will, Subscribe, shard dirty
    /// without publication identity).
    Any,
    /// Bounded ascending set of the smallest distinct `PublicationId`s
    /// committed while this read was in flight, plus whether larger
    /// publications were elided past `DIRTY_SET_CAP`.
    Pubs {
        smallest: Vec<PublicationId>,
        overflowed: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct DirtyCheck {
    missed: bool,
    has_above: bool,
}

impl DirtyDuringLoad {
    fn check(dirty: Option<&Self>, bound: Option<PublicationId>, items: &[WorkItem]) -> DirtyCheck {
        match dirty {
            None => DirtyCheck {
                missed: false,
                has_above: false,
            },
            Some(Self::Any) => DirtyCheck {
                missed: true,
                has_above: true,
            },
            Some(Self::Pubs {
                smallest,
                overflowed,
            }) => {
                if smallest.is_empty() {
                    return DirtyCheck {
                        missed: false,
                        has_above: false,
                    };
                }
                if *overflowed && items.len() >= DIRTY_SET_CAP {
                    return DirtyCheck {
                        missed: true,
                        has_above: true,
                    };
                }
                let Some(b) = bound else {
                    return DirtyCheck {
                        missed: false,
                        has_above: true,
                    };
                };
                let mut missed = false;
                let mut has_above = *overflowed;
                for &p in smallest {
                    if p > b {
                        has_above = true;
                        break;
                    }
                    if !items.iter().any(|item| item.delivery.publication == p) {
                        missed = true;
                        break;
                    }
                }
                DirtyCheck { missed, has_above }
            }
        }
    }
}

/// What a read of outgoing work takes of the room of the stored messages,
/// before it is asked for, when the length of the next one is not known.
pub(super) const PAGE_BYTES: u64 = 64 * 1024;

/// A read of outgoing work in flight on a connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Read {
    pub(super) effect: EffectId,
    pub(super) session: SessionId,
    pub(super) after: Option<WorkCursor>,
    /// The room it took: its page holds no more, in rows and in bytes.
    pub(super) rows: u32,
    pub(super) bytes: u64,
    pub(super) invalidated: bool,
    /// Asked for while the lease of the session is published
    /// (`Owner::shard_lease_published`): its page only gives their content
    /// back to the messages that the shard knows.
    pub(super) known_only: bool,
}

/// Whether a read that begins after `after` may bring back the row that
/// finished at `done`. The place of a claim made with its admission can be
/// below its exact one, and a page can end on the exact one of another: the
/// place alone does not tell that the row is before the read. Such claims
/// commit in the order of their identities, and every other row has its
/// exact place: before by both, it is before.
fn read_may_hold(done: WorkCursor, after: Option<WorkCursor>) -> bool {
    after.is_none_or(|after| done >= after || done.delivery >= after.delivery)
}

/// The place before every row of `order_rev`.
fn before_all_of(order_rev: Revision) -> WorkCursor {
    let publication = PublicationId::new(
        StoreIncarnation::new(0),
        RunEpoch::new(0),
        LogicalOwnerId::new(0),
        PublicationSeq::new(0),
    );
    WorkCursor {
        order_rev,
        delivery: DeliveryId {
            publication,
            index: 0,
        },
    }
}

/// Per-connection outgoing delivery settings and catch-up flags.
/// Pagination cursors (`after_by_gen`, `known_through_by_gen`,
/// `loading_by_gen`) live in sparse side maps on [`Connections`] so idle
/// connections remain compact.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Connection {
    pub(super) generation: ConnectionGeneration,
    pub(super) last_qos0_ingress: u64,
    pub(super) maximum_packet_size: u32,
    pub(super) receive_maximum: u16,
    pub(super) rescan_needed: bool,
    pub(super) caught_up: bool,
    pub(super) dirty_during_load: bool,
    /// Its place in `Connections::unread`, which alone writes this, or
    /// `NOT_UNREAD`.
    pub(super) unread: u32,
    /// Whether the lease of the session is published
    /// (`Owner::shard_lease_published`).
    pub(super) leased: bool,
    /// Whether the owner that sends to this connection knows it: this one, or
    /// the delivery shard that was told of it (`Owner::shard_attached`). Not
    /// once its client no longer reads.
    pub(super) attached: bool,
    /// Its client no longer reads (`Owner::connection_leaves`).
    pub(super) leaves: bool,
    /// It is owed the SUBACK of several requests (`Owner::owe_suback`).
    pub(super) suback_owed: bool,
}

/// See `Connection::unread`.
pub(super) const NOT_UNREAD: u32 = u32::MAX;

/// What a page says of the next one.
#[derive(Clone, Copy, Debug, Default)]
struct NextPage {
    /// What its first message counts, when the page ended before it for want of
    /// bytes (`WorkPage::left_out`).
    left_out: u64,
    /// What the longest message of the page counts.
    longest: u64,
}

/// Encapsulated table of online outgoing connections and all derived indices.
#[derive(Debug)]
pub(super) struct Connections {
    rows: BoundedVec<Connection>,
    /// Those that have something to read and no read in flight.
    unread: Vec<ConnectionGeneration>,
    by_generation: SegmentedMap<ConnectionGeneration, usize>,
    by_loading_effect: ScopedSeqMap<EffectId, usize>,
    after_by_gen: SegmentedMap<ConnectionGeneration, WorkCursor>,
    known_through_by_gen: SegmentedMap<ConnectionGeneration, WorkCursor>,
    loading_by_gen: SegmentedMap<ConnectionGeneration, Read>,
    /// The room the reads in flight took (`Read::rows`, `Read::bytes`).
    reading: (usize, u64),
    /// The reads whose connection ended before their page came: each holds
    /// its room until then (`Owner::page_gone`).
    ended_reads: BTreeMap<EffectId, Read>,
    /// What the last page of a connection says of its next one, if that is
    /// longer than most.
    next_by_gen: SegmentedMap<ConnectionGeneration, NextPage>,
    dirty_by_gen: SegmentedMap<ConnectionGeneration, DirtyDuringLoad>,
}

impl Connections {
    /// The bytes reserved for each connection.
    pub(super) const ROW: usize = size_of::<Connection>();

    pub(super) fn new(bound: NonZeroU32) -> Result<Self, AllocationFailed> {
        let limit = super::entries(bound);
        Ok(Self {
            rows: super::table(bound)?,
            unread: Vec::new(),
            by_generation: SegmentedMap::with_limit(limit),
            by_loading_effect: ScopedSeqMap::with_limit(limit),
            after_by_gen: SegmentedMap::with_limit(limit),
            known_through_by_gen: SegmentedMap::with_limit(limit),
            loading_by_gen: SegmentedMap::with_limit(limit),
            reading: (0, 0),
            ended_reads: BTreeMap::new(),
            next_by_gen: SegmentedMap::with_limit(limit),
            dirty_by_gen: SegmentedMap::with_limit(limit),
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn capacity(&self) -> usize {
        self.rows.capacity()
    }

    pub(super) fn as_slice(&self) -> &[Connection] {
        self.rows.as_slice()
    }

    pub(super) fn index_of(&self, generation: ConnectionGeneration) -> Option<usize> {
        self.by_generation.get(&generation).copied()
    }

    pub(super) fn after_of(&self, generation: ConnectionGeneration) -> Option<WorkCursor> {
        if self.after_by_gen.is_empty() {
            None
        } else {
            self.after_by_gen.get(&generation).copied()
        }
    }

    pub(super) fn has_after(&self, generation: ConnectionGeneration) -> bool {
        !self.after_by_gen.is_empty() && self.after_by_gen.contains_key(&generation)
    }

    pub(super) fn known_through_of(&self, generation: ConnectionGeneration) -> Option<WorkCursor> {
        if self.known_through_by_gen.is_empty() {
            None
        } else {
            self.known_through_by_gen.get(&generation).copied()
        }
    }

    pub(super) fn loading_of(&self, generation: ConnectionGeneration) -> Option<Read> {
        if self.loading_by_gen.is_empty() {
            None
        } else {
            self.loading_by_gen.get(&generation).copied()
        }
    }

    /// Whether `generation` has discovery left to do: a rescan asked for,
    /// a page cursor, a read in flight, or a notification during one. Only
    /// a clean terminal page clears all four.
    pub(super) fn discovery_unfinished(&self, generation: ConnectionGeneration) -> bool {
        self.index_of(generation).is_some_and(|index| {
            let c = &self.rows.as_slice()[index];
            c.rescan_needed || c.dirty_during_load
        }) || self.has_after(generation)
            || self.is_loading(generation)
    }

    /// Whether a read of `generation` is asked for: it left something to read,
    /// or a rescan was requested.
    pub(super) fn needs_read(&self, generation: ConnectionGeneration) -> bool {
        self.has_after(generation)
            || self
                .index_of(generation)
                .is_some_and(|index| self.rows.as_slice()[index].rescan_needed)
    }

    /// The connections that have something to read and no read in flight.
    pub(super) fn unread(&self) -> impl ExactSizeIterator<Item = &Connection> {
        (self.unread.iter()).map(|generation| {
            let index = self.by_generation[generation];
            &self.rows.as_slice()[index]
        })
    }

    /// The row at `index` is listed for what it is now (`unread`).
    fn relist(&mut self, index: usize) {
        let row = self.rows.as_slice()[index];
        let unread = (row.rescan_needed || self.has_after(row.generation))
            && !self.is_loading(row.generation);
        if unread && row.unread == NOT_UNREAD {
            self.rows.as_mut_slice()[index].unread = self.unread.len() as u32;
            self.unread.push(row.generation);
        } else if !unread {
            self.unlist(index);
        }
    }

    fn unlist(&mut self, index: usize) {
        let place = core::mem::replace(&mut self.rows.as_mut_slice()[index].unread, NOT_UNREAD);
        if place == NOT_UNREAD {
            return;
        }
        self.unread.swap_remove(place as usize);
        if let Some(moved) = self.unread.get(place as usize) {
            let moved = self.by_generation[moved];
            self.rows.as_mut_slice()[moved].unread = place;
        }
    }

    pub(super) fn is_leased(&self, generation: ConnectionGeneration) -> bool {
        self.index_of(generation)
            .is_some_and(|index| self.rows.as_slice()[index].leased)
    }

    pub(super) fn set_leased(&mut self, generation: ConnectionGeneration, leased: bool) {
        if let Some(index) = self.index_of(generation) {
            let before = core::mem::replace(&mut self.rows.as_mut_slice()[index].leased, leased);
            if before && !leased {
                // What the reads of then passed is still to be read.
                self.leave_rest(generation);
            }
        }
    }

    pub(super) fn attach(&mut self, generation: ConnectionGeneration) {
        if let Some(index) = self.index_of(generation) {
            let connection = &mut self.rows.as_mut_slice()[index];
            connection.attached = !connection.leaves;
        }
    }

    pub(super) fn leave(&mut self, generation: ConnectionGeneration) {
        if let Some(index) = self.index_of(generation) {
            let connection = &mut self.rows.as_mut_slice()[index];
            connection.attached = false;
            connection.leaves = true;
        }
    }

    pub(super) fn leaves(&self, generation: ConnectionGeneration) -> bool {
        self.index_of(generation)
            .is_some_and(|index| self.rows.as_slice()[index].leaves)
    }

    pub(super) fn set_suback_owed(&mut self, generation: ConnectionGeneration, owed: bool) {
        if let Some(index) = self.index_of(generation) {
            self.rows.as_mut_slice()[index].suback_owed = owed;
        }
    }

    pub(super) fn suback_owed(&self, generation: ConnectionGeneration) -> bool {
        self.index_of(generation)
            .is_some_and(|index| self.rows.as_slice()[index].suback_owed)
    }

    /// Nothing is to be read after the last page of `generation`.
    pub(super) fn leave_rest(&mut self, generation: ConnectionGeneration) {
        self.set_after(generation, None);
        if !self.next_by_gen.is_empty() {
            self.next_by_gen.remove(&generation);
        }
        if let Some(index) = self.index_of(generation) {
            self.relist(index);
        }
    }

    pub(super) fn is_loading(&self, generation: ConnectionGeneration) -> bool {
        !self.loading_by_gen.is_empty() && self.loading_by_gen.contains_key(&generation)
    }

    pub(super) fn reading(&self, effect: EffectId, session: SessionId) -> Option<usize> {
        self.by_loading_effect.get(&effect).copied().filter(|&idx| {
            let conn_gen = self.rows.as_slice()[idx].generation;
            self.loading_of(conn_gen)
                .is_some_and(|r| r.effect == effect && r.session == session)
        })
    }

    pub(super) fn set_loading(
        &mut self,
        generation: ConnectionGeneration,
        index: usize,
        read: Option<Read>,
    ) {
        if let Some(old) = self.loading_by_gen.remove(&generation) {
            self.by_loading_effect.remove(&old.effect);
            self.end_read(old);
        }
        if let Some(read) = read {
            self.reading.0 += read.rows as usize;
            self.reading.1 += read.bytes;
            self.loading_by_gen.insert(generation, read);
            self.by_loading_effect.insert(read.effect, index);
        }
    }

    fn end_read(&mut self, read: Read) {
        self.reading.0 -= read.rows as usize;
        self.reading.1 -= read.bytes;
    }

    /// The rows and the bytes the reads in flight took.
    pub(super) fn taken_by_reads(&self) -> (usize, u64) {
        self.reading
    }

    pub(super) fn page_gone(&mut self, read: EffectId) {
        if !self.ended_reads.is_empty()
            && let Some(read) = self.ended_reads.remove(&read)
        {
            self.end_read(read);
        }
    }

    fn next_page(&self, generation: ConnectionGeneration) -> NextPage {
        if self.next_by_gen.is_empty() {
            NextPage::default()
        } else {
            self.next_by_gen
                .get(&generation)
                .copied()
                .unwrap_or_default()
        }
    }

    /// The least room that the next read of `generation` takes.
    pub(super) fn page_bytes(&self, generation: ConnectionGeneration) -> u64 {
        self.next_page(generation).left_out.max(PAGE_BYTES)
    }

    /// What it takes for a page of as many messages as it may hold, if they are
    /// as long as the last ones.
    pub(super) fn whole_page_bytes(&self, generation: ConnectionGeneration) -> u64 {
        let NextPage { left_out, longest } = self.next_page(generation);
        left_out.max(longest) * u64::from(WORK_PAGE_LIMIT)
    }

    pub(super) fn set_after(
        &mut self,
        generation: ConnectionGeneration,
        after: Option<WorkCursor>,
    ) {
        match after {
            Some(cursor) => {
                self.after_by_gen.insert(generation, cursor);
            }
            None => {
                if !self.after_by_gen.is_empty() {
                    self.after_by_gen.remove(&generation);
                }
            }
        }
    }

    pub(super) fn advance_known_through(
        &mut self,
        generation: ConnectionGeneration,
        cursor: WorkCursor,
    ) {
        match self.known_through_by_gen.get_mut(&generation) {
            Some(known) => *known = cursor.max(*known),
            None => {
                self.known_through_by_gen.insert(generation, cursor);
            }
        }
    }

    /// The next read of `generation` starts with the revision of `before` at the
    /// latest: rows that follow it lost their content.
    ///
    /// With all of that revision: the copies of one SUBSCRIBE share theirs, and
    /// `before` can be below its place in the store, where rows that memory
    /// puts before it follow it. The end of any of them voids the page
    /// (`read_may_hold`), or it would bring the message back. Pages count again
    /// at the latest when all that was sent has ended: nothing is sent past the
    /// first content that is missing.
    pub(super) fn read_again(
        &mut self,
        generation: ConnectionGeneration,
        before: Option<WorkCursor>,
    ) {
        let before = before.map(|row| before_all_of(row.order_rev));
        let known = self
            .after_of(generation)
            .or_else(|| self.known_through_of(generation))
            .min(before);
        self.clear_known_through(generation);
        if let Some(known) = known {
            self.known_through_by_gen.insert(generation, known);
        }
        self.mark_dirty(generation, true);
    }

    pub(super) fn clear_known_through(&mut self, generation: ConnectionGeneration) {
        // A newly visible obligation can precede either scan frontier.
        self.set_after(generation, None);
        if !self.known_through_by_gen.is_empty() {
            self.known_through_by_gen.remove(&generation);
        }
        if let Some(index) = self.index_of(generation) {
            self.relist(index);
        }
    }

    fn index(&mut self, index: usize) {
        let c = self.rows.as_slice()[index];
        self.by_generation.insert(c.generation, index);
        if let Some(read) = self.loading_of(c.generation) {
            self.by_loading_effect.insert(read.effect, index);
        }
    }

    fn unindex(&mut self, index: usize) {
        let c = self.rows.as_slice()[index];
        self.by_generation.remove(&c.generation);
        if let Some(read) = self.loading_of(c.generation) {
            self.by_loading_effect.remove(&read.effect);
        }
    }

    pub(super) fn push(&mut self, mut value: Connection) -> Result<(), CoreFault> {
        let index = self.rows.len();
        value.unread = NOT_UNREAD;
        self.rows
            .try_push(value)
            .map_err(|_| CoreFault::StalePlan)?;
        self.index(index);
        self.relist(index);
        Ok(())
    }

    pub(super) fn replace(&mut self, index: usize, mut value: Connection) -> Result<(), CoreFault> {
        if index >= self.rows.len() {
            return Err(CoreFault::StalePlan);
        }
        self.unindex(index);
        self.unlist(index);
        value.unread = NOT_UNREAD;
        self.rows.as_mut_slice()[index] = value;
        self.index(index);
        self.relist(index);
        Ok(())
    }

    pub(super) fn record_qos0_ingress(
        &mut self,
        index: usize,
        ingress_order: u64,
    ) -> Result<(), CoreFault> {
        self.rows
            .as_mut_slice()
            .get_mut(index)
            .ok_or(CoreFault::StalePlan)?
            .last_qos0_ingress = ingress_order;
        Ok(())
    }

    pub(super) fn begin_scan(&mut self, index: usize, read: Read) -> Result<(), CoreFault> {
        if index >= self.rows.len() {
            return Err(CoreFault::StalePlan);
        }
        let generation = {
            let state = &mut self.rows.as_mut_slice()[index];
            state.rescan_needed = false;
            state.caught_up = false;
            state.dirty_during_load = false;
            state.generation
        };
        if !self.dirty_by_gen.is_empty() {
            self.dirty_by_gen.remove(&generation);
        }
        self.set_loading(generation, index, Some(read));
        self.relist(index);
        Ok(())
    }

    pub(super) fn complete_page(
        &mut self,
        index: usize,
        discard: bool,
        next: Option<WorkCursor>,
        left_out: u64,
        items: &[WorkItem],
        may_catch_up: bool,
    ) -> Result<(ConnectionGeneration, bool), CoreFault> {
        if index >= self.rows.len() {
            return Err(CoreFault::StalePlan);
        }
        let generation = self.rows.as_slice()[index].generation;
        let dirty = if self.dirty_by_gen.is_empty() {
            None
        } else {
            self.dirty_by_gen.remove(&generation)
        };
        let c = &mut self.rows.as_mut_slice()[index];
        // begin_scan consumed the preceding notification. A dirty event during
        // the read only rewinds `next` or blocks `known_through` when a
        // notified obligation at or below the page bound was missed by `items`.
        let (next_after, allow_advance) = if discard {
            // A page that is empty for want of bytes is read again from the
            // cursor of its read, unless a notification says otherwise.
            let again = next.filter(|_| dirty.is_none() && !c.rescan_needed);
            c.rescan_needed = true;
            c.caught_up = false;
            (again, false)
        } else if let Some(cursor) = next {
            let check = if c.rescan_needed && dirty.is_none() {
                DirtyCheck {
                    missed: true,
                    has_above: true,
                }
            } else {
                DirtyDuringLoad::check(dirty.as_ref(), Some(cursor.delivery.publication), items)
            };
            if check.missed {
                c.rescan_needed = true;
                c.caught_up = false;
                (None, false)
            } else {
                c.rescan_needed = false;
                c.caught_up = false;
                (Some(cursor), true)
            }
        } else {
            let bound = items.last().map(|item| item.delivery.publication);
            let check = if c.rescan_needed && dirty.is_none() {
                DirtyCheck {
                    missed: true,
                    has_above: true,
                }
            } else {
                DirtyDuringLoad::check(dirty.as_ref(), bound, items)
            };
            if check.missed {
                c.rescan_needed = true;
                c.caught_up = false;
                (None, false)
            } else if check.has_above {
                c.rescan_needed = true;
                c.caught_up = false;
                (None, bound.is_some())
            } else {
                let all_dirty_covered = dirty.is_some();
                c.rescan_needed = false;
                c.caught_up = (!c.dirty_during_load || all_dirty_covered) && may_catch_up;
                (None, bound.is_some())
            }
        };
        c.dirty_during_load = false;
        self.set_loading(generation, index, None);
        self.set_after(generation, next_after);
        let longest = (items.iter())
            .map(|item| carried_bytes(&item.topic, &item.payload, item.properties.as_deref()))
            .max()
            .unwrap_or(0);
        if left_out > 0 || longest > PAGE_BYTES / u64::from(WORK_PAGE_LIMIT) {
            let next = NextPage { left_out, longest };
            self.next_by_gen.insert(generation, next);
        } else if !self.next_by_gen.is_empty() {
            self.next_by_gen.remove(&generation);
        }
        self.relist(index);
        Ok((generation, allow_advance))
    }

    fn record_dirty_pub(&mut self, generation: ConnectionGeneration, publication: PublicationId) {
        match self.dirty_by_gen.get_mut(&generation) {
            Some(DirtyDuringLoad::Any) => {}
            Some(DirtyDuringLoad::Pubs {
                smallest,
                overflowed,
            }) => {
                if let Some(&last) = smallest.last()
                    && publication > last
                {
                    if smallest.len() < DIRTY_SET_CAP {
                        smallest.push(publication);
                    } else {
                        *overflowed = true;
                    }
                    return;
                }
                if let Err(pos) = smallest.binary_search(&publication) {
                    if smallest.len() < DIRTY_SET_CAP {
                        smallest.insert(pos, publication);
                    } else {
                        *overflowed = true;
                        smallest.pop();
                        smallest.insert(pos, publication);
                    }
                }
            }
            None => {
                let mut smallest = Vec::with_capacity(4);
                smallest.push(publication);
                self.dirty_by_gen.insert(
                    generation,
                    DirtyDuringLoad::Pubs {
                        smallest,
                        overflowed: false,
                    },
                );
            }
        }
    }

    pub(super) fn mark_dirty_from(
        &mut self,
        generation: ConnectionGeneration,
        publication: PublicationId,
    ) {
        if let Some(index) = self.index_of(generation) {
            let is_loading = self.is_loading(generation);
            let c = &mut self.rows.as_mut_slice()[index];
            c.caught_up = false;
            c.rescan_needed = true;
            if is_loading {
                c.dirty_during_load = true;
                self.record_dirty_pub(generation, publication);
            }
            if self
                .after_of(generation)
                .is_some_and(|after| after.delivery.publication >= publication)
            {
                self.set_after(generation, None);
            }
            if self
                .known_through_of(generation)
                .is_some_and(|known| known.delivery.publication >= publication)
            {
                self.known_through_by_gen.remove(&generation);
            }
            self.relist(index);
        }
    }

    pub(super) fn mark_dirty(&mut self, generation: ConnectionGeneration, rescan: bool) {
        if let Some(index) = self.index_of(generation) {
            let is_loading = self.is_loading(generation);
            let c = &mut self.rows.as_mut_slice()[index];
            c.caught_up = false;
            if is_loading {
                c.dirty_during_load = true;
                if rescan {
                    self.dirty_by_gen.insert(generation, DirtyDuringLoad::Any);
                }
            }
            if rescan {
                c.rescan_needed = true;
            }
            self.relist(index);
        }
    }

    pub(super) fn remove_generation(&mut self, generation: ConnectionGeneration) {
        if let Some(index) = self.index_of(generation) {
            let last = self.rows.len() - 1;
            let removed_gen = self.rows.as_slice()[index].generation;
            self.unlist(index);
            self.unindex(index);
            if let Some(read) = self.loading_by_gen.remove(&removed_gen) {
                self.ended_reads.insert(read.effect, read);
            }
            self.next_by_gen.remove(&removed_gen);
            self.after_by_gen.remove(&removed_gen);
            self.known_through_by_gen.remove(&removed_gen);
            if !self.dirty_by_gen.is_empty() {
                self.dirty_by_gen.remove(&removed_gen);
            }
            if index != last {
                self.unindex(last);
                self.rows.as_mut_slice().swap(index, last);
            }
            let _ = self.rows.pop();
            if index != last {
                self.index(index);
            }
        }
    }

    pub(super) fn invalidate_reads(&mut self, session: SessionId) {
        self.invalidate_reads_matching(session, None);
    }

    pub(super) fn invalidate_reads_for(&mut self, session: SessionId, finished: WorkCursor) {
        self.invalidate_reads_matching(session, Some(finished));
    }

    fn invalidate_reads_matching(&mut self, session: SessionId, finished: Option<WorkCursor>) {
        if self.loading_by_gen.is_empty() {
            return;
        }
        let mut invalidated_gens = alloc::vec::Vec::new();
        for (&generation, read) in self.loading_by_gen.iter_mut() {
            if read.session == session
                && finished.is_none_or(|done| read_may_hold(done, read.after))
            {
                read.invalidated = true;
                invalidated_gens.push(generation);
            }
        }
        for generation in invalidated_gens {
            self.after_by_gen.remove(&generation);
        }
    }
}

#[cfg(test)]
mod tests {
    /// Used by the tests only.
    impl super::Connections {
        pub(in crate::owner) fn rebuild_indices(&mut self) {
            self.by_generation.clear();
            self.by_loading_effect.clear();
            self.unread.clear();
            for index in 0..self.rows.len() {
                self.index(index);
                self.rows.as_mut_slice()[index].unread = NOT_UNREAD;
                self.relist(index);
            }
        }
    }

    use super::*;
    use alloc::string::String;
    use alloc::vec::Vec;
    use core::fmt::Write;

    impl Connections {
        pub(in crate::owner) fn index_snapshot(&self) -> Vec<String> {
            fn all<T: core::fmt::Debug>(entries: impl Iterator<Item = T>) -> String {
                let mut entries: Vec<String> = entries
                    .map(|e| {
                        let mut text = String::new();
                        write!(text, "{e:?}").unwrap();
                        text
                    })
                    .collect();
                entries.sort();
                entries.join(";")
            }
            alloc::vec![
                all(self.by_generation.iter().map(|(&g, &i)| (g, i))),
                all(self.by_loading_effect.iter().map(|(e, &i)| (e, i))),
                all(self.unread().map(|row| {
                    assert_eq!(self.unread[row.unread as usize], row.generation);
                    row.generation
                })),
            ]
        }

        pub(in crate::owner) fn as_mut_slice(&mut self) -> &mut [Connection] {
            self.rows.as_mut_slice()
        }
    }
}
