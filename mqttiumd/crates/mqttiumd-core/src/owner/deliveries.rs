//! Encapsulated table of outgoing QoS 1/2 deliveries and all secondary indices,
//! backed by a slot-stable [`BoundedSlab`] and consolidated per-session
//! [`SessionDeliveries`] index entries.
use super::pubsub::carried_bytes;
use super::*;
use crate::contract::ids::OutboundPacketId;
use crate::contract::pubsub::{DeliveryClaim, NO_ORDER_REV, WorkCursor};
use crate::work::{Work, WorkObserver};
use alloc::collections::{BTreeMap, BTreeSet};
use core::num::NonZeroU64;

const PI_BITMAP_WORDS: usize = 8;
/// Number of low outgoing Packet Identifiers indexed in the per-session bitmap.
pub const OUTGOING_PI_BITMAP_BITS: u16 = (PI_BITMAP_WORDS * u64::BITS as usize) as u16;

/// Highest candidate the fallback needs to examine with this many distinct occupied IDs.
#[must_use]
pub fn outgoing_pi_candidate_limit(occupied: usize, maximum: u16) -> usize {
    occupied.saturating_add(1).min(usize::from(maximum))
}

/// What a connection holds before nothing more is read for it, if the part of
/// the stored messages is more than half full: one longer message still leaves,
/// alone.
pub(super) const CLIENT_BYTES: u64 = 64 * 1024;

/// The same as long as the part stays within its half (`State::takes_more`). A
/// connection gets in a turn of the runtime what it holds, no more.
pub(super) const CLIENT_MOST: u64 = 1024 * 1024;

/// What a connection is given at most before it reports a write. The report
/// costs a step of the owner, so one covers all that was given before it.
///
/// It is less than `CLIENT_BYTES`: a connection that holds that much is read for
/// again after a report. With as much given and no report to come, one that
/// wrote it all would wait for an acknowledgement.
pub(super) const REPORT_BYTES: u64 = 32 * 1024;
const _: () = assert!(REPORT_BYTES < CLIENT_BYTES);

/// The revision of a row whose place is not known: it comes after a gap,
/// messages of its session that are stored and not in memory.
const BEHIND: Revision = Revision::new(u64::MAX);

/// The rows of a session behind a gap (`BEHIND`): their messages were stored
/// without a claim, and memory kept them, content included. A read of the gap
/// ends at the first of them, and they are claimed once all that comes before it
/// has been shown.
#[derive(Debug, Default)]
struct Behind {
    /// In the order of their identities, which is that of their commits.
    rows: alloc::vec::Vec<usize>,
    /// The bytes of their contents.
    bytes: u64,
    /// A message that comes after them is not in memory: the next gap. No other
    /// one is kept before the first gap is read.
    cut: bool,
}

/// A message that left memory while it was kept behind a gap.
#[derive(Clone, Copy, Debug)]
pub(super) struct Gone {
    pub(super) session: SessionId,
    /// At which the session was chosen for it.
    pub(super) revision: Revision,
    pub(super) publication: PublicationId,
    /// The command that stores it, if that has no answer yet.
    pub(super) unanswered: Option<OperationId>,
}

/// Room of a part of the outgoing messages: what is missing of it, or what a
/// connection holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Room {
    pub bytes: u64,
    pub places: usize,
}

/// A connection that has something to write, and the room that its end gives
/// back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Holder {
    pub connection: ConnectionKey,
    pub room: Room,
}

/// A PUBLISH or a PUBREL given to its connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Sent {
    pub(super) effect: EffectId,
    pub(super) connection: ConnectionKey,
    /// Whether its connection reports the end of its write.
    pub(super) report: bool,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) enum Phase {
    /// Stored without a claim by this publication, which has no answer yet:
    /// memory kept the message (`Owner::plan_keep`).
    StorePending(OperationId),
    Queued,
    ClaimPending(InFlight),
    /// Provisionally claimed atomically by a `Recipe::ClaimedPublication`
    /// whose `InFlight` lives on `Owner::slots`.
    InlineClaimPending(OperationId),
    AwaitPuback,
    FinishPending(InFlight),
    /// The guarded finish of a claimed delivery whose PUBLISH would exceed
    /// the Maximum Packet Size of its connection. Nothing was emitted.
    DiscardPending(InFlight),
    PubrelPending(InFlight),
    ExpirePending(InFlight),
    ExpireRetry,
    ConsumePending(InFlight, ConnectionKey),
    Qos0Ready(alloc::boxed::Box<Finished>, ConnectionKey),
    Qos0Writing(alloc::boxed::Box<Finished>),
}

/// The answers that the store may still give about a claim that this run knows
/// committed: `Answers`, without the epoch and the owner, those of the claim.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct ClaimAnswers {
    /// The counter of the effects starts at 1.
    persist: NonZeroU64,
    resolutions: Option<alloc::boxed::Box<Resolutions>>,
}

impl ClaimAnswers {
    pub(super) fn of(finished: Finished) -> Option<Self> {
        let Answers {
            persist,
            resolutions,
        } = finished.answers;
        debug_assert_eq!(
            (persist.epoch, persist.owner),
            (finished.operation.epoch(), finished.operation.owner())
        );
        Some(Self {
            persist: NonZeroU64::new(persist.sequence.get())?,
            resolutions,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Delivery {
    pub(super) id: DeliveryId,
    /// With `id`, its place among those of its target (`cursor`). It never
    /// changes while the row is held: a page that brings back the bytes of
    /// the row leaves it.
    pub(super) order_rev: Revision,
    pub(super) target: SessionId,
    pub(super) revision: Revision,
    pub(super) qos: Qos,
    pub(super) cause: DeliveryCause,
    pub(super) retain: bool,
    pub(super) expiry: Option<alloc::boxed::Box<MessageExpiry>>,
    pub(super) properties: Option<alloc::sync::Arc<crate::contract::properties::PublishProperties>>,
    pub(super) claim: Option<DeliveryClaim>,
    pub(super) topic: Option<SharedBytes>,
    pub(super) payload: Option<SharedBytes>,
    pub(super) phase: Phase,
    /// None for a claim that another run made, or that a publication brought.
    pub(super) claim_answers: Option<ClaimAnswers>,
    /// Send quota reserved for a PUBLISH on this generation. Its PUBREL
    /// retains this reservation through PUBCOMP. A resumed PUBREL has none.
    pub(super) window: Option<ConnectionGeneration>,
    pub(super) frame: Option<(EffectId, ConnectionKey)>,
    pub(super) local_write_completed: bool,
    pub(super) may_have_started: bool,
    /// Only a fresh claim in this process, with no earlier uncertain attempt,
    /// can turn an exact first-frame Expired observation into deletion.
    pub(super) certain_never_started: bool,
    /// Monotone rank assigned on the first positive PUBREC observed for this
    /// delivery (MQTT-4.6.0-4 / MQTT-4.6.0-6).
    pub(super) pubrec_rank: Option<u64>,
    pub(super) retired: bool,
}

impl Delivery {
    pub(super) const fn cursor(&self) -> WorkCursor {
        WorkCursor {
            order_rev: self.order_rev,
            delivery: self.id,
        }
    }

    /// Whether it comes after a gap (`Behind`): it is neither sent nor claimed
    /// before that has been read.
    pub(super) fn is_behind(&self) -> bool {
        self.order_rev == BEHIND
    }

    pub(super) fn expiry(&self) -> Option<MessageExpiry> {
        self.expiry.as_deref().copied()
    }

    /// What it counts while its message is loaded (`carried_bytes`).
    pub(super) fn loaded_bytes(&self) -> u64 {
        match (&self.topic, &self.payload) {
            (Some(topic), Some(payload)) => {
                carried_bytes(topic, payload, self.properties.as_deref())
            }
            _ => 0,
        }
    }

    /// Whether a page brings it the content that `connection` is still to be
    /// sent. A PUBLISH written there needs it no more, nor does a PUBREL.
    pub(super) fn wants_content(&self, connection: ConnectionGeneration) -> bool {
        self.payload.is_none()
            && !self.received()
            && self
                .frame
                .is_none_or(|(_, key)| key.generation != connection)
    }

    /// Its claim, as an operation that ended (`Owner::plan_late_result`).
    pub(super) fn claim_result(&self) -> Option<Finished> {
        let (claim, answers) = (self.claim?, self.claim_answers.clone()?);
        let persist = EffectId {
            epoch: claim.operation.epoch(),
            owner: claim.operation.owner(),
            sequence: EffectSeq::new(answers.persist.get()),
        };
        let facts = CommitFacts::DeliveryClaimed {
            delivery: self.id,
            target: self.target,
            packet_id: claim.packet_id,
            claim: claim.operation,
        };
        Some(Finished::new(
            claim.operation,
            Answers {
                persist,
                resolutions: answers.resolutions,
            },
            CommandPhase::Consumed,
            Some(facts),
        ))
    }

    /// The operation that consumed it, for one at QoS 0 that is not written
    /// yet.
    fn consumed(&self) -> Option<&Finished> {
        match &self.phase {
            Phase::Qos0Ready(finished, _) | Phase::Qos0Writing(finished) => Some(finished),
            _ => None,
        }
    }

    pub(super) fn awaits_pubcomp(&self) -> bool {
        self.claim.is_some_and(|claim| claim.await_pubcomp)
    }

    /// Whether its PUBREC came: only a PUBREL is still to be sent.
    fn received(&self) -> bool {
        self.awaits_pubcomp() || matches!(self.phase, Phase::PubrelPending(_))
    }

    pub(super) fn waiting_to_send(
        &self,
        generation: ConnectionGeneration,
        now: Option<MessageTime>,
    ) -> bool {
        if self.retired || self.is_behind() {
            return false;
        }
        if !matches!(self.phase, Phase::Qos0Ready(_, _)) && !self.expiry_allows_send(now) {
            return false;
        }
        match self.phase {
            Phase::FinishPending(_)
            | Phase::DiscardPending(_)
            | Phase::PubrelPending(_)
            | Phase::ExpirePending(_)
            | Phase::ExpireRetry
            | Phase::Qos0Writing(_) => false,
            Phase::AwaitPuback => self
                .frame
                .is_none_or(|(_, key)| key.generation != generation),
            Phase::StorePending(_)
            | Phase::Queued
            | Phase::ClaimPending(_)
            | Phase::InlineClaimPending(_)
            | Phase::ConsumePending(_, _)
            | Phase::Qos0Ready(_, _) => true,
        }
    }

    pub(super) fn ready_to_send(&self, generation: ConnectionGeneration, room: bool) -> bool {
        match self.phase {
            Phase::Queued => self.payload.is_some() && (room || self.qos == Qos::AtMostOnce),
            Phase::AwaitPuback => {
                self.awaits_pubcomp()
                    || (self.payload.is_some() && (room || self.window == Some(generation)))
            }
            Phase::Qos0Ready(_, _) => true,
            _ => false,
        }
    }

    /// The lifetime bounds the start of an exchange, not its end: one that
    /// may have started is sent again after it, with an interval of 0.
    pub(super) fn expiry_allows_send(&self, now: Option<MessageTime>) -> bool {
        self.may_have_started
            || self.expiry().is_none_or(|expiry| {
                now.is_some_and(|now| expiry.state(now) != ExpiryState::Expired)
            })
    }

    pub(super) fn control_ready(&self, now: Option<MessageTime>) -> bool {
        !self.retired
            && match self.phase {
                Phase::AwaitPuback | Phase::ExpireRetry => {
                    self.certain_never_started
                        && self.frame.is_none()
                        && self.expiry().is_some_and(|expiry| {
                            now.is_some_and(|now| expiry.state(now) == ExpiryState::Expired)
                        })
                }
                _ => false,
            }
    }

    pub(super) fn in_flight(&self) -> Option<&InFlight> {
        match &self.phase {
            Phase::ClaimPending(f)
            | Phase::FinishPending(f)
            | Phase::DiscardPending(f)
            | Phase::PubrelPending(f)
            | Phase::ExpirePending(f)
            | Phase::ConsumePending(f, _) => Some(f),
            _ => None,
        }
    }

    pub(super) fn in_flight_mut(&mut self) -> Option<&mut InFlight> {
        match &mut self.phase {
            Phase::ClaimPending(f)
            | Phase::FinishPending(f)
            | Phase::DiscardPending(f)
            | Phase::PubrelPending(f)
            | Phase::ExpirePending(f)
            | Phase::ConsumePending(f, _) => Some(f),
            _ => None,
        }
    }

    /// The row at `place`, without its bytes.
    pub(super) fn metadata(
        place: WorkCursor,
        target: SessionId,
        revision: Revision,
        qos: Qos,
        claim: Option<DeliveryClaim>,
    ) -> Self {
        Self {
            id: place.delivery,
            order_rev: place.order_rev,
            target,
            revision,
            qos,
            cause: DeliveryCause::LiveExact,
            retain: false,
            expiry: None,
            properties: None,
            claim,
            topic: None,
            payload: None,
            phase: if claim.is_some() {
                Phase::AwaitPuback
            } else {
                Phase::Queued
            },
            claim_answers: None,
            window: None,
            frame: None,
            local_write_completed: false,
            may_have_started: claim.is_some(),
            certain_never_started: claim.is_none(),
            pubrec_rank: None,
            retired: false,
        }
    }
}

/// Per-session delivery index and O(1) counters consolidated into a single
/// `SegmentedMap` entry and kept warm across 0<->1 steady-state transitions until
/// session removal.
#[derive(Debug)]
pub(super) struct SessionDeliveries {
    pub(super) all: UnorderedIndexSet,
    pub(super) inline_pending: UnorderedIndexSet,
    /// Non-retired, non-busy deliveries that are not yet transmitted
    /// (`!(phase == AwaitPuback && frame.is_some())`). When all sent frames
    /// belong to the current generation, every delivery satisfying
    /// `waiting_to_send` lives in this small set.
    pub(super) unsent: UnorderedIndexSet,
    /// Those that nothing can be done with now: they wait for the store, or
    /// are behind a gap.
    pub(super) busy: u16,
    pub(super) queued: u16,
    /// None: no row is behind a gap.
    behind: Option<alloc::boxed::Box<Behind>>,
    /// The newest connection that one of the rows held was sent on, how many
    /// were, and how many on those before it.
    sent_gen: Option<ConnectionGeneration>,
    sent_count: u16,
    sent_before: u16,
    used_pi_mask: [u64; PI_BITMAP_WORDS],
    pi_collisions: u16,
    /// The greatest `order_rev` of a row held for the session. Never
    /// lowered: the value a finished row leaves serves as well.
    max_order_rev: Revision,
    /// The bytes of the contents loaded for the session.
    loaded: u64,
    /// Those given to its connection since the last report asked for.
    untold: u64,
    /// The last frame whose report was asked for, and the last of them that
    /// follows some without a report of their own.
    asked: u64,
    covers: u64,
    /// The session has ended: this goes with the last of its rows.
    ended: bool,
}

impl Default for SessionDeliveries {
    fn default() -> Self {
        Self {
            all: UnorderedIndexSet::default(),
            inline_pending: UnorderedIndexSet::default(),
            unsent: UnorderedIndexSet::default(),
            busy: 0,
            queued: 0,
            behind: None,
            sent_gen: None,
            sent_count: 0,
            sent_before: 0,
            used_pi_mask: [0; PI_BITMAP_WORDS],
            pi_collisions: 0,
            max_order_rev: NO_ORDER_REV,
            loaded: 0,
            untold: 0,
            asked: 0,
            covers: 0,
            ended: false,
        }
    }
}

impl SessionDeliveries {
    pub(super) fn waiting_candidates(
        &self,
        generation: ConnectionGeneration,
    ) -> &UnorderedIndexSet {
        if self.sent_before == 0 && (self.sent_count == 0 || self.sent_gen == Some(generation)) {
            &self.unsent
        } else {
            &self.all
        }
    }

    /// Whether rows are kept behind a gap.
    pub(super) fn has_behind(&self) -> bool {
        self.behind.is_some()
    }

    pub(super) fn used_pi_mask(&self) -> [u64; PI_BITMAP_WORDS] {
        self.used_pi_mask
    }

    /// `loaded` bytes come and `gone` ones go.
    fn count(&mut self, loaded: u64, gone: u64) {
        self.loaded = self.loaded.saturating_add(loaded).saturating_sub(gone);
    }

    /// The bytes given to the connection since the last report asked for.
    pub(super) fn untold_bytes(&self) -> u64 {
        self.untold
    }

    /// A content of `bytes` was given to the connection.
    fn give(&mut self, bytes: u64, sent: Sent) {
        if sent.report {
            self.asked = sent.effect.sequence.get();
            if self.untold > 0 {
                self.covers = self.asked;
            }
            self.untold = 0;
        } else {
            self.untold = self.untold.saturating_add(bytes);
        }
    }

    fn add_sent(&mut self, generation: ConnectionGeneration) {
        if self.sent_gen < Some(generation) {
            // Each of the others is sent again, or ends: none is left then.
            self.sent_before = self.sent_before.saturating_add(self.sent_count);
            (self.sent_gen, self.sent_count) = (Some(generation), 0);
        }
        if self.sent_gen == Some(generation) {
            self.sent_count = self.sent_count.saturating_add(1);
        } else {
            self.sent_before = self.sent_before.saturating_add(1);
        }
    }

    fn sub_sent(&mut self, generation: ConnectionGeneration) {
        if self.sent_gen == Some(generation) {
            self.sent_count = self.sent_count.saturating_sub(1);
        } else {
            self.sent_before = self.sent_before.saturating_sub(1);
        }
        if self.sent_count == 0 && self.sent_before == 0 {
            self.sent_gen = None;
        }
    }

    #[inline]
    pub(super) fn sent_on(
        &self,
        generation: ConnectionGeneration,
        deliveries: &BoundedSlab<Delivery>,
    ) -> usize {
        if self.sent_gen == Some(generation) {
            usize::from(self.sent_count)
        } else if self.sent_before == 0 {
            0
        } else {
            self.sent_on_former(generation, deliveries)
        }
    }

    /// Sends on a connection that is not the newest: only across a takeover.
    #[cold]
    #[inline(never)]
    fn sent_on_former(
        &self,
        generation: ConnectionGeneration,
        deliveries: &BoundedSlab<Delivery>,
    ) -> usize {
        self.all
            .iter()
            .filter(|&idx| {
                let d = &deliveries[idx];
                Deliveries::sent_gen(d).is_some_and(|(_, g)| g == generation)
            })
            .count()
    }

    fn add_pi(&mut self, packet_id: OutboundPacketId) {
        let id = packet_id.get();
        if id <= OUTGOING_PI_BITMAP_BITS {
            let zero_based = usize::from(id - 1);
            let word = zero_based / 64;
            let bit = 1u64 << (zero_based % 64);
            if self.used_pi_mask[word] & bit != 0 {
                self.pi_collisions = self.pi_collisions.saturating_add(1);
            } else {
                self.used_pi_mask[word] |= bit;
            }
        }
    }

    /// Clears `packet_id` from the mask. While a collision is counted the
    /// mask is rebuilt from the rows of `all` instead, and the answer is
    /// true: it then reflects every identifier those rows hold now.
    fn sub_pi(&mut self, packet_id: OutboundPacketId, deliveries: &BoundedSlab<Delivery>) -> bool {
        let id = packet_id.get();
        if id <= OUTGOING_PI_BITMAP_BITS {
            if self.pi_collisions == 0 {
                let zero_based = usize::from(id - 1);
                self.used_pi_mask[zero_based / 64] &= !(1u64 << (zero_based % 64));
            } else {
                let mut mask = [0u64; PI_BITMAP_WORDS];
                let mut collisions = 0u16;
                for idx in &self.all {
                    if let Some(claim) = deliveries[idx].claim {
                        let cid = claim.packet_id.get();
                        if cid <= OUTGOING_PI_BITMAP_BITS {
                            let zero_based = usize::from(cid - 1);
                            let word = zero_based / 64;
                            let bit = 1u64 << (zero_based % 64);
                            if mask[word] & bit != 0 {
                                collisions = collisions.saturating_add(1);
                            } else {
                                mask[word] |= bit;
                            }
                        }
                    }
                }
                self.used_pi_mask = mask;
                self.pi_collisions = collisions;
                return true;
            }
        }
        false
    }
}

/// Compact slot index for `by_claim_op`: almost all claims target a single
/// delivery, avoiding `SmallIndexSet` overhead on the steady-state hot path
/// while still supporting multi-target inline claims.
#[derive(Clone, Debug)]
pub(super) enum ClaimSlots {
    Empty,
    One(usize),
    Many(alloc::boxed::Box<SmallIndexSet>),
}

pub(super) enum ClaimSlotsIter<'a> {
    Empty,
    One(core::option::IntoIter<usize>),
    Many(crate::slab::SmallIndexIter<'a>),
}

impl Iterator for ClaimSlotsIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        match self {
            Self::Empty => None,
            Self::One(it) => it.next(),
            Self::Many(it) => it.next(),
        }
    }
}

impl ClaimSlots {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(_) => 1,
            Self::Many(set) => set.len(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    pub(super) fn insert(&mut self, index: usize) {
        match self {
            Self::Empty => *self = Self::One(index),
            Self::One(existing) if *existing == index => {}
            Self::One(existing) => {
                let first = *existing;
                let mut set = alloc::boxed::Box::new(SmallIndexSet::default());
                set.insert(first);
                set.insert(index);
                *self = Self::Many(set);
            }
            Self::Many(set) => {
                set.insert(index);
            }
        }
    }

    pub(super) fn remove(&mut self, index: &usize) {
        match self {
            Self::Empty => {}
            Self::One(existing) if *existing == *index => *self = Self::Empty,
            Self::One(_) => {}
            Self::Many(set) => {
                set.remove(index);
                if set.is_empty() {
                    *self = Self::Empty;
                }
            }
        }
    }

    pub(super) fn iter(&self) -> ClaimSlotsIter<'_> {
        match self {
            Self::Empty => ClaimSlotsIter::Empty,
            Self::One(slot) => ClaimSlotsIter::One(Some(*slot).into_iter()),
            Self::Many(set) => ClaimSlotsIter::Many(set.iter()),
        }
    }
}

/// Encapsulated table of outgoing QoS 1/2 deliveries and all secondary indices.
#[derive(Debug)]
pub(super) struct Deliveries {
    rows: BoundedSlab<Delivery>,
    by_id: ScopedSeqMap<DeliveryId, usize>,
    by_op: ScopedSeqMap<OperationId, usize>,
    by_deadline: SeqMap<DeadlineToken, usize>,
    by_frame: ScopedSeqMap<EffectId, usize>,
    by_claim_op: ScopedSeqMap<OperationId, ClaimSlots>,
    /// By `Delivery::consumed`.
    by_consumed_op: ScopedSeqMap<OperationId, usize>,
    by_target_pi: SegmentedMap<(SessionId, OutboundPacketId), usize>,
    by_session: SegmentedMap<SessionId, SessionDeliveries>,
    by_window: SegmentedMap<ConnectionGeneration, UnorderedIndexSet>,
    control_candidates: BTreeSet<usize>,
    expiring: BTreeSet<usize>,
    /// The rows retired and still held: those of sessions that ended, or
    /// expired, while a command was in flight.
    retired: BTreeSet<usize>,
    pubrec_pending_count: usize,
    /// The held QoS 0 deliveries (`Phase::Qos0Ready`) by the generation
    /// they are held for, each in the order of their places: a close
    /// finds its own without reading the others. No empty set is kept.
    qos0_ready: BTreeMap<ConnectionGeneration, BTreeMap<WorkCursor, usize>>,
    loaded_bytes: u64,
    /// How many rows, or contents of one, left (`Owner::page_room_releases`).
    released: u64,
}

impl Deliveries {
    /// The bytes reserved for each delivery.
    pub(super) const ROW: usize = BoundedSlab::<Delivery>::ROW;

    pub(super) fn new(bound: NonZeroU32, max_sessions: usize) -> Result<Self, AllocationFailed> {
        let limit = super::entries(bound);
        Ok(Self {
            rows: super::slab(bound)?,
            by_id: ScopedSeqMap::with_limit(limit),
            by_op: ScopedSeqMap::with_limit(limit),
            by_deadline: SeqMap::with_limit(limit),
            by_frame: ScopedSeqMap::with_limit(limit),
            by_claim_op: ScopedSeqMap::with_limit(limit),
            by_consumed_op: ScopedSeqMap::with_limit(limit),
            by_target_pi: SegmentedMap::with_limit(limit),
            by_session: SegmentedMap::with_limit(max_sessions),
            by_window: SegmentedMap::with_limit(max_sessions),
            control_candidates: BTreeSet::new(),
            expiring: BTreeSet::new(),
            retired: BTreeSet::new(),
            pubrec_pending_count: 0,
            qos0_ready: BTreeMap::new(),
            loaded_bytes: 0,
            released: 0,
        })
    }

    pub(super) fn is_control_candidate(d: &Delivery) -> bool {
        !d.retired
            && (matches!(d.phase, Phase::ExpireRetry)
                || (matches!(d.phase, Phase::AwaitPuback)
                    && d.certain_never_started
                    && d.frame.is_none()
                    && d.expiry.is_some()))
    }

    pub(super) fn is_pubrec_pending(d: &Delivery) -> bool {
        !d.retired && !d.awaits_pubcomp() && matches!(d.phase, Phase::PubrelPending(_))
    }

    pub(super) fn sent_gen(d: &Delivery) -> Option<(SessionId, ConnectionGeneration)> {
        if !d.retired && matches!(d.phase, Phase::AwaitPuback) {
            d.frame.map(|(_, key)| (d.target, key.generation))
        } else {
            None
        }
    }

    pub(super) fn is_busy_delivery(d: &Delivery) -> bool {
        d.retired
            || d.is_behind()
            || matches!(
                d.phase,
                Phase::FinishPending(_)
                    | Phase::DiscardPending(_)
                    | Phase::PubrelPending(_)
                    | Phase::ExpirePending(_)
                    | Phase::ExpireRetry
                    | Phase::Qos0Writing(_)
            )
    }

    fn is_inline_pending(d: &Delivery) -> bool {
        !d.retired && matches!(d.phase, Phase::InlineClaimPending(_))
    }

    fn is_queued_delivery(d: &Delivery) -> bool {
        !d.retired && !d.is_behind() && matches!(d.phase, Phase::Queued | Phase::StorePending(_))
    }

    fn is_unsent_delivery(d: &Delivery) -> bool {
        !d.retired
            && !Self::is_busy_delivery(d)
            && !(matches!(d.phase, Phase::AwaitPuback) && d.frame.is_some())
    }

    /// The generation a delivery is held for, when it is a held QoS 0
    /// delivery, and its place.
    fn qos0_ready_key(d: &Delivery) -> Option<(ConnectionGeneration, WorkCursor)> {
        match &d.phase {
            Phase::Qos0Ready(_, key) => Some((key.generation, d.cursor())),
            _ => None,
        }
    }

    fn index_qos0_ready(
        &mut self,
        (generation, place): (ConnectionGeneration, WorkCursor),
        index: usize,
    ) {
        self.qos0_ready
            .entry(generation)
            .or_default()
            .insert(place, index);
    }

    fn unindex_qos0_ready(&mut self, (generation, place): (ConnectionGeneration, WorkCursor)) {
        if let Some(held) = self.qos0_ready.get_mut(&generation) {
            held.remove(&place);
            if held.is_empty() {
                self.qos0_ready.remove(&generation);
            }
        }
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

    pub(super) fn get(&self, slot: usize) -> Option<&Delivery> {
        self.rows.get(slot)
    }

    pub(super) fn row(&self, slot: usize) -> &Delivery {
        &self.rows[slot]
    }

    pub(super) fn slab(&self) -> &BoundedSlab<Delivery> {
        &self.rows
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (usize, &Delivery)> {
        self.rows.iter()
    }

    pub(super) fn slot_of(&self, id: DeliveryId) -> Option<usize> {
        self.by_id.get(&id).copied()
    }

    pub(super) fn slot_by_op(&self, op: OperationId) -> Option<usize> {
        self.by_op.get(&op).copied()
    }

    pub(super) fn slot_by_deadline(&self, token: DeadlineToken) -> Option<usize> {
        self.by_deadline.get(&token).copied()
    }

    pub(super) fn slot_by_frame(&self, effect: EffectId) -> Option<usize> {
        self.by_frame.get(&effect).copied()
    }

    /// The rows whose frame was emitted.
    pub(super) fn frames(&self) -> usize {
        self.by_frame.len()
    }

    pub(super) fn slots_by_claim_op(&self, op: OperationId) -> Option<&ClaimSlots> {
        self.by_claim_op.get(&op)
    }

    pub(super) fn slot_by_target_pi(
        &self,
        session: SessionId,
        packet_id: OutboundPacketId,
    ) -> Option<usize> {
        self.by_target_pi.get(&(session, packet_id)).copied()
    }

    pub(super) fn session(&self, session: SessionId) -> Option<&SessionDeliveries> {
        // Nothing to look for where every delivery is of QoS 0.
        if self.by_session.is_empty() {
            return None;
        }
        self.by_session.get(&session)
    }

    pub(super) fn control_candidates(&self) -> &BTreeSet<usize> {
        &self.control_candidates
    }

    pub(super) fn has_expiring(&self) -> bool {
        !self.expiring.is_empty()
    }

    /// The bytes of the contents loaded.
    pub(super) fn loaded_bytes(&self) -> u64 {
        self.loaded_bytes
    }

    pub(super) fn active(&self, generation: ConnectionGeneration) -> usize {
        if self.by_window.is_empty() {
            return 0;
        }
        self.by_window
            .get(&generation)
            .map_or(0, UnorderedIndexSet::len)
    }

    pub(super) fn deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.by_deadline.contains_key(&token)
    }

    /// `operation`, if it claimed or consumed a row and is known to have ended.
    pub(super) fn known_claim_result(&self, operation: OperationId) -> Option<Finished> {
        if let Some(&index) = self.by_consumed_op.get(&operation) {
            return self.rows[index].consumed().cloned();
        }
        // An operation that claims several is a publication, known by itself.
        let index = self.slots_by_claim_op(operation)?.iter().next()?;
        self.rows[index].claim_result()
    }

    /// Whether fewer than `limit` QoS 0 rows of `session` are on their way
    /// to `generation`: being consumed, held, or being written. A row of the
    /// window or of an inline claim, and one can be of both, is QoS 1 or 2:
    /// the rows are visited only when the others are as many as `limit`.
    pub(super) fn qos0_consumed_below(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        limit: usize,
    ) -> bool {
        let Some(sd) = self.by_session.get(&session) else {
            return true;
        };
        let consumed = |&index: &usize| {
            let d = &self.rows[index];
            match d.phase {
                Phase::Qos0Writing(_) => {
                    d.frame.is_some_and(|(_, key)| key.generation == generation)
                }
                Phase::ConsumePending(_, key) | Phase::Qos0Ready(_, key) => {
                    key.generation == generation
                }
                _ => false,
            }
        };
        let visited = || sd.all.iter().filter(consumed).take(limit).count() < limit;
        let others = sd.inline_pending.len().max(self.active(generation));
        let below = sd.all.len() < others + limit;
        debug_assert!(!below || visited(), "a QoS 0 row in the window");
        below || visited()
    }

    pub(super) fn retired_flights(&self) -> usize {
        self.retired
            .iter()
            .map(|&index| &self.rows[index])
            .filter(|d| d.in_flight().is_some() || matches!(d.phase, Phase::InlineClaimPending(_)))
            .count()
    }

    fn index(&mut self, index: usize) {
        let d = &self.rows[index];
        self.by_id.insert(d.id, index);
        if let Some(f) = d.in_flight() {
            self.by_op.insert(f.operation, index);
            if let Some(dl) = f.deadline() {
                self.by_deadline.insert(dl, index);
            }
        }
        if let Some((effect, _)) = d.frame {
            self.by_frame.insert(effect, index);
        }
        if let Some(claim) = d.claim {
            if let Some(slots) = self.by_claim_op.get_mut(&claim.operation) {
                slots.insert(index);
            } else {
                self.by_claim_op
                    .insert(claim.operation, ClaimSlots::One(index));
            }
            if !d.retired {
                self.by_target_pi.insert((d.target, claim.packet_id), index);
            }
        }
        if let Some(consumed) = d.consumed() {
            self.by_consumed_op.insert(consumed.operation, index);
        }
        if let Some(generation) = d.window {
            self.by_window
                .get_or_insert_default(generation)
                .insert(index);
        }
        {
            let sd = self.by_session.get_or_insert_default(d.target);
            sd.all.insert(index);
            sd.count(d.loaded_bytes(), 0);
            if d.is_behind() {
                let behind = sd.behind.get_or_insert_default();
                let at = (behind.rows).partition_point(|&other| self.rows[other].id < d.id);
                behind.rows.insert(at, index);
                behind.bytes += d.loaded_bytes();
            } else {
                sd.max_order_rev = sd.max_order_rev.max(d.order_rev);
            }
            if let Some(claim) = d.claim {
                sd.add_pi(claim.packet_id);
            }
            if let Some((_, generation)) = Self::sent_gen(d) {
                sd.add_sent(generation);
            }
            if Self::is_busy_delivery(d) {
                sd.busy = sd.busy.saturating_add(1);
            }
            if Self::is_inline_pending(d) {
                sd.inline_pending.insert(index);
            }
            if Self::is_unsent_delivery(d) {
                sd.unsent.insert(index);
            }
            if Self::is_queued_delivery(d) {
                sd.queued = sd.queued.saturating_add(1);
            }
        }
        self.loaded_bytes = self.loaded_bytes.saturating_add(d.loaded_bytes());
        if Self::is_control_candidate(d) {
            self.control_candidates.insert(index);
        }
        if d.expiry.is_some() {
            self.expiring.insert(index);
        }
        if d.retired {
            self.retired.insert(index);
        }
        if Self::is_pubrec_pending(d) {
            self.pubrec_pending_count += 1;
        }
        if let Some(key) = Self::qos0_ready_key(d) {
            self.index_qos0_ready(key, index);
        }
    }

    fn unindex(&mut self, index: usize) {
        let d = &self.rows[index];
        self.by_id.remove(&d.id);
        if let Some(f) = d.in_flight() {
            self.by_op.remove(&f.operation);
            if let Some(dl) = f.deadline() {
                self.by_deadline.remove(&dl);
            }
        }
        if let Some((effect, _)) = d.frame {
            self.by_frame.remove(&effect);
        }
        let removed_pi = if let Some(claim) = d.claim {
            if let Some(set) = self.by_claim_op.get_mut(&claim.operation) {
                set.remove(&index);
                if set.is_empty() {
                    self.by_claim_op.remove(&claim.operation);
                }
            }
            if !d.retired {
                self.by_target_pi.remove(&(d.target, claim.packet_id));
            }
            Some(claim.packet_id)
        } else {
            None
        };
        if let Some(consumed) = d.consumed() {
            self.by_consumed_op.remove(&consumed.operation);
        }
        if let Some(generation) = d.window
            && let Some(set) = self.by_window.get_mut(&generation)
        {
            set.remove(&index);
        }
        let target = d.target;
        let sent_gen = Self::sent_gen(d).map(|(_, g)| g);
        let was_busy = Self::is_busy_delivery(d);
        let was_inline = Self::is_inline_pending(d);
        let was_unsent = Self::is_unsent_delivery(d);
        let was_queued = Self::is_queued_delivery(d);
        let was_behind = d.is_behind();
        let loaded = d.loaded_bytes();
        let was_ctrl = Self::is_control_candidate(d);
        let had_expiry = d.expiry.is_some();
        let was_retired = d.retired;
        let was_pubrec = Self::is_pubrec_pending(d);
        let was_qos0_ready = Self::qos0_ready_key(d);
        if let Some(sd) = self.by_session.get_mut(&target) {
            sd.all.remove(&index);
            sd.count(0, loaded);
            if let Some(pi) = removed_pi {
                let _ = sd.sub_pi(pi, &self.rows);
            }
            if let Some(generation) = sent_gen {
                sd.sub_sent(generation);
            }
            if was_busy {
                sd.busy = sd.busy.saturating_sub(1);
            }
            if was_inline {
                sd.inline_pending.remove(&index);
            }
            if was_unsent {
                sd.unsent.remove(&index);
            }
            if was_queued {
                sd.queued = sd.queued.saturating_sub(1);
            }
            if was_behind && let Some(behind) = &mut sd.behind {
                behind.rows.retain(|&other| other != index);
                behind.bytes = behind.bytes.saturating_sub(loaded);
            }
        }
        self.loaded_bytes = self.loaded_bytes.saturating_sub(loaded);
        if was_ctrl {
            self.control_candidates.remove(&index);
        }
        if had_expiry {
            self.expiring.remove(&index);
        }
        if was_retired {
            self.retired.remove(&index);
        }
        if was_pubrec {
            self.pubrec_pending_count = self.pubrec_pending_count.saturating_sub(1);
        }
        if let Some(key) = was_qos0_ready {
            self.unindex_qos0_ready(key);
        }
    }

    /// The place of the delivery `id` to `session`, claimed with its
    /// admission: the answer of the store does not carry the revision of
    /// its commit. After every row the session holds, and in the order of
    /// the identities among such claims, which is that of their commits: a
    /// claim is made only while the session owes no read and has no stored
    /// publication open.
    pub(super) fn claim_place(&self, session: SessionId, id: DeliveryId) -> WorkCursor {
        WorkCursor {
            order_rev: self
                .session(session)
                .map_or(NO_ORDER_REV, |sd| sd.max_order_rev),
            delivery: id,
        }
    }

    /// The place of the delivery `id`, behind the gap of its session.
    pub(super) fn place_behind(id: DeliveryId) -> WorkCursor {
        WorkCursor {
            order_rev: BEHIND,
            delivery: id,
        }
    }

    fn behind(&self, session: SessionId) -> Option<&Behind> {
        self.session(session)?.behind.as_deref()
    }

    /// The end of the gap of `session`: the first row kept behind it.
    pub(super) fn end_of_gap(&self, session: SessionId) -> Option<&Delivery> {
        let first = self.behind(session)?.rows.first();
        first.map(|&index| &self.rows[index])
    }

    /// Whether `session` lacks messages behind those it keeps too.
    pub(super) fn is_cut(&self, session: SessionId) -> bool {
        self.behind(session).is_some_and(|behind| behind.cut)
    }

    /// A message for `session` is stored, or will be, that memory does not have,
    /// after all those that it keeps.
    pub(super) fn cut(&mut self, session: SessionId) {
        if !self.by_session.is_empty()
            && let Some(sd) = self.by_session.get_mut(&session)
            && let Some(behind) = &mut sd.behind
        {
            behind.cut = true;
        }
    }

    /// All that comes before the first row kept behind the gap of `session` has
    /// been shown, and that row stands at `place`: they follow what was shown.
    /// The places of the others are not known. They have that of the first, and
    /// their identities keep their order (`Self::claim_place`). Returns whether
    /// the session lacks messages behind them.
    pub(super) fn close_gap(&mut self, session: SessionId, place: WorkCursor) -> bool {
        let sd = self.by_session.get_mut(&session);
        let Some(behind) = sd.and_then(|sd| sd.behind.take()) else {
            return false;
        };
        for index in behind.rows {
            self.rewrite(index, |d| d.order_rev = place.order_rev);
        }
        behind.cut
    }

    /// The last messages that `session` keeps behind a gap leave memory, until
    /// they have given `need` bytes. They leave whole: nothing of them says that
    /// a page has shown them. Returns the bytes freed.
    pub(super) fn let_go(
        &mut self,
        session: SessionId,
        need: u64,
        gone: &mut alloc::vec::Vec<Gone>,
    ) -> u64 {
        let mut freed = 0;
        while freed < need
            && let Some(&last) = self.behind(session).and_then(|behind| behind.rows.last())
        {
            let d = &self.rows[last];
            freed += d.loaded_bytes();
            gone.push(Gone {
                session,
                revision: d.revision,
                publication: d.id.publication,
                unanswered: match d.phase {
                    Phase::StorePending(operation) => Some(operation),
                    _ => None,
                },
            });
            self.cut(session);
            self.remove(last);
        }
        freed
    }

    pub(super) fn push(&mut self, delivery: Delivery) -> Result<(), CoreFault> {
        let index = self
            .rows
            .insert(delivery)
            .map_err(|_| CoreFault::StalePlan)?;
        self.index(index);
        Ok(())
    }

    /// Takes every row out, in no order.
    pub(super) fn take_all(&mut self) -> alloc::vec::Vec<Delivery> {
        let taken: alloc::vec::Vec<_> = self.rows.iter().map(|(i, d)| (i, d.clone())).collect();
        taken
            .into_iter()
            .map(|(index, delivery)| {
                self.remove(index);
                delivery
            })
            .collect()
    }

    pub(super) fn remove(&mut self, index: usize) {
        self.released += 1;
        let row = &self.rows[index];
        let (target, behind, retired) = (row.target, row.is_behind(), row.retired);
        self.unindex(index);
        self.rows.discard(index);
        if retired {
            self.forget_ended(target);
        }
        if behind
            && let Some(sd) = self.by_session.get_mut(&target)
            && sd
                .behind
                .as_ref()
                .is_some_and(|behind| behind.rows.is_empty())
        {
            sd.behind = None;
        }
    }

    /// Rewrites arbitrary fields of a delivery row, fully refreshing all
    /// secondary indices around the change.
    pub(super) fn rewrite(&mut self, index: usize, f: impl FnOnce(&mut Delivery)) {
        self.unindex(index);
        f(&mut self.rows[index]);
        self.index(index);
    }

    /// Updates a `Delivery` in place when `id`, `target`, `payload`, and `expiry`
    /// are unchanged, touching only the secondary indices whose keys changed.
    pub(super) fn mutate(&mut self, index: usize, f: impl FnOnce(&mut Delivery)) {
        let d = &self.rows[index];
        let old_flight = d.in_flight().map(|fl| (fl.operation, fl.deadline()));
        let old_frame = d.frame.map(|(e, _)| e);
        let old_claim = d.claim.map(|c| c.operation);
        let old_pi = d.claim.map(|c| c.packet_id);
        let old_target_pi = (!d.retired)
            .then(|| d.claim.map(|c| (d.target, c.packet_id)))
            .flatten();
        let old_consumed = d.consumed().map(|consumed| consumed.operation);
        let old_window = d.window;
        let old_sent = Self::sent_gen(d).map(|(_, g)| g);
        let old_busy = Self::is_busy_delivery(d);
        let old_inline = Self::is_inline_pending(d);
        let old_unsent = Self::is_unsent_delivery(d);
        let old_queued = Self::is_queued_delivery(d);
        let old_ctrl = Self::is_control_candidate(d);
        let old_pubrec = Self::is_pubrec_pending(d);
        let old_qos0_ready = Self::qos0_ready_key(d);

        f(&mut self.rows[index]);

        let d = &self.rows[index];
        let target = d.target;
        let new_flight = d.in_flight().map(|fl| (fl.operation, fl.deadline()));
        let new_frame = d.frame.map(|(e, _)| e);
        let new_claim = d.claim.map(|c| c.operation);
        let new_pi = d.claim.map(|c| c.packet_id);
        let new_target_pi = (!d.retired)
            .then(|| d.claim.map(|c| (d.target, c.packet_id)))
            .flatten();
        let new_consumed = d.consumed().map(|consumed| consumed.operation);
        let new_window = d.window;
        let new_sent = Self::sent_gen(d).map(|(_, g)| g);
        let new_busy = Self::is_busy_delivery(d);
        let new_inline = Self::is_inline_pending(d);
        let new_unsent = Self::is_unsent_delivery(d);
        let new_queued = Self::is_queued_delivery(d);
        let new_ctrl = Self::is_control_candidate(d);
        let new_pubrec = Self::is_pubrec_pending(d);
        let new_qos0_ready = Self::qos0_ready_key(d);

        if old_flight != new_flight {
            if let Some((op, dl)) = old_flight {
                self.by_op.remove(&op);
                if let Some(dl) = dl {
                    self.by_deadline.remove(&dl);
                }
            }
            if let Some((op, dl)) = new_flight {
                self.by_op.insert(op, index);
                if let Some(dl) = dl {
                    self.by_deadline.insert(dl, index);
                }
            }
        }
        if old_frame != new_frame {
            if let Some(e) = old_frame {
                self.by_frame.remove(&e);
            }
            if let Some(e) = new_frame {
                self.by_frame.insert(e, index);
            }
        }
        if old_claim != new_claim {
            if let Some(op) = old_claim
                && let Some(set) = self.by_claim_op.get_mut(&op)
            {
                set.remove(&index);
                if set.is_empty() {
                    self.by_claim_op.remove(&op);
                }
            }
            if let Some(op) = new_claim {
                if let Some(slots) = self.by_claim_op.get_mut(&op) {
                    slots.insert(index);
                } else {
                    self.by_claim_op.insert(op, ClaimSlots::One(index));
                }
            }
        }
        if old_target_pi != new_target_pi {
            if let Some(key) = old_target_pi {
                self.by_target_pi.remove(&key);
            }
            if let Some(key) = new_target_pi {
                self.by_target_pi.insert(key, index);
            }
        }
        if old_consumed != new_consumed {
            if let Some(op) = old_consumed {
                self.by_consumed_op.remove(&op);
            }
            if let Some(op) = new_consumed {
                self.by_consumed_op.insert(op, index);
            }
        }
        if old_window != new_window {
            if let Some(generation) = old_window
                && let Some(set) = self.by_window.get_mut(&generation)
            {
                set.remove(&index);
            }
            if let Some(generation) = new_window {
                self.by_window
                    .get_or_insert_default(generation)
                    .insert(index);
            }
        }
        if (old_pi != new_pi
            || old_sent != new_sent
            || old_busy != new_busy
            || old_inline != new_inline
            || old_unsent != new_unsent
            || old_queued != new_queued)
            && let Some(sd) = self.by_session.get_mut(&target)
        {
            if old_pi != new_pi {
                // A rebuild already reads the row with its new identifier.
                let rebuilt = old_pi.is_some_and(|pi| sd.sub_pi(pi, &self.rows));
                if let Some(pi) = new_pi
                    && !rebuilt
                {
                    sd.add_pi(pi);
                }
            }
            if old_sent != new_sent {
                if let Some(generation) = old_sent {
                    sd.sub_sent(generation);
                }
                if let Some(generation) = new_sent {
                    sd.add_sent(generation);
                }
            }
            if old_busy != new_busy {
                if old_busy {
                    sd.busy = sd.busy.saturating_sub(1);
                }
                if new_busy {
                    sd.busy = sd.busy.saturating_add(1);
                }
            }
            if old_inline != new_inline {
                if old_inline {
                    sd.inline_pending.remove(&index);
                }
                if new_inline {
                    sd.inline_pending.insert(index);
                }
            }
            if old_unsent != new_unsent {
                if old_unsent {
                    sd.unsent.remove(&index);
                }
                if new_unsent {
                    sd.unsent.insert(index);
                }
            }
            if old_queued != new_queued {
                if old_queued {
                    sd.queued = sd.queued.saturating_sub(1);
                }
                if new_queued {
                    sd.queued = sd.queued.saturating_add(1);
                }
            }
        }
        if old_ctrl != new_ctrl {
            if new_ctrl {
                self.control_candidates.insert(index);
            } else {
                self.control_candidates.remove(&index);
            }
        }
        if old_pubrec != new_pubrec {
            if new_pubrec {
                self.pubrec_pending_count += 1;
            } else {
                self.pubrec_pending_count = self.pubrec_pending_count.saturating_sub(1);
            }
        }
        if old_qos0_ready != new_qos0_ready {
            if let Some(key) = old_qos0_ready {
                self.unindex_qos0_ready(key);
            }
            if let Some(key) = new_qos0_ready {
                self.index_qos0_ready(key, index);
            }
        }
    }

    /// Fast path for `Change::Written`: only `local_write_completed` and
    /// `certain_never_started` change, which cannot affect any index when the
    /// delivery has no expiry. Once the transport has its last byte, the
    /// content goes: a connection is never sent a PUBLISH twice, and the next
    /// one reads it from the store.
    pub(super) fn mark_written(&mut self, index: usize, complete: bool) {
        if complete {
            self.drop_content(index);
        }
        let d = &mut self.rows[index];
        if d.expiry.is_none() {
            d.local_write_completed |= complete;
            d.certain_never_started = false;
        } else {
            self.mutate(index, |d| {
                d.local_write_completed |= complete;
                d.certain_never_started = false;
            });
        }
    }

    /// Drops the topic, payload and properties of a row that the store holds.
    /// The row keeps its identity, claim, phase and DUP state, as a recovered
    /// one does. No index depends on them.
    pub(super) fn drop_content(&mut self, index: usize) {
        let d = &mut self.rows[index];
        let bytes = d.loaded_bytes();
        self.loaded_bytes = self.loaded_bytes.saturating_sub(bytes);
        if bytes > 0
            && let Some(sd) = self.by_session.get_mut(&d.target)
        {
            sd.count(0, bytes);
        }
        d.topic = None;
        d.payload = None;
        d.properties = None;
        self.released += 1;
    }

    /// The content of the row at `index` was given to its connection.
    pub(super) fn give(&mut self, index: usize, sent: Sent) {
        let d = &self.rows[index];
        if let Some(sd) = self.by_session.get_mut(&d.target) {
            sd.give(d.loaded_bytes(), sent);
        }
    }

    /// The bytes of the contents loaded for `session`.
    pub(super) fn session_bytes(&self, session: SessionId) -> u64 {
        self.session(session).map_or(0, |sd| sd.loaded)
    }

    /// Whether a report to come covers messages of `session` that have none of
    /// their own.
    pub(super) fn is_covered(&self, session: SessionId) -> bool {
        self.session(session).is_some_and(|sd| sd.covers > 0)
    }

    /// `connection` wrote its frame `through`, and with it those before: the
    /// content of those that have no report of their own goes.
    pub(super) fn written_through(&mut self, connection: ConnectionKey, through: EffectId) {
        let through = through.sequence.get();
        let Some(sd) = self.by_session.get_mut(&connection.session) else {
            return;
        };
        if sd.covers == 0 {
            return;
        }
        if through >= sd.covers {
            sd.covers = 0;
        }
        let written = |d: &Delivery| {
            d.payload.is_some()
                && d.frame.is_some_and(|(effect, key)| {
                    key == connection && effect.sequence.get() < through
                })
        };
        let rows: alloc::vec::Vec<usize> = sd
            .all
            .iter()
            .filter(|&index| written(&self.rows[index]))
            .collect();
        for index in rows {
            self.drop_content(index);
        }
    }

    /// What `connection` holds of the messages of `session`. From
    /// `CLIENT_BYTES` on, what waits behind a message without its content, or
    /// behind a gap, is not counted: it leaves after the read of that one. O(rows
    /// not sent) then, or O(rows) where `SessionDeliveries::waiting_candidates`
    /// gives them all.
    pub(super) fn held(&self, session: SessionId, connection: ConnectionGeneration) -> u64 {
        let Some(sd) = self.session(session) else {
            return 0;
        };
        let loaded = sd.loaded - sd.behind.as_ref().map_or(0, |behind| behind.bytes);
        if loaded < CLIENT_BYTES {
            return loaded;
        }
        let waiting = || {
            (sd.waiting_candidates(connection).iter())
                .map(|index| &self.rows[index])
                .filter(|d| !d.retired && !d.is_behind())
        };
        let missing = waiting()
            .filter(|d| d.wants_content(connection))
            .map(Delivery::cursor)
            .min();
        let behind: u64 = missing.map_or(0, |missing| {
            waiting()
                .filter(|d| d.cursor() > missing)
                .map(Delivery::loaded_bytes)
                .sum()
        });
        loaded.saturating_sub(behind)
    }

    /// The connections that have a content to write whose end they report, and
    /// all that their sessions hold: it goes with them. O(rows).
    pub(super) fn holders(
        &self,
        connection_of: impl Fn(SessionId) -> Option<ConnectionGeneration>,
    ) -> alloc::vec::Vec<Holder> {
        (self.by_session.iter())
            .filter(|(_, sd)| sd.loaded > 0)
            .filter_map(|(&session, sd)| {
                let connection = ConnectionKey {
                    session,
                    generation: connection_of(session)?,
                };
                (sd.all.iter())
                    .map(|index| &self.rows[index])
                    .any(|d| {
                        d.loaded_bytes() > 0
                            && d.frame.is_some_and(|(effect, key)| {
                                let told = effect.sequence.get() <= sd.asked
                                    || matches!(d.phase, Phase::Qos0Writing(_));
                                key == connection && told
                            })
                    })
                    .then_some(Holder {
                        connection,
                        room: Room {
                            bytes: sd.loaded,
                            places: 0,
                        },
                    })
            })
            .collect()
    }

    /// How many rows, or contents of one, left.
    pub(super) fn released(&self) -> u64 {
        self.released
    }

    /// Whether a delivery of `session` waits for a page to bring the content
    /// that `connection` is to be sent. O(rows of the session).
    pub(super) fn wants_content(
        &self,
        session: SessionId,
        connection: ConnectionGeneration,
    ) -> bool {
        self.by_session.get(&session).is_some_and(|sd| {
            sd.all.iter().any(|index| {
                let d = &self.rows[index];
                !d.retired && d.wants_content(connection)
            })
        })
    }

    /// Whether a delivery of `session` lacks the content its next connection
    /// is to be sent. O(rows of the session).
    pub(super) fn lacks_content(&self, session: SessionId) -> bool {
        self.by_session.get(&session).is_some_and(|sd| {
            sd.all.iter().any(|index| {
                let d = &self.rows[index];
                !d.retired && d.payload.is_none() && !d.received()
            })
        })
    }

    /// Fast path for `Change::Finish`: transitions a steady-state `AwaitPuback`
    /// delivery to `FinishPending(in_flight)`, falling back to `mutate` on any
    /// unusual state (retired, expiry, etc.).
    pub(super) fn start_finish(&mut self, index: usize, in_flight: InFlight) {
        let d = &self.rows[index];
        if !d.retired && matches!(d.phase, Phase::AwaitPuback) && d.expiry.is_none() {
            let target = d.target;
            let sent_gen = d.frame.map(|(_, key)| key.generation);
            let op = in_flight.operation;
            let dl = in_flight.deadline();
            self.rows[index].phase = Phase::FinishPending(in_flight);
            self.by_op.insert(op, index);
            if let Some(dl) = dl {
                self.by_deadline.insert(dl, index);
            }
            if let Some(sd) = self.by_session.get_mut(&target) {
                if let Some(generation) = sent_gen {
                    sd.sub_sent(generation);
                } else {
                    sd.unsent.remove(&index);
                }
                sd.busy = sd.busy.saturating_add(1);
            }
        } else {
            self.mutate(index, |d| d.phase = Phase::FinishPending(in_flight));
        }
    }

    /// Fast path for `InlineSlotOutcome::Committed`: transitions a steady-state
    /// `InlineClaimPending` delivery to `AwaitPuback` and records its frame and
    /// window when emitted immediately.
    pub(super) fn commit_inline_emitted(&mut self, index: usize, emission: Option<Sent>) {
        let d = &self.rows[index];
        if !d.retired
            && matches!(d.phase, Phase::InlineClaimPending(_))
            && d.frame.is_none()
            && d.window.is_none()
            && d.expiry.is_none()
        {
            let target = d.target;
            let bytes = d.loaded_bytes();
            let row = &mut self.rows[index];
            row.phase = Phase::AwaitPuback;
            if let Some(sent) = emission {
                let connection = sent.connection;
                row.window = Some(connection.generation);
                row.frame = Some((sent.effect, connection));
                row.may_have_started = true;
                row.local_write_completed = false;
                self.by_frame.insert(sent.effect, index);
                self.by_window
                    .get_or_insert_default(connection.generation)
                    .insert(index);
                if let Some(sd) = self.by_session.get_mut(&target) {
                    sd.inline_pending.remove(&index);
                    sd.unsent.remove(&index);
                    sd.add_sent(connection.generation);
                    sd.give(bytes, sent);
                }
            } else if let Some(sd) = self.by_session.get_mut(&target) {
                sd.inline_pending.remove(&index);
            }
        } else {
            self.mutate(index, |d| {
                d.phase = Phase::AwaitPuback;
                if let Some(sent) = emission {
                    d.window = Some(sent.connection.generation);
                    if d.frame.is_some() {
                        d.certain_never_started = false;
                    }
                    d.frame = Some((sent.effect, sent.connection));
                    d.may_have_started = true;
                    d.local_write_completed = false;
                }
            });
            if let Some(sent) = emission {
                self.give(index, sent);
            }
        }
    }

    /// `session` has ended. Some of its rows may be left.
    pub(super) fn drop_session_cache(&mut self, session: SessionId) {
        if let Some(sd) = self.by_session.get_mut(&session) {
            sd.ended = true;
        }
        self.forget_ended(session);
    }

    fn forget_ended(&mut self, session: SessionId) {
        if self
            .by_session
            .get(&session)
            .is_some_and(|sd| sd.ended && sd.all.is_empty())
        {
            self.by_session.remove(&session);
        }
    }

    pub(super) fn has_qos0_ready(&self) -> bool {
        !self.qos0_ready.is_empty()
    }

    /// The deliveries held for `generation`, in the order of their
    /// identities: the drops its close publishes. Reads those only, and
    /// allocates nothing.
    pub(super) fn qos0_ready_for_generation(
        &self,
        generation: ConnectionGeneration,
        work: &dyn WorkObserver,
    ) -> impl Iterator<Item = (DeliveryId, SessionId, OperationId)> + '_ {
        let held = self.qos0_ready.get(&generation);
        work.note(Work::ReadyRowExamined, held.map_or(0, BTreeMap::len));
        held.into_iter()
            .flat_map(BTreeMap::values)
            .filter_map(|&index| {
                let d = &self.rows[index];
                match &d.phase {
                    Phase::Qos0Ready(finished, _) => Some((d.id, d.target, finished.operation)),
                    _ => None,
                }
            })
    }

    pub(super) fn qos0_ready_for_session(
        &self,
        session: SessionId,
        skip_generation: Option<ConnectionGeneration>,
    ) -> alloc::vec::Vec<(DeliveryId, SessionId, OperationId)> {
        if self.qos0_ready.is_empty() {
            return alloc::vec::Vec::new();
        }
        let Some(sd) = self.by_session.get(&session) else {
            return alloc::vec::Vec::new();
        };
        let mut items: alloc::vec::Vec<_> = sd
            .all
            .iter()
            .filter_map(|idx| {
                let d = &self.rows[idx];
                match &d.phase {
                    Phase::Qos0Ready(finished, key) if skip_generation != Some(key.generation) => {
                        Some((d.id, d.target, finished.operation))
                    }
                    _ => None,
                }
            })
            .collect();
        items.sort_by_key(|(id, _, _)| *id);
        items
    }

    /// The `Qos0Ready` rows that `retire_session(session)` and
    /// `close_generation(generation)` would drain: the drops a shard
    /// detach, attach or retire publishes, counted before anything changes.
    /// Reads the deliveries held for `generation` and those of `session`.
    pub(super) fn qos0_ready_drops(
        &self,
        session: Option<SessionId>,
        generation: Option<ConnectionGeneration>,
        work: &dyn WorkObserver,
    ) -> usize {
        if self.qos0_ready.is_empty() {
            return 0;
        }
        // Held for the generation, of another session than `session`.
        let mut drops = 0;
        if let Some(held) = generation.and_then(|g| self.qos0_ready.get(&g)) {
            work.note(Work::ReadyRowExamined, held.len());
            drops += held
                .values()
                .filter(|&&index| session != Some(self.rows[index].target))
                .count();
        }
        // Held by `session`, for any generation.
        if let Some(sd) = session.and_then(|s| self.by_session.get(&s)) {
            work.note(Work::ReadyRowExamined, sd.all.len());
            drops += sd
                .all
                .iter()
                .filter(|&index| matches!(self.rows[index].phase, Phase::Qos0Ready(_, _)))
                .count();
        }
        drops
    }

    pub(super) fn close_generation(
        &mut self,
        generation: ConnectionGeneration,
        work: &dyn WorkObserver,
    ) -> alloc::vec::Vec<(DeliveryId, SessionId, Finished)> {
        if let Some(indices) = self.by_window.remove(&generation) {
            for idx in indices {
                self.rewrite(idx, |delivery| {
                    if delivery.window == Some(generation) {
                        delivery.window = None;
                        if delivery.frame.is_some() {
                            delivery.certain_never_started = false;
                        }
                    }
                });
            }
        }
        let mut drained = alloc::vec::Vec::new();
        // In the order of their identities; each removal finds the set gone.
        if let Some(held) = self.qos0_ready.remove(&generation) {
            work.note(Work::ReadyRowExamined, held.len());
            for idx in held.into_values() {
                let (delivery_id, target) = (self.rows[idx].id, self.rows[idx].target);
                if let Phase::Qos0Ready(finished, _) = &self.rows[idx].phase {
                    drained.push((delivery_id, target, (**finished).clone()));
                }
                self.remove(idx);
            }
        }
        drained
    }

    pub(super) fn retire_session(
        &mut self,
        session: SessionId,
    ) -> alloc::vec::Vec<(DeliveryId, SessionId, Finished)> {
        let mut drained = alloc::vec::Vec::new();
        let mut indices: alloc::vec::Vec<usize> = self
            .by_session
            .get(&session)
            .map(|sd| sd.all.iter().collect())
            .unwrap_or_default();
        // Rows are freed in index order, so the slab reuses them in the
        // same order whatever the order of `all`.
        indices.sort_unstable();
        for index in indices {
            let keep = {
                let d = &self.rows[index];
                d.in_flight().is_some()
                    || matches!(
                        d.phase,
                        Phase::Qos0Writing(_) | Phase::InlineClaimPending(_)
                    )
            };
            if keep {
                self.rewrite(index, |d| {
                    d.retired = true;
                    d.window = None;
                    // A consumed retained replay can still be held by its
                    // adapter. Keep its content charged until the exact
                    // write or refusal removes this retired row.
                    if d.cause != DeliveryCause::RetainedReplay
                        || !matches!(d.phase, Phase::Qos0Writing(_))
                    {
                        d.topic = None;
                        d.payload = None;
                        d.properties = None;
                    }
                });
            } else {
                let (delivery_id, target) = (self.rows[index].id, self.rows[index].target);
                if let Phase::Qos0Ready(finished, _) = &self.rows[index].phase {
                    drained.push((delivery_id, target, (**finished).clone()));
                }
                self.remove(index);
            }
        }
        self.forget_ended(session);
        drained.sort_by_key(|(id, _, _)| *id);
        drained
    }

    /// Drops the content of the rows of `session` that cannot be sent now, and
    /// that the store holds: queued or awaiting their PUBACK or PUBREC, with
    /// no operation in flight. Without a `connection`, all of them; with one,
    /// those from the first that waits: at QoS 1 or 2 without a place of its
    /// `window`, or at any QoS without content. What follows it is not sent
    /// before it. Returns the bytes freed, and the row known before the first
    /// without content. Those behind a gap leave whole (`Self::let_go`).
    pub(super) fn evict_session(
        &mut self,
        session: SessionId,
        connection: Option<ConnectionGeneration>,
        window: usize,
    ) -> (u64, Option<WorkCursor>) {
        let mut places = connection.map_or(0, |connection| {
            window.saturating_sub(self.active(connection))
        });
        let mut rows: alloc::vec::Vec<usize> = match self.by_session.get(&session) {
            Some(sd) => sd.all.iter().collect(),
            None => return (0, None),
        };
        rows.sort_unstable_by_key(|&index| self.rows[index].cursor());
        let mut freed = 0u64;
        let mut before = None;
        let mut gap = connection.is_none();
        for index in rows {
            let d = &self.rows[index];
            if d.is_behind() {
                break;
            }
            let waits = !d.retired
                && d.in_flight().is_none()
                && (matches!(d.phase, Phase::Queued)
                    || (matches!(d.phase, Phase::AwaitPuback) && !d.awaits_pubcomp()))
                && (connection.is_none() || d.window != connection);
            if waits {
                let windowed = d.qos != Qos::AtMostOnce;
                gap |= d.payload.is_none() || (windowed && places == 0);
                places = places.saturating_sub(usize::from(windowed));
                if gap && d.payload.is_some() {
                    freed = freed.saturating_add(d.loaded_bytes());
                    self.drop_content(index);
                }
            }
            if !gap {
                before = Some(self.rows[index].cursor());
            }
        }
        (freed, before)
    }

    /// The last row of the session of `delivery` before it.
    pub(super) fn row_before(&self, delivery: &Delivery) -> Option<WorkCursor> {
        let rows = self.by_session.get(&delivery.target)?;
        rows.all
            .iter()
            .map(|index| self.rows[index].cursor())
            .filter(|cursor| *cursor < delivery.cursor())
            .max()
    }

    /// `evict_session` for each session, until `need` bytes are freed.
    /// `binding` gives the connection of a session and its window. Each
    /// connection that is to read again is pushed to `again`, with the row it
    /// reads after, and each message kept that leaves to `gone`. O(rows), on a
    /// refusal for the payload cache only.
    pub(super) fn evict_unsendable(
        &mut self,
        need: u64,
        binding: impl Fn(SessionId) -> Option<(Option<ConnectionGeneration>, usize)>,
        again: &mut alloc::vec::Vec<(ConnectionGeneration, Option<WorkCursor>)>,
        gone: &mut alloc::vec::Vec<Gone>,
    ) -> u64 {
        let mut freed = 0u64;
        let sessions: alloc::vec::Vec<SessionId> = self.by_session.keys().copied().collect();
        for session in sessions {
            if freed >= need {
                break;
            }
            freed = freed.saturating_add(self.let_go(session, need - freed, gone));
            if freed >= need {
                break;
            }
            let Some((connection, window)) = binding(session) else {
                continue;
            };
            let (bytes, before) = self.evict_session(session, connection, window);
            freed = freed.saturating_add(bytes);
            if let Some(connection) = connection.filter(|_| bytes > 0) {
                again.push((connection, before));
            }
        }
        freed
    }

    pub(super) fn evict_expired(
        &mut self,
        now: MessageTime,
        evicted: &mut alloc::vec::Vec<SessionId>,
        ends: &mut alloc::vec::Vec<SessionId>,
    ) {
        if self.expiring.is_empty() {
            return;
        }
        let expired: alloc::vec::Vec<usize> = self
            .expiring
            .iter()
            .copied()
            .filter(|&idx| {
                let d = &self.rows[idx];
                d.claim.is_none()
                    && matches!(d.phase, Phase::Queued)
                    && d.expiry()
                        .is_some_and(|expiry| expiry.state(now) == ExpiryState::Expired)
            })
            .collect();
        for index in expired {
            let target = self.rows[index].target;
            if !evicted.contains(&target) {
                evicted.push(target);
            }
            let end = self.end_of_gap(target).map(|end| end.id);
            if end == Some(self.rows[index].id) && !ends.contains(&target) {
                ends.push(target);
            }
            self.remove(index);
        }
    }

    pub(super) fn free_packet_id(
        &self,
        session: SessionId,
        maximum: u16,
        mutant_early_pi_release: bool,
        mutant_ignore_occupied_pi: bool,
    ) -> Option<OutboundPacketId> {
        let Some(sd) = self.by_session.get(&session) else {
            return OutboundPacketId::new(1).filter(|id| id.get() <= maximum);
        };
        if sd.all.is_empty() || mutant_ignore_occupied_pi {
            return OutboundPacketId::new(1).filter(|id| id.get() <= maximum);
        }
        if !mutant_early_pi_release && sd.pi_collisions == 0 {
            for (word_idx, &word) in sd.used_pi_mask.iter().enumerate() {
                if word != u64::MAX {
                    let candidate = (word_idx * 64 + word.trailing_ones() as usize + 1) as u16;
                    if candidate <= maximum {
                        return OutboundPacketId::new(candidate);
                    }
                    return None;
                }
            }
            if maximum <= OUTGOING_PI_BITMAP_BITS {
                return None;
            }
        }
        let reserves = |delivery: &Delivery| {
            delivery.target == session
                && delivery.claim.is_some()
                && !(mutant_early_pi_release && matches!(delivery.phase, Phase::FinishPending(_)))
        };
        let mut mask = [0u64; PI_BITMAP_WORDS];
        for idx in &sd.all {
            let delivery = &self.rows[idx];
            if reserves(delivery)
                && let Some(claim) = delivery.claim
            {
                let id = claim.packet_id.get();
                if id <= OUTGOING_PI_BITMAP_BITS {
                    let zero_based = usize::from(id - 1);
                    mask[zero_based / 64] |= 1u64 << (zero_based % 64);
                }
            }
        }
        for (word_idx, &word) in mask.iter().enumerate() {
            if word != u64::MAX {
                let candidate = (word_idx * 64 + word.trailing_ones() as usize + 1) as u16;
                if candidate <= maximum {
                    return OutboundPacketId::new(candidate);
                }
                return None;
            }
        }
        if maximum <= OUTGOING_PI_BITMAP_BITS {
            return None;
        }
        let mut used = BTreeSet::new();
        for idx in &sd.all {
            let delivery = &self.rows[idx];
            if reserves(delivery)
                && let Some(claim) = delivery.claim
            {
                used.insert(claim.packet_id.get());
            }
        }
        let candidates = outgoing_pi_candidate_limit(used.len(), maximum);
        for raw in usize::from(OUTGOING_PI_BITMAP_BITS) + 1..=candidates {
            let id = u16::try_from(raw).ok()?;
            if !used.contains(&id) {
                return OutboundPacketId::new(id);
            }
        }
        None
    }

    /// Whether `session` has more than `most` copies of retained messages that
    /// have not left. The store counts the same ones for a page of one copy, and
    /// those that have expired and that the owner has let go.
    pub(super) fn has_more_copies_than(&self, most: usize, session: SessionId) -> bool {
        let rows = self.by_session.get(&session).into_iter();
        rows.flat_map(|sd| &sd.all)
            .map(|index| &self.rows[index])
            .filter(|d| d.cause == DeliveryCause::RetainedReplay && !d.retired)
            .nth(most)
            .is_some()
    }

    /// Whether a row of `session` to be sent at QoS 0 waits to be sent on
    /// `generation`.
    pub(super) fn has_unsent_qos0(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        now: Option<MessageTime>,
    ) -> bool {
        self.by_session.get(&session).is_some_and(|sd| {
            sd.waiting_candidates(generation).iter().any(|index| {
                let d = &self.rows[index];
                d.qos == Qos::AtMostOnce && d.waiting_to_send(generation, now)
            })
        })
    }

    pub(super) fn next_send(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        now: Option<MessageTime>,
        room: bool,
    ) -> Option<(usize, &Delivery)> {
        let sd = self.by_session.get(&session)?;
        if sd.all.is_empty() {
            return None;
        }
        let sent = sd.sent_on(generation, &self.rows);
        if sent + usize::from(sd.busy) == sd.all.len() {
            return None;
        }
        let mut publish: Option<(usize, &Delivery)> = None;
        let mut pubrel: Option<(usize, &Delivery)> = None;
        let preparing = if self.pubrec_pending_count == 0 {
            None
        } else {
            sd.all
                .iter()
                .filter_map(|idx| {
                    let d = &self.rows[idx];
                    if Self::is_pubrec_pending(d) {
                        d.pubrec_rank
                    } else {
                        None
                    }
                })
                .min()
        };
        let received = |delivery: &Delivery| delivery.pubrec_rank;
        for index in sd.waiting_candidates(generation) {
            let delivery = &self.rows[index];
            if !delivery.waiting_to_send(generation, now) {
                continue;
            }
            if delivery.awaits_pubcomp() {
                if received(delivery)
                    .is_some_and(|own| preparing.is_some_and(|earlier| earlier < own))
                {
                    continue;
                }
                if pubrel.is_none_or(|(_, previous)| {
                    (received(delivery), delivery.cursor())
                        < (received(previous), previous.cursor())
                }) {
                    pubrel = Some((index, delivery));
                }
            } else if publish.is_none_or(|(_, previous)| delivery.cursor() < previous.cursor()) {
                publish = Some((index, delivery));
            }
        }
        match (publish, pubrel) {
            (Some((_, p)), Some((_, r)))
                if p.cursor() < r.cursor()
                    && (p.ready_to_send(generation, room)
                        || (room && matches!(p.phase, Phase::AwaitPuback))) =>
            {
                publish
            }
            (_, Some(_)) => pubrel,
            _ => publish,
        }
    }

    /// The next claim or consumption that goes before the answer to an earlier
    /// one, and whether a page may be read meanwhile. `room` in the window of
    /// `generation` is for the PUBLISH: no more than `most` messages are claimed
    /// that have no place in it. A claim follows those of all the rows before it,
    /// and `submitted` tells whether the command of a publication is.
    ///
    /// A message that expires is claimed only as it takes its place. After a
    /// restart nobody knows whether a claimed message was sent, so it is sent
    /// whatever its age: one that never was would come after its time
    /// ([MQTT-3.3.2-5] of MQTT 5.0).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn next_pipelined_action(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
        now: Option<MessageTime>,
        (room, most): (bool, usize),
        qos0_room: bool,
        submitted: impl Fn(OperationId) -> bool,
    ) -> (Option<PipelinedAction<'_>>, bool) {
        let Some(sd) = self.by_session.get(&session) else {
            return (None, room || qos0_room);
        };
        let indices = sd.waiting_candidates(generation);
        let mut claim_blocker: Option<WorkCursor> = None;
        let mut best_claim: Option<(usize, &Delivery)> = None;
        let mut claim_blocked_all = !room;
        let mut waiting = 0;

        let mut consume_blocker: Option<WorkCursor> = None;
        let mut best_consume: Option<(usize, &Delivery)> = None;
        let mut consume_blocked_all = !qos0_room;

        for idx in indices {
            let d = &self.rows[idx];
            if !d.waiting_to_send(generation, now) || d.awaits_pubcomp() {
                continue;
            }
            waiting += usize::from(d.claim.is_some() && d.window != Some(generation));
            match &d.phase {
                Phase::ClaimPending(f) if f.phase == CommandPhase::Submitted => {}
                Phase::AwaitPuback => claim_blocked_all |= d.window != Some(generation),
                Phase::InlineClaimPending(op) if submitted(*op) => claim_blocked_all = true,
                Phase::StorePending(op) if !submitted(*op) => {
                    claim_blocked_all = true;
                    if claim_blocker.is_none_or(|prev| d.cursor() < prev) {
                        claim_blocker = Some(d.cursor());
                    }
                }
                Phase::Queued | Phase::StorePending(_)
                    if d.qos != Qos::AtMostOnce && d.payload.is_some() =>
                {
                    if best_claim.is_none_or(|(_, prev)| d.cursor() < prev.cursor()) {
                        best_claim = Some((idx, d));
                    }
                }
                _ => {
                    claim_blocked_all = true;
                    if claim_blocker.is_none_or(|prev| d.cursor() < prev) {
                        claim_blocker = Some(d.cursor());
                    }
                }
            }
            if qos0_room {
                match &d.phase {
                    Phase::ConsumePending(f, key)
                        if f.phase == CommandPhase::Submitted && key.generation == generation => {}
                    Phase::Qos0Ready(_, key) if key.generation == generation => {}
                    Phase::Queued if d.qos == Qos::AtMostOnce && d.payload.is_some() => {
                        if best_consume.is_none_or(|(_, prev)| d.cursor() < prev.cursor()) {
                            best_consume = Some((idx, d));
                        }
                    }
                    _ => {
                        consume_blocked_all = true;
                        if consume_blocker.is_none_or(|prev| d.cursor() < prev) {
                            consume_blocker = Some(d.cursor());
                        }
                    }
                }
            }
        }
        let ahead = !room || waiting > 0;
        if waiting >= most || ahead && best_claim.is_some_and(|(_, d)| d.expiry().is_some()) {
            best_claim = None;
            claim_blocked_all = true;
        }
        if let Some((idx, d)) = best_claim
            && claim_blocker.is_none_or(|b| d.cursor() < b)
        {
            return (Some(PipelinedAction::Claim(idx, d)), false);
        }
        if let Some((idx, d)) = best_consume
            && consume_blocker.is_none_or(|b| d.cursor() < b)
        {
            return (Some(PipelinedAction::Consume(idx, d)), false);
        }
        (None, !claim_blocked_all || !consume_blocked_all)
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum PipelinedAction<'a> {
    Claim(usize, &'a Delivery),
    Consume(usize, &'a Delivery),
}

#[cfg(test)]
mod tests {
    /// Used by the tests only.
    impl super::Deliveries {
        pub(in crate::owner) fn to_vec(&self) -> alloc::vec::Vec<Delivery> {
            self.rows.values().cloned().collect()
        }

        pub(in crate::owner) fn rebuild_indices(&mut self) {
            type Kept = (SessionId, Revision, (bool, bool), (u64, u64, u64));
            self.by_id.clear();
            self.by_op.clear();
            self.by_deadline.clear();
            self.by_frame.clear();
            self.by_claim_op.clear();
            self.by_consumed_op.clear();
            self.by_target_pi.clear();
            // A row that left may have raised it: kept, not found again.
            let kept: alloc::vec::Vec<Kept> = self
                .by_session
                .iter()
                .map(|(&session, sd)| {
                    let reports = (sd.untold, sd.asked, sd.covers);
                    let cut = sd.behind.as_ref().is_some_and(|behind| behind.cut);
                    (session, sd.max_order_rev, (cut, sd.ended), reports)
                })
                .collect();
            self.by_session.clear();
            self.by_window.clear();
            self.control_candidates.clear();
            self.expiring.clear();
            self.retired.clear();
            self.pubrec_pending_count = 0;
            self.qos0_ready.clear();
            self.loaded_bytes = 0;
            let live: alloc::vec::Vec<usize> = self.rows.iter().map(|(idx, _)| idx).collect();
            for index in live {
                self.index(index);
            }
            for (session, order_rev, (cut, ended), reports) in kept {
                if cut {
                    self.cut(session);
                    assert!(self.is_cut(session), "no row is kept behind the gap");
                }
                let sd = self.by_session.get_or_insert_default(session);
                assert!(
                    sd.max_order_rev <= order_rev,
                    "a row was not counted in the greatest order of {session:?}"
                );
                sd.max_order_rev = order_rev;
                (sd.untold, sd.asked, sd.covers) = reports;
                sd.ended = ended;
            }
        }
    }

    use super::*;
    use alloc::string::String;
    use alloc::vec::Vec;
    use core::fmt::Write;

    type SessionDeliveriesSnapshot = (
        Vec<usize>,
        Vec<usize>,
        Vec<usize>,
        u16,
        u16,
        [u64; PI_BITMAP_WORDS],
        u16,
        Vec<(ConnectionGeneration, usize)>,
        u64,
        Option<(Vec<usize>, u64, bool)>,
    );

    impl SessionDeliveries {
        fn is_clean_empty(&self) -> bool {
            self.all.is_empty()
                && self.inline_pending.is_empty()
                && self.unsent.is_empty()
                && self.busy == 0
                && self.queued == 0
                && self.behind.is_none()
                && self.sent_count == 0
                && self.sent_before == 0
                && self.used_pi_mask == [0u64; PI_BITMAP_WORDS]
                && self.pi_collisions == 0
                && self.loaded == 0
        }

        fn snapshot_parts(&self, deliveries: &BoundedSlab<Delivery>) -> SessionDeliveriesSnapshot {
            let mut all: Vec<usize> = self.all.iter().collect();
            all.sort_unstable();
            let mut inline_pending: Vec<usize> = self.inline_pending.iter().collect();
            inline_pending.sort_unstable();
            let mut unsent: Vec<usize> = self.unsent.iter().collect();
            unsent.sort_unstable();
            let mut gens = BTreeSet::new();
            for idx in &self.all {
                if let Some((_, g)) = Deliveries::sent_gen(&deliveries[idx]) {
                    gens.insert(g);
                }
            }
            let sent: Vec<(ConnectionGeneration, usize)> = gens
                .into_iter()
                .map(|g| (g, self.sent_on(g, deliveries)))
                .collect();
            for &(generation, count) in &sent {
                assert_eq!(count, self.sent_on_former(generation, deliveries));
            }
            let newest = sent.last().map(|&(generation, _)| generation);
            assert!(newest.is_none() || newest <= self.sent_gen, "{self:?}");
            (
                all,
                inline_pending,
                unsent,
                self.busy,
                self.queued,
                self.used_pi_mask,
                self.pi_collisions,
                sent,
                self.loaded,
                (self.behind.as_ref())
                    .map(|behind| (behind.rows.clone(), behind.bytes, behind.cut)),
            )
        }
    }

    impl Deliveries {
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
            fn one(value: impl core::fmt::Debug) -> String {
                let mut text = String::new();
                write!(text, "{value:?}").unwrap();
                text
            }
            for (&session, sd) in self.by_session.iter() {
                if sd.all.is_empty() {
                    assert!(
                        sd.is_clean_empty(),
                        "warm empty SessionDeliveries drifted for {session:?}: {sd:?}"
                    );
                }
            }
            let sessions = all(self
                .by_session
                .iter()
                .filter(|(_, sd)| !sd.all.is_empty())
                .map(|(&s, sd)| (s, sd.snapshot_parts(&self.rows))));
            let windows = all(self.by_window.iter().filter_map(|(&g, set)| {
                if set.is_empty() {
                    None
                } else {
                    let mut v: Vec<usize> = set.iter().collect();
                    v.sort_unstable();
                    Some((g, v))
                }
            }));
            let claim_ops = all(self.by_claim_op.iter().map(|(k, set)| {
                assert!(!set.is_empty(), "empty by_claim_op bucket leaked for {k:?}");
                let mut v: Vec<usize> = set.iter().collect();
                v.sort_unstable();
                (k, v)
            }));
            alloc::vec![
                all(self.by_id.iter().map(|(k, &v)| (k, v))),
                all(self.by_op.iter().map(|(k, &v)| (k, v))),
                all(self.by_deadline.iter().map(|(&k, &v)| (k, v))),
                all(self.by_frame.iter().map(|(k, &v)| (k, v))),
                claim_ops,
                all(self.by_consumed_op.iter().map(|(k, &v)| (k, v))),
                all(self.by_target_pi.iter().map(|(&k, &v)| (k, v))),
                sessions,
                windows,
                one(&self.control_candidates),
                one(&self.expiring),
                one(&self.retired),
                one(self.pubrec_pending_count),
                one(&self.qos0_ready),
                one(self.loaded_bytes),
            ]
        }

        pub(in crate::owner) fn row_mut(&mut self, slot: usize) -> &mut Delivery {
            &mut self.rows[slot]
        }

        pub(in crate::owner) fn last_mut(&mut self) -> Option<&mut Delivery> {
            self.rows.last_mut()
        }
    }

    const TARGET: SessionId = SessionId::new(7);

    fn claimed(index: u32, packet_id: u16) -> Delivery {
        let publication = PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            PublicationSeq::new(1),
        );
        Delivery {
            id: DeliveryId { publication, index },
            order_rev: NO_ORDER_REV,
            target: TARGET,
            revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
            retain: false,
            expiry: None,
            properties: None,
            claim: Some(DeliveryClaim {
                operation: OperationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(1),
                    LogicalOwnerId::new(0),
                    OperationSeq::new(u64::from(index) + 1),
                ),
                packet_id: OutboundPacketId::new(packet_id).unwrap(),
                await_pubcomp: false,
            }),
            topic: None,
            payload: None,
            phase: Phase::AwaitPuback,
            claim_answers: None,
            window: None,
            frame: None,
            local_write_completed: false,
            may_have_started: false,
            certain_never_started: false,
            pubrec_rank: None,
            retired: false,
        }
    }

    /// A session whose rows hold one identifier twice counts one collision.
    /// Moving another of its rows to a new identifier does not add one.
    #[test]
    fn a_new_identifier_counts_no_collision_it_does_not_make() {
        let mut deliveries = Deliveries::new(NonZeroU32::new(8).unwrap(), 8).unwrap();
        for (index, packet_id) in [(0, 1), (1, 1), (2, 2)] {
            deliveries.push(claimed(index, packet_id)).unwrap();
        }
        let moved = *deliveries.by_id.get(&claimed(2, 2).id).unwrap();
        deliveries.mutate(moved, |row| {
            if let Some(claim) = row.claim.as_mut() {
                claim.packet_id = OutboundPacketId::new(3).unwrap();
            }
        });
        assert_eq!(deliveries.by_session[&TARGET].pi_collisions, 1);
        let kept = deliveries.index_snapshot();
        deliveries.rebuild_indices();
        assert_eq!(kept, deliveries.index_snapshot());
    }

    /// Once a session that came back was sent again all that its last
    /// connection had in flight, only what is not sent yet is looked at, though
    /// more is sent without a pause.
    #[test]
    fn a_session_that_was_sent_all_again_only_looks_at_what_is_not_sent() {
        let sent_on = |sequence: u64, generation: u64| {
            let effect = EffectId {
                epoch: RunEpoch::new(1),
                owner: LogicalOwnerId::new(0),
                sequence: EffectSeq::new(sequence),
            };
            let key = ConnectionKey {
                session: TARGET,
                generation: ConnectionGeneration::new(generation),
            };
            Some((effect, key))
        };
        let mut deliveries = Deliveries::new(NonZeroU32::new(8).unwrap(), 8).unwrap();
        for index in 0..4 {
            let packet_id = 1 + u16::try_from(index).unwrap();
            deliveries.push(claimed(index, packet_id)).unwrap();
        }
        let slots: Vec<usize> = deliveries.rows.iter().map(|(slot, _)| slot).collect();
        let looked_at = |deliveries: &Deliveries| {
            let kept = deliveries.index_snapshot();
            assert!(!kept.is_empty());
            let sd = deliveries.session(TARGET).unwrap();
            sd.waiting_candidates(ConnectionGeneration::new(4)).len()
        };
        deliveries.mutate(slots[0], |row| row.frame = sent_on(1, 3));
        deliveries.mutate(slots[1], |row| row.frame = sent_on(2, 3));
        assert_eq!(looked_at(&deliveries), 4, "two are to be sent again");
        deliveries.mutate(slots[0], |row| row.frame = sent_on(3, 4));
        assert_eq!(looked_at(&deliveries), 4, "one is");
        deliveries.mutate(slots[1], |row| row.frame = sent_on(4, 4));
        assert_eq!(looked_at(&deliveries), 2);
        deliveries.mutate(slots[2], |row| row.frame = sent_on(5, 4));
        assert_eq!(looked_at(&deliveries), 1);
    }

    /// A session ends with a message in memory, and perhaps one whose claim has
    /// no answer yet: with the last of them, nothing is left of the session. Its
    /// rows leave before the table knows that it has ended, or after.
    #[test]
    fn a_session_that_ends_with_messages_in_memory_leaves_nothing() {
        for (rows_first, waits) in [(false, true), (true, true), (false, false), (true, false)] {
            let mut deliveries = Deliveries::new(NonZeroU32::new(8).unwrap(), 8).unwrap();
            deliveries.push(claimed(0, 1)).unwrap();
            let mut under_way = claimed(1, 2);
            let operation = under_way.claim.expect("claimed").operation;
            under_way.phase = Phase::InlineClaimPending(operation);
            let id = under_way.id;
            if waits {
                deliveries.push(under_way).unwrap();
            }
            if rows_first {
                let _ = deliveries.retire_session(TARGET);
                deliveries.drop_session_cache(TARGET);
            } else {
                deliveries.drop_session_cache(TARGET);
                let _ = deliveries.retire_session(TARGET);
            }
            if waits {
                assert_eq!(deliveries.retired_flights(), 1);
                let left = deliveries.slot_of(id).expect("without an answer");
                deliveries.remove(left);
            }
            assert!(deliveries.by_session.is_empty(), "its entry stays for ever");
        }
    }

    /// An inline claim that has its place in the window is one row, not two:
    /// it hides no QoS 0 row on its way.
    #[test]
    fn a_claim_with_its_place_in_the_window_is_counted_once() {
        let generation = ConnectionGeneration::new(3);
        let key = ConnectionKey {
            session: TARGET,
            generation,
        };
        let mut deliveries = Deliveries::new(NonZeroU32::new(8).unwrap(), 8).unwrap();
        let operation = |row: &Delivery| row.claim.expect("claimed").operation;
        let answers = Answers::new(EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(1),
        });
        let mut inline = claimed(0, 1);
        inline.phase = Phase::InlineClaimPending(operation(&inline));
        inline.window = Some(generation);
        deliveries.push(inline).unwrap();
        for index in 1..=2 {
            let mut row = claimed(index, 1);
            let consumed = Finished::new(
                operation(&row),
                answers.clone(),
                CommandPhase::Consumed,
                None,
            );
            row.qos = Qos::AtMostOnce;
            row.claim = None;
            row.phase = Phase::Qos0Ready(alloc::boxed::Box::new(consumed), key);
            deliveries.push(row).unwrap();
        }
        assert!(!deliveries.qos0_consumed_below(TARGET, generation, 2));
        assert!(deliveries.qos0_consumed_below(TARGET, generation, 3));
    }
}
