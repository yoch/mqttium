//! Pure deterministic hooks for multi-owner Delivery Shards (record 0066).
//!
//! A Coordinator owner (`LogicalOwnerId(0)`) owns ingress, routing, sessions,
//! wills, and publication admission. Outgoing delivery work (QoS 1/2 emit,
//! PUBACK/PUBREC/PUBCOMP handling, `LoadWork`/`ClaimDelivery`/`FinishDelivery`,
//! and volatile QoS 0 pacing) may be delegated to resident `DeliveryShard`
//! `Owner` instances (`LogicalOwnerId(1..=K)`), each backed by its own
//! disjoint `Outbox` and `ReceiptOrigin`.
//!
//! All types in this module remain `no_std + alloc` and pure deterministic:
//! no threads, atomics, sockets, or clocks live in `mqttiumd-core`.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::num::{NonZeroU32, NonZeroUsize};

use super::connections::Connection;
use super::deliveries::{Delivery, Phase};
use super::pubsub::{Emission, LiveMessage, carried_bytes};
use super::{Draft, Owner, OwnerConfig, OwnerRefusal, OwnerRefused, Stop};
use crate::contract::access::SharedAccess;
use crate::contract::capacity::{CapacityNeed, PayloadBytes, Resource, WakeCondition};
use crate::contract::effects::{Effect, EffectReservation, EffectSink, Input, Outbox};
use crate::contract::ids::{
    ConnectionGeneration, ConnectionKey, DeliveryId, OperationId, OutboundPacketId, Revision,
    SessionId,
};
use crate::contract::message_expiry::MessageExpiry;
use crate::contract::packet::{Qos, SharedBytes};
use crate::contract::properties::PublishProperties;
use crate::contract::pubsub::{DeliveryClaim, Qos0DropReason, Qos0Origin};
use crate::contract::session::SessionExpiry;
use crate::contract::step::{CoreFault, Exhaustion, StepOutcome, TurnGrant};

/// The store limits recovery gives an owner (`RecoveredFact::Limits`). A
/// `DeliveryShard` owner runs no recovery inventory and receives the
/// coordinator's instead.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ShardLimits {
    pub max_targets: u32,
    pub max_topic_bytes: u32,
    pub max_payload_bytes: PayloadBytes,
}

/// The stored messages that a start found with a claim, without their content.
/// The shard that serves their session holds them from its first turn: it gives
/// none of their Packet Identifiers to another message (ADR 0028).
#[derive(Debug, Default)]
pub struct RecoveredClaims(Vec<Delivery>);

impl RecoveredClaims {
    /// Takes out those of the sessions that `served` says.
    #[must_use]
    pub fn take(&mut self, served: impl Fn(SessionId) -> bool) -> Self {
        Self(self.0.extract_if(.., |d| served(d.target)).collect())
    }
}

/// Progress required for this generation's already observed delivery ACKs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardAckProgress {
    Settled,
    /// For the result of a delivery of its session.
    Waiting,
    /// For room in the effect box, which all the sessions share. Its return
    /// names no session.
    WaitingForRoom,
}

impl ShardAckProgress {
    #[must_use]
    pub const fn is_waiting(self) -> bool {
        matches!(self, Self::Waiting | Self::WaitingForRoom)
    }
}

/// External lease oracle consulted by a Coordinator owner when outgoing
/// deliveries are delegated to separate resident `DeliveryShard` owners.
///
/// The trait is pure and synchronous (`no_std + alloc`); production runtimes
/// implement it with lock-free per-session lease slots, while deterministic
/// tests may supply an in-memory oracle.
pub trait InlineClaimOracle {
    /// Attempts to reserve an inline claim slot and a free outbound Packet
    /// Identifier (`1..=512`) for `session` to receive a live QoS 1/2
    /// publication of `payload_bytes`. With `at_once`, only if the message has
    /// its place in the window of the client then.
    fn try_reserve(
        &mut self,
        session: SessionId,
        qos: Qos,
        payload_bytes: u64,
        at_once: bool,
    ) -> Option<(ConnectionGeneration, OutboundPacketId)>;

    /// Marks `session` ineligible for further inline claims until the owning
    /// shard completes a store catch-up scan and re-publishes eligibility.
    /// Invoked only when an admission actually applies (never on a refused plan).
    fn mark_ineligible(&mut self, session: SessionId);

    /// Undoes a provisional reservation made during a transition plan that was
    /// refused before applying or whose store admission returned
    /// `RejectedCertain`.
    fn rollback(&mut self, session: SessionId, packet_id: OutboundPacketId);

    /// The deliveries of `session` its shard finished and the coordinator
    /// has not settled yet (the per-session queue bound): read where a
    /// receiver would be skipped at its bound.
    fn completed(&self, session: SessionId) -> u32 {
        let _ = session;
        0
    }

    /// Settles `count` completions of `session` read by `Self::completed`,
    /// when the change that read them is applied.
    fn consume_completed(&mut self, session: SessionId, count: u32) {
        let _ = (session, count);
    }

    /// `Owner::raise_qos0_hold`, for the shard of `session`: it is told
    /// before anything that comes after.
    fn hold_qos0(&mut self, session: SessionId, stored: bool, awaits: bool);
}

/// One inline-claimed delivery handed from the Coordinator owner to the
/// target session's owning `DeliveryShard` after `PublicationAdmitted` commits.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DelegatedClaim {
    pub delivery: DeliveryId,
    pub target: SessionId,
    pub target_revision: Revision,
    pub qos: Qos,
    /// The RETAIN bit of its frame.
    pub retain: bool,
    pub claim_operation: OperationId,
    pub packet_id: OutboundPacketId,
    pub generation: ConnectionGeneration,
}

/// All inline-claimed deliveries belonging to one committed (or rejected)
/// Coordinator publication admission.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DelegatedInlineBatch {
    pub operation: OperationId,
    pub topic: SharedBytes,
    pub payload: SharedBytes,
    pub expiry: Option<MessageExpiry>,
    pub properties: Option<Arc<PublishProperties>>,
    pub claims: Vec<DelegatedClaim>,
}

/// Whose session a delivery shard serves: the client the access policy judges
/// for a message that waited. Shared with the coordinator's session.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Reader {
    /// The user the session belongs to; None is the shared anonymous
    /// principal.
    pub owner: Option<SharedBytes>,
    pub client_id: SharedBytes,
}

/// Used by the tests only.
#[cfg(test)]
impl Reader {
    pub(super) fn anonymous(client_id: &[u8]) -> Self {
        Self {
            owner: None,
            client_id: SharedBytes::copy_from(client_id, 128).unwrap(),
        }
    }
}

/// One target selected by the Coordinator for a live volatile QoS 0 publish.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DelegatedQos0Target {
    pub target: SessionId,
    pub connection: Option<ConnectionKey>,
    /// The RETAIN bit of its frame.
    pub retain: bool,
}

/// Routed volatile QoS 0 publication handed from the Coordinator to delivery
/// shards for per-connection windowing and emission.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DelegatedQos0Batch {
    pub message: LiveMessage,
    pub targets: Vec<DelegatedQos0Target>,
}

impl DelegatedQos0Batch {
    /// Whether it goes to `session`: its targets are in order.
    pub(super) fn reaches(&self, session: SessionId) -> bool {
        (self.targets.binary_search_by_key(&session, |to| to.target)).is_ok()
    }
}

/// Outcome of a direct shard-only step (`step_shard_inline_committed` or
/// `step_shard_qos0`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ShardStepOutcome {
    /// Applied completely; `accepted` counts effects delivered immediately to
    /// `sink`, and `emitted` indicates whether an outbound frame effect was
    /// produced in this step.
    Applied { accepted: usize, emitted: bool },
    /// Refused without mutating state because a local bound was reached.
    NeedCapacity(CapacityNeed),
    /// Refused because an identity counter or outbox reservation table ran out.
    Exhausted(Exhaustion),
    /// Internal invariant violation.
    Fatal(CoreFault),
}

impl Owner {
    /// Constructs a resident `DeliveryShard` owner that already considers
    /// recovery closed and uses `limits` discovered by the Coordinator. No
    /// publication comes to it from a client but volatile ones: it has the
    /// place of one exchange, and `OwnerConfig::max_exchanges` bounds its
    /// queue of volatile deliveries. It
    /// reports its completions for the queue bound only once
    /// `Owner::report_queue_completions` is called.
    ///
    /// `access` is the policy in force and its revision
    /// (`Owner::access_revision`). A shard has no policy of its own: one
    /// that was told none would allow everything.
    ///
    /// `claims` are those of the sessions that this shard is to serve.
    #[expect(
        clippy::result_large_err,
        reason = "a refusal hands the box back by value, matching Owner::new"
    )]
    pub fn new_delivery_shard(
        config: OwnerConfig,
        outbox: Outbox,
        limits: ShardLimits,
        access: (SharedAccess, u64),
        claims: RecoveredClaims,
    ) -> Result<Self, OwnerRefused> {
        let mut owner = Self::with_exchanges(config, NonZeroU32::MIN, outbox)?;
        for claimed in claims.0 {
            if owner.pubsub.deliveries.push(claimed).is_err() {
                let reason = OwnerRefusal::TooManyClaims;
                let outbox = owner.outbox;
                return Err(OwnerRefused { outbox, reason });
            }
        }
        owner.shard_set_access(access.0, access.1);
        owner.recovery = None;
        owner.epoch_recovered = true;
        owner.limits = Some(limits);
        owner.route_revision = Some(Revision::new(0));
        owner.inline_claim_enabled = true;
        Ok(owner)
    }

    /// Returns the recovered store limits of this owner, if recovery has
    /// supplied them.
    #[must_use]
    pub fn shard_limits(&self) -> Option<ShardLimits> {
        self.limits
    }

    /// Configures this Coordinator owner to delegate outgoing deliveries
    /// (inline QoS 1/2 claims and volatile QoS 0 batches) to external
    /// `DeliveryShard` owners.
    pub fn enable_delegated_deliveries(&mut self) {
        self.delegated_deliveries = true;
    }

    /// Gives away the claims that the recovery found, once it is complete and
    /// before a client connects. The shards serve them from here on.
    #[must_use]
    pub fn hand_over_claims(&mut self) -> RecoveredClaims {
        RecoveredClaims(self.pubsub.deliveries.take_all())
    }

    /// The next message to the delivery shard of `connection` attaches it. A
    /// message accepted before is stored for the session, as while it is away,
    /// and the shard reads it; one accepted from now on comes behind the
    /// attach. It is so until its client no longer reads
    /// (`Owner::connection_leaves`).
    pub fn shard_attached(&mut self, connection: ConnectionKey) {
        self.pubsub.connections.attach(connection.generation);
        self.hand_discovery_owed(connection.session);
    }

    /// Applies `input` with an external `InlineClaimOracle`, without immediate
    /// sink dispatch.
    pub fn step_with_oracle(
        &mut self,
        input: Input,
        grant: TurnGrant,
        oracle: &mut dyn InlineClaimOracle,
    ) -> StepOutcome {
        self.step_with_sink_and_oracle::<dyn EffectSink>(input, grant, None, Some(oracle))
            .0
    }

    /// Applies `input` with an external `InlineClaimOracle` and immediate
    /// `sink` dispatch when the outbox is empty.
    pub fn step_and_dispatch_with_oracle(
        &mut self,
        input: Input,
        grant: TurnGrant,
        sink: &mut dyn EffectSink,
        oracle: &mut dyn InlineClaimOracle,
    ) -> (StepOutcome, usize) {
        self.step_with_sink_and_oracle(input, grant, Some(sink), Some(oracle))
    }

    /// In-place variant of [`Self::step_with_oracle`].
    pub fn step_in_place_with_oracle(
        &mut self,
        input: &mut Option<Input>,
        grant: TurnGrant,
        oracle: &mut dyn InlineClaimOracle,
    ) -> super::StepResult {
        self.step_in_place_with_sink_and_oracle::<dyn EffectSink>(input, grant, None, Some(oracle))
            .0
    }

    /// Monomorphized, in-place variant of [`Self::step_and_dispatch_with_oracle`]
    /// for concrete sinks.
    pub fn step_and_dispatch_in_place_with_oracle<S: EffectSink>(
        &mut self,
        input: &mut Option<Input>,
        grant: TurnGrant,
        sink: &mut S,
        oracle: &mut dyn InlineClaimOracle,
    ) -> (super::StepResult, usize) {
        self.step_in_place_with_sink_and_oracle(input, grant, Some(sink), Some(oracle))
    }

    /// Takes the inline-claimed delivery batch committed by the last applied
    /// `PublicationAdmitted` result, if any.
    pub fn take_last_delegated_committed(&mut self) -> Option<DelegatedInlineBatch> {
        self.last_delegated_committed.take()
    }

    /// Takes the inline-claimed delivery batch rolled back by the last applied
    /// `RejectedCertain` result, if any.
    pub fn take_last_delegated_rejected(&mut self) -> Option<DelegatedInlineBatch> {
        self.last_delegated_rejected.take()
    }

    /// Takes the routed volatile QoS 0 batch produced by the last applied
    /// QoS 0 `Publish` packet, if any.
    pub fn take_last_delegated_qos0(&mut self) -> Option<DelegatedQos0Batch> {
        self.last_delegated_qos0.take()
    }

    /// Returns `(target_session, packet_id)` if the last applied transition
    /// removed a finished delivery from `pubsub.deliveries`.
    #[must_use]
    pub fn last_finished_delivery(&self) -> Option<(SessionId, Option<OutboundPacketId>)> {
        self.last_finished_delivery
    }

    /// Whether an inline admission carrying a claim for `session` has an
    /// unknown outcome. A claim of the session committed meanwhile is held
    /// by the caller and handed over once none is: the earlier claim may
    /// still commit, and its publication comes first.
    #[must_use]
    pub fn delegated_inline_unknown(&self, session: SessionId) -> bool {
        !self.delegated_inline_unknown.is_empty()
            && self.delegated_inline_unknown.iter().any(|operation| {
                self.delegated_inline_by_op
                    .get(operation)
                    .is_some_and(|batch| batch.claims.iter().any(|claim| claim.target == session))
            })
    }

    /// Whether the step of the commit of `operation` names the stored
    /// targets of its publication (`Self::last_inline_ready_target`): an
    /// admission whose targets were not all claimed inline, or a retained
    /// QoS 0 publication.
    #[must_use]
    pub fn names_stored_targets_at_commit(&self, operation: OperationId) -> bool {
        self.non_inline_targets_by_op.contains_key(&operation)
            || self.pubsub.retained.get(operation).is_some()
    }

    /// Number of in-flight delegated inline-claimed admissions currently
    /// targeting `session` on this Coordinator.
    #[must_use]
    pub fn pending_delegated_inline_count(&self, session: SessionId) -> usize {
        self.delegated_inline_by_session
            .get(&session)
            .copied()
            .unwrap_or(0)
    }

    /// Reserve before mutating (ADR 0006): a shard detach, attach or retire
    /// drops each held `Qos0Ready` delivery it ends with a `Qos0Dropped`,
    /// so it changes nothing unless the box has a place for every one. The
    /// detach fence (`shard_ack_progress`) waits for that room; an attach or
    /// retire follows the detach of every earlier generation of its session
    /// and holds none. Entering without the room is a fault, never a drop
    /// removed without its effect.
    fn check_shard_drop_room(
        &self,
        session: Option<SessionId>,
        generation: Option<ConnectionGeneration>,
    ) -> Result<(), CoreFault> {
        let drops = self
            .pubsub
            .deliveries
            .qos0_ready_drops(session, generation, &*self.work);
        let wakes = generation.is_some_and(|generation| self.close_wakes(generation));
        match NonZeroUsize::new(drops + usize::from(wakes)) {
            Some(drops) if self.outbox.check_reserve(drops).is_err() => {
                Err(CoreFault::ReservationOverrun)
            }
            _ => Ok(()),
        }
    }

    /// Whether the end of `generation` starts the continuation that drops
    /// the live messages that waited in its closed lane.
    fn close_wakes(&self, generation: ConnectionGeneration) -> bool {
        self.pubsub.close_wakes(generation)
    }

    /// Ends `generation`; `check_shard_drop_room` made room for the effects.
    fn close_shard_generation(
        &mut self,
        generation: ConnectionGeneration,
    ) -> Result<(), CoreFault> {
        if self.close_wakes(generation) {
            let mut draft = self.new_draft();
            let planned = self.plan_qos0_release(generation, &mut draft);
            let published = draft.effects.items[0].take().and_then(|effect| {
                let key = self.outbox.reserve(NonZeroUsize::MIN).ok()?;
                self.outbox.publish(key, effect).ok()
            });
            let counters = draft.counters;
            self.return_scratch_effects(draft.effects);
            let (Ok(continuation), Some(_)) = (planned, published) else {
                return Err(CoreFault::ReservationOverrun);
            };
            self.counters = counters;
            self.pubsub.start_continuation(continuation);
        }
        let dropped = self.pubsub.close(generation, &*self.work);
        self.finish_shard_dropped_qos0(dropped)?;
        if !self.is_closed(generation) {
            self.remember_closed(generation)?;
        }
        Ok(())
    }

    fn finish_shard_dropped_qos0(
        &mut self,
        dropped: Vec<(DeliveryId, SessionId, super::Finished)>,
    ) -> Result<(), CoreFault> {
        for (delivery, target, done) in dropped {
            let operation = done.operation;
            let mut draft = self.new_draft();
            // The place of the drop is reserved before the operation is
            // remembered finished; `check_shard_drop_room` made it certain.
            let key = if draft
                .emit(|| Effect::Qos0Dropped {
                    origin: Qos0Origin::Consumed {
                        delivery,
                        operation,
                    },
                    target: Some(target),
                    receivers: 1,
                    reason: Qos0DropReason::ConnectionClosed,
                })
                .is_ok()
                && let Some(count) = NonZeroUsize::new(draft.effects.count)
            {
                self.outbox.reserve(count).ok()
            } else {
                None
            };
            let Some(key) = key else {
                self.return_scratch_effects(draft.effects);
                return Err(CoreFault::ReservationOverrun);
            };
            if let Err(fault) = self.remember_finished(done) {
                let _ = self.outbox.release(key);
                self.return_scratch_effects(draft.effects);
                return Err(fault);
            }
            for slot in &mut draft.effects.items[..draft.effects.count] {
                if let Some(effect) = slot.take()
                    && self.outbox.publish(key, effect).is_err()
                {
                    self.return_scratch_effects(draft.effects);
                    return Err(CoreFault::ReservationOverrun);
                }
            }
            draft.effects.count = 0;
            self.counters = draft.counters;
            self.return_scratch_effects(draft.effects);
        }
        Ok(())
    }

    /// Installs or rebinds `session` of `reader` on a `DeliveryShard` owner
    /// with its active connection settings and marks it needing a store scan
    /// before inline eligibility can be advertised. Such an owner finds no
    /// session by its ClientID.
    pub fn shard_attach_session(
        &mut self,
        session: SessionId,
        reader: Reader,
        revision: Revision,
        connection: ConnectionGeneration,
        receive_maximum: u16,
        maximum_packet_size: u32,
    ) -> Result<(), CoreFault> {
        if receive_maximum == 0 || maximum_packet_size == 0 {
            return Err(CoreFault::ImpossibleInput);
        }
        if let Some(&idx) = self.session_by_id.get(&session) {
            let old_revision = self.sessions.as_slice()[idx].revision;
            let old_conn = self.sessions.as_slice()[idx].connection;
            if old_revision != revision {
                self.check_shard_drop_room(Some(session), old_conn.filter(|g| *g != connection))?;
                let dropped = self.pubsub.retire_session(session);
                self.finish_shard_dropped_qos0(dropped)?;
                if let Some(old_gen) = old_conn
                    && old_gen != connection
                {
                    self.close_shard_generation(old_gen)?;
                }
                self.replace_session(
                    idx,
                    super::Session {
                        owner: reader.owner,
                        queued_messages: 0,
                        id: session,
                        client_id: reader.client_id,
                        revision,
                        connection: Some(connection),
                        expiry: SessionExpiry::Never,
                        opened_by: None,
                        detached: None,
                        will_managed: false,
                        will_armed: false,
                        acks: Default::default(),
                    },
                )?;
            } else {
                if let Some(old_gen) = old_conn
                    && old_gen != connection
                {
                    self.check_shard_drop_room(None, Some(old_gen))?;
                    self.close_shard_generation(old_gen)?;
                }
                self.set_session_connection(idx, Some(connection))?;
            }
        } else {
            self.push_session(super::Session {
                owner: reader.owner,
                queued_messages: 0,
                id: session,
                client_id: reader.client_id,
                revision,
                connection: Some(connection),
                expiry: SessionExpiry::Never,
                opened_by: None,
                detached: None,
                will_managed: false,
                will_armed: false,
                acks: Default::default(),
            })?;
        }
        let settings = Connection {
            generation: connection,
            last_qos0_ingress: 0,
            maximum_packet_size,
            receive_maximum: receive_maximum.min(super::MAX_OUTGOING_WINDOW),
            rescan_needed: true,
            caught_up: false,
            dirty_during_load: false,
            unread: super::connections::NOT_UNREAD,
            leased: false,
            attached: true,
            leaves: false,
            suback_owed: false,
        };
        if let Some(cidx) = self.pubsub.connection(connection) {
            self.pubsub.connections.replace(cidx, settings)?;
            self.pubsub.connections.clear_known_through(connection);
        } else {
            self.pubsub.connections.push(settings)?;
        }
        self.connect_qos0_hold(session, false);
        Ok(())
    }

    /// Called only after the stopped transport's observations have been applied.
    pub fn shard_ack_progress(&self, connection: ConnectionKey) -> ShardAckProgress {
        if self
            .connection_of(connection.session)
            .is_some_and(|live| live != connection.generation)
        {
            return ShardAckProgress::Settled;
        }
        let Some(session) = self.pubsub.deliveries.session(connection.session) else {
            return ShardAckProgress::Settled;
        };
        let mut waiting = false;
        let mut held_qos0 = 0usize;
        for index in session.all.iter() {
            let d = self.pubsub.deliveries.row(index);
            if d.retired {
                continue;
            }
            match d.phase {
                Phase::Qos0Ready(_, key) if key.generation == connection.generation => {
                    held_qos0 += 1;
                }
                Phase::FinishPending(_) | Phase::PubrelPending(_) => waiting = true,
                _ => {}
            }
        }
        if waiting {
            return ShardAckProgress::Waiting;
        }
        // The detach drops each held QoS 0 delivery of the generation with
        // a `Qos0Dropped`, and may start a continuation: it waits until the
        // box has room for all of them (reserve before mutating), and a
        // freed place re-drives the fence.
        let needed = held_qos0 + usize::from(self.close_wakes(connection.generation));
        if needed != 0 && self.outbox.free_slots() < needed {
            return ShardAckProgress::WaitingForRoom;
        }
        ShardAckProgress::Settled
    }

    /// Detaches `connection` from `session` on a `DeliveryShard` owner while
    /// keeping durable session deliveries ready for a later reconnect.
    pub fn shard_detach_session(
        &mut self,
        session: SessionId,
        connection: ConnectionGeneration,
    ) -> Result<(), CoreFault> {
        self.check_shard_drop_room(None, Some(connection))?;
        self.close_shard_generation(connection)?;
        if let Some(&idx) = self.session_by_id.get(&session)
            && self.sessions.as_slice()[idx].connection == Some(connection)
        {
            self.set_session_connection(idx, None)?;
        }
        Ok(())
    }

    /// Retires `session` and all of its deliveries on a `DeliveryShard` owner
    /// (in-flight store commands stay retired until their result arrives).
    pub fn shard_retire_session(&mut self, session: SessionId) -> Result<(), CoreFault> {
        let live = self
            .session_by_id
            .get(&session)
            .and_then(|&idx| self.sessions.as_slice()[idx].connection);
        self.check_shard_drop_room(Some(session), live)?;
        self.scan_fences.remove(&session);
        self.pubsub.discovery_owed.remove(&session);
        self.pubsub.qos0_holds.remove(&session);
        self.replays.forget(session);
        let dropped = self.pubsub.retire_session(session);
        self.finish_shard_dropped_qos0(dropped)?;
        if let Some(&idx) = self.session_by_id.get(&session) {
            if let Some(conn) = self.sessions.as_slice()[idx].connection {
                self.close_shard_generation(conn)?;
            }
            let _ = self.remove_session_at(idx)?;
        }
        // It may have ended without coming back since the start, which gave its
        // claims to this shard.
        self.pubsub.drop_session_cache(session);
        Ok(())
    }

    /// Marks `session` dirty on a `DeliveryShard` owner so the next work scan
    /// loads newly committed non-inline deliveries. Set `clear_known_through`
    /// when a subscription/retained replay may have created a delivery with an
    /// older `PublicationId`.
    pub fn shard_notify_dirty(&mut self, session: SessionId, clear_known_through: bool) {
        if let Some(generation) = self.connection_of(session) {
            self.pubsub.connections.set_leased(generation, false);
            if clear_known_through {
                self.pubsub.connections.clear_known_through(generation);
            }
        }
        // A shard rescans every session it attaches: it keeps no
        // discovery for a detached one.
        if let Some(generation) = self.settled_connection(session) {
            self.pubsub.connections.mark_dirty(generation, true);
        }
    }

    /// Whether this delivery shard may read `session` from the store. While
    /// fenced the session's known deliveries are still sent; no read
    /// starts, and a read that was asked for waits. A shard fences a
    /// session the coordinator may still owe a committed inline claim: read
    /// now, its committed row would be delivered, and the claim, when it
    /// arrives, delivered again.
    pub fn shard_fence_scans(&mut self, session: SessionId, fenced: bool) {
        if fenced {
            self.scan_fences.insert(session);
        } else if !self.scan_fences.is_empty() {
            self.scan_fences.remove(&session);
        }
    }

    /// The lease of `session` is published: until `shard_notify_dirty`, or
    /// another attachment, the coordinator may commit claims for it, each
    /// told by a message that comes after the commit. A read of the session
    /// would find such a claim before its message, which would then deliver
    /// it again, or name an identifier given to another since. So it takes no
    /// message that the shard does not know, and only starts to give their
    /// content back to those it knows. No other read is needed: a session is
    /// caught up when its lease is published, and a stored message for it
    /// comes with a notification.
    pub fn shard_lease_published(&mut self, session: SessionId) {
        if let Some(generation) = self.connection_of(session) {
            self.pubsub.connections.set_leased(generation, true);
        }
    }

    /// Returns `Some((in_flight_count, used_pi_mask))` when `session` on
    /// `generation` is safe for Coordinator inline-claim leasing: online,
    /// caught up with no pending scan/rescan/cursor, zero queued/unclaimed or
    /// claiming deliveries, and every occupied Packet Identifier within
    /// `1..=512`. The count is that of the occupied identifiers: only a
    /// finished delivery with an identifier releases one from the lease,
    /// so a row with none (QoS 0) is not in flight on it.
    #[must_use]
    pub fn shard_inline_eligibility(
        &self,
        session: SessionId,
        generation: ConnectionGeneration,
    ) -> Option<(usize, [u64; 8])> {
        if self.connection_of(session) != Some(generation) {
            return None;
        }
        let cidx = self.pubsub.connection(generation)?;
        let settings = self.pubsub.connections.as_slice()[cidx];
        if !settings.caught_up
            || settings.rescan_needed
            || self.pubsub.connections.is_loading(generation)
            || self.pubsub.connections.has_after(generation)
        {
            return None;
        }
        let Some(sd) = self.pubsub.deliveries.session(session) else {
            return Some((0, [0u64; 8]));
        };
        if sd.queued > 0 {
            return None;
        }
        for idx in &sd.all {
            let d = self.pubsub.deliveries.row(idx);
            if matches!(
                d.phase,
                Phase::ClaimPending(_) | Phase::ConsumePending(_, _)
            ) {
                return None;
            }
            if d.claim.is_some_and(|claim| claim.packet_id.get() > 512) {
                return None;
            }
        }
        let used = sd.used_pi_mask();
        let in_flight = used.iter().map(|word| word.count_ones() as usize).sum();
        Some((in_flight, used))
    }

    /// Admits an already-committed Coordinator inline claim directly into this
    /// `DeliveryShard` owner and immediately emits `Effect::EmitPublish` if
    /// the target connection is online, has `Receive Maximum` room, no earlier
    /// delivery waits ahead of it, and the packet fits `Maximum Packet Size`.
    pub fn step_shard_inline_committed(
        &mut self,
        claim: &DelegatedClaim,
        topic: SharedBytes,
        payload: SharedBytes,
        expiry: Option<MessageExpiry>,
        properties: Option<Arc<PublishProperties>>,
        sink: Option<&mut dyn EffectSink>,
    ) -> ShardStepOutcome {
        self.last_observed_puback_ignored = false;
        self.last_step_may_unblock_work = true;
        self.last_step_absorbed = false;
        self.last_inline_ready_target = None;
        if !self.last_inline_ready_extra.is_empty() {
            self.last_inline_ready_extra.clear();
        }
        self.last_finished_delivery = None;

        let Ok(next_revision) = self.revision.checked_next() else {
            return ShardStepOutcome::Exhausted(Exhaustion::IdentityCounter);
        };
        let Some(&sidx) = self.session_by_id.get(&claim.target) else {
            self.revision = next_revision;
            self.last_step_may_unblock_work = false;
            return ShardStepOutcome::Applied {
                accepted: 0,
                emitted: false,
            };
        };
        if self.sessions.as_slice()[sidx].revision != claim.target_revision {
            self.revision = next_revision;
            self.last_step_may_unblock_work = false;
            return ShardStepOutcome::Applied {
                accepted: 0,
                emitted: false,
            };
        }
        // Without room for its content, the claim is a row without it, as an
        // evicted one: its session reads it when its turn comes.
        let bytes = carried_bytes(&topic, &payload, properties.as_deref());
        let taken = self.pubsub.taken_bytes();
        let held = self.pubsub.deliveries.session_bytes(claim.target);
        let room = !self.page_reads_wait
            && self.pubsub.has_room(taken, bytes)
            && self.connection_of(claim.target).is_some()
            && self.pubsub.takes_more(held, taken, bytes);
        if let Some(existing_slot) = self.pubsub.delivery(claim.delivery) {
            if room
                && self.connection_of(claim.target).is_some_and(|connection| {
                    let row = self.pubsub.deliveries.row(existing_slot);
                    row.wants_content(connection)
                })
            {
                self.pubsub.deliveries.rewrite(existing_slot, |d| {
                    d.topic = Some(topic);
                    d.payload = Some(payload);
                    d.properties = properties;
                });
            }
            self.revision = next_revision;
            return ShardStepOutcome::Applied {
                accepted: 0,
                emitted: false,
            };
        }
        if self.pubsub.free_rows() == 0 {
            return ShardStepOutcome::NeedCapacity(CapacityNeed {
                resource: Resource::PayloadBytes,
                amount: 1,
                wake: WakeCondition::ResourceReleased,
            });
        }
        let delivery_claim = DeliveryClaim {
            operation: claim.claim_operation,
            packet_id: claim.packet_id,
            await_pubcomp: false,
        };
        let mut delivery = Delivery::metadata(
            self.pubsub
                .deliveries
                .claim_place(claim.target, claim.delivery),
            claim.target,
            claim.target_revision,
            claim.qos,
            Some(delivery_claim),
        );
        delivery.phase = Phase::AwaitPuback;
        delivery.may_have_started = false;
        delivery.certain_never_started = true;
        delivery.retain = claim.retain;
        delivery.expiry = expiry.map(alloc::boxed::Box::new);
        if room {
            delivery.topic = Some(topic);
            delivery.payload = Some(payload);
            delivery.properties = properties;
        }

        let mut draft = self.new_draft();
        let outcome = (|| {
            let emission = match self.plan_delivery_emit(&delivery, false, &mut draft) {
                Ok(Emission::Frame(sent)) => Some(sent),
                Ok(Emission::Held | Emission::TooLarge) => None,
                Err(Stop::Need(need)) => return ShardStepOutcome::NeedCapacity(need),
                Err(Stop::Exhausted(ex)) => return ShardStepOutcome::Exhausted(ex),
                Err(Stop::Fatal(fault)) => return ShardStepOutcome::Fatal(fault),
            };
            let (direct_sink, reservation) = match self.shard_reserve(&draft, sink) {
                Ok(place) => place,
                Err(outcome) => return outcome,
            };
            if let Some(sent) = emission {
                delivery.window = Some(sent.connection.generation);
                delivery.frame = Some((sent.effect, sent.connection));
                delivery.may_have_started = true;
                delivery.local_write_completed = false;
            }
            let before = (!room).then(|| self.pubsub.deliveries.row_before(&delivery));
            if let Err(fault) = self.pubsub.deliveries.push(delivery) {
                if let Some(key) = reservation {
                    let _ = self.outbox.release(key);
                }
                return ShardStepOutcome::Fatal(fault);
            }
            if let Some(sent) = emission
                && let Some(slot) = self.pubsub.delivery(claim.delivery)
            {
                self.pubsub.deliveries.give(slot, sent);
            }
            if let Some(before) = before
                && let Some(generation) = self.connection_of(claim.target)
            {
                self.pubsub.connections.read_again(generation, before);
            }
            self.counters = draft.counters;
            self.revision = next_revision;
            let accepted = match self.shard_dispatch(&mut draft, direct_sink, reservation) {
                Ok(accepted) => accepted,
                Err(outcome) => return outcome,
            };
            if emission.is_some() && self.session_provably_idle_work(claim.target) {
                self.last_step_may_unblock_work = false;
            }
            ShardStepOutcome::Applied {
                accepted,
                emitted: emission.is_some(),
            }
        })();
        self.return_scratch_effects(draft.effects);
        outcome
    }

    /// Gives this `DeliveryShard` owner a message published at QoS 0, for
    /// its receivers `batch.targets`: each takes its place in the
    /// `VolatileQueue`, with the windowing and drop semantics of ADR 0063.
    pub fn step_shard_qos0(
        &mut self,
        batch: &DelegatedQos0Batch,
        sink: Option<&mut dyn EffectSink>,
    ) -> ShardStepOutcome {
        self.last_observed_puback_ignored = false;
        self.last_step_may_unblock_work = false;
        self.last_step_absorbed = false;
        self.last_inline_ready_target = None;
        if !self.last_inline_ready_extra.is_empty() {
            self.last_inline_ready_extra.clear();
        }
        self.last_finished_delivery = None;

        let Ok(next_revision) = self.revision.checked_next() else {
            return ShardStepOutcome::Exhausted(Exhaustion::IdentityCounter);
        };
        let mut draft = self.new_draft();
        let outcome = (|| {
            let targets = batch.targets.iter().copied();
            let count = batch.targets.len();
            let live = match self.plan_live(batch.message.clone(), targets, count, &mut draft) {
                Ok(live) => live,
                Err(stop) => return Self::shard_stop(stop),
            };
            let (direct_sink, reservation) = match self.shard_reserve(&draft, sink) {
                Ok(place) => place,
                Err(outcome) => return outcome,
            };
            if let Err(fault) = self.apply_live(live) {
                if let Some(key) = reservation {
                    let _ = self.outbox.release(key);
                }
                return ShardStepOutcome::Fatal(fault);
            }
            self.counters = draft.counters;
            self.revision = next_revision;
            let accepted = match self.shard_dispatch(&mut draft, direct_sink, reservation) {
                Ok(accepted) => accepted,
                Err(outcome) => return outcome,
            };
            ShardStepOutcome::Applied {
                accepted,
                emitted: false,
            }
        })();
        self.return_scratch_effects(draft.effects);
        outcome
    }

    /// Where a shard step puts its effects, decided before it changes any
    /// state: the sink itself when the box is empty, otherwise places
    /// reserved in the box; or why the step cannot be applied now.
    fn shard_reserve<'s>(
        &mut self,
        draft: &Draft,
        sink: Option<&'s mut dyn EffectSink>,
    ) -> Result<(Option<&'s mut dyn EffectSink>, Option<EffectReservation>), ShardStepOutcome> {
        if self.receipts.enabled
            && draft.effects.count > 0
            && self.outbox.free_slots() < draft.effects.count.saturating_add(2)
        {
            return Err(ShardStepOutcome::NeedCapacity(CapacityNeed {
                resource: Resource::EffectSlots,
                amount: u64::try_from(
                    draft.effects.count.saturating_add(2) - self.outbox.free_slots(),
                )
                .unwrap_or(u64::MAX),
                wake: WakeCondition::EffectAccepted,
            }));
        }
        let direct_sink =
            sink.filter(|_| self.outbox.is_empty() && !self.outbox.has_live_reservations());
        let reservation = match (
            NonZeroUsize::new(draft.effects.count),
            direct_sink.is_some(),
        ) {
            (None, _) => None,
            (Some(slots), true) => {
                if let Err(refusal) = self.outbox.check_reserve(slots) {
                    return Err(Self::shard_reservation_refused(refusal));
                }
                None
            }
            (Some(slots), false) => match self.outbox.reserve(slots) {
                Ok(key) => Some(key),
                Err(refusal) => return Err(Self::shard_reservation_refused(refusal)),
            },
        };
        Ok((direct_sink, reservation))
    }

    /// Hands a shard step's effects to the sink, or publishes them into the
    /// places `shard_reserve` reserved; how many the sink accepted.
    fn shard_dispatch(
        &mut self,
        draft: &mut Draft,
        direct_sink: Option<&mut dyn EffectSink>,
        reservation: Option<EffectReservation>,
    ) -> Result<usize, ShardStepOutcome> {
        let mut accepted = 0;
        if let Some(sink) = direct_sink {
            if draft.effects.count > 0 {
                match self
                    .outbox
                    .dispatch_immediate(&mut draft.effects.items[..draft.effects.count], sink)
                {
                    Ok(n) => accepted = n,
                    Err(_) => return Err(ShardStepOutcome::Fatal(CoreFault::ReservationOverrun)),
                }
                draft.effects.count = 0;
            }
        } else if let Some(key) = reservation {
            for slot in &mut draft.effects.items[..draft.effects.count] {
                if let Some(effect) = slot.take()
                    && self.outbox.publish(key, effect).is_err()
                {
                    return Err(ShardStepOutcome::Fatal(CoreFault::ReservationOverrun));
                }
            }
            draft.effects.count = 0;
        }
        Ok(accepted)
    }

    fn shard_stop(stop: Stop) -> ShardStepOutcome {
        match stop {
            Stop::Need(need) => ShardStepOutcome::NeedCapacity(need),
            Stop::Exhausted(ex) => ShardStepOutcome::Exhausted(ex),
            Stop::Fatal(fault) => ShardStepOutcome::Fatal(fault),
        }
    }

    fn shard_reservation_refused(
        refusal: crate::contract::effects::ReserveRefused,
    ) -> ShardStepOutcome {
        match refusal {
            crate::contract::effects::ReserveRefused::Need(need) => {
                ShardStepOutcome::NeedCapacity(need)
            }
            crate::contract::effects::ReserveRefused::LargerThanBox {
                requested,
                capacity,
            } => ShardStepOutcome::Fatal(CoreFault::BoxTooSmall {
                requested,
                capacity,
            }),
            crate::contract::effects::ReserveRefused::TableExhausted => {
                ShardStepOutcome::Exhausted(Exhaustion::ReservationTable)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::capacity::WorkUnits;
    use crate::contract::command::{Recipe, StartupNonce};
    use crate::contract::effects::{
        EffectSink, OwnedEffect, OwnerAuthority, RecoveredFact, SubmitResult,
    };
    use crate::contract::ids::{
        AccountId, EffectId, InboundPacketId, LogicalDuration, LogicalOwnerId, OperationSeq,
        PublicationId, PublicationSeq, RunEpoch, StoreIncarnation,
    };
    use crate::contract::message_expiry::MessageTime;
    use crate::contract::outcome::{
        CommitFacts, EpochOpened, EpochOpening, OpeningOutcome, OpeningReply, RejectReason,
        StoreOutcome, StoreReply,
    };
    use crate::contract::packet::{InboundPacket, Qos2Ack};
    use crate::contract::pubsub::{
        FilterList, NO_ORDER_REV, SubscriptionFilter, SubscriptionOptions, WorkItem,
    };
    use crate::filter_hash::FilterKey;
    use alloc::collections::BTreeMap;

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

    #[derive(Default)]
    struct TestLease {
        eligible_gen: Option<ConnectionGeneration>,
        in_flight: usize,
        preclaim_cap: usize,
        used_pi: [u64; 8],
    }

    struct TestOracle {
        leases: BTreeMap<SessionId, TestLease>,
        rollbacks: usize,
        ineligible_marks: usize,
        qos0_holds: Vec<(SessionId, bool, bool)>,
    }

    impl TestOracle {
        fn new() -> Self {
            Self {
                leases: BTreeMap::new(),
                rollbacks: 0,
                ineligible_marks: 0,
                qos0_holds: Vec::new(),
            }
        }

        fn set_eligible(
            &mut self,
            session: SessionId,
            generation: ConnectionGeneration,
            preclaim_cap: usize,
            in_flight: usize,
            used_pi: [u64; 8],
        ) {
            self.leases.insert(
                session,
                TestLease {
                    eligible_gen: Some(generation),
                    in_flight,
                    preclaim_cap,
                    used_pi,
                },
            );
        }

        fn release_pi(&mut self, session: SessionId, pi: OutboundPacketId) {
            if let Some(lease) = self.leases.get_mut(&session) {
                let id = pi.get();
                if id <= 512 {
                    let zb = usize::from(id - 1);
                    lease.used_pi[zb / 64] &= !(1u64 << (zb % 64));
                }
                lease.in_flight = lease.in_flight.saturating_sub(1);
            }
        }
    }

    impl InlineClaimOracle for TestOracle {
        fn try_reserve(
            &mut self,
            session: SessionId,
            qos: Qos,
            _payload_bytes: u64,
            at_once: bool,
        ) -> Option<(ConnectionGeneration, OutboundPacketId)> {
            if qos == Qos::AtMostOnce {
                return None;
            }
            let lease = self.leases.get_mut(&session)?;
            let generation = lease.eligible_gen?;
            let cap = lease.preclaim_cap;
            if lease.in_flight >= if at_once { cap / 2 } else { cap } {
                return None;
            }
            for (word_idx, word) in lease.used_pi.iter_mut().enumerate() {
                if *word != u64::MAX {
                    let bit = word.trailing_ones() as usize;
                    let candidate = (word_idx * 64 + bit + 1) as u16;
                    *word |= 1u64 << bit;
                    lease.in_flight += 1;
                    return OutboundPacketId::new(candidate).map(|pi| (generation, pi));
                }
            }
            None
        }

        fn mark_ineligible(&mut self, session: SessionId) {
            self.ineligible_marks += 1;
            if let Some(lease) = self.leases.get_mut(&session) {
                lease.eligible_gen = None;
            }
        }

        fn rollback(&mut self, session: SessionId, packet_id: OutboundPacketId) {
            self.rollbacks += 1;
            self.release_pi(session, packet_id);
        }

        fn hold_qos0(&mut self, session: SessionId, stored: bool, awaits: bool) {
            self.qos0_holds.push((session, stored, awaits));
        }
    }

    fn bytes(v: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(v, 128).unwrap()
    }

    fn nz(v: u32) -> core::num::NonZeroU32 {
        core::num::NonZeroU32::new(v).unwrap()
    }

    fn test_config() -> OwnerConfig {
        OwnerConfig {
            max_sessions: nz(16),
            max_routes: nz(32),
            max_exchanges: nz(64),
            max_deliveries: nz(64),
            session_qos2_exchanges: nz(16),
            account: AccountId::new(1),
            outgoing_bytes: 1 << 26,
            payload_bytes: PayloadBytes::new(64 * 1024),
            resolution_delay: LogicalDuration::new(10),
            retained_operations: nz(64),
            remembered_connections: nz(32),
            filter_key: FilterKey::new([7; 16]),
        }
    }

    /// Builds a Coordinator (`Owner 0`) recovered with producer `S1` and
    /// subscribers `S2` (Shard 1) and `S3` (Shard 2) on topic `t/a`, plus two
    /// `DeliveryShard` owners (`Owner 1`, `Owner 2`).
    fn build_cluster() -> (Owner, Owner, Owner) {
        build_cluster_under((Arc::new(crate::contract::access::AllowAll), 0))
    }

    /// The boxes of a coordinator and of two shards.
    fn boxes() -> [Outbox; 3] {
        let inc = StoreIncarnation::new(1);
        let epoch = RunEpoch::new(2);
        let mut opening = EpochOpening::new(inc, StartupNonce::new([9; 16]));
        let cmd = opening.submit(RunEpoch::new(1)).unwrap();
        let _ = opening
            .observe(OpeningReply {
                command: cmd,
                outcome: OpeningOutcome::Committed(EpochOpened {
                    incarnation: inc,
                    epoch,
                }),
            })
            .unwrap();
        let mut authority =
            OwnerAuthority::from_grant(opening.hand_over().unwrap(), nz(3)).unwrap();
        let slots = NonZeroUsize::new(64).unwrap();
        let box0 = authority
            .create_outbox(LogicalOwnerId::new(0), slots, nz(8))
            .unwrap();
        let box1 = authority
            .create_outbox(LogicalOwnerId::new(1), slots, nz(8))
            .unwrap();
        let box2 = authority
            .create_outbox(LogicalOwnerId::new(2), slots, nz(8))
            .unwrap();
        [box0, box1, box2]
    }

    /// The coordinator of a start that finds `stored`, the messages of the
    /// session 2, with its shards if `sharded`.
    fn recovered(outbox: Outbox, sharded: bool, stored: &[WorkItem]) -> Owner {
        let (incarnation, epoch) = (StoreIncarnation::new(1), RunEpoch::new(2));
        let mut coord = Owner::new(test_config(), outbox).unwrap();
        coord.enable_session_lifecycle();
        coord.enable_inline_claims();
        if sharded {
            coord.enable_delegated_deliveries();
        }

        let mut facts = crate::contract::capacity::BoundedVec::with_capacity(32).unwrap();
        facts
            .try_push(RecoveredFact::Epoch { incarnation, epoch })
            .unwrap();
        facts
            .try_push(RecoveredFact::Limits {
                max_targets_per_admission: 16,
                max_topic_bytes: 128,
                max_payload_bytes: PayloadBytes::new(4096),
            })
            .unwrap();
        facts
            .try_push(RecoveredFact::RouteTable {
                revision: Revision::new(1),
            })
            .unwrap();
        for sid in [2u64, 3u64] {
            facts
                .try_push(RecoveredFact::Route {
                    topic: bytes(b"t/a"),
                    target: SessionId::new(sid),
                    target_revision: Revision::new(1),
                    max_qos: Qos::ExactlyOnce,
                    options: SubscriptionOptions::DEFAULT,
                })
                .unwrap();
        }
        for (sid, cid) in [(1u64, b"pub1" as &[u8]), (2, b"sub2"), (3, b"sub3")] {
            facts
                .try_push(RecoveredFact::Session {
                    session: SessionId::new(sid),
                    client_id: bytes(cid),
                    revision: Revision::new(1),
                    expiry: SessionExpiry::Never,
                    opened_by: None,
                    detached: None,
                    owner: None,
                })
                .unwrap();
        }
        for item in stored {
            let fact = RecoveredFact::OutboundDelivery {
                delivery: item.delivery,
                target: item.target,
                target_revision: item.target_revision,
                qos: item.qos,
                claim: item.claim,
                expiry: None,
                cause: item.cause,
                order_rev: item.order_rev,
            };
            facts.try_push(fact).unwrap();
        }
        assert!(matches!(
            coord.step(Input::Recovery { facts, last: true }, TURN),
            StepOutcome::Applied { .. }
        ));
        coord
    }

    /// `build_cluster`, whose shards are built under `access`.
    fn build_cluster_under(access: (SharedAccess, u64)) -> (Owner, Owner, Owner) {
        let [box0, box1, box2] = boxes();
        let mut coord = recovered(box0, true, &[]);
        let mut sink = Taking(Vec::new());
        // Bind producer S1 on gen 10, subscribers S2 on gen 20, S3 on gen 30.
        for (cid, g) in [(b"pub1" as &[u8], 10u64), (b"sub2", 20), (b"sub3", 30)] {
            let conn_gen = ConnectionGeneration::new(g);
            assert!(matches!(
                coord.step_and_dispatch(
                    Input::ConnectionSettings {
                        connection: conn_gen,
                        receive_maximum: 2,
                        maximum_packet_size: 4096,
                    },
                    TURN,
                    &mut sink,
                ),
                (StepOutcome::Applied { .. }, _)
            ));
            assert!(matches!(
                coord.step_and_dispatch(
                    Input::Packet {
                        connection: conn_gen,
                        ingress_order: 1,
                        packet: InboundPacket::ConnectResume {
                            client_id: bytes(cid),
                        },
                    },
                    TURN,
                    &mut sink,
                ),
                (StepOutcome::Applied { .. }, _)
            ));
        }
        for (session, generation) in [(2, 20), (3, 30)] {
            let connection = ConnectionKey {
                session: SessionId::new(session),
                generation: ConnectionGeneration::new(generation),
            };
            coord.shard_attached(connection);
        }
        let limits = coord.shard_limits().unwrap();
        let mut shard1 = Owner::new_delivery_shard(
            test_config(),
            box1,
            limits,
            access.clone(),
            Default::default(),
        )
        .unwrap();
        let mut shard2 =
            Owner::new_delivery_shard(test_config(), box2, limits, access, Default::default())
                .unwrap();
        shard1
            .shard_attach_session(
                SessionId::new(2),
                Reader::anonymous(b"sub2"),
                Revision::new(1),
                ConnectionGeneration::new(20),
                2,
                4096,
            )
            .unwrap();
        shard2
            .shard_attach_session(
                SessionId::new(3),
                Reader::anonymous(b"sub3"),
                Revision::new(1),
                ConnectionGeneration::new(30),
                2,
                4096,
            )
            .unwrap();
        // Complete initial empty WorkPage scan on both shards so they become caught up.
        for (shard, sid) in [
            (&mut shard1, SessionId::new(2)),
            (&mut shard2, SessionId::new(3)),
        ] {
            let mut s = Taking(Vec::new());
            assert!(matches!(
                shard.step_and_dispatch(Input::WorkAvailable { session: sid }, TURN, &mut s),
                (StepOutcome::Applied { .. }, _)
            ));
            let load_eff =
                s.0.iter()
                    .find_map(|e| matches!(e.effect(), Effect::LoadWork { .. }).then_some(e.id()))
                    .unwrap();
            let empty = crate::contract::capacity::BoundedVec::with_capacity(0).unwrap();
            assert!(matches!(
                shard.step_and_dispatch(
                    Input::WorkPage {
                        effect: load_eff,
                        session: sid,
                        items: empty,
                        next: None,
                        left_out: 0,
                        frontier: None,
                        read_rev: Revision::new(99),
                    },
                    TURN,
                    &mut s,
                ),
                (StepOutcome::Applied { .. }, _)
            ));
        }
        (coord, shard1, shard2)
    }

    /// A message that expires is claimed on the lease of a shard only within the
    /// window of its client; the other receivers have their claims.
    #[test]
    fn a_lease_has_no_claim_beyond_the_window_for_a_message_that_expires() {
        for expires in [false, true] {
            let mut coord = build_cluster().0;
            let mut oracle = TestOracle::new();
            for (session, connection, given) in [(2, 20, 2), (3, 30, 0)] {
                let used = [(1 << given) - 1, 0, 0, 0, 0, 0, 0, 0];
                let connection = ConnectionGeneration::new(connection);
                oracle.set_eligible(SessionId::new(session), connection, 4, given, used);
            }
            let mut sink = Taking(Vec::new());
            let (out, _) = coord.step_and_dispatch_with_oracle(
                Input::Packet {
                    connection: ConnectionGeneration::new(10),
                    ingress_order: 2,
                    packet: InboundPacket::Publish {
                        qos: Qos::AtLeastOnce,
                        dup: false,
                        retain: false,
                        packet_id: InboundPacketId::new(1),
                        topic: bytes(b"t/a"),
                        payload: bytes(b"last"),
                        expiry: expires.then_some(MessageExpiry {
                            observed: MessageTime { logical: 1 },
                            interval: 2,
                        }),
                        properties: None,
                    },
                },
                TURN,
                &mut sink,
                &mut oracle,
            );
            assert!(matches!(out, StepOutcome::Applied { .. }), "{out:?}");
            let claimed = [2, 3].map(|s| coord.pending_delegated_inline_count(SessionId::new(s)));
            assert_eq!(claimed, [usize::from(!expires), 1], "expires: {expires}");
        }
    }

    #[test]
    fn coordinator_and_two_shards_inline_fanout_rm_and_finish() {
        let (mut coord, mut shard1, mut shard2) = build_cluster();
        let mut oracle = TestOracle::new();
        let (c1, m1) = shard1
            .shard_inline_eligibility(SessionId::new(2), ConnectionGeneration::new(20))
            .unwrap();
        let (c2, m2) = shard2
            .shard_inline_eligibility(SessionId::new(3), ConnectionGeneration::new(30))
            .unwrap();
        assert_eq!((c1, c2), (0, 0));
        oracle.set_eligible(SessionId::new(2), ConnectionGeneration::new(20), 4, c1, m1);
        oracle.set_eligible(SessionId::new(3), ConnectionGeneration::new(30), 4, c2, m2);

        // Publish 3 QoS 1 messages to t/a -> RM=2 on both shards so 2 emit immediately and 1 waits in FIFO!
        let mut s1_emitted = Vec::new();
        let mut s2_emitted = Vec::new();
        for seq in 1u16..=3 {
            let mut sink = Taking(Vec::new());
            let (out, _) = coord.step_and_dispatch_with_oracle(
                Input::Packet {
                    connection: ConnectionGeneration::new(10),
                    ingress_order: u64::from(seq) + 1,
                    packet: InboundPacket::Publish {
                        qos: Qos::AtLeastOnce,
                        dup: false,
                        retain: false,
                        packet_id: Some(InboundPacketId::new(seq).unwrap()),
                        topic: bytes(b"t/a"),
                        payload: bytes(&[seq as u8; 8]),
                        expiry: None,
                        properties: None,
                    },
                },
                TURN,
                &mut sink,
                &mut oracle,
            );
            assert!(matches!(out, StepOutcome::Applied { .. }), "{out:?}");
            assert_eq!(coord.pending_delegated_inline_count(SessionId::new(2)), 1);
            assert_eq!(coord.pending_delegated_inline_count(SessionId::new(3)), 1);
            let (eff_id, op, pub_id, ex) = sink
                .0
                .iter()
                .find_map(|e| match e.effect() {
                    Effect::Persist { command } => match command.recipe.get() {
                        Recipe::MultiClaimedPublication(m) => {
                            assert_eq!(m.claims.len(), 2);
                            Some((
                                e.id(),
                                m.admission.operation,
                                m.admission.publication,
                                m.admission.source.exchange,
                            ))
                        }
                        other => panic!("expected MultiClaimedPublication, got {other:?}"),
                    },
                    _ => None,
                })
                .unwrap();

            // Commit admission on Coordinator.
            let mut csink = Taking(Vec::new());
            let (out, _) = coord.step_and_dispatch_with_oracle(
                Input::StoreResult {
                    effect: eff_id,
                    operation: op,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::PublicationAdmitted {
                            publication: pub_id,
                            exchange: ex,
                        },
                    )),
                },
                TURN,
                &mut csink,
                &mut oracle,
            );
            assert!(matches!(out, StepOutcome::Applied { .. }));
            assert_eq!(coord.pending_delegated_inline_count(SessionId::new(2)), 0);
            // Audit B8: a step refused for want of work hands its input
            // back and leaves the batch of the last applied step untaken.
            let refused_input = || Input::WorkAvailable {
                session: SessionId::new(2),
            };
            let (refused, _) = coord.step_and_dispatch_with_oracle(
                refused_input(),
                TurnGrant {
                    work_limit: WorkUnits::ZERO,
                },
                &mut Taking(Vec::new()),
                &mut oracle,
            );
            assert!(
                matches!(&refused, StepOutcome::NeedCapacity { input, .. } if *input == refused_input()),
                "{refused:?}"
            );
            let batch = coord
                .take_last_delegated_committed()
                .expect("a refused step cleared the batch of the last applied step");
            assert_eq!(batch.claims.len(), 2);
            assert!(
                batch
                    .claims
                    .iter()
                    .all(|claim| claim.delivery.publication == pub_id),
                "the batch is the one of the committed admission"
            );

            // Hand off each claim to its owning shard.
            for claim in &batch.claims {
                let mut sh_sink = Taking(Vec::new());
                let (shard, emitted_log) = if claim.target == SessionId::new(2) {
                    (&mut shard1, &mut s1_emitted)
                } else {
                    (&mut shard2, &mut s2_emitted)
                };
                let res = shard.step_shard_inline_committed(
                    claim,
                    batch.topic.clone(),
                    batch.payload.clone(),
                    batch.expiry,
                    batch.properties.clone(),
                    Some(&mut sh_sink),
                );
                let expected_emitted = seq <= 2;
                assert_eq!(
                    res,
                    ShardStepOutcome::Applied {
                        accepted: usize::from(expected_emitted),
                        emitted: expected_emitted,
                    }
                );
                for eff in sh_sink.0 {
                    if let Effect::EmitPublish {
                        packet_id,
                        delivery,
                        claim: cl,
                        ..
                    } = eff.effect()
                    {
                        emitted_log.push((*packet_id, *delivery, *cl, eff.id()));
                    }
                }
            }
        }
        assert_eq!(s1_emitted.len(), 2);
        assert_eq!(s2_emitted.len(), 2);

        // PUBACK first delivery on shard1 -> FinishDelivery -> commits -> shard1 emits 3rd delivery!
        let (pi1, del1, cl1, frame1) = s1_emitted[0];
        let conn20 = ConnectionKey {
            session: SessionId::new(2),
            generation: ConnectionGeneration::new(20),
        };
        let target1 = shard1.puback_target(conn20, pi1).unwrap();
        assert_eq!(target1.delivery, del1);
        assert_eq!(target1.claim, cl1);
        assert_eq!(target1.frame, frame1);

        let mut sink1 = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::ObservedPuback {
                    connection: conn20,
                    packet_id: pi1,
                    reason: 0,
                    target: Some(target1),
                },
                TURN,
                &mut sink1,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        let (fin_eff, fin_op) = sink1
            .0
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::FinishDelivery(f) => {
                        assert_eq!(f.operation.owner(), LogicalOwnerId::new(1));
                        assert_eq!(f.claim.owner(), LogicalOwnerId::new(0));
                        assert_eq!(f.delivery.publication.owner(), LogicalOwnerId::new(0));
                        Some((e.id(), f.operation))
                    }
                    _ => None,
                },
                _ => None,
            })
            .unwrap();

        let mut sink1b = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::StoreResult {
                    effect: fin_eff,
                    operation: fin_op,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::DeliveryFinished {
                            delivery: del1,
                            target: SessionId::new(2),
                            packet_id: pi1,
                            claim: cl1,
                        },
                    )),
                },
                TURN,
                &mut sink1b,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert_eq!(
            shard1.last_finished_delivery(),
            Some((SessionId::new(2), Some(pi1)))
        );
        oracle.release_pi(SessionId::new(2), pi1);

        // Now WorkAvailable emits the held 3rd delivery!
        let mut sink1c = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::WorkAvailable {
                    session: SessionId::new(2),
                },
                TURN,
                &mut sink1c,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert!(
            sink1c
                .0
                .iter()
                .any(|e| matches!(e.effect(), Effect::EmitPublish { .. }))
        );

        coord.pubsub.assert_indices_kept();
        shard1.pubsub.assert_indices_kept();
        shard2.pubsub.assert_indices_kept();
    }

    #[test]
    fn delegated_refusal_and_rejected_certain_roll_back_oracle_atomically() {
        let (mut coord, shard1, shard2) = build_cluster();
        let mut oracle = TestOracle::new();
        let (c1, m1) = shard1
            .shard_inline_eligibility(SessionId::new(2), ConnectionGeneration::new(20))
            .unwrap();
        let (c2, m2) = shard2
            .shard_inline_eligibility(SessionId::new(3), ConnectionGeneration::new(30))
            .unwrap();
        oracle.set_eligible(SessionId::new(2), ConnectionGeneration::new(20), 4, c1, m1);
        oracle.set_eligible(SessionId::new(3), ConnectionGeneration::new(30), 4, c2, m2);

        // 1. Refuse due to tiny work_limit -> oracle MUST roll back cleanly (in_flight == 0).
        let pub_input = Input::Packet {
            connection: ConnectionGeneration::new(10),
            ingress_order: 2,
            packet: InboundPacket::Publish {
                qos: Qos::AtLeastOnce,
                dup: false,
                retain: false,
                packet_id: Some(InboundPacketId::new(1).unwrap()),
                topic: bytes(b"t/a"),
                payload: bytes(b"hello"),
                expiry: None,
                properties: None,
            },
        };
        let tiny = TurnGrant {
            work_limit: WorkUnits::new(1),
        };
        let out = coord.step_with_oracle(pub_input, tiny, &mut oracle);
        let StepOutcome::NeedCapacity { input, .. } = out else {
            panic!("expected NeedCapacity, got {out:?}");
        };
        assert_eq!(oracle.leases[&SessionId::new(2)].in_flight, 0);
        assert_eq!(oracle.leases[&SessionId::new(3)].in_flight, 0);

        // 2. Apply with full grant, then reject with RejectedCertain -> rolls back oracle.
        let mut sink = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(input, TURN, &mut sink, &mut oracle);
        assert!(matches!(out, StepOutcome::Applied { .. }));
        assert_eq!(oracle.leases[&SessionId::new(2)].in_flight, 1);
        assert_eq!(oracle.leases[&SessionId::new(3)].in_flight, 1);

        let (eff_id, op) = sink
            .0
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Persist { command } => Some((e.id(), command.recipe.operation())),
                _ => None,
            })
            .unwrap();
        let mut sink2 = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::StoreResult {
                effect: eff_id,
                operation: op,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::CapacityExceeded(Resource::PayloadBytes),
                )),
            },
            TURN,
            &mut sink2,
            &mut oracle,
        );
        assert!(matches!(out, StepOutcome::Applied { .. }));
        assert!(coord.take_last_delegated_committed().is_none());
        let rejected = coord.take_last_delegated_rejected().unwrap();
        assert_eq!(rejected.claims.len(), 2);
        assert_eq!(oracle.leases[&SessionId::new(2)].in_flight, 0);
        assert_eq!(oracle.leases[&SessionId::new(3)].in_flight, 0);
        assert_eq!(oracle.leases[&SessionId::new(2)].used_pi, [0u64; 8]);
        assert_eq!(oracle.leases[&SessionId::new(3)].used_pi, [0u64; 8]);
    }

    #[test]
    fn partial_inline_claim_and_qos0_delegation_and_too_large_discard() {
        let (mut coord, mut shard1, mut shard2) = build_cluster();
        let mut oracle = TestOracle::new();
        // Only S2 is eligible; S3 is NOT eligible -> partial ClaimedPublication for S2 + dirty S3.
        oracle.set_eligible(
            SessionId::new(2),
            ConnectionGeneration::new(20),
            4,
            0,
            [0u64; 8],
        );

        let mut sink = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::Packet {
                connection: ConnectionGeneration::new(10),
                ingress_order: 2,
                packet: InboundPacket::Publish {
                    qos: Qos::ExactlyOnce,
                    dup: false,
                    retain: false,
                    packet_id: Some(InboundPacketId::new(7).unwrap()),
                    topic: bytes(b"t/a"),
                    payload: bytes(b"qos2payload"),
                    expiry: None,
                    properties: None,
                },
            },
            TURN,
            &mut sink,
            &mut oracle,
        );
        assert!(matches!(out, StepOutcome::Applied { .. }));
        let (eff_id, op, pub_id, ex) = sink
            .0
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::ClaimedPublication(c) => {
                        assert_eq!(c.claim.target_index, 0);
                        Some((
                            e.id(),
                            c.admission.operation,
                            c.admission.publication,
                            c.admission.source.exchange,
                        ))
                    }
                    other => panic!("expected ClaimedPublication, got {other:?}"),
                },
                _ => None,
            })
            .unwrap();

        let mut sink2 = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::StoreResult {
                effect: eff_id,
                operation: op,
                reply: StoreReply::Outcome(StoreOutcome::Committed(
                    CommitFacts::PublicationAdmitted {
                        publication: pub_id,
                        exchange: ex,
                    },
                )),
            },
            TURN,
            &mut sink2,
            &mut oracle,
        );
        assert!(matches!(out, StepOutcome::Applied { .. }));
        assert_eq!(coord.last_inline_ready_target(), Some(SessionId::new(3)));
        let batch = coord.take_last_delegated_committed().unwrap();
        assert_eq!(batch.claims.len(), 1);
        assert_eq!(batch.claims[0].target, SessionId::new(2));

        // Drive QoS 2 end-to-end on shard1: EmitPublish -> PUBREC -> PreparePubrel -> PUBREL -> PUBCOMP -> FinishDelivery.
        let mut s1_sink = Taking(Vec::new());
        assert_eq!(
            shard1.step_shard_inline_committed(
                &batch.claims[0],
                batch.topic.clone(),
                batch.payload.clone(),
                batch.expiry,
                None,
                Some(&mut s1_sink),
            ),
            ShardStepOutcome::Applied {
                accepted: 1,
                emitted: true,
            }
        );
        let conn20 = ConnectionKey {
            session: SessionId::new(2),
            generation: ConnectionGeneration::new(20),
        };
        let pi = batch.claims[0].packet_id;
        let pubrec_target = shard1.qos2_ack_target(conn20, pi, Qos2Ack::Pubrec).unwrap();
        let mut s1_rec = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::ObservedQos2Ack {
                    connection: conn20,
                    kind: Qos2Ack::Pubrec,
                    packet_id: pi,
                    reason: 0,
                    target: Some(pubrec_target),
                },
                TURN,
                &mut s1_rec,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        let (prep_eff, prep_op) = s1_rec
            .0
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Persist { command } => Some((e.id(), command.recipe.operation())),
                _ => None,
            })
            .unwrap();
        let mut s1_rel = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::StoreResult {
                    effect: prep_eff,
                    operation: prep_op,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::DeliveryPubrelReady {
                            delivery: batch.claims[0].delivery,
                            target: SessionId::new(2),
                            packet_id: pi,
                            claim: batch.claims[0].claim_operation,
                        },
                    )),
                },
                TURN,
                &mut s1_rel,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        // WorkAvailable emits PUBREL.
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::WorkAvailable {
                    session: SessionId::new(2),
                },
                TURN,
                &mut s1_rel,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert!(s1_rel.0.iter().any(|e| matches!(
            e.effect(),
            Effect::EmitFrame {
                frame: crate::contract::packet::OutboundFrame::Pubrel { .. },
                ..
            }
        )));
        let pubcomp_target = shard1
            .qos2_ack_target(conn20, pi, Qos2Ack::Pubcomp)
            .unwrap();
        let mut s1_comp = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::ObservedQos2Ack {
                    connection: conn20,
                    kind: Qos2Ack::Pubcomp,
                    packet_id: pi,
                    reason: 0,
                    target: Some(pubcomp_target),
                },
                TURN,
                &mut s1_comp,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert!(s1_comp.0.iter().any(|e| matches!(
            e.effect(),
            Effect::Persist { command } if matches!(command.recipe.get(), Recipe::FinishDelivery(_))
        )));

        // Unclaimed S3 loads via WorkPage on shard2!
        shard2.shard_notify_dirty(SessionId::new(3), false);
        let mut s2_sink = Taking(Vec::new());
        assert!(matches!(
            shard2.step_and_dispatch(
                Input::WorkAvailable {
                    session: SessionId::new(3),
                },
                TURN,
                &mut s2_sink,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        let load_eff = s2_sink
            .0
            .iter()
            .find_map(|e| matches!(e.effect(), Effect::LoadWork { .. }).then_some(e.id()))
            .unwrap();
        let mut page = crate::contract::capacity::BoundedVec::with_capacity(1).unwrap();
        page.try_push(WorkItem {
            delivery: DeliveryId {
                publication: pub_id,
                index: 1,
            },
            target: SessionId::new(3),
            target_revision: Revision::new(1),
            qos: Qos::ExactlyOnce,
            cause: crate::contract::command::DeliveryCause::LiveExact,
            retain: false,
            expiry: None,
            properties: None,
            topic: bytes(b"t/a"),
            payload: bytes(b"qos2payload"),
            claim: None,
            order_rev: NO_ORDER_REV,
        })
        .unwrap();
        assert!(matches!(
            shard2.step_and_dispatch(
                Input::WorkPage {
                    effect: load_eff,
                    session: SessionId::new(3),
                    items: page,
                    next: None,
                    left_out: 0,
                    frontier: None,
                    read_rev: Revision::new(99),
                },
                TURN,
                &mut s2_sink,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        // Because S3 has a Queued delivery, shard_inline_eligibility MUST return None!
        assert!(
            shard2
                .shard_inline_eligibility(SessionId::new(3), ConnectionGeneration::new(30))
                .is_none()
        );

        // Test QoS 0 delegation from Coordinator -> shard1 -> EmitQos0.
        let mut q0_sink = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::Packet {
                connection: ConnectionGeneration::new(10),
                ingress_order: 3,
                packet: InboundPacket::Publish {
                    qos: Qos::AtMostOnce,
                    dup: false,
                    retain: false,
                    packet_id: None,
                    topic: bytes(b"t/a"),
                    payload: bytes(b"fire-and-forget"),
                    expiry: None,
                    properties: None,
                },
            },
            TURN,
            &mut q0_sink,
            &mut oracle,
        );
        assert!(matches!(out, StepOutcome::Applied { .. }));
        let q0_batch = coord.take_last_delegated_qos0().unwrap();
        assert_eq!(q0_batch.targets.len(), 2);
        // The coordinator keeps nothing of what it gives to the shards: what
        // is on its way to a client counts in their limits only.
        assert!(coord.pubsub.volatile.is_empty());
        assert_eq!(coord.pubsub.loaded_bytes(), 0);
        let one = DelegatedQos0Batch {
            message: q0_batch.message,
            targets: vec![q0_batch.targets[0]],
        };
        let mut sh_q0 = Taking(Vec::new());
        assert_eq!(
            shard1.step_shard_qos0(&one, Some(&mut sh_q0)),
            ShardStepOutcome::Applied {
                accepted: 1,
                emitted: false,
            }
        );
        let cont = sh_q0
            .0
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Continue { continuation } => Some(*continuation),
                _ => None,
            })
            .unwrap();
        let mut sh_q0_emit = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::Continue {
                    continuation: cont,
                    budget: WorkUnits::new(100),
                },
                TURN,
                &mut sh_q0_emit,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert!(
            sh_q0_emit
                .0
                .iter()
                .any(|e| matches!(e.effect(), Effect::EmitQos0 { .. }))
        );

        // Test TooLarge discard + detach/retire cleanly on shard2.
        shard2
            .shard_attach_session(
                SessionId::new(3),
                Reader::anonymous(b"sub3"),
                Revision::new(1),
                ConnectionGeneration::new(31),
                2,
                10, // tiny max_packet_size
            )
            .unwrap();
        let big_claim = DelegatedClaim {
            delivery: DeliveryId {
                publication: crate::contract::ids::PublicationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(2),
                    LogicalOwnerId::new(0),
                    crate::contract::ids::PublicationSeq::new(999),
                ),
                index: 0,
            },
            target: SessionId::new(3),
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(2),
                LogicalOwnerId::new(0),
                crate::contract::ids::OperationSeq::new(999),
            ),
            packet_id: OutboundPacketId::new(42).unwrap(),
            generation: ConnectionGeneration::new(31),
        };
        let mut big_sink = Taking(Vec::new());
        assert_eq!(
            shard2.step_shard_inline_committed(
                &big_claim,
                bytes(b"t/a"),
                bytes(b"payload-longer-than-10-bytes"),
                None,
                None,
                Some(&mut big_sink),
            ),
            ShardStepOutcome::Applied {
                accepted: 0,
                emitted: false,
            }
        );
        // Retire session on shard1 (while FinishPending is in flight) and shard2.
        shard1.shard_retire_session(SessionId::new(2)).unwrap();
        shard2
            .shard_detach_session(SessionId::new(3), ConnectionGeneration::new(31))
            .unwrap();
        shard2.shard_retire_session(SessionId::new(3)).unwrap();

        coord.pubsub.assert_indices_kept();
        shard1.pubsub.assert_indices_kept();
        shard2.pubsub.assert_indices_kept();
    }

    /// A shard judges a message that waits in it by the user of its receiver,
    /// once the coordinator gave it a policy later than the one the message
    /// was selected under.
    #[test]
    fn a_shard_judges_a_waiting_qos0_message_by_the_user_of_its_receiver() {
        judges_by_the_user(false);
    }

    /// So does a shard built under that policy and told nothing since: it
    /// does not allow what the policy refuses.
    #[test]
    fn a_shard_judges_by_the_policy_it_is_built_under() {
        judges_by_the_user(true);
    }

    fn judges_by_the_user(built_under_it: bool) {
        struct AliceReads;
        impl crate::contract::access::AccessCheck for AliceReads {
            fn can_read(&self, principal: Option<&[u8]>, _: &[u8], topic: &[u8]) -> bool {
                principal == Some(b"alice") && topic == b"t/a"
            }
            fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
            fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                false
            }
        }
        let policy = || -> SharedAccess { Arc::new(AliceReads) };
        let (mut coord, shard1, shard2) = if built_under_it {
            build_cluster_under((policy(), 1))
        } else {
            build_cluster()
        };
        let mut sink = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::Packet {
                connection: ConnectionGeneration::new(10),
                ingress_order: 2,
                packet: InboundPacket::Publish {
                    qos: Qos::AtMostOnce,
                    dup: false,
                    retain: false,
                    packet_id: None,
                    topic: bytes(b"t/a"),
                    payload: bytes(b"waits"),
                    expiry: None,
                    properties: None,
                },
            },
            TURN,
            &mut sink,
            &mut TestOracle::new(),
        );
        assert!(matches!(out, StepOutcome::Applied { .. }));
        let batch = coord.take_last_delegated_qos0().unwrap();
        coord.set_access(policy());
        assert_eq!(coord.access_revision(), 1);
        for (mut shard, session, user, sent) in [
            (shard1, 2, b"alice".as_slice(), true),
            (shard2, 3, b"bob", false),
        ] {
            let reader = Reader {
                owner: Some(bytes(user)),
                ..Reader::anonymous(b"reader")
            };
            let session = SessionId::new(session);
            let target = (batch.targets.iter())
                .find(|target| target.target == session)
                .copied()
                .unwrap();
            let generation = target.connection.unwrap().generation;
            let one = DelegatedQos0Batch {
                message: batch.message.clone(),
                targets: vec![target],
            };
            shard
                .shard_attach_session(session, reader, Revision::new(2), generation, 2, 4096)
                .unwrap();
            let mut queued = Taking(Vec::new());
            shard.step_shard_qos0(&one, Some(&mut queued));
            if !built_under_it {
                shard.shard_set_access(policy(), coord.access_revision());
            }
            let continuation = (queued.0.iter())
                .find_map(|e| match e.effect() {
                    Effect::Continue { continuation } => Some(*continuation),
                    _ => None,
                })
                .unwrap();
            let mut left = Taking(Vec::new());
            let budget = WorkUnits::new(100);
            let input = Input::Continue {
                continuation,
                budget,
            };
            let _ = shard.step_and_dispatch(input, TURN, &mut left);
            let emitted = |e: &OwnedEffect| matches!(e.effect(), Effect::EmitQos0 { .. });
            let revoked = |e: &OwnedEffect| {
                matches!(
                    e.effect(),
                    Effect::Qos0Dropped {
                        reason: Qos0DropReason::AccessRevoked,
                        ..
                    }
                )
            };
            assert_eq!(left.0.iter().any(emitted), sent, "{user:?}");
            assert_eq!(left.0.iter().any(revoked), !sent, "{user:?}");
        }
    }

    /// The coordinator of `build_cluster`, both subscribers of which have a
    /// lease.
    fn leased_cluster() -> (Owner, TestOracle) {
        let (coord, _, _) = build_cluster();
        let mut oracle = TestOracle::new();
        for (session, generation) in [(2, 20), (3, 30)] {
            oracle.set_eligible(
                SessionId::new(session),
                ConnectionGeneration::new(generation),
                4,
                0,
                [0; 8],
            );
        }
        (coord, oracle)
    }

    /// The publication `seq` to both subscribers, at QoS 1.
    fn publication(seq: u16) -> Input {
        Input::Packet {
            connection: ConnectionGeneration::new(10),
            ingress_order: u64::from(seq) + 1,
            packet: InboundPacket::Publish {
                qos: Qos::AtLeastOnce,
                dup: false,
                retain: false,
                packet_id: Some(InboundPacketId::new(seq).unwrap()),
                topic: bytes(b"t/a"),
                payload: bytes(b"value"),
                expiry: None,
                properties: None,
            },
        }
    }

    /// Admits `publication(seq)`: the command, and how many deliveries it
    /// claims.
    fn publish_to_both(
        coord: &mut Owner,
        oracle: &mut TestOracle,
        seq: u16,
    ) -> (EffectId, OperationId, usize) {
        let mut sink = Taking(Vec::new());
        let (out, _) =
            coord.step_and_dispatch_with_oracle(publication(seq), TURN, &mut sink, oracle);
        assert!(matches!(out, StepOutcome::Applied { .. }), "{out:?}");
        sink.0
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Persist { command } => Some((
                    e.id(),
                    command.recipe.operation(),
                    match command.recipe.get() {
                        Recipe::MultiClaimedPublication(claimed) => claimed.claims.len(),
                        Recipe::AdmitPublication(_) => 0,
                        other => panic!("an admission: {other:?}"),
                    },
                )),
                _ => None,
            })
            .unwrap()
    }

    /// A SUBSCRIBE without its answer may have stored retained messages: a
    /// publication claimed meanwhile would be sent before them. Like every
    /// other, it waits for the answer.
    #[test]
    fn no_delegated_claim_while_a_subscribe_is_open() {
        let (mut coord, mut oracle) = leased_cluster();
        let filter = SubscriptionFilter {
            filter: bytes(b"t/b"),
            qos: Qos::AtLeastOnce,
            options: SubscriptionOptions::DEFAULT,
        };
        let subscribe = Input::Packet {
            connection: ConnectionGeneration::new(20),
            ingress_order: 2,
            packet: InboundPacket::Subscribe {
                packet_id: InboundPacketId::new(1).unwrap(),
                filters: FilterList::copy_from(&[filter]).unwrap(),
                denied: 0,
            },
        };
        for (input, waits) in [(subscribe, false), (publication(1), true)] {
            let mut sink = Taking(Vec::new());
            let (out, _) = coord.step_and_dispatch_with_oracle(input, TURN, &mut sink, &mut oracle);
            assert_eq!(
                matches!(out, StepOutcome::NeedCapacity { .. }),
                waits,
                "{out:?}"
            );
            assert_eq!(sink.0.is_empty(), waits);
        }
    }

    /// A claim whose outcome is unknown may still commit: until it is known,
    /// a later publication to its sessions is stored without a claim.
    #[test]
    fn no_delegated_claim_after_an_unknown_one() {
        let (mut coord, mut oracle) = leased_cluster();
        let (effect, operation, claims) = publish_to_both(&mut coord, &mut oracle, 1);
        assert_eq!(claims, 2);
        let (_, _, claims) = publish_to_both(&mut coord, &mut oracle, 2);
        assert_eq!(claims, 2, "an answer not come yet is not unknown");
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
            },
            TURN,
            &mut Taking(Vec::new()),
            &mut oracle,
        );
        assert!(matches!(out, StepOutcome::Applied { .. }), "{out:?}");
        assert!(coord.delegated_inline_unknown(SessionId::new(2)));
        let (_, _, claims) = publish_to_both(&mut coord, &mut oracle, 3);
        assert_eq!(claims, 0, "the first may still commit");
    }

    /// The Will of `t/a`, given to the store for both subscribers: the effect and
    /// the operation of its command, how many claims it makes, and its facts.
    fn will_to_both(
        coord: &mut Owner,
        oracle: &mut TestOracle,
    ) -> (EffectId, OperationId, usize, CommitFacts) {
        let page = will_page(coord, oracle);
        let sent = stepped(coord, oracle, page);
        let (effect, recipe) = sent
            .iter()
            .find_map(|e| match e.effect() {
                Effect::Persist { command } => Some((e.id(), command.recipe.get())),
                _ => None,
            })
            .unwrap();
        let Recipe::WillPublication(will) = recipe.inner_publication() else {
            panic!("a Will: {recipe:?}");
        };
        let facts = CommitFacts::WillPublished {
            will: will.will,
            publication: will.publication,
        };
        (effect, will.operation, recipe.claims().len(), facts)
    }

    /// The page with the Will of `t/a`, asked for and not given yet.
    fn will_page(coord: &mut Owner, oracle: &mut TestOracle) -> Input {
        use crate::contract::will::{WillIntent, WillSpec, WillState};
        let read = stepped(coord, oracle, Input::DiscoverWills);
        let will = WillIntent {
            id: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(0),
                crate::contract::ids::OperationSeq::new(1),
            ),
            session: SessionId::new(99),
            client_id: bytes(b"gone"),
            owner: None,
            spec: WillSpec {
                retain: false,
                qos: Qos::AtLeastOnce,
                topic: bytes(b"t/a"),
                payload: bytes(b"will"),
            },
            state: WillState::Pending,
        };
        Input::WillPage {
            effect: read[0].id(),
            items: crate::contract::capacity::BoundedVec::from_slice(&[will], 1).unwrap(),
            next: None,
        }
    }

    fn stepped(coord: &mut Owner, oracle: &mut TestOracle, input: Input) -> Vec<OwnedEffect> {
        let mut sink = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(input, TURN, &mut sink, oracle);
        assert!(matches!(out, StepOutcome::Applied { .. }), "{out:?}");
        sink.0
    }

    fn answer(effect: EffectId, operation: OperationId, outcome: StoreOutcome) -> Input {
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(outcome),
        }
    }

    /// With shards, the commit of a Will without a claim takes the leases of its
    /// receivers back in its own step: what is published next to them waits for
    /// the read that brings the Will.
    #[test]
    fn a_will_takes_the_leases_of_its_receivers_back_at_its_commit() {
        let (mut coord, mut oracle) = leased_cluster();
        for lease in oracle.leases.values_mut() {
            lease.preclaim_cap = 0;
        }
        let (effect, operation, claims, facts) = will_to_both(&mut coord, &mut oracle);
        assert_eq!(claims, 0, "no receiver has room");
        assert_eq!(oracle.ineligible_marks, 0, "the Will may be refused");
        let committed = answer(effect, operation, StoreOutcome::Committed(facts));
        let _ = stepped(&mut coord, &mut oracle, committed);
        assert_eq!(oracle.ineligible_marks, 2, "one lease for each receiver");
    }

    /// With shards, the answer of a Will hands them its claims. If it was not
    /// stored, they have their identifiers back. While its outcome is unknown,
    /// its receivers have no other claim.
    #[test]
    fn a_will_hands_its_claims_to_the_shards_with_its_answer() {
        for stored in [true, false] {
            for lost in [false, true] {
                let (mut coord, mut oracle) = leased_cluster();
                let (effect, operation, claims, facts) = will_to_both(&mut coord, &mut oracle);
                assert_eq!(claims, 2);
                assert_eq!(publish_to_both(&mut coord, &mut oracle, 1).2, 2);
                if lost {
                    let unknown = answer(effect, operation, StoreOutcome::PendingOrUnknown);
                    let _ = stepped(&mut coord, &mut oracle, unknown);
                    assert!(coord.delegated_inline_unknown(SessionId::new(2)));
                    assert_eq!(publish_to_both(&mut coord, &mut oracle, 2).2, 0);
                }
                let marks = oracle.ineligible_marks;
                let outcome = if stored {
                    StoreOutcome::Committed(facts)
                } else {
                    StoreOutcome::RejectedCertain(RejectReason::Fenced)
                };
                let _ = stepped(&mut coord, &mut oracle, answer(effect, operation, outcome));
                let handed = coord.take_last_delegated_committed();
                assert_eq!(handed.map(|batch| batch.claims.len()), stored.then_some(2));
                assert_eq!(oracle.rollbacks, if stored { 0 } else { 2 });
                assert_eq!(oracle.ineligible_marks, marks, "nothing is to be read");
                assert!(!coord.delegated_inline_unknown(SessionId::new(2)));
                assert_eq!(coord.pending_delegated_inline_count(SessionId::new(2)), 1);
            }
        }
    }

    /// A message whose effects find no room gives back the identifiers that its
    /// claims reserved, whether a PUBLISH or a Will. It is taken again later.
    #[test]
    fn a_message_without_room_gives_its_claims_back() {
        for will in [false, true] {
            let (mut coord, mut oracle) = leased_cluster();
            let input = if will {
                will_page(&mut coord, &mut oracle)
            } else {
                publication(1)
            };
            let free = NonZeroUsize::new(coord.outbox.free_slots()).unwrap();
            let taken = coord.outbox.reserve(free).unwrap();
            let mut sink = Taking(Vec::new());
            let (refused, _) =
                coord.step_and_dispatch_with_oracle(input, TURN, &mut sink, &mut oracle);
            let StepOutcome::NeedCapacity { input, need, .. } = refused else {
                panic!("{refused:?}");
            };
            assert_eq!(need.resource, Resource::EffectSlots);
            assert_eq!(oracle.rollbacks, 2, "a Will: {will}");
            let held = |oracle: &TestOracle| -> Vec<usize> {
                oracle
                    .leases
                    .values()
                    .map(|lease| lease.in_flight)
                    .collect()
            };
            assert_eq!(held(&oracle), [0, 0]);
            coord.outbox.release(taken).unwrap();
            let _ = stepped(&mut coord, &mut oracle, input);
            assert_eq!(held(&oracle), [1, 1]);
        }
    }

    /// The absorption hint describes the last step only: a QoS 0 delivery
    /// a shard enqueues after an input it absorbed is not absorbed.
    #[test]
    fn a_shard_qos0_step_after_an_absorbed_input_is_not_absorbed() {
        let (mut coord, mut shard1, _shard2) = build_cluster();
        let mut oracle = TestOracle::new();
        let mut sink = Taking(Vec::new());
        let (out, _) = coord.step_and_dispatch_with_oracle(
            Input::Packet {
                connection: ConnectionGeneration::new(10),
                ingress_order: 2,
                packet: InboundPacket::Publish {
                    qos: Qos::AtMostOnce,
                    dup: false,
                    retain: false,
                    packet_id: None,
                    topic: bytes(b"t/a"),
                    payload: bytes(b"fire-and-forget"),
                    expiry: None,
                    properties: None,
                },
            },
            TURN,
            &mut sink,
            &mut oracle,
        );
        assert!(matches!(out, StepOutcome::Applied { .. }));
        let mut batch = coord.take_last_delegated_qos0().unwrap();
        batch.targets.retain(|t| t.target == SessionId::new(2));
        assert_eq!(batch.targets.len(), 1);

        // A PUBACK of no delivery: absorbed.
        let mut absorbed = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::ObservedPuback {
                    connection: ConnectionKey {
                        session: SessionId::new(2),
                        generation: ConnectionGeneration::new(20),
                    },
                    packet_id: OutboundPacketId::new(9).unwrap(),
                    reason: 0,
                    target: None,
                },
                TURN,
                &mut absorbed,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert!(absorbed.0.is_empty());
        assert!(shard1.last_step_absorbed(), "the PUBACK is absorbed");

        let mut enqueued = Taking(Vec::new());
        assert_eq!(
            shard1.step_shard_qos0(&batch, Some(&mut enqueued)),
            ShardStepOutcome::Applied {
                accepted: 1,
                emitted: false,
            }
        );
        assert!(
            enqueued
                .0
                .iter()
                .any(|e| matches!(e.effect(), Effect::Continue { .. }))
        );
        assert!(
            !shard1.last_step_absorbed(),
            "the delivery enqueued is not absorbed"
        );
    }

    /// An empty in-place step is refused, and describes itself: the hint of
    /// the absorbed step before it does not survive it.
    #[test]
    fn an_empty_step_after_an_absorbed_input_is_not_absorbed() {
        let (_coord, mut shard1, _shard2) = build_cluster();
        let mut absorbed = Taking(Vec::new());
        assert!(matches!(
            shard1.step_and_dispatch(
                Input::ObservedPuback {
                    connection: ConnectionKey {
                        session: SessionId::new(2),
                        generation: ConnectionGeneration::new(20),
                    },
                    packet_id: OutboundPacketId::new(9).unwrap(),
                    reason: 0,
                    target: None,
                },
                TURN,
                &mut absorbed,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        assert!(shard1.last_step_absorbed());
        assert!(matches!(
            shard1.step_in_place(&mut None, TURN),
            crate::owner::StepResult::Fatal(CoreFault::ImpossibleInput)
        ));
        assert!(!shard1.last_step_absorbed());
    }

    /// A committed claim a shard receives takes its place after every row
    /// the session holds: it waits behind one that is not sent yet.
    #[test]
    fn a_shard_claim_goes_after_every_row_held() {
        let (_, mut shard, _) = build_cluster();
        let target = SessionId::new(2);
        let publication = |epoch, owner, seq| {
            crate::contract::ids::PublicationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(epoch),
                LogicalOwnerId::new(owner),
                crate::contract::ids::PublicationSeq::new(seq),
            )
        };
        shard.shard_notify_dirty(target, true);
        let mut sink = Taking(Vec::new());
        let _ = shard.step_and_dispatch(Input::WorkAvailable { session: target }, TURN, &mut sink);
        let read = sink
            .0
            .iter()
            .find_map(|e| matches!(e.effect(), Effect::LoadWork { .. }).then_some(e.id()))
            .unwrap();
        let mut items = crate::contract::capacity::BoundedVec::with_capacity(1).unwrap();
        items
            .try_push(WorkItem {
                delivery: DeliveryId {
                    publication: publication(1, 0, 9),
                    index: 0,
                },
                target,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                cause: crate::contract::command::DeliveryCause::LiveExact,
                retain: false,
                expiry: None,
                properties: None,
                topic: bytes(b"t/a"),
                payload: bytes(b"stored"),
                claim: None,
                order_rev: Revision::new(7),
            })
            .unwrap();
        assert!(matches!(
            shard.step_and_dispatch(
                Input::WorkPage {
                    effect: read,
                    session: target,
                    items,
                    next: None,
                    left_out: 0,
                    frontier: None,
                    read_rev: Revision::new(99),
                },
                TURN,
                &mut sink,
            ),
            (StepOutcome::Applied { .. }, _)
        ));
        let claim = DelegatedClaim {
            delivery: DeliveryId {
                publication: publication(2, 0, 1),
                index: 0,
            },
            target,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: false,
            claim_operation: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(2),
                LogicalOwnerId::new(0),
                crate::contract::ids::OperationSeq::new(1),
            ),
            packet_id: OutboundPacketId::new(1).unwrap(),
            generation: ConnectionGeneration::new(20),
        };
        assert_eq!(
            shard.step_shard_inline_committed(
                &claim,
                bytes(b"t/a"),
                bytes(b"claimed"),
                None,
                None,
                Some(&mut Taking(Vec::new())),
            ),
            ShardStepOutcome::Applied {
                accepted: 0,
                emitted: false,
            },
            "the stored row goes first"
        );
        shard.pubsub.assert_indices_kept();
    }

    /// The messages stored for session 2, the owner that serves it, and what
    /// this one asked: the store does it in this order, one at a time.
    struct Shelf {
        rows: Vec<WorkItem>,
        owner: Owner,
        sharded: bool,
        asked: alloc::collections::VecDeque<OwnedEffect>,
        /// The messages given to the client, by their numbers.
        sent: Vec<u8>,
    }

    impl Shelf {
        const TARGET: SessionId = SessionId::new(2);
        const CONNECTION: ConnectionKey = ConnectionKey {
            session: Self::TARGET,
            generation: ConnectionGeneration::new(21),
        };

        /// The broker starts and finds `rows`, whose claims are those of the
        /// run before. The client comes and takes `window` messages at a time,
        /// from a shard if `sharded`.
        fn starts(mut rows: Vec<WorkItem>, sharded: bool, window: u16) -> Self {
            for claim in rows.iter_mut().filter_map(|row| row.claim.as_mut()) {
                claim.operation = OperationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(1),
                    LogicalOwnerId::new(1),
                    claim.operation.sequence(),
                );
            }
            let [box0, box1, _] = boxes();
            let mut owner = recovered(box0, sharded, &rows);
            let connection = Self::CONNECTION.generation;
            if sharded {
                let access = (Arc::new(crate::contract::access::AllowAll) as _, 0);
                let limits = owner.shard_limits().unwrap();
                let claims = owner.hand_over_claims();
                owner =
                    Owner::new_delivery_shard(test_config(), box1, limits, access, claims).unwrap();
                let reader = Reader::anonymous(b"sub2");
                let revision = Revision::new(1);
                owner
                    .shard_attach_session(Self::TARGET, reader, revision, connection, window, 4096)
                    .unwrap();
            }
            let mut run = Self {
                rows,
                owner,
                sharded,
                asked: Default::default(),
                sent: Vec::new(),
            };
            if !sharded {
                run.step(Input::Packet {
                    connection,
                    ingress_order: 1,
                    packet: InboundPacket::ConnectResume {
                        client_id: bytes(b"sub2"),
                    },
                });
                run.step(Input::ConnectionSettings {
                    connection,
                    receive_maximum: window,
                    maximum_packet_size: 4096,
                });
            }
            run
        }

        /// The message `number`, at its place, with the claim that gives it
        /// `identifier`.
        fn message(number: u8, identifier: Option<u16>) -> WorkItem {
            let (store, run) = (StoreIncarnation::new(1), RunEpoch::new(1));
            let sequence = u64::from(number);
            WorkItem {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        store,
                        run,
                        LogicalOwnerId::new(0),
                        PublicationSeq::new(sequence),
                    ),
                    index: 0,
                },
                target: Self::TARGET,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                cause: crate::contract::command::DeliveryCause::LiveExact,
                retain: false,
                expiry: None,
                properties: None,
                topic: bytes(b"t/a"),
                payload: bytes(&[number]),
                claim: identifier.map(|identifier| DeliveryClaim {
                    operation: OperationId::new(
                        store,
                        run,
                        LogicalOwnerId::new(1),
                        OperationSeq::new(sequence),
                    ),
                    packet_id: OutboundPacketId::new(identifier).unwrap(),
                    await_pubcomp: false,
                }),
                order_rev: Revision::new(sequence),
            }
        }

        /// The message `number` is stored, and the owner is told to read.
        fn stored(&mut self, number: u8) {
            self.rows.push(Self::message(number, None));
            if self.sharded {
                self.owner.shard_notify_dirty(Self::TARGET, false);
            } else {
                self.owner.mark_session_dirty(Self::TARGET, true);
            }
        }

        fn step(&mut self, input: Input) {
            let mut sink = Taking(Vec::new());
            let (outcome, _) = self.owner.step_and_dispatch(input, TURN, &mut sink);
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "{outcome:?}, once sent {:?}",
                self.sent
            );
            for effect in sink.0 {
                match effect.effect() {
                    Effect::Persist { .. } | Effect::LoadWork { .. } => {
                        self.asked.push_back(effect)
                    }
                    Effect::EmitPublish { payload, .. } => self.sent.push(payload.as_slice()[0]),
                    _ => {}
                }
            }
        }

        fn work(&mut self) {
            self.step(Input::WorkAvailable {
                session: Self::TARGET,
            });
        }

        /// The turns that the adapter gives to the session.
        fn works(&mut self) {
            for _ in 0..50 {
                if !self.owner.has_ready_work(Self::TARGET) {
                    return;
                }
                self.work();
            }
            panic!("no end: {:?}, sent {:?}", self.asked, self.sent);
        }

        /// The store does all that is asked, and the owner goes on each time.
        fn does_all(&mut self) {
            for _ in 0..60 {
                if self.asked.is_empty() {
                    return;
                }
                self.does(true);
            }
            panic!("no end: {:?}, sent {:?}", self.asked, self.sent);
        }

        /// The store does what was asked first, and the owner goes on.
        /// `written`: its commit succeeds.
        fn does(&mut self, written: bool) {
            self.answers(written);
            self.works();
        }

        /// The store does what was asked first.
        fn answers(&mut self, written: bool) {
            let effect = self.asked.pop_front().expect("something is asked");
            let id = effect.id();
            let (operation, outcome) = match effect.effect() {
                Effect::LoadWork { limit, after, .. } => {
                    let rest = self.rows.iter();
                    let rest = rest.filter(|row| after.is_none_or(|after| row.cursor() > after));
                    let rest: Vec<_> = rest.cloned().collect();
                    let page = &rest[..rest.len().min(*limit as usize)];
                    let next = page.last().filter(|_| page.len() < rest.len());
                    let next = next.map(WorkItem::cursor);
                    let items = crate::contract::capacity::BoundedVec::from_slice(page, page.len());
                    self.step(Input::WorkPage {
                        effect: id,
                        session: Self::TARGET,
                        items: items.unwrap(),
                        next,
                        left_out: 0,
                        frontier: None,
                        read_rev: Revision::new(99),
                    });
                    return;
                }
                Effect::Persist { command } => match command.recipe.get() {
                    _ if !written => {
                        let operation = command.recipe.operation();
                        (operation, StoreOutcome::PendingOrUnknown)
                    }
                    Recipe::ClaimDelivery(claim) => {
                        let (operation, packet_id) = (claim.operation, claim.packet_id);
                        let given = |row: &WorkItem| row.claim.map(|claim| claim.packet_id);
                        let taken = self.rows.iter().any(|row| given(row) == Some(packet_id));
                        let mut rows = self.rows.iter_mut();
                        let row = rows.find(|row| row.delivery == claim.delivery).unwrap();
                        let outcome = if taken || row.claim.is_some() {
                            StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed)
                        } else {
                            row.claim = Some(DeliveryClaim {
                                operation,
                                packet_id,
                                await_pubcomp: false,
                            });
                            StoreOutcome::Committed(CommitFacts::DeliveryClaimed {
                                delivery: claim.delivery,
                                target: claim.target,
                                packet_id,
                                claim: operation,
                            })
                        };
                        (operation, outcome)
                    }
                    Recipe::FinishDelivery(finish) => {
                        self.rows.retain(|row| row.delivery != finish.delivery);
                        let facts = CommitFacts::DeliveryFinished {
                            delivery: finish.delivery,
                            target: finish.target,
                            packet_id: finish.packet_id,
                            claim: finish.claim,
                        };
                        (finish.operation, StoreOutcome::Committed(facts))
                    }
                    other => panic!("{other:?}"),
                },
                other => panic!("{other:?}"),
            };
            self.step(answer(id, operation, outcome));
        }

        fn acknowledges(&mut self, packet_id: OutboundPacketId) {
            let target = self.owner.puback_target(Self::CONNECTION, packet_id);
            self.step(Input::ObservedPuback {
                connection: Self::CONNECTION,
                packet_id,
                reason: 0,
                target,
            });
        }
    }

    /// After a start, the messages of a session are read in pages. No Packet
    /// Identifier is given that a message of a page not read yet holds: the
    /// store would refuse it, and the message would wait for the next
    /// connection.
    #[test]
    fn no_identifier_is_given_that_a_message_not_read_yet_holds() {
        for sharded in [false, true] {
            // The client takes nine messages at a time: 1 to 8, with their own
            // numbers, then 9. Message 10 waits for a place.
            let mut run = Shelf::starts(Vec::new(), sharded, 9);
            (1..=10).for_each(|number| run.stored(number));
            run.works();
            run.does(true);
            (0..8).for_each(|_| run.does(true));
            assert_eq!(run.sent.len(), 8);
            run.acknowledges(OutboundPacketId::new(1).unwrap());
            // The page of 9 and 10, then the end of message 1.
            run.does(true);
            run.does(true);
            // The commit with the claim of 9 fails, that of 10 succeeds.
            run.does(false);
            run.does(true);
            // Message 11 comes: its identifier is the one of message 1.
            run.stored(11);
            run.works();
            run.does_all();
            let claims = (run.rows.iter()).map(|row| row.claim.map_or(0, |c| c.packet_id.get()));
            assert_eq!(claims.collect::<Vec<_>>(), [2, 3, 4, 5, 6, 7, 8, 0, 10, 1]);

            // The broker starts again, and the client comes back.
            let mut run = Shelf::starts(run.rows, sharded, 10);
            run.works();
            run.does_all();
            let all: Vec<u8> = (2..=11).collect();
            assert_eq!(run.sent, all, "with shards: {sharded}");
        }
    }

    /// A session ends that has not come back since the start: nothing is left of
    /// it on the shard that was given its claims.
    #[test]
    fn a_session_that_never_came_back_leaves_nothing_on_its_shard() {
        let rows = [Shelf::message(1, Some(1)), Shelf::message(2, Some(2))];
        let [box0, box1, _] = boxes();
        let mut coord = recovered(box0, true, &rows);
        let access = (Arc::new(crate::contract::access::AllowAll) as _, 0);
        let limits = coord.shard_limits().unwrap();
        let claims = coord.hand_over_claims();
        let mut shard =
            Owner::new_delivery_shard(test_config(), box1, limits, access, claims).unwrap();
        let held = |shard: &Owner| {
            let deliveries = shard.pubsub.deliveries.session(Shelf::TARGET);
            deliveries.map(|session| session.all.len())
        };
        assert_eq!(held(&shard), Some(2));
        shard.shard_retire_session(Shelf::TARGET).unwrap();
        assert_eq!(held(&shard), None);
    }

    /// The same messages after the same start. The client acknowledges one while
    /// the second page is asked for: message 9 gets its identifier before the
    /// page comes.
    #[test]
    fn a_page_shows_no_identifier_given_since_it_was_asked() {
        for sharded in [false, true] {
            let rows = (2..=10).map(|number| {
                let identifier = match number {
                    9 => None,
                    10 => Some(1),
                    _ => Some(number.into()),
                };
                Shelf::message(number, identifier)
            });
            let mut run = Shelf::starts(rows.collect(), sharded, 7);
            run.works();
            run.answers(true);
            while run.sent.len() < 7 {
                run.work();
            }
            run.acknowledges(OutboundPacketId::new(2).unwrap());
            run.works();
            run.does_all();
            let all: Vec<u8> = (2..=9).collect();
            assert_eq!(run.sent, all, "with shards: {sharded}");
        }
    }
}
