//! The lookups of the checks of a recovery page (`Owner::plan_recovery`).
//!
//! A recovered fact is compared with the facts held so far and with the
//! earlier facts of its page. The tables of the owner index most of what is
//! held: its routes by target and topic, its sessions by identity and by
//! Client Identifier, its exchanges by session and Packet Identifier, its
//! claimed deliveries by target and Packet Identifier. What they do not
//! index is kept here while the owner recovers: the identities of the
//! exchanges held, how many deliveries were read and the last one, since they
//! come in the order of their identities, and the operations of the claims
//! held.
//! The application of a page fills it; the page that closes the inventory
//! drops it.
//!
//! The earlier facts of a page are indexed by the check itself, in a
//! `PageIndex` that lives as long as the check: a refused page leaves
//! nothing behind.

use alloc::collections::{BTreeMap, BTreeSet};

use crate::contract::effects::RecoveredFact;
use crate::contract::ids::{
    DeliveryId, ExchangeId, InboundPacketId, OperationId, OutboundPacketId, PublicationId,
    Revision, SessionId,
};
use crate::contract::pubsub::DeliveryClaim;

/// The claims of a set of deliveries, by their operation.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct ClaimIndex {
    /// The publication of the first claim of each operation, and whether
    /// a claim of another publication shares the operation.
    publications: BTreeMap<OperationId, (PublicationId, bool)>,
    /// Each operation with each target it claims for.
    targets: BTreeSet<(OperationId, SessionId)>,
}

impl ClaimIndex {
    pub(super) fn note(&mut self, delivery: DeliveryId, target: SessionId, claim: DeliveryClaim) {
        self.publications
            .entry(claim.operation)
            .and_modify(|(first, mixed)| *mixed |= *first != delivery.publication)
            .or_insert((delivery.publication, false));
        self.targets.insert((claim.operation, target));
    }

    /// Whether a claim of `operation` for `target` and a delivery of
    /// `publication` meets one of these: one operation claims once per
    /// target, and for one publication only.
    pub(super) fn meets(
        &self,
        operation: OperationId,
        publication: PublicationId,
        target: SessionId,
    ) -> bool {
        self.targets.contains(&(operation, target))
            || self
                .publications
                .get(&operation)
                .is_some_and(|(first, mixed)| *mixed || *first != publication)
    }
}

/// What the recovery has applied that no table of the owner indexes.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct RecoveryIndex {
    pub(super) exchanges: BTreeSet<ExchangeId>,
    pub(super) deliveries: usize,
    pub(super) last_delivery: Option<DeliveryId>,
    pub(super) claims: ClaimIndex,
}

impl RecoveryIndex {
    /// Indexes an applied fact.
    pub(super) fn note(&mut self, fact: &RecoveredFact) {
        match fact {
            RecoveredFact::InboundExchange { exchange, .. } => {
                self.exchanges.insert(*exchange);
            }
            RecoveredFact::OutboundDelivery {
                delivery,
                target,
                claim,
                ..
            } => {
                self.deliveries += 1;
                self.last_delivery = Some(*delivery);
                if let Some(claim) = claim {
                    self.claims.note(*delivery, *target, *claim);
                }
            }
            _ => {}
        }
    }
}

/// The facts of a page read before the one checked, by the keys its checks
/// compare. Each count is that of the earlier facts of one kind.
#[derive(Debug, Default)]
pub(super) struct PageIndex<'a> {
    pub(super) routes: usize,
    pub(super) route_keys: BTreeSet<(SessionId, &'a [u8])>,
    pub(super) sessions: usize,
    pub(super) session_ids: BTreeSet<SessionId>,
    pub(super) session_revisions: BTreeSet<(SessionId, Revision)>,
    pub(super) client_ids: BTreeSet<&'a [u8]>,
    pub(super) replays: BTreeSet<(SessionId, Revision, u8)>,
    pub(super) exchanges: usize,
    pub(super) exchange_ids: BTreeSet<ExchangeId>,
    pub(super) exchange_keys: BTreeSet<(SessionId, InboundPacketId)>,
    pub(super) deliveries: usize,
    pub(super) last_delivery: Option<DeliveryId>,
    pub(super) claimed_packets: BTreeSet<(SessionId, OutboundPacketId)>,
    pub(super) claims: ClaimIndex,
}

impl<'a> PageIndex<'a> {
    /// Indexes a fact the check accepted.
    pub(super) fn note(&mut self, fact: &'a RecoveredFact) {
        match fact {
            RecoveredFact::Route { topic, target, .. } => {
                self.routes += 1;
                self.route_keys.insert((*target, topic.as_slice()));
            }
            RecoveredFact::Session {
                session,
                client_id,
                revision,
                ..
            } => {
                self.sessions += 1;
                self.session_ids.insert(*session);
                self.session_revisions.insert((*session, *revision));
                self.client_ids.insert(client_id.as_slice());
            }
            RecoveredFact::ReplayStream {
                session,
                cutoff,
                change,
                ..
            } => {
                self.replays.insert((*session, *cutoff, *change));
            }
            RecoveredFact::InboundExchange {
                exchange,
                packet_id,
                ..
            } => {
                self.exchanges += 1;
                self.exchange_ids.insert(*exchange);
                self.exchange_keys.insert((exchange.session, *packet_id));
            }
            RecoveredFact::OutboundDelivery {
                delivery,
                target,
                claim,
                ..
            } => {
                self.deliveries += 1;
                self.last_delivery = Some(*delivery);
                if let Some(claim) = claim {
                    self.claimed_packets.insert((*target, claim.packet_id));
                    self.claims.note(*delivery, *target, *claim);
                }
            }
            RecoveredFact::Epoch { .. }
            | RecoveredFact::Limits { .. }
            | RecoveredFact::RouteTable { .. }
            | RecoveredFact::ReceiptFrontier(_)
            | RecoveredFact::Operation { .. } => {}
        }
    }
}
