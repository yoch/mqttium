//! Frozen commands and their exact canonical representation (DEM-009).
//!
//! An `OperationId` designates exactly one recipe. The store keeps the
//! canonical bytes of the recipe and compares them byte for byte when a
//! command is presented again; a digest may speed up a lookup but never
//! replaces that comparison.
//!
//! `OpenEpoch` is the one command that is not a recipe: it opens the run
//! epoch every `OperationId` is scoped by. It lives in `opening` with
//! its durable state, the `EpochLedger`, and with what start-up does
//! with the reply (ADR 0009); its types are re-exported here.
//!
//! Canonical layout, format 1. All integers are big-endian.
//!
//! ```text
//! "MQDR"  format:u16  kind:u8
//! kind 1, AdmitPublication:
//!   operation:32 request:32 publication:32
//!   source.session:8 source.session_revision:8 source.packet_id:2
//!   source.exchange_generation:8
//!   route_revision:8  qos:u8  retain:u8
//!   topic_len:u16 topic
//!   payload.id:32 payload.length:8
//!   costs: payload_bytes:8 references:8 exchange_slots:8 receipt_slots:8
//!   target_count:u16, then per target:
//!     session:8 session_revision:8 delivery_index:u32 qos:u8 cause:u8
//! kind 2, ReleaseInbound:
//!   operation:32 session:8 packet_id:2 exchange_generation:8
//! kind 3, ChangeSubscriptions:
//!   operation:32 session:8 session_revision:8 route_revision:8 count:u8
//!   per change: subscribe:u8 topic_len:u16 topic
//! kind 4, ClaimDelivery:
//!   operation:32 publication:32 delivery_index:u32 target:8 target_revision:8 packet_id:2
//! kind 5, FinishDelivery:
//!   the kind-4 fields, then claim_operation:32
//! kind 6, ConsumeDelivery:
//!   operation:32 publication:32 delivery_index:u32 target:8 target_revision:8
//! kind 7, UpdateSubscriptions:
//!   kind-3 header; each action is 0(remove), 1(grant0), 2(grant1), then topic
//! kind 13, ExpiringPublication:
//!   nested_len:u32 nested_legacy_recipe (kind 1, 10, 11, 20, 21, 26 or 27)
//!   received:8 interval_seconds:u32
//! kinds 12, 14 and 15: not used
//! kind 16, ExpireDelivery:
//!   the kind-5 fields, received:8 interval_seconds:u32 observed:8
//! kinds 26 to 28, publications to more than 1,024 targets: see `wide`
//! kind 29, ReplayPage: see `replay_page`
//! kind 30, WithClaims:
//!   claim_count:u16, then per claim: target_index:u16 packet_id:2
//!   nested_len:u32 nested_recipe (kind 10, 13, 17, 18, 20 or 22)
//! kind 31, WithIdentifiers:
//!   the identifiers of the receivers: see `subscription_id`
//!   nested_len:u32 nested_recipe (any publication but this kind)
//! kind 32, UpdateSubscriptions with Subscription Identifiers:
//!   as kind 9, with identifier:u32, 0 without one, after the options
//! ```

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;

use crate::capacity::{BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use crate::ids::{
    DeliveryId, ExchangeGeneration, ExchangeId, InboundPacketId, OperationId, OutboundPacketId,
    PayloadId, PublicationId, RequestId, Revision, SessionId,
};
use crate::message_digest::MessageDigest;
use crate::message_expiry::encode_nested;
pub use crate::message_expiry::{ExpireDelivery, ExpiringAdmission, ExpiringPublication};
use crate::packet::{Qos, SharedBytes};
use crate::pubsub::{GrantedSubscriptionChange, MAX_FILTERS, SubscriptionChange};
use crate::replay_page::{KIND_REPLAY_PAGE, ReplayPage};
use crate::subscription_id::{self, ReceiverIds};
use crate::wide::{
    KIND_WIDE_ADMIT, KIND_WIDE_RETAINED_QOS0, KIND_WIDE_WILL, Wide, WideAdmit, WideRetainedQos0,
    WideWill,
};

const MAGIC: &[u8; 4] = b"MQDR";

/// The only recipe format of contract revision 1.
pub const RECIPE_FORMAT: u16 = 1;

const KIND_ADMIT_PUBLICATION: u8 = 1;
const KIND_RELEASE_INBOUND: u8 = 2;
const KIND_CHANGE_SUBSCRIPTIONS: u8 = 3;
const KIND_CLAIM_DELIVERY: u8 = 4;
const KIND_FINISH_DELIVERY: u8 = 5;
const KIND_CONSUME_DELIVERY: u8 = 6;
const KIND_UPDATE_SUBSCRIPTIONS: u8 = 7;
const KIND_SUBSCRIPTION_OPTIONS: u8 = 9;
const KIND_ANNOTATED_PUBLICATION: u8 = 23;
const KIND_CLAIMED_PUBLICATION: u8 = 24;
const KIND_MULTI_CLAIMED_PUBLICATION: u8 = 25;
const KIND_WITH_CLAIMS: u8 = 30;
const KIND_WITH_IDENTIFIERS: u8 = 31;
pub(crate) const KIND_IDENTIFIED_SUBSCRIPTIONS: u8 = 32;

/// The last kind there is.
pub const LAST_KIND: u8 = KIND_IDENTIFIED_SUBSCRIPTIONS;

/// Why an obligation exists. The cause stays inspectable by the oracle.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeliveryCause {
    /// A live publication selected the committed routing cut. The historical
    /// name and byte value also cover aggregated hierarchical subscriptions.
    LiveExact = 1,
    RetainedReplay = 2,
}

/// The inbound exchange a publication came from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Source {
    pub session: SessionId,
    pub session_revision: Revision,
    pub packet_id: InboundPacketId,
    pub exchange: ExchangeId,
}

/// A durable immutable payload object and its length.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PayloadRef {
    pub id: PayloadId,
    pub length: PayloadBytes,
}

/// One destination of an admission. The target is a `SessionId`, never a
/// ClientID: a recreated session is a different target.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Target {
    pub session: SessionId,
    pub session_revision: Revision,
    pub delivery: DeliveryId,
    pub effective_qos: Qos,
    pub cause: DeliveryCause,
}

impl Target {
    /// Writes it as in the list of a recipe, which names its publication.
    pub fn encode(&self, out: &mut impl Sink) {
        out.extend_from_slice(&self.session.to_be_bytes());
        out.extend_from_slice(&self.session_revision.to_be_bytes());
        out.extend_from_slice(&self.delivery.index.to_be_bytes());
        out.push(self.effective_qos.to_wire());
        out.push(self.cause as u8);
    }
}

#[derive(Debug)]
enum TargetStorage {
    Empty,
    One(Target),
    Many(BoundedVec<Target>),
}

/// Bounded target list storing 0 or 1 destinations inline (zero heap
/// allocation on the dominant 1:1 pub/sub path) and spilling to a
/// [`BoundedVec`] for multi-subscriber fan-out.
#[derive(Debug)]
pub struct TargetVec {
    storage: TargetStorage,
    capacity: usize,
}

impl TargetVec {
    /// Reserves capacity for up to `capacity` targets without allocating when
    /// `capacity <= 1`.
    pub fn with_capacity(capacity: usize) -> Result<Self, crate::capacity::AllocationFailed> {
        let storage = if capacity <= 1 {
            TargetStorage::Empty
        } else {
            TargetStorage::Many(BoundedVec::with_capacity(capacity)?)
        };
        Ok(Self { storage, capacity })
    }

    /// Builds a bounded target list holding a copy of `items`, with bound
    /// `capacity`. Returns `None` when `items.len() > capacity` or allocation
    /// fails.
    #[must_use]
    pub fn from_slice(items: &[Target], capacity: usize) -> Option<Self> {
        if items.len() > capacity {
            return None;
        }
        let storage = match items {
            [] => TargetStorage::Empty,
            [one] => TargetStorage::One(*one),
            many => TargetStorage::Many(BoundedVec::from_slice(many, capacity)?),
        };
        Some(Self { storage, capacity })
    }

    /// Appends `target` if the bound has not been reached.
    pub fn try_push(&mut self, target: Target) -> Result<(), Target> {
        match &mut self.storage {
            TargetStorage::Empty => {
                if self.capacity == 0 {
                    return Err(target);
                }
                self.storage = TargetStorage::One(target);
                Ok(())
            }
            TargetStorage::One(first) => {
                if self.capacity <= 1 {
                    return Err(target);
                }
                let Ok(mut vec) = BoundedVec::with_capacity(self.capacity) else {
                    return Err(target);
                };
                let _ = vec.try_push(*first);
                let _ = vec.try_push(target);
                self.storage = TargetStorage::Many(vec);
                Ok(())
            }
            TargetStorage::Many(vec) => vec.try_push(target),
        }
    }

    /// Removes and returns the last target.
    pub fn pop(&mut self) -> Option<Target> {
        match &mut self.storage {
            TargetStorage::Empty => None,
            TargetStorage::One(_) => {
                let TargetStorage::One(target) =
                    core::mem::replace(&mut self.storage, TargetStorage::Empty)
                else {
                    panic!("target storage was matched as One");
                };
                Some(target)
            }
            TargetStorage::Many(vec) => vec.pop(),
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        match &self.storage {
            TargetStorage::Empty => 0,
            TargetStorage::One(_) => 1,
            TargetStorage::Many(vec) => vec.len(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[must_use]
    pub fn as_slice(&self) -> &[Target] {
        match &self.storage {
            TargetStorage::Empty => &[],
            TargetStorage::One(target) => core::slice::from_ref(target),
            TargetStorage::Many(vec) => vec.as_slice(),
        }
    }

    #[must_use]
    pub fn as_mut_slice(&mut self) -> &mut [Target] {
        match &mut self.storage {
            TargetStorage::Empty => &mut [],
            TargetStorage::One(target) => core::slice::from_mut(target),
            TargetStorage::Many(vec) => vec.as_mut_slice(),
        }
    }

    /// Converts into a [`BoundedVec<Target>`] with the same bound.
    #[must_use]
    pub fn into_bounded(self) -> BoundedVec<Target> {
        match self.storage {
            TargetStorage::Empty => BoundedVec::with_capacity(self.capacity).expect("empty fits"),
            TargetStorage::One(target) => {
                BoundedVec::from_slice(&[target], self.capacity).expect("one fits")
            }
            TargetStorage::Many(vec) => vec,
        }
    }
}

impl From<BoundedVec<Target>> for TargetVec {
    fn from(vec: BoundedVec<Target>) -> Self {
        let capacity = vec.capacity();
        match vec.as_slice() {
            [] => Self {
                storage: TargetStorage::Empty,
                capacity,
            },
            [one] => Self {
                storage: TargetStorage::One(*one),
                capacity,
            },
            _ => Self {
                storage: TargetStorage::Many(vec),
                capacity,
            },
        }
    }
}

/// Durable costs charged by an admission, checked and committed with it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Costs {
    pub payload_bytes: PayloadBytes,
    pub references: References,
    pub exchange_slots: ExchangeSlots,
    pub receipt_slots: ReceiptSlots,
}

/// Commits publication, payload, obligations, inbound QoS 2 state, accounts
/// and receipt together, or nothing.
///
/// Equality is the equality of recipes, not of their storage: two
/// admissions are equal exactly when their canonical bytes are equal. The
/// bound of the container that holds the targets is not part of the
/// recipe and takes no part in the comparison.
#[derive(Debug)]
pub struct AdmitPublication {
    pub operation: OperationId,
    pub request: RequestId,
    pub publication: PublicationId,
    pub source: Source,
    pub route_revision: Revision,
    pub qos: Qos,
    pub retain: bool,
    pub topic: SharedBytes,
    pub payload: PayloadRef,
    pub costs: Costs,
    pub targets: TargetVec,
}

/// What an admission has before its topic (kinds 1, 24, 25 and 26).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct AdmitHead {
    pub operation: OperationId,
    pub request: RequestId,
    pub publication: PublicationId,
    pub source: Source,
    pub route_revision: Revision,
    pub qos: Qos,
    pub retain: bool,
}

impl AdmitHead {
    pub fn encode(&self, out: &mut impl Sink) {
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.request.to_be_bytes());
        out.extend_from_slice(&self.publication.to_be_bytes());
        out.extend_from_slice(&self.source.session.to_be_bytes());
        out.extend_from_slice(&self.source.session_revision.to_be_bytes());
        out.extend_from_slice(&self.source.packet_id.get().to_be_bytes());
        out.extend_from_slice(&self.source.exchange.generation.to_be_bytes());
        out.extend_from_slice(&self.route_revision.to_be_bytes());
        out.push(self.qos.to_wire());
        out.push(u8::from(self.retain));
    }

    pub fn decode(reader: &mut Reader<'_>) -> Result<Self, RecipeError> {
        let operation = reader.operation()?;
        let request =
            RequestId::from_be_slice(reader.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let publication =
            PublicationId::from_be_slice(reader.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let session = SessionId::new(reader.u64()?);
        let session_revision = Revision::new(reader.u64()?);
        let packet_id = reader.packet_id()?;
        let exchange = ExchangeId {
            session,
            generation: ExchangeGeneration::new(reader.u64()?),
        };
        let route_revision = Revision::new(reader.u64()?);
        let qos = reader.qos()?;
        let retain = reader.boolean("retain")?;
        Ok(Self {
            operation,
            request,
            publication,
            source: Source {
                session,
                session_revision,
                packet_id,
                exchange,
            },
            route_revision,
            qos,
            retain,
        })
    }
}

impl PartialEq for AdmitPublication {
    fn eq(&self, other: &Self) -> bool {
        // Destructured so that a new field cannot be left out silently.
        let Self {
            operation,
            request,
            publication,
            source,
            route_revision,
            qos,
            retain,
            topic,
            payload,
            costs,
            targets,
        } = self;
        *operation == other.operation
            && *request == other.request
            && *publication == other.publication
            && *source == other.source
            && *route_revision == other.route_revision
            && *qos == other.qos
            && *retain == other.retain
            && *topic == other.topic
            && *payload == other.payload
            && *costs == other.costs
            && targets.as_slice() == other.targets.as_slice()
    }
}

impl Eq for AdmitPublication {}

/// Durably terminates an inbound QoS 2 exchange after PUBREL, before PUBCOMP
/// becomes eligible. It never creates a distribution.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReleaseInbound {
    pub operation: OperationId,
    pub source_session: SessionId,
    pub packet_id: InboundPacketId,
    pub exchange: ExchangeId,
}

#[derive(Debug)]
pub struct ChangeSubscriptions {
    pub operation: OperationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub route_revision: Revision,
    pub changes: BoundedVec<SubscriptionChange>,
}
/// What a change of subscriptions has before its filters (kinds 3, 7, 9 and 32).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SubscriptionHead {
    pub operation: OperationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub route_revision: Revision,
}

impl SubscriptionHead {
    pub fn encode(&self, out: &mut impl Sink) {
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.session.to_be_bytes());
        out.extend_from_slice(&self.session_revision.to_be_bytes());
        out.extend_from_slice(&self.route_revision.to_be_bytes());
    }

    pub fn decode(reader: &mut Reader<'_>) -> Result<Self, RecipeError> {
        let operation = reader.operation()?;
        let session = SessionId::new(reader.u64()?);
        let session_revision = Revision::new(reader.u64()?);
        let route_revision = Revision::new(reader.u64()?);
        Ok(Self {
            operation,
            session,
            session_revision,
            route_revision,
        })
    }
}

impl SubscriptionChange {
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(u8::from(self.subscribe));
        encode_text(&self.topic, out);
    }

    pub fn decode(reader: &mut Reader<'_>, max_topic_len: usize) -> Result<Self, RecipeError> {
        let subscribe = reader.boolean("subscribe")?;
        let topic = reader.text(max_topic_len)?;
        Ok(Self { topic, subscribe })
    }
}

impl GrantedSubscriptionChange {
    /// Writes what a recipe of `kind` says of it.
    pub fn encode(&self, kind: u8, out: &mut impl Sink) {
        out.push(match self.granted {
            None => 0,
            Some(Qos::AtMostOnce) => 1,
            Some(Qos::AtLeastOnce) => 2,
            Some(Qos::ExactlyOnce) => 3,
        });
        if kind != KIND_UPDATE_SUBSCRIPTIONS {
            out.push(self.options.bits());
        }
        if kind == KIND_IDENTIFIED_SUBSCRIPTIONS {
            let number = subscription_id::to_number(self.identifier);
            out.extend_from_slice(&number.to_be_bytes());
        }
        encode_text(&self.topic, out);
    }

    /// Reads one of a recipe of `kind`.
    pub fn decode(
        kind: u8,
        reader: &mut Reader<'_>,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let granted = match reader.u8()? {
            0 => None,
            1 => Some(Qos::AtMostOnce),
            2 => Some(Qos::AtLeastOnce),
            3 => Some(Qos::ExactlyOnce),
            _ => return Err(RecipeError::InvalidField("granted_qos")),
        };
        let options = if kind != KIND_UPDATE_SUBSCRIPTIONS {
            crate::pubsub::SubscriptionOptions::from_bits(reader.u8()?)
                .ok_or(RecipeError::InvalidField("subscription_options"))?
        } else {
            crate::pubsub::SubscriptionOptions::DEFAULT
        };
        let identifier = if kind == KIND_IDENTIFIED_SUBSCRIPTIONS {
            subscription_id::from_number(reader.u32()?)?
        } else {
            None
        };
        let topic = reader.text(max_topic_len)?;
        Ok(Self {
            topic,
            granted,
            options,
            identifier,
        })
    }
}

impl PartialEq for ChangeSubscriptions {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            operation,
            session,
            session_revision,
            route_revision,
            changes,
        } = self;
        *operation == other.operation
            && *session == other.session
            && *session_revision == other.session_revision
            && *route_revision == other.route_revision
            && changes.as_slice() == other.changes.as_slice()
    }
}
impl Eq for ChangeSubscriptions {}

impl ChangeSubscriptions {
    fn check(&self) -> Result<(), RecipeError> {
        if self.changes.is_empty() || self.changes.len() > MAX_FILTERS {
            return Err(RecipeError::InvalidField("subscription_count"));
        }
        for entry in self.changes.as_slice() {
            if entry.topic.is_empty()
                || entry.topic.len() > usize::from(u16::MAX)
                || entry
                    .topic
                    .as_slice()
                    .iter()
                    .any(|b| matches!(*b, 0 | b'+' | b'#'))
                || core::str::from_utf8(entry.topic.as_slice()).is_err()
            {
                return Err(RecipeError::InvalidField("exact_filter"));
            }
        }
        Ok(())
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(KIND_CHANGE_SUBSCRIPTIONS);
        let head = SubscriptionHead {
            operation: self.operation,
            session: self.session,
            session_revision: self.session_revision,
            route_revision: self.route_revision,
        };
        head.encode(out);
        out.push(self.changes.len() as u8);
        for entry in self.changes.as_slice() {
            entry.encode(out);
        }
    }

    /// Appends the canonical kind-3 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical kind-3 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8], max_topic_len: usize) -> Result<Self, RecipeError> {
        decode_whole(
            bytes,
            |reader| Self::decode(reader, max_topic_len),
            Self::check,
        )
    }

    fn decode(reader: &mut Reader<'_>, max_topic_len: usize) -> Result<Self, RecipeError> {
        let head = SubscriptionHead::decode(reader)?;
        let count = reader.filter_count(4)?;
        let mut changes =
            BoundedVec::with_capacity(count).map_err(|_| RecipeError::AllocationFailed)?;
        reader.each(
            count,
            |reader| SubscriptionChange::decode(reader, max_topic_len),
            |change| changes.try_push(change).is_ok(),
        )?;
        Ok(Self {
            operation: head.operation,
            session: head.session,
            session_revision: head.session_revision,
            route_revision: head.route_revision,
            changes,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ClaimDelivery {
    pub operation: OperationId,
    pub delivery: DeliveryId,
    pub target: SessionId,
    pub target_revision: Revision,
    pub packet_id: OutboundPacketId,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FinishDelivery {
    pub operation: OperationId,
    pub delivery: DeliveryId,
    pub target: SessionId,
    pub target_revision: Revision,
    pub packet_id: OutboundPacketId,
    pub claim: OperationId,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ConsumeDelivery {
    pub operation: OperationId,
    pub delivery: DeliveryId,
    pub target: SessionId,
    pub target_revision: Revision,
}
#[derive(Debug)]
pub struct UpdateSubscriptions {
    pub operation: OperationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub route_revision: Revision,
    pub changes: BoundedVec<GrantedSubscriptionChange>,
}
impl PartialEq for UpdateSubscriptions {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            operation,
            session,
            session_revision,
            route_revision,
            changes,
        } = self;
        *operation == other.operation
            && *session == other.session
            && *session_revision == other.session_revision
            && *route_revision == other.route_revision
            && changes.as_slice() == other.changes.as_slice()
    }
}
impl Eq for UpdateSubscriptions {}

/// Inline claim of one QoS 1/2 target created atomically by an admission.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct InlineClaim {
    pub target_index: u16,
    pub packet_id: OutboundPacketId,
}

impl InlineClaim {
    fn encode(self, out: &mut impl Sink) {
        out.extend_from_slice(&self.target_index.to_be_bytes());
        out.extend_from_slice(&self.packet_id.get().to_be_bytes());
    }

    fn decode(reader: &mut Reader<'_>) -> Result<Self, RecipeError> {
        let target_index = reader.u16()?;
        let packet_id = OutboundPacketId::new(reader.u16()?)
            .ok_or(RecipeError::InvalidField("outbound_packet_id"))?;
        Ok(Self {
            target_index,
            packet_id,
        })
    }
}

/// Commits an `AdmitPublication` and claims one of its QoS 1/2 targets in the
/// same durable transaction (recipe kind 24).
#[derive(PartialEq, Eq, Debug)]
pub struct ClaimedPublication {
    pub admission: AdmitPublication,
    pub claim: InlineClaim,
}

impl ClaimedPublication {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        self.admission.check_retained()?;
        if self.admission.retain {
            return Err(RecipeError::InvalidField("inline_claim_retain"));
        }
        let Some(target) = self
            .admission
            .targets
            .as_slice()
            .get(usize::from(self.claim.target_index))
        else {
            return Err(RecipeError::InvalidField("inline_claim_target"));
        };
        if target.effective_qos == Qos::AtMostOnce {
            return Err(RecipeError::InvalidField("inline_claim_qos"));
        }
        Ok(())
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(KIND_CLAIMED_PUBLICATION);
        self.admission.encode_body(out);
        self.claim.encode(out);
    }

    /// Appends the canonical kind-24 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical kind-24 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let decode = |reader: &mut Reader<'_>| {
            Ok(Self {
                admission: AdmitPublication::decode_body(reader, max_targets, max_topic_len)?,
                claim: InlineClaim::decode(reader)?,
            })
        };
        decode_whole(bytes, decode, Self::check)
    }
}

/// Commits an `AdmitPublication` and claims two or more of its QoS 1/2 targets
/// in the same durable transaction (recipe kind 25). Single-target inline
/// claims use [`ClaimedPublication`] (kind 24) so the canonical encoding stays
/// unique.
#[derive(Debug)]
pub struct MultiClaimedPublication {
    pub admission: AdmitPublication,
    pub claims: BoundedVec<InlineClaim>,
}

impl PartialEq for MultiClaimedPublication {
    fn eq(&self, other: &Self) -> bool {
        let Self { admission, claims } = self;
        *admission == other.admission && claims.as_slice() == other.claims.as_slice()
    }
}

impl Eq for MultiClaimedPublication {}

impl MultiClaimedPublication {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        self.admission.check_retained()?;
        if self.admission.retain {
            return Err(RecipeError::InvalidField("inline_claim_retain"));
        }
        if self.claims.len() < 2 {
            return Err(RecipeError::InvalidField("inline_claim_count"));
        }
        check_claims(self.claims.as_slice(), self.admission.targets.as_slice())
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(KIND_MULTI_CLAIMED_PUBLICATION);
        self.admission.encode_body(out);
        encode_claims(self.claims.as_slice(), out);
    }

    /// Appends the canonical kind-25 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical kind-25 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let decode = |reader: &mut Reader<'_>| {
            let admission = AdmitPublication::decode_body(reader, max_targets, max_topic_len)?;
            let claims = reader.claims(admission.targets.len())?;
            Ok(Self { admission, claims })
        };
        decode_whole(bytes, decode, Self::check)
    }
}

/// Each of the `claims` is for one of the `targets` at QoS 1 or 2, in their
/// order, and none for the same session as another.
pub fn check_claims(claims: &[InlineClaim], targets: &[Target]) -> Result<(), RecipeError> {
    if claims.is_empty() || claims.len() > targets.len() {
        return Err(RecipeError::InvalidField("inline_claim_count"));
    }
    let mut prev_index: Option<u16> = None;
    for (pos, claim) in claims.iter().enumerate() {
        if prev_index.is_some_and(|prev| claim.target_index <= prev) {
            return Err(RecipeError::InvalidField("inline_claim_order"));
        }
        prev_index = Some(claim.target_index);
        let Some(target) = targets.get(usize::from(claim.target_index)) else {
            return Err(RecipeError::InvalidField("inline_claim_target"));
        };
        if target.effective_qos == Qos::AtMostOnce {
            return Err(RecipeError::InvalidField("inline_claim_qos"));
        }
        if claims.len() <= 16 {
            for earlier in &claims[..pos] {
                if targets[usize::from(earlier.target_index)].session == target.session {
                    return Err(RecipeError::InvalidField("inline_claim_duplicate_session"));
                }
            }
        }
    }
    if claims.len() > 16 {
        let mut seen = alloc::collections::BTreeSet::new();
        for claim in claims {
            let session = targets[usize::from(claim.target_index)].session;
            if !seen.insert(session) {
                return Err(RecipeError::InvalidField("inline_claim_duplicate_session"));
            }
        }
    }
    Ok(())
}

/// Writes the claims of a publication.
pub fn encode_claims(claims: &[InlineClaim], out: &mut impl Sink) {
    out.extend_from_slice(&(claims.len() as u16).to_be_bytes());
    for claim in claims {
        claim.encode(out);
    }
}

/// A publication with RETAIN or an expiry, or that of a Will, and the claims
/// that its commit makes for some of its targets at QoS 1 or 2 (recipe kind
/// 30). Any other has its claims in the kinds 24 and 25.
#[derive(Debug)]
pub struct WithClaims {
    pub inner: Box<Recipe>,
    pub claims: BoundedVec<InlineClaim>,
}

impl PartialEq for WithClaims {
    fn eq(&self, other: &Self) -> bool {
        let Self { inner, claims } = self;
        *inner == other.inner && claims.as_slice() == other.claims.as_slice()
    }
}

impl Eq for WithClaims {}

impl WithClaims {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        let targets = match self.inner.as_ref() {
            Recipe::RetainedPublication(value) => value.admission.targets.as_slice(),
            Recipe::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos12(value),
                ..
            }) => value.admission.targets.as_slice(),
            Recipe::WillPublication(value) => value.targets.as_slice(),
            _ => return Err(RecipeError::InvalidField("with_claims_inner_kind")),
        };
        self.inner.check()?;
        check_claims(self.claims.as_slice(), targets)
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), RecipeError> {
        let inner = |out: &mut Vec<u8>| self.inner.encode_canonical(out);
        Self::encode_around(self.claims.as_slice(), out, inner)
    }

    /// Writes a recipe of the kind 30, from its kind on: `claims`, then the
    /// recipe that `inner` writes.
    pub fn encode_around<S: Sink>(
        claims: &[InlineClaim],
        out: &mut S,
        inner: impl FnOnce(&mut S) -> Result<(), RecipeError>,
    ) -> Result<(), RecipeError> {
        out.push(KIND_WITH_CLAIMS);
        encode_claims(claims, out);
        encode_nested(out, inner)
    }

    /// The claims of a canonical kind-30 body (the bytes after the 7-byte
    /// recipe header) and the bytes of the recipe within it.
    pub fn split_canonical_body(
        bytes: &[u8],
        max_targets: usize,
    ) -> Result<(BoundedVec<InlineClaim>, &[u8]), RecipeError> {
        let mut reader = Reader { bytes };
        let claims = reader.claims(max_targets)?;
        let nested = reader.nested(&[10, 13, 17, 18, 20, 22], "with_claims_inner_kind")?;
        reader.end()?;
        Ok((claims, nested))
    }

    fn decode_canonical_body(
        last_kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let (claims, nested) = Self::split_canonical_body(bytes, max_targets)?;
        let inner = Recipe::decode_up_to(last_kind, nested, max_targets, max_topic_len)?;
        let value = Self {
            inner: Box::new(inner),
            claims,
        };
        value.check()?;
        Ok(value)
    }
}

/// A publication, or that of a Will, some of whose receivers get Subscription
/// Identifiers with their copy (recipe kind 31).
#[derive(PartialEq, Eq, Debug)]
pub struct WithIdentifiers {
    pub inner: Box<Recipe>,
    /// By the place of the receiver, the index of its delivery.
    pub identifiers: ReceiverIds<u32>,
}

impl WithIdentifiers {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        let wrapped = matches!(*self.inner, Recipe::WithIdentifiers(_));
        let Some(receivers) = self.inner.receivers().filter(|_| !wrapped) else {
            return Err(RecipeError::InvalidField("with_identifiers_inner_kind"));
        };
        self.inner.check()?;
        self.identifiers.check(receivers)
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), RecipeError> {
        let inner = |out: &mut Vec<u8>| self.inner.encode_canonical(out);
        Self::encode_around(&self.identifiers, out, inner)
    }

    /// Writes a recipe of the kind 31, from its kind on: `identifiers`, then
    /// the recipe that `inner` writes.
    pub fn encode_around<S: Sink>(
        identifiers: &ReceiverIds<u32>,
        out: &mut S,
        inner: impl FnOnce(&mut S) -> Result<(), RecipeError>,
    ) -> Result<(), RecipeError> {
        out.push(KIND_WITH_IDENTIFIERS);
        identifiers.encode(out);
        encode_nested(out, inner)
    }

    /// The identifiers of a canonical kind-31 body (the bytes after the 7-byte
    /// recipe header) and the bytes of the recipe within it.
    pub fn split_canonical_body(
        bytes: &[u8],
        max_targets: usize,
    ) -> Result<(ReceiverIds<u32>, &[u8]), RecipeError> {
        let mut reader = Reader { bytes };
        let identifiers = ReceiverIds::decode(&mut reader, max_targets)?;
        Ok((identifiers, Self::nested(&mut reader)?))
    }

    /// The bytes of the recipe within one of the kind 31, which end it.
    pub fn nested<'a>(reader: &mut Reader<'a>) -> Result<&'a [u8], RecipeError> {
        let nested_len = usize::try_from(reader.u32()?)
            .map_err(|_| RecipeError::InvalidField("with_identifiers_nested_length"))?;
        let nested = reader.take(nested_len)?;
        // Depth is exactly one: refused before it is decoded.
        if nested.get(6) == Some(&KIND_WITH_IDENTIFIERS) {
            return Err(RecipeError::InvalidField("with_identifiers_inner_kind"));
        }
        reader.end()?;
        Ok(nested)
    }

    fn decode_canonical_body(
        last_kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let (identifiers, nested) = Self::split_canonical_body(bytes, max_targets)?;
        let inner = Recipe::decode_up_to(last_kind, nested, max_targets, max_topic_len)?;
        let value = Self {
            inner: Box::new(inner),
            identifiers,
        };
        value.check()?;
        Ok(value)
    }
}

/// Wraps a publication admission recipe with non-empty MQTT 5 PUBLISH
/// application properties (ADR 0053, recipe kind 23).
#[derive(PartialEq, Eq, Debug)]
pub struct AnnotatedPublication {
    pub inner: Box<Recipe>,
    pub properties: Arc<crate::properties::PublishProperties>,
}

impl AnnotatedPublication {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if self.properties.is_empty() {
            return Err(RecipeError::InvalidField("empty_publish_properties"));
        }
        self.properties.check()?;
        match self.inner.as_ref() {
            Recipe::AdmitPublication(_)
            | Recipe::ClaimedPublication(_)
            | Recipe::MultiClaimedPublication(_)
            | Recipe::RetainedPublication(_)
            | Recipe::RetainedQos0(_)
            | Recipe::ExpiringPublication(_)
            | Recipe::WideAdmit(_)
            | Recipe::WideRetainedQos0(_) => self.inner.check(),
            Recipe::WithClaims(value)
                if !matches!(value.inner.as_ref(), Recipe::WillPublication(_)) =>
            {
                value.check()
            }
            _ => Err(RecipeError::InvalidField(
                "annotated_publication_inner_kind",
            )),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), RecipeError> {
        let inner = |out: &mut Vec<u8>| self.inner.encode_canonical(out);
        let properties = |out: &mut Vec<u8>| self.properties.encode_canonical(out);
        Self::encode_around(properties, out, inner)
    }

    /// Writes a recipe of the kind 23, from its kind on: the properties that
    /// `properties` writes, then the recipe that `inner` writes.
    pub fn encode_around<S: Sink>(
        properties: impl FnOnce(&mut S) -> Result<(), RecipeError>,
        out: &mut S,
        inner: impl FnOnce(&mut S) -> Result<(), RecipeError>,
    ) -> Result<(), RecipeError> {
        out.push(KIND_ANNOTATED_PUBLICATION);
        encode_nested(out, properties)?;
        encode_nested(out, inner)
    }

    /// The bytes of the properties of a canonical kind-23 body (the bytes
    /// after the 7-byte recipe header) and those of the recipe within it.
    pub fn split_canonical_body(bytes: &[u8]) -> Result<(&[u8], &[u8]), RecipeError> {
        let mut reader = Reader { bytes };
        let props_len = usize::try_from(reader.u32()?)
            .map_err(|_| RecipeError::InvalidField("publish_properties_size"))?;
        // Bounded canonical properties size: logical bytes + fixed framing overhead.
        if props_len == 0 || props_len > crate::properties::MAX_CANONICAL_PROPERTY_BYTES {
            return Err(RecipeError::InvalidField("publish_properties_size"));
        }
        let properties = reader.take(props_len)?;
        let allowed = [
            1,
            10,
            11,
            13,
            20,
            21,
            24,
            25,
            KIND_WIDE_ADMIT,
            KIND_WIDE_RETAINED_QOS0,
            KIND_WITH_CLAIMS,
        ];
        let nested = reader.nested(&allowed, "annotated_publication_inner_kind")?;
        reader.end()?;
        Ok((properties, nested))
    }

    fn decode_canonical_body(
        last_kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let (properties, nested) = Self::split_canonical_body(bytes)?;
        let properties = Arc::new(crate::properties::PublishProperties::decode_canonical(
            properties,
        )?);
        let inner = Box::new(Recipe::decode_up_to(
            last_kind,
            nested,
            max_targets,
            max_topic_len,
        )?);
        let value = Self { inner, properties };
        value.check()?;
        Ok(value)
    }
}

/// The closed set of durable recipes of the received perimeter.
#[derive(PartialEq, Eq, Debug)]
pub enum Recipe {
    AnnotatedPublication(AnnotatedPublication),
    WillPublication(crate::will::WillPublication),
    ExpiringPublication(ExpiringPublication),
    ExpireDelivery(ExpireDelivery),
    RetainedPublication(crate::retained::RetainedPublication),
    RetainedQos0(crate::retained::RetainedQos0),
    SessionLifecycle(crate::session::SessionLifecycle),
    AdmitPublication(AdmitPublication),
    ClaimedPublication(ClaimedPublication),
    MultiClaimedPublication(MultiClaimedPublication),
    ReleaseInbound(ReleaseInbound),
    ChangeSubscriptions(ChangeSubscriptions),
    ClaimDelivery(ClaimDelivery),
    FinishDelivery(FinishDelivery),
    /// Record a positive PUBREC against the exact claim before sending PUBREL.
    PreparePubrel(FinishDelivery),
    ConsumeDelivery(ConsumeDelivery),
    UpdateSubscriptions(UpdateSubscriptions),
    WideAdmit(WideAdmit),
    WideRetainedQos0(WideRetainedQos0),
    WideWill(WideWill),
    ReplayPage(ReplayPage),
    WithClaims(WithClaims),
    WithIdentifiers(WithIdentifiers),
}

/// A recipe is not well formed, or cannot be decoded.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RecipeError {
    /// The bytes end before the layout does.
    Truncated,
    /// Bytes remain after the layout ends.
    TrailingBytes,
    /// The first four bytes are not the recipe magic.
    BadMagic,
    /// The format number is not one this revision reads.
    UnknownFormat(u16),
    /// The kind tag is not in the closed set.
    UnknownKind(u8),
    /// A field holds a value outside its closed domain.
    InvalidField(&'static str),
    /// More targets than the profile admits.
    TooManyTargets { count: usize, max: usize },
    /// The topic does not fit its two-byte length.
    TopicTooLong(usize),
    /// A delivery does not belong to the recipe's publication.
    ForeignDelivery,
    /// The source exchange does not belong to the source session.
    ForeignExchange,
    /// Storage for the decoded recipe could not be allocated.
    AllocationFailed,
}

pub(crate) fn encode_delivery(
    out: &mut impl Sink,
    operation: OperationId,
    delivery: DeliveryId,
    target: SessionId,
    revision: Revision,
    packet_id: OutboundPacketId,
) {
    out.extend_from_slice(&operation.to_be_bytes());
    out.extend_from_slice(&delivery.publication.to_be_bytes());
    out.extend_from_slice(&delivery.index.to_be_bytes());
    out.extend_from_slice(&target.to_be_bytes());
    out.extend_from_slice(&revision.to_be_bytes());
    out.extend_from_slice(&packet_id.get().to_be_bytes());
}

impl Recipe {
    /// The acknowledged admission, including the explicitly versioned retained
    /// variant. QoS0 deliberately has no exchange-shaped admission.
    #[must_use]
    pub fn admission(&self) -> Option<&AdmitPublication> {
        match self {
            Self::AnnotatedPublication(value) => value.inner.admission(),
            Self::WithClaims(value) => value.inner.admission(),
            Self::WithIdentifiers(value) => value.inner.admission(),
            Self::AdmitPublication(admission) => Some(admission),
            Self::ClaimedPublication(claimed) => Some(&claimed.admission),
            Self::MultiClaimedPublication(claimed) => Some(&claimed.admission),
            Self::RetainedPublication(value) => Some(&value.admission),
            Self::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos12(value),
                ..
            }) => Some(&value.admission),
            _ => None,
        }
    }
    /// A QoS0 retained admission, including its timed envelope.
    #[must_use]
    pub fn retained_qos0(&self) -> Option<&crate::retained::RetainedQos0> {
        match self {
            Self::AnnotatedPublication(value) => value.inner.retained_qos0(),
            Self::WithIdentifiers(value) => value.inner.retained_qos0(),
            Self::RetainedQos0(value) => Some(value),
            Self::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos0(value),
                ..
            }) => Some(value),
            _ => None,
        }
    }
    /// Optional MQTT 5 PUBLISH application properties carried by this recipe.
    #[must_use]
    pub fn properties(&self) -> Option<&Arc<crate::properties::PublishProperties>> {
        match self {
            Self::AnnotatedPublication(value) => Some(&value.properties),
            Self::WithIdentifiers(value) => value.inner.properties(),
            _ => None,
        }
    }
    /// The Subscription Identifiers of its receivers, by their place, if one of
    /// them has any.
    #[must_use]
    pub fn identifiers(&self) -> Option<&ReceiverIds<u32>> {
        match self {
            Self::WithIdentifiers(value) => Some(&value.identifiers),
            _ => None,
        }
    }
    /// How many receivers a publication, or that of a Will, names: None for any
    /// other recipe.
    fn receivers(&self) -> Option<usize> {
        if let Some(wide) = self.wide() {
            return Some(wide.message().targets.len());
        }
        if let Self::WillPublication(value) = self.inner_publication() {
            return Some(value.targets.len());
        }
        let retained = || self.retained_qos0().map(|value| value.targets.len());
        let listed = self.admission().map(|value| value.targets.len());
        listed.or_else(retained)
    }
    /// Whether this is the publication of a Will, whatever its form.
    #[must_use]
    pub fn is_will(&self) -> bool {
        matches!(
            self.inner_publication(),
            Self::WillPublication(_) | Self::WideWill(_)
        )
    }
    /// The publication without its properties (`AnnotatedPublication`), the
    /// claims it comes with (`WithClaims`, `claims`) nor the identifiers of its
    /// receivers (`WithIdentifiers`, `identifiers`).
    #[must_use]
    pub fn inner_publication(&self) -> &Self {
        match self {
            Self::WithIdentifiers(value) => value.inner.inner_publication(),
            Self::AnnotatedPublication(value) => value.inner.inner_publication(),
            Self::WithClaims(value) => value.inner.as_ref(),
            other => other,
        }
    }
    /// The claims that its commit makes, in the order of its targets.
    #[must_use]
    pub fn claims(&self) -> &[InlineClaim] {
        match self {
            Self::AnnotatedPublication(value) => value.inner.claims(),
            Self::WithIdentifiers(value) => value.inner.claims(),
            Self::ClaimedPublication(value) => core::slice::from_ref(&value.claim),
            Self::MultiClaimedPublication(value) => value.claims.as_slice(),
            Self::WithClaims(value) => value.claims.as_slice(),
            _ => &[],
        }
    }
    /// The publication of the kinds 26 to 28 that this recipe is, or wraps.
    #[must_use]
    pub fn wide(&self) -> Option<Wide<'_>> {
        match self.inner_publication() {
            Self::WideAdmit(value) => Some(Wide::Admit(value)),
            Self::WideRetainedQos0(value) => Some(Wide::RetainedQos0(value)),
            Self::WideWill(value) => Some(Wide::Will(value)),
            Self::ExpiringPublication(value) => match &value.admission {
                ExpiringAdmission::WideQos12(value) => Some(Wide::Admit(value)),
                ExpiringAdmission::WideQos0(value) => Some(Wide::RetainedQos0(value)),
                ExpiringAdmission::Qos12(_) | ExpiringAdmission::Qos0(_) => None,
            },
            _ => None,
        }
    }
    /// Whether this is a recipe of the kinds 26 to 28, or a wrapper of one.
    #[must_use]
    pub fn is_wide(&self) -> bool {
        self.wide().is_some()
    }
    /// The expiry of the message this recipe publishes, if it has one.
    #[must_use]
    pub fn expiry(&self) -> Option<crate::message_expiry::MessageExpiry> {
        match self.inner_publication() {
            Self::ExpiringPublication(value) => Some(value.expiry),
            _ => None,
        }
    }
    /// The operation this recipe belongs to.
    #[must_use]
    pub fn operation(&self) -> OperationId {
        match self {
            Self::AnnotatedPublication(value) => value.inner.operation(),
            Self::WithClaims(value) => value.inner.operation(),
            Self::WithIdentifiers(value) => value.inner.operation(),
            Self::WillPublication(value) => value.operation,
            Self::ExpiringPublication(value) => match &value.admission {
                ExpiringAdmission::Qos12(value) => value.admission.operation,
                ExpiringAdmission::Qos0(value) => value.operation,
                ExpiringAdmission::WideQos12(value) => value.operation,
                ExpiringAdmission::WideQos0(value) => value.operation,
            },
            Self::ExpireDelivery(value) => value.finish.operation,
            Self::RetainedPublication(value) => value.admission.operation,
            Self::RetainedQos0(value) => value.operation,
            Self::SessionLifecycle(change) => change.operation,
            Self::AdmitPublication(admit) => admit.operation,
            Self::ClaimedPublication(claimed) => claimed.admission.operation,
            Self::MultiClaimedPublication(claimed) => claimed.admission.operation,
            Self::ReleaseInbound(release) => release.operation,
            Self::ChangeSubscriptions(change) => change.operation,
            Self::ClaimDelivery(claim) => claim.operation,
            Self::FinishDelivery(finish) | Self::PreparePubrel(finish) => finish.operation,
            Self::ConsumeDelivery(consume) => consume.operation,
            Self::UpdateSubscriptions(change) => change.operation,
            Self::WideAdmit(value) => value.operation,
            Self::WideRetainedQos0(value) => value.operation,
            Self::WideWill(value) => value.operation,
            Self::ReplayPage(value) => value.operation,
        }
    }

    /// Checks the internal consistency the canonical layout relies on.
    #[inline]
    pub fn check(&self) -> Result<(), RecipeError> {
        match self {
            Self::ClaimDelivery(_)
            | Self::FinishDelivery(_)
            | Self::PreparePubrel(_)
            | Self::ConsumeDelivery(_) => Ok(()),
            Self::AdmitPublication(admit) => admit.check_retained(),
            Self::ClaimedPublication(claimed) => claimed.check(),
            _ => self.check_other(),
        }
    }

    /// The recipes a steady stream of publications does not use.
    #[cold]
    #[inline(never)]
    fn check_other(&self) -> Result<(), RecipeError> {
        match self {
            Self::AnnotatedPublication(value) => value.check(),
            Self::WillPublication(value) => value.check(),
            Self::ExpiringPublication(value) => value.check(),
            Self::ExpireDelivery(value) => value.check(),
            Self::RetainedPublication(value) => value.check_retained(),
            Self::RetainedQos0(value) => value.check_retained(),
            Self::SessionLifecycle(change) => change.check(),
            Self::UpdateSubscriptions(change) => change.check_retained(),
            Self::ChangeSubscriptions(change) => change.check(),
            Self::ClaimDelivery(_)
            | Self::FinishDelivery(_)
            | Self::PreparePubrel(_)
            | Self::ConsumeDelivery(_) => Ok(()),
            Self::AdmitPublication(admit) => admit.check_retained(),
            Self::ClaimedPublication(claimed) => claimed.check(),
            Self::MultiClaimedPublication(claimed) => claimed.check(),
            Self::ReleaseInbound(release) => release.check(),
            Self::WideAdmit(value) => value.check(),
            Self::WideRetainedQos0(value) => value.check(),
            Self::WideWill(value) => value.check(),
            Self::ReplayPage(value) => value.check(),
            Self::WithClaims(value) => value.check(),
            Self::WithIdentifiers(value) => value.check(),
        }
    }

    /// Appends the canonical representation to `out`.
    ///
    /// Two recipes are the same recipe exactly when these bytes are equal.
    pub fn encode_canonical(&self, out: &mut Vec<u8>) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        match self {
            Self::AnnotatedPublication(value) => value.encode(out)?,
            Self::WillPublication(value) => value.encode(out),
            Self::ExpiringPublication(value) => value.encode(out)?,
            Self::ExpireDelivery(value) => value.encode(out),
            Self::RetainedPublication(value) => value.encode_retained(out)?,
            Self::RetainedQos0(value) => value.encode_retained(out)?,
            Self::SessionLifecycle(change) => change.encode(out),
            Self::ConsumeDelivery(consume) => {
                out.extend_from_slice(&consume.encode_stack().as_slice()[6..]);
            }
            Self::UpdateSubscriptions(change) => change.encode(out),
            Self::ChangeSubscriptions(change) => change.encode(out),
            Self::ClaimDelivery(claim) => {
                out.extend_from_slice(&claim.encode_stack().as_slice()[6..]);
            }
            Self::FinishDelivery(finish) | Self::PreparePubrel(finish) => {
                let buf = finish.encode_stack(matches!(self, Self::PreparePubrel(_)));
                out.extend_from_slice(&buf.as_slice()[6..]);
            }
            Self::AdmitPublication(admit) => admit.encode(out),
            Self::ClaimedPublication(claimed) => claimed.encode(out),
            Self::MultiClaimedPublication(claimed) => claimed.encode(out),
            Self::ReleaseInbound(release) => {
                out.extend_from_slice(&release.encode_stack().as_slice()[6..]);
            }
            Self::WideAdmit(value) => value.encode(out),
            Self::WideRetainedQos0(value) => value.encode(out),
            Self::WideWill(value) => value.encode(out),
            Self::ReplayPage(value) => value.encode(out),
            Self::WithClaims(value) => value.encode(out)?,
            Self::WithIdentifiers(value) => value.encode(out)?,
        }
        Ok(())
    }

    /// The most bytes [`encode_canonical`](Self::encode_canonical) writes for a
    /// recipe of at most `max_targets` targets whose topics and filters take at
    /// most `max_topic_len` bytes: a store sizes the read of its receipts with
    /// it.
    #[must_use]
    pub const fn max_canonical_len(max_targets: usize, max_topic_len: usize) -> usize {
        const fn wider(a: usize, b: usize) -> usize {
            if a > b { a } else { b }
        }
        let publication = max_topic_len
            .saturating_add(crate::properties::MAX_CANONICAL_PROPERTY_BYTES)
            .saturating_add(max_targets.saturating_mul(Self::TARGET + ReceiverIds::MOST));
        let subscriptions = max_topic_len
            .saturating_add(Self::FILTER)
            .saturating_mul(MAX_FILTERS);
        let changes = Self::FIXED.saturating_add(wider(publication, subscriptions));
        wider(changes, Self::MAX_SESSION_LEN)
    }

    /// Identities, revisions, costs, lengths and the headers of the recipes
    /// nested in one another.
    pub(crate) const FIXED: usize = 512;
    /// A target and its claim. The retain mask, a bit for each target, is in
    /// `FIXED`.
    pub(crate) const TARGET: usize = 22 + 4;
    /// The length of a filter, its grant, its options and its identifier.
    const FILTER: usize = 8;

    /// The most bytes of a session lifecycle recipe.
    pub const MAX_SESSION_LEN: usize = Self::FIXED
        + crate::session::MAX_SESSION_CLIENT_BYTES
        + crate::session::MAX_SESSION_OWNER_BYTES
        + crate::will::MAX_WILL_TOPIC_BYTES
        + crate::will::MAX_WILL_PAYLOAD_BYTES
        + crate::will::MAX_WILL_PROPERTY_BYTES;

    /// The most bytes of the publication of a Will.
    #[must_use]
    pub const fn max_will_len(max_targets: usize) -> usize {
        Self::FIXED
            + crate::will::MAX_WILL_TOPIC_BYTES
            + max_targets * (Self::TARGET + ReceiverIds::MOST)
    }

    /// No less than the bytes of the receipt a store keeps of this command,
    /// read from the lengths alone. It is the canonical form, but for a wide
    /// publication: its receivers, which have their deliveries, are not
    /// listed again, and a digest stands for them.
    #[must_use]
    pub fn receipt_most(&self) -> usize {
        Self::FIXED + self.varying()
    }

    /// The part of `receipt_most` that varies.
    fn varying(&self) -> usize {
        use crate::message_expiry::ExpiringAdmission;
        let to = |topic: &SharedBytes, targets: usize| topic.len() + targets * Self::TARGET;
        let filters = |change: &UpdateSubscriptions| {
            let changes = change.changes.as_slice().iter();
            changes.map(|c| c.topic.len() + Self::FILTER).sum()
        };
        match self {
            Self::ClaimDelivery(_)
            | Self::FinishDelivery(_)
            | Self::PreparePubrel(_)
            | Self::ConsumeDelivery(_)
            | Self::ReleaseInbound(_)
            | Self::ReplayPage(_)
            | Self::ExpireDelivery(_) => 0,
            Self::AdmitPublication(v) => to(&v.topic, v.targets.len()),
            Self::ClaimedPublication(v) => to(&v.admission.topic, v.admission.targets.len()),
            Self::MultiClaimedPublication(v) => to(&v.admission.topic, v.admission.targets.len()),
            Self::RetainedPublication(v) => to(&v.admission.topic, v.admission.targets.len()),
            Self::RetainedQos0(v) => to(&v.topic, v.targets.len()),
            Self::WideAdmit(v) => v.message.topic.len(),
            Self::WideRetainedQos0(v) => v.message.topic.len(),
            Self::WideWill(v) => v.message.topic.len(),
            Self::ExpiringPublication(v) => match &v.admission {
                ExpiringAdmission::Qos12(v) => to(&v.admission.topic, v.admission.targets.len()),
                ExpiringAdmission::Qos0(v) => to(&v.topic, v.targets.len()),
                ExpiringAdmission::WideQos12(v) => v.message.topic.len(),
                ExpiringAdmission::WideQos0(v) => v.message.topic.len(),
            },
            Self::AnnotatedPublication(v) => v.properties.canonical_len() + v.inner.varying(),
            Self::WithClaims(v) => v.inner.varying(),
            // The digest of the receivers covers their identifiers.
            Self::WithIdentifiers(v) if v.inner.is_wide() => v.inner.varying(),
            Self::WithIdentifiers(v) => v.identifiers.encoded_len() + v.inner.varying(),
            Self::WillPublication(v) => to(&v.topic, v.targets.len()),
            Self::ChangeSubscriptions(v) => {
                let changes = v.changes.as_slice().iter();
                changes.map(|c| c.topic.len() + Self::FILTER).sum()
            }
            Self::UpdateSubscriptions(v) => filters(v),
            Self::SessionLifecycle(v) => v.action.varying(),
        }
    }

    /// Decodes a canonical representation, refusing anything that is not the
    /// unique encoding of a well-formed recipe with at most `max_targets`
    /// targets and a topic of at most `max_topic_len` bytes.
    ///
    /// It knows the kinds 1 to 25. The wide and the paged recipes are unknown
    /// to it, within a wrapper too: a reader whose stored format has them says
    /// so with [`Recipe::decode_up_to`].
    pub fn decode_canonical(
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        Self::decode_up_to(
            KIND_MULTI_CLAIMED_PUBLICATION,
            bytes,
            max_targets,
            max_topic_len,
        )
    }

    /// Validates the 7-byte canonical recipe header (`[MAGIC:4][format:2][kind:1]`)
    /// against `last_kind`, returning `(kind, body)`.
    pub fn check_header(last_kind: u8, bytes: &[u8]) -> Result<(u8, &[u8]), RecipeError> {
        if bytes.len() < 4 {
            return Err(RecipeError::Truncated);
        }
        if bytes[0] != MAGIC[0]
            || bytes[1] != MAGIC[1]
            || bytes[2] != MAGIC[2]
            || bytes[3] != MAGIC[3]
        {
            return Err(RecipeError::BadMagic);
        }
        if bytes.len() < 6 {
            return Err(RecipeError::Truncated);
        }
        let format = u16::from_be_bytes([bytes[4], bytes[5]]);
        if format != RECIPE_FORMAT {
            return Err(RecipeError::UnknownFormat(format));
        }
        if bytes.len() < 7 {
            return Err(RecipeError::Truncated);
        }
        let kind = bytes[6];
        if kind > last_kind {
            return Err(RecipeError::UnknownKind(kind));
        }
        Ok((kind, &bytes[7..]))
    }

    /// [`Recipe::decode_canonical`] for a reader that knows the kinds 1 to
    /// `last_kind`.
    pub fn decode_up_to(
        last_kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let (kind, body) = Self::check_header(last_kind, bytes)?;
        match kind {
            KIND_WITH_IDENTIFIERS => {
                WithIdentifiers::decode_canonical_body(last_kind, body, max_targets, max_topic_len)
                    .map(Self::WithIdentifiers)
            }
            KIND_WITH_CLAIMS => {
                WithClaims::decode_canonical_body(last_kind, body, max_targets, max_topic_len)
                    .map(Self::WithClaims)
            }
            KIND_ANNOTATED_PUBLICATION => AnnotatedPublication::decode_canonical_body(
                last_kind,
                body,
                max_targets,
                max_topic_len,
            )
            .map(Self::AnnotatedPublication),
            tag @ (17 | 18 | 22) => crate::will::WillPublication::decode_canonical_body(
                tag,
                body,
                max_targets,
                max_topic_len,
            )
            .map(Self::WillPublication),
            13 => ExpiringPublication::decode_canonical_body(
                last_kind,
                body,
                max_targets,
                max_topic_len,
            )
            .map(Self::ExpiringPublication),
            16 => ExpireDelivery::decode_canonical_body(body).map(Self::ExpireDelivery),
            kind @ (10 | 20) => crate::retained::RetainedPublication::decode_canonical_body(
                kind,
                body,
                max_targets,
                max_topic_len,
            )
            .map(Self::RetainedPublication),
            kind @ (11 | 21) => crate::retained::RetainedQos0::decode_canonical_body(
                kind,
                body,
                max_targets,
                max_topic_len,
            )
            .map(Self::RetainedQos0),
            8 => crate::session::SessionLifecycle::decode_canonical_body(body)
                .map(Self::SessionLifecycle),
            KIND_CONSUME_DELIVERY => {
                ConsumeDelivery::decode_canonical_body(body).map(Self::ConsumeDelivery)
            }
            kind @ (KIND_UPDATE_SUBSCRIPTIONS
            | KIND_SUBSCRIPTION_OPTIONS
            | KIND_IDENTIFIED_SUBSCRIPTIONS) => {
                UpdateSubscriptions::decode_canonical_body(kind, body, max_topic_len)
                    .map(Self::UpdateSubscriptions)
            }
            KIND_CHANGE_SUBSCRIPTIONS => {
                ChangeSubscriptions::decode_canonical_body(body, max_topic_len)
                    .map(Self::ChangeSubscriptions)
            }
            KIND_CLAIM_DELIVERY => {
                ClaimDelivery::decode_canonical_body(body).map(Self::ClaimDelivery)
            }
            KIND_FINISH_DELIVERY => {
                FinishDelivery::decode_canonical_body(body).map(Self::FinishDelivery)
            }
            19 => FinishDelivery::decode_canonical_body(body).map(Self::PreparePubrel),
            KIND_ADMIT_PUBLICATION => {
                AdmitPublication::decode_canonical_body(body, max_targets, max_topic_len)
                    .map(Self::AdmitPublication)
            }
            KIND_CLAIMED_PUBLICATION => {
                ClaimedPublication::decode_canonical_body(body, max_targets, max_topic_len)
                    .map(Self::ClaimedPublication)
            }
            KIND_MULTI_CLAIMED_PUBLICATION => {
                MultiClaimedPublication::decode_canonical_body(body, max_targets, max_topic_len)
                    .map(Self::MultiClaimedPublication)
            }
            KIND_RELEASE_INBOUND => {
                ReleaseInbound::decode_canonical_body(body).map(Self::ReleaseInbound)
            }
            KIND_WIDE_ADMIT => WideAdmit::decode_canonical_body(body, max_targets, max_topic_len)
                .map(Self::WideAdmit),
            KIND_WIDE_RETAINED_QOS0 => {
                WideRetainedQos0::decode_canonical_body(body, max_targets, max_topic_len)
                    .map(Self::WideRetainedQos0)
            }
            KIND_WIDE_WILL => WideWill::decode_canonical_body(body, max_targets, max_topic_len)
                .map(Self::WideWill),
            KIND_REPLAY_PAGE => ReplayPage::decode_canonical_body(body).map(Self::ReplayPage),
            kind => Err(RecipeError::UnknownKind(kind)),
        }
    }
}

/// Reads a whole body with `decode`, then has it checked.
pub(crate) fn decode_whole<'a, T>(
    bytes: &'a [u8],
    decode: impl FnOnce(&mut Reader<'a>) -> Result<T, RecipeError>,
    check: impl FnOnce(&T) -> Result<(), RecipeError>,
) -> Result<T, RecipeError> {
    let mut reader = Reader { bytes };
    let value = decode(&mut reader)?;
    reader.end()?;
    check(&value)?;
    Ok(value)
}

/// What is left to read of a recipe.
pub struct Reader<'a> {
    pub bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn delivery_target(
        &mut self,
    ) -> Result<(OperationId, DeliveryId, SessionId, Revision), RecipeError> {
        let operation = self.operation()?;
        let publication =
            PublicationId::from_be_slice(self.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let delivery = DeliveryId {
            publication,
            index: self.u32()?,
        };
        let target = SessionId::new(self.u64()?);
        let revision = Revision::new(self.u64()?);
        Ok((operation, delivery, target, revision))
    }

    pub(crate) fn delivery(
        &mut self,
    ) -> Result<
        (
            OperationId,
            DeliveryId,
            SessionId,
            Revision,
            OutboundPacketId,
        ),
        RecipeError,
    > {
        let (operation, delivery, target, revision) = self.delivery_target()?;
        let packet = OutboundPacketId::new(self.u16()?)
            .ok_or(RecipeError::InvalidField("outbound_packet_id"))?;
        Ok((operation, delivery, target, revision, packet))
    }
    /// The claims of a publication to `targets` targets at most.
    pub fn claims(&mut self, targets: usize) -> Result<BoundedVec<InlineClaim>, RecipeError> {
        let count = usize::from(self.u16()?);
        if count > targets {
            return Err(RecipeError::InvalidField("inline_claim_count"));
        }
        self.require_items(count, 4)?;
        let mut claims =
            BoundedVec::with_capacity(count).map_err(|_| RecipeError::AllocationFailed)?;
        self.each(count, InlineClaim::decode, |claim| {
            claims.try_push(claim).is_ok()
        })?;
        Ok(claims)
    }
    /// The text that follows its length, `most` bytes at most.
    pub fn text(&mut self, most: usize) -> Result<SharedBytes, RecipeError> {
        let len = usize::from(self.u16()?);
        if len > most {
            return Err(RecipeError::TopicTooLong(len));
        }
        SharedBytes::copy_from(self.take(len)?, most).map_err(|_| RecipeError::TopicTooLong(len))
    }

    /// The payload of a publication, and what it costs.
    pub fn payload(&mut self) -> Result<(PayloadRef, Costs), RecipeError> {
        let payload = PayloadRef {
            id: PayloadId::from_be_slice(self.take(32)?).map_err(|_| RecipeError::Truncated)?,
            length: PayloadBytes::new(self.u64()?),
        };
        let costs = Costs {
            payload_bytes: PayloadBytes::new(self.u64()?),
            references: References::new(self.u64()?),
            exchange_slots: ExchangeSlots::new(self.u64()?),
            receipt_slots: ReceiptSlots::new(self.u64()?),
        };
        Ok((payload, costs))
    }

    /// A target of `publication`. `cause` names what is refused for its cause.
    pub fn target(
        &mut self,
        publication: PublicationId,
        cause: &'static str,
    ) -> Result<Target, RecipeError> {
        Ok(Target {
            session: SessionId::new(self.u64()?),
            session_revision: Revision::new(self.u64()?),
            delivery: DeliveryId {
                publication,
                index: self.u32()?,
            },
            effective_qos: self.qos()?,
            cause: match self.u8()? {
                1 => DeliveryCause::LiveExact,
                _ => return Err(RecipeError::InvalidField(cause)),
            },
        })
    }

    /// The targets of an admission of `publication`, `most` at most.
    pub fn targets(
        &mut self,
        publication: PublicationId,
        most: usize,
    ) -> Result<TargetVec, RecipeError> {
        let count = self.target_count(most)?;
        let mut targets =
            TargetVec::with_capacity(count).map_err(|_| RecipeError::AllocationFailed)?;
        self.each(
            count,
            |r| r.target(publication, "cause"),
            |target| targets.try_push(target).is_ok(),
        )?;
        Ok(targets)
    }

    /// How many filters follow, one at least, and no more than there are bytes
    /// for if each has `least` of them.
    pub fn filter_count(&mut self, least: usize) -> Result<usize, RecipeError> {
        let count = usize::from(self.u8()?);
        if count == 0 || count > MAX_FILTERS {
            return Err(RecipeError::InvalidField("subscription_count"));
        }
        self.require_items(count, least)?;
        Ok(count)
    }

    /// How many targets follow, `most` at most, and no more than there are bytes for.
    pub fn target_count(&mut self, most: usize) -> Result<usize, RecipeError> {
        let count = usize::from(self.u16()?);
        if count > most {
            return Err(RecipeError::TooManyTargets { count, max: most });
        }
        self.require_items(count, 22)?;
        Ok(count)
    }

    /// Gives each of the `count` items that `read` reads to `keep`, which says
    /// that it had room for it.
    pub fn each<T>(
        &mut self,
        count: usize,
        mut read: impl FnMut(&mut Self) -> Result<T, RecipeError>,
        mut keep: impl FnMut(T) -> bool,
    ) -> Result<(), RecipeError> {
        for _ in 0..count {
            if !keep(read(self)?) {
                return Err(RecipeError::AllocationFailed);
            }
        }
        Ok(())
    }

    /// Refuses to allocate for `count` items of at least `item_bytes` each
    /// when fewer bytes remain in the input.
    pub(crate) fn require_items(&self, count: usize, item_bytes: usize) -> Result<(), RecipeError> {
        let needed = count
            .checked_mul(item_bytes)
            .ok_or(RecipeError::Truncated)?;
        if self.bytes.len() < needed {
            return Err(RecipeError::Truncated);
        }
        Ok(())
    }

    /// The bytes of a recipe within another one, of one of the kinds `allowed`.
    /// `field` names what is refused.
    pub(crate) fn nested(
        &mut self,
        allowed: &[u8],
        field: &'static str,
    ) -> Result<&'a [u8], RecipeError> {
        let len = usize::try_from(self.u32()?).map_err(|_| RecipeError::InvalidField(field))?;
        let nested = self.take(len)?;
        if nested.len() < 7 || !allowed.contains(&nested[6]) {
            return Err(RecipeError::InvalidField(field));
        }
        Ok(nested)
    }

    /// Refuses bytes that no field has taken.
    pub(crate) fn end(&self) -> Result<(), RecipeError> {
        if !self.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(())
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], RecipeError> {
        if self.bytes.len() < len {
            return Err(RecipeError::Truncated);
        }
        let (head, tail) = self.bytes.split_at(len);
        self.bytes = tail;
        Ok(head)
    }

    pub(crate) fn u8(&mut self) -> Result<u8, RecipeError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u16(&mut self) -> Result<u16, RecipeError> {
        let mut array = [0u8; 2];
        array.copy_from_slice(self.take(2)?);
        Ok(u16::from_be_bytes(array))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, RecipeError> {
        let mut array = [0u8; 4];
        array.copy_from_slice(self.take(4)?);
        Ok(u32::from_be_bytes(array))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, RecipeError> {
        let mut array = [0u8; 8];
        array.copy_from_slice(self.take(8)?);
        Ok(u64::from_be_bytes(array))
    }

    pub(crate) fn operation(&mut self) -> Result<OperationId, RecipeError> {
        OperationId::from_be_slice(self.take(32)?).map_err(|_| RecipeError::Truncated)
    }

    pub(crate) fn packet_id(&mut self) -> Result<InboundPacketId, RecipeError> {
        InboundPacketId::new(self.u16()?).ok_or(RecipeError::InvalidField("packet_id"))
    }

    pub(crate) fn qos(&mut self) -> Result<Qos, RecipeError> {
        Qos::from_wire(self.u8()?).ok_or(RecipeError::InvalidField("qos"))
    }

    pub(crate) fn boolean(&mut self, field: &'static str) -> Result<bool, RecipeError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(RecipeError::InvalidField(field)),
        }
    }
}

/// A recipe that can no longer change.
///
/// The `Arc` is private and no method hands out a mutable reference, so
/// neither interior mutation nor copy-on-write is reachable: immutability is
/// the contract of this wrapper (DEM-009). The owner keeps one clone until
/// the operation is resolved. Validation runs eagerly in [`Self::freeze`],
/// while canonical wire encoding is computed only when a durable medium or
/// snapshot actually needs the serialized bytes.
#[derive(Clone, Debug)]
pub struct FrozenRecipe(Arc<Recipe>);

impl PartialEq for FrozenRecipe {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || *self.0 == *other.0
    }
}

impl Eq for FrozenRecipe {}

/// Where a recipe is written: its vector, or the stack before one copy.
pub trait Sink {
    fn push(&mut self, byte: u8);
    fn extend_from_slice(&mut self, bytes: &[u8]);
    /// How many bytes it has.
    fn position(&self) -> usize;
    /// Writes `bytes` over as many that it has, the first of them at `at`.
    fn put_at(&mut self, at: usize, bytes: &[u8]);
}

impl Sink for Vec<u8> {
    #[inline]
    fn push(&mut self, byte: u8) {
        Self::push(self, byte);
    }

    #[inline]
    fn extend_from_slice(&mut self, bytes: &[u8]) {
        Self::extend_from_slice(self, bytes);
    }

    #[inline]
    fn position(&self) -> usize {
        self.len()
    }

    #[inline]
    fn put_at(&mut self, at: usize, bytes: &[u8]) {
        self[at..at + bytes.len()].copy_from_slice(bytes);
    }
}

impl<const N: usize> Sink for StackBuf<N> {
    #[inline]
    fn push(&mut self, byte: u8) {
        self.push(byte);
    }

    #[inline]
    fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.extend(bytes);
    }

    #[inline]
    fn position(&self) -> usize {
        self.len
    }

    #[inline]
    fn put_at(&mut self, at: usize, bytes: &[u8]) {
        self.buf[at..at + bytes.len()].copy_from_slice(bytes);
    }
}

/// Writes a text, of at most 65,535 bytes, after its length.
pub fn encode_text(text: &SharedBytes, out: &mut impl Sink) {
    out.extend_from_slice(&(text.len() as u16).to_be_bytes());
    out.extend_from_slice(text.as_slice());
}

/// Writes the payload of a publication, and what it costs.
pub fn encode_payload(payload: &PayloadRef, costs: &Costs, out: &mut impl Sink) {
    out.extend_from_slice(&payload.id.to_be_bytes());
    out.extend_from_slice(&payload.length.get().to_be_bytes());
    out.extend_from_slice(&costs.payload_bytes.get().to_be_bytes());
    out.extend_from_slice(&costs.references.get().to_be_bytes());
    out.extend_from_slice(&costs.exchange_slots.get().to_be_bytes());
    out.extend_from_slice(&costs.receipt_slots.get().to_be_bytes());
}

/// Writes the targets of an admission, of which there are at most 65,535.
pub fn encode_targets(targets: &[Target], out: &mut impl Sink) {
    out.extend_from_slice(&(targets.len() as u16).to_be_bytes());
    for target in targets {
        target.encode(out);
    }
}

/// What every recipe begins with, before its kind.
pub(crate) fn encode_header(out: &mut impl Sink) {
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&RECIPE_FORMAT.to_be_bytes());
}

struct StackBuf<const N: usize> {
    buf: [u8; N],
    len: usize,
}

impl<const N: usize> StackBuf<N> {
    fn new() -> Self {
        Self {
            buf: [0u8; N],
            len: 0,
        }
    }

    fn push(&mut self, byte: u8) {
        self.buf[self.len] = byte;
        self.len += 1;
    }

    fn extend(&mut self, slice: &[u8]) {
        let end = self.len + slice.len();
        self.buf[self.len..end].copy_from_slice(slice);
        self.len = end;
    }

    fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

fn encode_delivery_stack<const N: usize>(
    out: &mut StackBuf<N>,
    operation: OperationId,
    delivery: DeliveryId,
    target: SessionId,
    revision: Revision,
    packet_id: OutboundPacketId,
) {
    out.extend(&operation.to_be_bytes());
    out.extend(&delivery.publication.to_be_bytes());
    out.extend(&delivery.index.to_be_bytes());
    out.extend(&target.to_be_bytes());
    out.extend(&revision.to_be_bytes());
    out.extend(&packet_id.get().to_be_bytes());
}

impl ReleaseInbound {
    fn check(&self) -> Result<(), RecipeError> {
        if self.exchange.session != self.source_session {
            return Err(RecipeError::ForeignExchange);
        }
        Ok(())
    }

    /// Decodes a canonical kind-2 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        let mut reader = Reader { bytes };
        let operation = reader.operation()?;
        let source_session = SessionId::new(reader.u64()?);
        let packet_id = reader.packet_id()?;
        let exchange = ExchangeId {
            session: source_session,
            generation: ExchangeGeneration::new(reader.u64()?),
        };
        if !reader.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(Self {
            operation,
            source_session,
            packet_id,
            exchange,
        })
    }

    fn encode_stack(&self) -> StackBuf<64> {
        let mut buf = StackBuf::<64>::new();
        buf.extend(MAGIC);
        buf.extend(&RECIPE_FORMAT.to_be_bytes());
        buf.push(KIND_RELEASE_INBOUND);
        buf.extend(&self.operation.to_be_bytes());
        buf.extend(&self.source_session.to_be_bytes());
        buf.extend(&self.packet_id.get().to_be_bytes());
        buf.extend(&self.exchange.generation.to_be_bytes());
        buf
    }

    /// Appends the canonical kind-2 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        out.extend_from_slice(self.encode_stack().as_slice());
        Ok(())
    }
}

impl ClaimDelivery {
    /// Decodes a canonical kind-4 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        let mut reader = Reader { bytes };
        let (operation, delivery, target, target_revision, packet_id) = reader.delivery()?;
        if !reader.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(Self {
            operation,
            delivery,
            target,
            target_revision,
            packet_id,
        })
    }

    fn encode_stack(&self) -> StackBuf<96> {
        let mut buf = StackBuf::<96>::new();
        buf.extend(MAGIC);
        buf.extend(&RECIPE_FORMAT.to_be_bytes());
        buf.push(KIND_CLAIM_DELIVERY);
        encode_delivery_stack(
            &mut buf,
            self.operation,
            self.delivery,
            self.target,
            self.target_revision,
            self.packet_id,
        );
        buf
    }

    /// Appends the canonical kind-4 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) {
        out.extend_from_slice(self.encode_stack().as_slice());
    }
}

impl FinishDelivery {
    /// Decodes a canonical kind-5 or kind-19 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        let mut reader = Reader { bytes };
        let (operation, delivery, target, target_revision, packet_id) = reader.delivery()?;
        let claim = reader.operation()?;
        if !reader.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(Self {
            operation,
            delivery,
            target,
            target_revision,
            packet_id,
            claim,
        })
    }

    fn encode_stack(&self, prepare_pubrel: bool) -> StackBuf<128> {
        let mut buf = StackBuf::<128>::new();
        buf.extend(MAGIC);
        buf.extend(&RECIPE_FORMAT.to_be_bytes());
        buf.push(if prepare_pubrel {
            19
        } else {
            KIND_FINISH_DELIVERY
        });
        encode_delivery_stack(
            &mut buf,
            self.operation,
            self.delivery,
            self.target,
            self.target_revision,
            self.packet_id,
        );
        buf.extend(&self.claim.to_be_bytes());
        buf
    }

    /// Appends the canonical kind-5 (`prepare_pubrel == false`) or kind-19
    /// (`prepare_pubrel == true`) recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, prepare_pubrel: bool, out: &mut impl Sink) {
        out.extend_from_slice(self.encode_stack(prepare_pubrel).as_slice());
    }
}

impl ConsumeDelivery {
    /// Decodes a canonical kind-6 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        let mut reader = Reader { bytes };
        let (operation, delivery, target, target_revision) = reader.delivery_target()?;
        if !reader.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(Self {
            operation,
            delivery,
            target,
            target_revision,
        })
    }

    fn encode_stack(&self) -> StackBuf<96> {
        let mut buf = StackBuf::<96>::new();
        buf.extend(MAGIC);
        buf.extend(&RECIPE_FORMAT.to_be_bytes());
        buf.push(KIND_CONSUME_DELIVERY);
        buf.extend(&self.operation.to_be_bytes());
        buf.extend(&self.delivery.publication.to_be_bytes());
        buf.extend(&self.delivery.index.to_be_bytes());
        buf.extend(&self.target.to_be_bytes());
        buf.extend(&self.target_revision.to_be_bytes());
        buf
    }

    /// Appends the canonical kind-6 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) {
        out.extend_from_slice(self.encode_stack().as_slice());
    }
}

impl FrozenRecipe {
    /// Freezes a well-formed recipe after validating its canonical invariants.
    #[inline]
    pub fn freeze(recipe: Recipe) -> Result<Self, RecipeError> {
        // Moved once, into its allocation, then checked there.
        let recipe = Arc::new(recipe);
        recipe.check()?;
        Ok(Self(recipe))
    }

    /// The frozen recipe.
    #[must_use]
    pub fn get(&self) -> &Recipe {
        &self.0
    }

    /// Appends the exact canonical bytes of this already-checked recipe to `out`.
    pub fn encode_canonical_into(&self, out: &mut Vec<u8>) {
        encode_checked_into(&self.0, out);
    }

    /// Encodes the exact canonical bytes of this frozen recipe into a fresh `Vec<u8>`.
    #[must_use]
    pub fn to_canonical_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.canonical_len());
        encode_checked_into(&self.0, &mut out);
        out
    }

    /// Encodes the exact canonical bytes of this frozen recipe into an `Arc<[u8]>`.
    #[must_use]
    pub fn canonical_arc(&self) -> Arc<[u8]> {
        encode_checked_arc(&self.0)
    }

    /// Exact canonical byte length without allocating or serializing hot variants.
    #[must_use]
    pub fn canonical_len(&self) -> usize {
        const ADMIT_FIXED: usize = 215;
        const TARGET_BYTES: usize = 22;
        match self.0.as_ref() {
            Recipe::FinishDelivery(_) | Recipe::PreparePubrel(_) => 125,
            Recipe::ClaimDelivery(_) => 93,
            Recipe::ConsumeDelivery(_) => 91,
            Recipe::ReleaseInbound(_) => 57,
            Recipe::AdmitPublication(admit) => ADMIT_FIXED
                .saturating_add(admit.topic.len())
                .saturating_add(admit.targets.len().saturating_mul(TARGET_BYTES)),
            Recipe::ClaimedPublication(claimed) => (ADMIT_FIXED + 4)
                .saturating_add(claimed.admission.topic.len())
                .saturating_add(claimed.admission.targets.len().saturating_mul(TARGET_BYTES)),
            Recipe::MultiClaimedPublication(claimed) => (ADMIT_FIXED + 2)
                .saturating_add(claimed.admission.topic.len())
                .saturating_add(claimed.admission.targets.len().saturating_mul(TARGET_BYTES))
                .saturating_add(claimed.claims.len().saturating_mul(4)),
            _ => {
                let mut out = Vec::with_capacity(128);
                encode_checked_into(&self.0, &mut out);
                out.len()
            }
        }
    }

    /// The operation this recipe belongs to.
    #[must_use]
    pub fn operation(&self) -> OperationId {
        self.0.operation()
    }
}

fn encode_checked_into(recipe: &Recipe, out: &mut Vec<u8>) {
    const STACK_CAP: usize = 768;
    const ADMIT_FIXED: usize = 215;
    const TARGET_BYTES: usize = 22;

    match recipe {
        Recipe::FinishDelivery(finish) | Recipe::PreparePubrel(finish) => {
            finish.encode_canonical(matches!(recipe, Recipe::PreparePubrel(_)), out);
            return;
        }
        Recipe::ClaimDelivery(claim) => {
            claim.encode_canonical(out);
            return;
        }
        Recipe::ConsumeDelivery(consume) => {
            consume.encode_canonical(out);
            return;
        }
        Recipe::ReleaseInbound(release) => {
            out.extend_from_slice(release.encode_stack().as_slice());
            return;
        }
        Recipe::AdmitPublication(admit) => {
            let needed = ADMIT_FIXED
                .saturating_add(admit.topic.len())
                .saturating_add(admit.targets.len().saturating_mul(TARGET_BYTES));
            if needed <= STACK_CAP {
                let mut buf = StackBuf::<STACK_CAP>::new();
                encode_header(&mut buf);
                admit.encode(&mut buf);
                out.extend_from_slice(buf.as_slice());
                return;
            }
        }
        Recipe::ClaimedPublication(claimed) => {
            let needed = ADMIT_FIXED
                .saturating_add(4)
                .saturating_add(claimed.admission.topic.len())
                .saturating_add(claimed.admission.targets.len().saturating_mul(TARGET_BYTES));
            if needed <= STACK_CAP {
                let mut buf = StackBuf::<STACK_CAP>::new();
                encode_header(&mut buf);
                claimed.encode(&mut buf);
                out.extend_from_slice(buf.as_slice());
                return;
            }
        }
        Recipe::MultiClaimedPublication(claimed) => {
            let needed = ADMIT_FIXED
                .saturating_add(2)
                .saturating_add(claimed.admission.topic.len())
                .saturating_add(claimed.admission.targets.len().saturating_mul(TARGET_BYTES))
                .saturating_add(claimed.claims.len().saturating_mul(4));
            if needed <= STACK_CAP {
                let mut buf = StackBuf::<STACK_CAP>::new();
                encode_header(&mut buf);
                claimed.encode(&mut buf);
                out.extend_from_slice(buf.as_slice());
                return;
            }
        }
        _ => {}
    }
    let _ = recipe.encode_canonical(out);
}

fn encode_checked_arc(recipe: &Recipe) -> Arc<[u8]> {
    const STACK_CAP: usize = 768;
    const ADMIT_FIXED: usize = 215;
    const TARGET_BYTES: usize = 22;

    match recipe {
        Recipe::FinishDelivery(finish) | Recipe::PreparePubrel(finish) => {
            let buf = finish.encode_stack(matches!(recipe, Recipe::PreparePubrel(_)));
            return Arc::from(buf.as_slice());
        }
        Recipe::ClaimDelivery(claim) => {
            return Arc::from(claim.encode_stack().as_slice());
        }
        Recipe::ConsumeDelivery(consume) => {
            return Arc::from(consume.encode_stack().as_slice());
        }
        Recipe::ReleaseInbound(release) => {
            return Arc::from(release.encode_stack().as_slice());
        }
        Recipe::AdmitPublication(admit) => {
            let needed = ADMIT_FIXED
                .saturating_add(admit.topic.len())
                .saturating_add(admit.targets.len().saturating_mul(TARGET_BYTES));
            if needed <= STACK_CAP {
                let mut out = StackBuf::<STACK_CAP>::new();
                encode_header(&mut out);
                admit.encode(&mut out);
                return Arc::from(out.as_slice());
            }
        }
        Recipe::ClaimedPublication(claimed) => {
            let needed = ADMIT_FIXED
                .saturating_add(4)
                .saturating_add(claimed.admission.topic.len())
                .saturating_add(claimed.admission.targets.len().saturating_mul(TARGET_BYTES));
            if needed <= STACK_CAP {
                let mut out = StackBuf::<STACK_CAP>::new();
                encode_header(&mut out);
                claimed.encode(&mut out);
                return Arc::from(out.as_slice());
            }
        }
        Recipe::MultiClaimedPublication(claimed) => {
            let needed = ADMIT_FIXED
                .saturating_add(2)
                .saturating_add(claimed.admission.topic.len())
                .saturating_add(claimed.admission.targets.len().saturating_mul(TARGET_BYTES))
                .saturating_add(claimed.claims.len().saturating_mul(4));
            if needed <= STACK_CAP {
                let mut out = StackBuf::<STACK_CAP>::new();
                encode_header(&mut out);
                claimed.encode(&mut out);
                return Arc::from(out.as_slice());
            }
        }
        _ => {}
    }
    let mut canonical = Vec::with_capacity(256);
    let _ = recipe.encode_canonical(&mut canonical);
    Arc::from(canonical)
}

/// A frozen command proposed to the store. The payload bytes travel with an
/// admission; the recipe refers to them by durable identity and length.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Command {
    pub recipe: FrozenRecipe,
    pub payload: Option<SharedBytes>,
    /// What the message says, for the exchange of an admission at QoS 2. The
    /// core has made it, and the store keeps it as it is; `None` leaves it to
    /// the store, which makes the same one from the recipe and the payload.
    pub digest: Option<MessageDigest>,
}

pub use crate::opening::{
    EpochLedger, EpochPhase, LedgerIncoherent, LedgerOpening, OpenEpoch, OpeningAttempt,
    OpeningRejection, OpeningTicket, StartupNonce,
};

impl AdmitPublication {
    pub(crate) fn check_retained(&self) -> Result<(), RecipeError> {
        if self
            .targets
            .as_slice()
            .iter()
            .any(|target| target.cause != DeliveryCause::LiveExact)
        {
            return Err(RecipeError::InvalidField("admission_cause"));
        }
        if self.source.exchange.session != self.source.session {
            return Err(RecipeError::ForeignExchange);
        }
        if self.topic.len() > usize::from(u16::MAX) {
            return Err(RecipeError::TopicTooLong(self.topic.len()));
        }
        // Checked when it is frozen and when it is read back (a journal, a
        // stored operation), and not again for each PUBLISH that it makes.
        if !crate::topic::valid_name(self.topic.as_slice()) {
            return Err(RecipeError::InvalidField("topic_name"));
        }
        if self.targets.len() > usize::from(u16::MAX) {
            return Err(RecipeError::TooManyTargets {
                count: self.targets.len(),
                max: usize::from(u16::MAX),
            });
        }
        if self
            .targets
            .as_slice()
            .iter()
            .any(|target| target.delivery.publication != self.publication)
        {
            return Err(RecipeError::ForeignDelivery);
        }
        Ok(())
    }
}
impl AdmitPublication {
    fn encode_body(&self, out: &mut impl Sink) {
        let head = AdmitHead {
            operation: self.operation,
            request: self.request,
            publication: self.publication,
            source: self.source,
            route_revision: self.route_revision,
            qos: self.qos,
            retain: self.retain,
        };
        head.encode(out);
        // Both lengths were bounded by `check` above.
        encode_text(&self.topic, out);
        encode_payload(&self.payload, &self.costs, out);
        encode_targets(self.targets.as_slice(), out);
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(KIND_ADMIT_PUBLICATION);
        self.encode_body(out);
    }

    /// Appends the canonical kind-1 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check_retained()?;
        self.encode_retained(out)
    }

    /// Decodes a canonical kind-1 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(
        bytes: &[u8],
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        decode_whole(
            bytes,
            |reader| Self::decode_body(reader, max_targets, max_topic_len),
            Self::check_retained,
        )
    }

    pub(crate) fn encode_retained(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    fn decode_body(
        reader: &mut Reader<'_>,
        max_targets: usize,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let head = AdmitHead::decode(reader)?;
        let topic = reader.text(max_topic_len)?;
        let (payload, costs) = reader.payload()?;
        let targets = reader.targets(head.publication, max_targets)?;
        Ok(Self {
            operation: head.operation,
            request: head.request,
            publication: head.publication,
            source: head.source,
            route_revision: head.route_revision,
            qos: head.qos,
            retain: head.retain,
            topic,
            payload,
            costs,
            targets,
        })
    }
}
impl UpdateSubscriptions {
    pub(crate) fn check_retained(&self) -> Result<(), RecipeError> {
        if self.changes.is_empty() || self.changes.len() > MAX_FILTERS {
            return Err(RecipeError::InvalidField("subscription_count"));
        }
        for entry in self.changes.as_slice() {
            if !crate::topic::valid_filter(entry.topic.as_slice()) {
                return Err(RecipeError::InvalidField("topic_filter"));
            }
            if entry.granted.is_none()
                && entry.options != crate::pubsub::SubscriptionOptions::DEFAULT
            {
                return Err(RecipeError::InvalidField("unsubscribe_options"));
            }
            if entry.granted.is_none() && entry.identifier.is_some() {
                return Err(RecipeError::InvalidField("unsubscribe_identifier"));
            }
        }
        Ok(())
    }
}
impl UpdateSubscriptions {
    /// The one kind that says `changes`: 32 for an identifier, 9 for options, 7
    /// without any.
    #[must_use]
    pub fn kind_of(changes: &[GrantedSubscriptionChange]) -> u8 {
        if changes.iter().any(|c| c.identifier.is_some()) {
            KIND_IDENTIFIED_SUBSCRIPTIONS
        } else if changes
            .iter()
            .any(|c| c.options != crate::pubsub::SubscriptionOptions::DEFAULT)
        {
            KIND_SUBSCRIPTION_OPTIONS
        } else {
            KIND_UPDATE_SUBSCRIPTIONS
        }
    }

    /// Refuses `changes`, read from a recipe of `kind`, if another kind says them.
    pub fn check_kind(kind: u8, changes: &[GrantedSubscriptionChange]) -> Result<(), RecipeError> {
        if kind == KIND_IDENTIFIED_SUBSCRIPTIONS && changes.iter().all(|c| c.identifier.is_none()) {
            return Err(RecipeError::InvalidField(
                "noncanonical_subscription_identifiers",
            ));
        }
        if kind == KIND_SUBSCRIPTION_OPTIONS
            && changes
                .iter()
                .all(|c| c.options == crate::pubsub::SubscriptionOptions::DEFAULT)
        {
            return Err(RecipeError::InvalidField(
                "noncanonical_subscription_options",
            ));
        }
        Ok(())
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        let changes = self.changes.as_slice();
        let kind = Self::kind_of(changes);
        out.push(kind);
        let head = SubscriptionHead {
            operation: self.operation,
            session: self.session,
            session_revision: self.session_revision,
            route_revision: self.route_revision,
        };
        head.encode(out);
        out.push(self.changes.len() as u8);
        for entry in changes {
            entry.encode(kind, out);
        }
    }

    /// Appends the canonical bytes of a recipe of the kind 7, 9 or 32
    /// (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check_retained()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical body (the bytes after the 7-byte recipe header) of
    /// the `kind` 7, 9 or 32.
    pub fn decode_canonical_body(
        kind: u8,
        bytes: &[u8],
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        decode_whole(
            bytes,
            |reader| Self::decode(kind, reader, max_topic_len),
            Self::check_retained,
        )
    }

    fn decode(
        kind: u8,
        reader: &mut Reader<'_>,
        max_topic_len: usize,
    ) -> Result<Self, RecipeError> {
        let head = SubscriptionHead::decode(reader)?;
        let min_entry = if kind == KIND_SUBSCRIPTION_OPTIONS {
            5
        } else {
            4
        };
        let count = reader.filter_count(min_entry)?;
        let mut changes =
            BoundedVec::with_capacity(count).map_err(|_| RecipeError::AllocationFailed)?;
        reader.each(
            count,
            |reader| GrantedSubscriptionChange::decode(kind, reader, max_topic_len),
            |change| changes.try_push(change).is_ok(),
        )?;
        Self::check_kind(kind, changes.as_slice())?;
        Ok(Self {
            operation: head.operation,
            session: head.session,
            session_revision: head.session_revision,
            route_revision: head.route_revision,
            changes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{
        LogicalOwnerId, OperationSeq, PayloadSeq, PublicationSeq, RequestSeq, RunEpoch,
        StoreIncarnation,
    };
    use crate::message_expiry::{MessageExpiry, MessageTime};
    use crate::retained::{RetainMask, RetainedPublication};

    fn scope() -> (StoreIncarnation, RunEpoch, LogicalOwnerId) {
        (
            StoreIncarnation::new(1),
            RunEpoch::new(2),
            LogicalOwnerId::new(0),
        )
    }

    fn publication() -> PublicationId {
        let (incarnation, epoch, owner) = scope();
        PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(5))
    }

    fn target(session: u64, index: u32) -> Target {
        Target {
            session: SessionId::new(session),
            session_revision: Revision::new(1),
            delivery: DeliveryId {
                publication: publication(),
                index,
            },
            effective_qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        }
    }

    fn admission(targets: &[Target]) -> Recipe {
        let (incarnation, epoch, owner) = scope();
        let session = SessionId::new(10);
        Recipe::AdmitPublication(AdmitPublication {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(4)),
            publication: publication(),
            source: Source {
                session,
                session_revision: Revision::new(1),
                packet_id: InboundPacketId::new(7).expect("non-zero"),
                exchange: ExchangeId {
                    session,
                    generation: ExchangeGeneration::new(1),
                },
            },
            route_revision: Revision::new(1),
            qos: Qos::ExactlyOnce,
            retain: false,
            topic: SharedBytes::copy_from(b"p1/example", 64).expect("fits"),
            payload: PayloadRef {
                id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(2),
                exchange_slots: ExchangeSlots::new(1),
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: TargetVec::from_slice(targets, targets.len().max(4)).expect("fits"),
        })
    }

    fn encode(recipe: &Recipe) -> Vec<u8> {
        let mut bytes = Vec::new();
        recipe.encode_canonical(&mut bytes).expect("well formed");
        assert!(bytes.len() <= recipe.receipt_most());
        bytes
    }

    #[test]
    fn pubsub_recipes_round_trip_and_reject_every_incomplete_encoding() {
        let (incarnation, epoch, owner) = scope();
        let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(7));
        let claim = OperationId::new(incarnation, epoch, owner, OperationSeq::new(8));
        let delivery = target(11, 0).delivery;
        let packet_id = OutboundPacketId::new(12).unwrap();
        let changes = BoundedVec::from_slice(
            &[SubscriptionChange {
                topic: SharedBytes::copy_from(b"exact/topic", 64).unwrap(),
                subscribe: true,
            }],
            MAX_FILTERS,
        )
        .unwrap();
        let recipes = [
            Recipe::ChangeSubscriptions(ChangeSubscriptions {
                operation,
                session: SessionId::new(11),
                session_revision: Revision::new(1),
                route_revision: Revision::new(2),
                changes,
            }),
            Recipe::ClaimDelivery(ClaimDelivery {
                operation,
                delivery,
                target: SessionId::new(11),
                target_revision: Revision::new(1),
                packet_id,
            }),
            Recipe::FinishDelivery(FinishDelivery {
                operation,
                delivery,
                target: SessionId::new(11),
                target_revision: Revision::new(1),
                packet_id,
                claim,
            }),
        ];
        for recipe in recipes {
            let bytes = encode(&recipe);
            assert_eq!(Recipe::decode_canonical(&bytes, 16, 64).unwrap(), recipe);
            for cut in 0..bytes.len() {
                assert!(
                    Recipe::decode_canonical(&bytes[..cut], 16, 64).is_err(),
                    "accepted cut {cut}"
                );
            }
            let mut trailing = bytes;
            trailing.push(0);
            assert_eq!(
                Recipe::decode_canonical(&trailing, 16, 64),
                Err(RecipeError::TrailingBytes)
            );
        }
    }

    #[test]
    fn replay_cause_cannot_change_legacy_admission_encoding() {
        let mut destination = target(2, 0);
        destination.cause = DeliveryCause::RetainedReplay;
        assert_eq!(
            admission(&[destination]).check(),
            Err(RecipeError::InvalidField("admission_cause"))
        );
    }

    #[test]
    fn retained_qos0_accepts_literal_dollar_share_topic_names() {
        let Recipe::AdmitPublication(a) = admission(&[]) else {
            panic!()
        };
        let recipe = Recipe::RetainedQos0(crate::retained::RetainedQos0 {
            operation: a.operation,
            request: a.request,
            publication: a.publication,
            session: a.source.session,
            session_revision: a.source.session_revision,
            connection: crate::ids::ConnectionGeneration::new(1),
            ingress_order: 1,
            route_revision: a.route_revision,
            topic: SharedBytes::copy_from(b"$share/literal", 1024).unwrap(),
            payload: a.payload,
            costs: a.costs,
            targets: a.targets.into_bounded(),
            retain_targets: crate::retained::RetainMask::EMPTY,
        });
        assert_eq!(
            recipe.check(),
            Ok(()),
            "topic_name_misclassified_as_subscription"
        );
    }

    /// What a store cannot read back is never frozen.
    #[test]
    fn a_publication_on_a_topic_that_no_message_may_have_is_not_frozen() {
        for topic in [&b"a/+"[..], b"#", b"", b"a\0b", b"\xff", &[b'/'; 300]] {
            let topic = SharedBytes::copy_from(topic, 1024).unwrap();
            let Recipe::AdmitPublication(mut plain) = admission(&[]) else {
                panic!()
            };
            plain.topic = topic.clone();
            let plain = FrozenRecipe::freeze(Recipe::AdmitPublication(plain));
            assert_eq!(plain.err(), Some(RecipeError::InvalidField("topic_name")));
            let Recipe::AdmitPublication(mut admission) = admission(&[]) else {
                panic!()
            };
            (admission.topic, admission.retain) = (topic, true);
            let retained = Recipe::RetainedPublication(crate::retained::RetainedPublication {
                admission,
                retain_targets: crate::retained::RetainMask::EMPTY,
            });
            let retained = FrozenRecipe::freeze(retained);
            assert_eq!(
                retained.err(),
                Some(RecipeError::InvalidField("topic_name"))
            );
        }
    }

    #[test]
    fn retained_acknowledged_recipe_rejects_qos0() {
        let Recipe::AdmitPublication(mut admit) = admission(&[]) else {
            panic!()
        };
        admit.retain = true;
        admit.qos = Qos::AtMostOnce;
        let recipe = Recipe::RetainedPublication(crate::retained::RetainedPublication {
            admission: admit,
            retain_targets: crate::retained::RetainMask::EMPTY,
        });
        assert_eq!(
            recipe.check(),
            Err(RecipeError::InvalidField("retained_qos"))
        );
    }

    #[test]
    fn retained_extension_preserves_legacy_bytes_and_bounds_nesting() {
        let Recipe::AdmitPublication(mut admit) = admission(&[target(2, 0)]) else {
            panic!()
        };
        admit.retain = true;
        let recipe = Recipe::RetainedPublication(crate::retained::RetainedPublication {
            admission: admit,
            retain_targets: crate::retained::RetainMask::from_u16(1),
        });
        let bytes = encode(&recipe);
        assert_eq!(bytes[6], 10);
        assert_eq!(Recipe::decode_canonical(&bytes, 16, 1024).unwrap(), recipe);
        for length in 0..bytes.len() {
            assert!(Recipe::decode_canonical(&bytes[..length], 16, 1024).is_err());
        }
        let mut nested = bytes.clone();
        nested[17] = 10;
        assert!(Recipe::decode_canonical(&nested, 16, 1024).is_err());
        let Recipe::RetainedPublication(mut invalid) = recipe else {
            panic!()
        };
        invalid.retain_targets = crate::retained::RetainMask::from_u16(2);
        assert!(Recipe::RetainedPublication(invalid).check().is_err());
    }

    #[test]
    fn wide_fanout_retained_and_will_recipes_round_trip_canonically() {
        let count = 200usize;
        let list: Vec<Target> = (0..count)
            .map(|i| target(100 + i as u64, i as u32))
            .collect();
        let mask = crate::retained::RetainMask::from_predicate(count, |i| i % 3 == 0).unwrap();
        assert!(mask.is_set(0));
        assert!(!mask.is_set(1));
        assert!(mask.is_set(198));
        let (incarnation, epoch, owner) = scope();
        let session = SessionId::new(10);
        let mut targets = TargetVec::with_capacity(count).unwrap();
        for t in &list {
            targets.try_push(*t).unwrap();
        }
        let admit = AdmitPublication {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(4)),
            publication: publication(),
            source: Source {
                session,
                session_revision: Revision::new(1),
                packet_id: InboundPacketId::new(7).unwrap(),
                exchange: ExchangeId {
                    session,
                    generation: ExchangeGeneration::new(1),
                },
            },
            route_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            retain: true,
            topic: SharedBytes::copy_from(b"p1/wide", 64).unwrap(),
            payload: PayloadRef {
                id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(count as u64 + 1),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets,
        };
        let retained = Recipe::RetainedPublication(crate::retained::RetainedPublication {
            admission: admit,
            retain_targets: mask.clone(),
        });
        let bytes = encode(&retained);
        assert_eq!(bytes[6], 20);
        assert_eq!(
            Recipe::decode_canonical(&bytes, 1024, 64).unwrap(),
            retained
        );
        // Wide tag with <= 16 targets is noncanonical and must be rejected.
        let mut small_targets = BoundedVec::with_capacity(1).unwrap();
        small_targets.try_push(target(2, 0)).unwrap();
        let small = Recipe::RetainedQos0(crate::retained::RetainedQos0 {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(4)),
            publication: publication(),
            session,
            session_revision: Revision::new(1),
            connection: crate::ids::ConnectionGeneration::new(1),
            ingress_order: 1,
            route_revision: Revision::new(1),
            topic: SharedBytes::copy_from(b"p1/small", 64).unwrap(),
            payload: PayloadRef {
                id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(2),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: small_targets,
            retain_targets: crate::retained::RetainMask::from_u16(1),
        });
        assert_eq!(encode(&small)[6], 11);
        let mut wide_q0_targets = BoundedVec::with_capacity(count).unwrap();
        for t in &list {
            wide_q0_targets.try_push(*t).unwrap();
        }
        let wide_q0 = Recipe::RetainedQos0(crate::retained::RetainedQos0 {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            request: RequestId::new(incarnation, epoch, owner, RequestSeq::new(4)),
            publication: publication(),
            session,
            session_revision: Revision::new(1),
            connection: crate::ids::ConnectionGeneration::new(1),
            ingress_order: 1,
            route_revision: Revision::new(1),
            topic: SharedBytes::copy_from(b"p1/wideq0", 64).unwrap(),
            payload: PayloadRef {
                id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(count as u64 + 1),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: wide_q0_targets,
            retain_targets: mask.clone(),
        });
        let q0_bytes = encode(&wide_q0);
        assert_eq!(q0_bytes[6], 21);
        assert_eq!(
            Recipe::decode_canonical(&q0_bytes, 1024, 64).unwrap(),
            wide_q0
        );
        let mut will_targets = BoundedVec::with_capacity(count).unwrap();
        for t in &list {
            will_targets.try_push(*t).unwrap();
        }
        let wide_will = Recipe::WillPublication(crate::will::WillPublication {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            will: OperationId::new(incarnation, epoch, owner, OperationSeq::new(1)),
            publication: publication(),
            route_revision: Revision::new(1),
            topic: SharedBytes::copy_from(b"p1/will", 64).unwrap(),
            payload: PayloadRef {
                id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(count as u64 + 1),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: will_targets,
            live_retain: Some(mask),
            now: Default::default(),
        });
        let will_bytes = encode(&wide_will);
        assert_eq!(will_bytes[6], 22);
        assert_eq!(
            Recipe::decode_canonical(&will_bytes, 1024, 64).unwrap(),
            wide_will
        );
    }

    /// The widest recipe of each family, for 1,024 targets and topics of
    /// 1,024 bytes, takes no more than the length a store reads it with, and
    /// the widest of all takes nearly that.
    #[test]
    fn the_widest_recipes_are_within_the_canonical_length() {
        const TARGETS: usize = 1024;
        const TOPIC: usize = 1024;
        let text = |length: usize| SharedBytes::copy_from(&vec![b'a'; length], length).unwrap();
        let observed = crate::message_expiry::MessageTime { logical: 1 };
        let list: Vec<Target> = (0..TARGETS)
            .map(|index| target(100 + index as u64, index as u32))
            .collect();
        let Recipe::AdmitPublication(mut admit) = admission(&list) else {
            panic!("kind changed");
        };
        admit.retain = true;
        admit.topic = text(TOPIC);
        // Pairs that take all the bytes the properties may.
        const PAIRS: usize = 64;
        let pair = crate::properties::MAX_PROPERTY_BYTES / PAIRS;
        let properties = Arc::new(crate::properties::PublishProperties {
            user_properties: crate::properties::UserProperties::from_pairs(
                (0..PAIRS).map(|_| (text(1), text(pair - 6))),
            )
            .unwrap(),
            ..Default::default()
        });
        let retained = Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(Recipe::ExpiringPublication(
                crate::message_expiry::ExpiringPublication {
                    admission: crate::message_expiry::ExpiringAdmission::Qos12(
                        crate::retained::RetainedPublication {
                            admission: admit,
                            retain_targets: crate::retained::RetainMask::from_predicate(
                                TARGETS,
                                |_| true,
                            )
                            .unwrap(),
                        },
                    ),
                    expiry: crate::message_expiry::MessageExpiry {
                        observed,
                        interval: 1,
                    },
                },
            )),
            properties: properties.clone(),
        });

        let Recipe::AdmitPublication(mut admit) = admission(&list) else {
            panic!("kind changed");
        };
        admit.topic = text(TOPIC);
        let mut claims = BoundedVec::with_capacity(TARGETS).unwrap();
        for index in 0..TARGETS {
            claims
                .try_push(InlineClaim {
                    target_index: index as u16,
                    packet_id: OutboundPacketId::new(index as u16 + 1).unwrap(),
                })
                .unwrap();
        }
        let claimed = Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(Recipe::MultiClaimedPublication(MultiClaimedPublication {
                admission: admit,
                claims,
            })),
            properties,
        });

        let (incarnation, epoch, owner) = scope();
        let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(3));
        let mut changes = BoundedVec::with_capacity(MAX_FILTERS).unwrap();
        for _ in 0..MAX_FILTERS {
            changes
                .try_push(GrantedSubscriptionChange {
                    topic: text(TOPIC),
                    granted: Some(Qos::ExactlyOnce),
                    options: crate::pubsub::SubscriptionOptions::from_bits(8).unwrap(),
                    identifier: Some(id_of(1)),
                })
                .unwrap();
        }
        let subscriptions = Recipe::UpdateSubscriptions(UpdateSubscriptions {
            operation,
            session: SessionId::new(1),
            session_revision: Revision::new(1),
            route_revision: Revision::new(1),
            changes,
        });

        let session = Recipe::SessionLifecycle(crate::session::SessionLifecycle {
            operation,
            action: crate::session::SessionAction::OpenWillAt {
                client_id: text(crate::session::MAX_SESSION_CLIENT_BYTES),
                expected: Some(crate::session::SessionGuard {
                    session: SessionId::new(1),
                    opened_by: Some(operation),
                }),
                clean_start: false,
                expiry: crate::session::SessionExpiry::After(1),
                now: 1,
                will: Some(crate::will::WillSpec {
                    retain: true,
                    qos: Qos::ExactlyOnce,
                    topic: text(crate::will::MAX_WILL_TOPIC_BYTES),
                    payload: text(crate::will::MAX_WILL_PAYLOAD_BYTES),
                    properties: Default::default(),
                }),
                owner: Some(text(crate::session::MAX_SESSION_OWNER_BYTES)),
            },
        });

        // Each receiver has as many identifiers as a copy takes, the longest.
        let full: Vec<_> = (0..TARGETS as u32)
            .flat_map(|place| {
                let longest = (place, crate::subscription_id::MAX_SUBSCRIPTION_ID);
                [longest; crate::subscription_id::MAX_IDS]
            })
            .collect();
        let retained = identified(retained, &full);
        let claimed = identified(claimed, &full);

        let most = Recipe::max_canonical_len(TARGETS, TOPIC);
        let mut widest = 0;
        for recipe in [retained, claimed, subscriptions, session] {
            let bytes = encode(&recipe);
            assert!(bytes.len() <= most, "{} > {most}", bytes.len());
            assert!(recipe.receipt_most() <= most, "{most}");
            assert_eq!(
                Recipe::decode_up_to(LAST_KIND, &bytes, TARGETS, TOPIC).unwrap(),
                recipe
            );
            widest = widest.max(bytes.len());
        }
        assert!(most - widest < 2 * 1024, "{most} for {widest}");
    }

    #[test]
    fn admission_round_trips_exactly() {
        let recipe = admission(&[target(11, 0), target(12, 1)]);
        let bytes = encode(&recipe);
        let decoded = Recipe::decode_canonical(&bytes, 4, 64).expect("canonical");
        assert_eq!(encode(&decoded), bytes);
        assert_eq!(decoded.operation(), recipe.operation());
        let Recipe::AdmitPublication(admit) = decoded else {
            panic!("kind changed");
        };
        assert_eq!(admit.targets.as_slice(), &[target(11, 0), target(12, 1)]);
        assert_eq!(admit.topic.as_slice(), b"p1/example");
    }
    #[test]
    fn qos0_canonical_consumption_has_no_identifier_and_grants_are_distinct() {
        let (incarnation, epoch, owner) = scope();
        let operation = OperationId::new(incarnation, epoch, owner, OperationSeq::new(3));
        let consume = Recipe::ConsumeDelivery(ConsumeDelivery {
            operation,
            delivery: target(11, 0).delivery,
            target: SessionId::new(11),
            target_revision: Revision::new(1),
        });
        let bytes = encode(&consume);
        assert_eq!(bytes.len(), 91);
        assert_eq!(bytes[6], 6);
        assert_eq!(Recipe::decode_canonical(&bytes, 16, 64).unwrap(), consume);
        for len in 0..bytes.len() {
            assert!(Recipe::decode_canonical(&bytes[..len], 16, 64).is_err());
        }
        let mut encodings = Vec::new();
        for granted in [None, Some(Qos::AtMostOnce), Some(Qos::AtLeastOnce)] {
            let recipe = Recipe::UpdateSubscriptions(UpdateSubscriptions {
                operation,
                session: SessionId::new(11),
                session_revision: Revision::new(1),
                route_revision: Revision::new(1),
                changes: BoundedVec::from_slice(
                    &[GrantedSubscriptionChange {
                        options: crate::pubsub::SubscriptionOptions::DEFAULT,
                        topic: SharedBytes::copy_from(b"t", 64).unwrap(),
                        granted,
                        identifier: None,
                    }],
                    8,
                )
                .unwrap(),
            });
            let bytes = encode(&recipe);
            assert_eq!(bytes[6], 7);
            assert_eq!(Recipe::decode_canonical(&bytes, 16, 64).unwrap(), recipe);
            encodings.push(bytes);
        }
        assert_ne!(encodings[0], encodings[1]);
        assert_ne!(encodings[1], encodings[2]);
    }

    #[test]
    fn a_decoded_recipe_equals_the_recipe_that_was_encoded() {
        // Two targets held in a container bounded at four.
        let recipe = admission(&[target(11, 0), target(12, 1)]);
        let decoded = Recipe::decode_canonical(&encode(&recipe), 4, 64).expect("canonical");
        assert_eq!(encode(&decoded), encode(&recipe));
        assert_eq!(decoded, recipe, "equal canonical bytes, unequal recipes");
    }

    fn admission_bounded_at(targets: &[Target], bound: usize) -> Recipe {
        let Recipe::AdmitPublication(mut admit) = admission(targets) else {
            panic!("kind changed");
        };
        admit.targets = TargetVec::from_slice(targets, bound).expect("fits");
        Recipe::AdmitPublication(admit)
    }

    #[test]
    fn the_bound_of_the_target_container_is_not_part_of_the_recipe() {
        let targets = [target(11, 0), target(12, 1)];
        let tight = admission_bounded_at(&targets, 2);
        let loose = admission_bounded_at(&targets, 64);
        assert_eq!(tight, loose);
        assert_eq!(encode(&tight), encode(&loose));
        let frozen = FrozenRecipe::freeze(tight).expect("well formed");
        assert_eq!(frozen, FrozenRecipe::freeze(loose).expect("well formed"));
    }

    #[test]
    fn recipes_are_equal_exactly_when_their_canonical_bytes_are() {
        let mut other_cause = target(12, 1);
        other_cause.effective_qos = Qos::AtMostOnce;
        let mut variants = vec![
            admission(&[target(11, 0), target(12, 1)]),
            admission_bounded_at(&[target(11, 0), target(12, 1)], 9),
            admission(&[target(12, 1), target(11, 0)]),
            admission(&[target(11, 0), target(13, 1)]),
            admission(&[target(11, 0), other_cause]),
            admission(&[target(11, 0)]),
            admission(&[]),
        ];
        for edit in 0..5 {
            let Recipe::AdmitPublication(mut admit) = admission(&[target(11, 0), target(12, 1)])
            else {
                panic!("kind changed");
            };
            match edit {
                0 => admit.costs.references = References::new(3),
                1 => admit.retain = true,
                2 => admit.topic = SharedBytes::copy_from(b"p1/other", 64).expect("fits"),
                3 => admit.payload.length = PayloadBytes::new(8),
                _ => admit.route_revision = Revision::new(2),
            }
            variants.push(Recipe::AdmitPublication(admit));
        }
        let mut equal_pairs = 0;
        for left in &variants {
            for right in &variants {
                let same_bytes = encode(left) == encode(right);
                assert_eq!(left == right, same_bytes, "{left:?}\n{right:?}");
                equal_pairs += usize::from(same_bytes);
            }
        }
        // Every recipe equals itself, and the two bounds of the first one.
        assert_eq!(equal_pairs, variants.len() + 2);
    }

    #[test]
    fn layout_is_pinned() {
        let bytes = encode(&admission(&[target(11, 0)]));
        assert_eq!(&bytes[0..4], b"MQDR");
        assert_eq!(&bytes[4..6], &[0, 1]);
        assert_eq!(bytes[6], 1);
        // header 7, three scoped ids 96, source 26, route 8, qos and retain 2,
        // topic 2 + 10, payload 40, costs 32, count 2, one target 22.
        assert_eq!(bytes.len(), 7 + 96 + 26 + 8 + 2 + 12 + 40 + 32 + 2 + 22);
        // operation sequence is the last component of the first identity.
        assert_eq!(&bytes[31..39], &3u64.to_be_bytes());
    }

    #[test]
    fn any_change_of_targets_cost_or_payload_changes_the_bytes() {
        let reference = encode(&admission(&[target(11, 0), target(12, 1)]));
        assert_ne!(
            encode(&admission(&[target(11, 0), target(13, 1)])),
            reference
        );
        assert_ne!(
            encode(&admission(&[target(12, 1), target(11, 0)])),
            reference
        );
        assert_ne!(encode(&admission(&[target(11, 0)])), reference);
        let mut other_cause = target(12, 1);
        other_cause.effective_qos = Qos::AtMostOnce;
        assert_ne!(encode(&admission(&[target(11, 0), other_cause])), reference);
        let Recipe::AdmitPublication(mut costlier) = admission(&[target(11, 0), target(12, 1)])
        else {
            panic!("kind changed");
        };
        costlier.costs.references = References::new(3);
        assert_ne!(encode(&Recipe::AdmitPublication(costlier)), reference);
    }

    #[test]
    fn release_round_trips_exactly() {
        let (incarnation, epoch, owner) = scope();
        let session = SessionId::new(10);
        let recipe = Recipe::ReleaseInbound(ReleaseInbound {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(9)),
            source_session: session,
            packet_id: InboundPacketId::new(65_535).expect("non-zero"),
            exchange: ExchangeId {
                session,
                generation: ExchangeGeneration::new(u64::MAX),
            },
        });
        let bytes = encode(&recipe);
        assert_eq!(bytes.len(), 7 + 32 + 8 + 2 + 8);
        assert_eq!(Recipe::decode_canonical(&bytes, 0, 0), Ok(recipe));
    }

    #[test]
    fn decoding_refuses_everything_but_the_unique_encoding() {
        let bytes = encode(&admission(&[target(11, 0), target(12, 1)]));
        for cut in 0..bytes.len() {
            assert_eq!(
                Recipe::decode_canonical(&bytes[..cut], 4, 64),
                Err(RecipeError::Truncated),
                "prefix of {cut} bytes"
            );
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(
            Recipe::decode_canonical(&longer, 4, 64),
            Err(RecipeError::TrailingBytes)
        );
        let mut magic = bytes.clone();
        magic[0] = b'X';
        assert_eq!(
            Recipe::decode_canonical(&magic, 4, 64),
            Err(RecipeError::BadMagic)
        );
        let mut format = bytes.clone();
        format[5] = 2;
        assert_eq!(
            Recipe::decode_canonical(&format, 4, 64),
            Err(RecipeError::UnknownFormat(2))
        );
        let mut kind = bytes.clone();
        kind[6] = 255;
        assert_eq!(
            Recipe::decode_canonical(&kind, 4, 64),
            Err(RecipeError::UnknownKind(255))
        );
    }

    #[test]
    fn decoding_checks_closed_domains_and_bounds() {
        let bytes = encode(&admission(&[target(11, 0), target(12, 1)]));
        // source.packet_id sits after the header, three ids and two u64.
        let packet_id = 7 + 96 + 16;
        let mut zero_id = bytes.clone();
        zero_id[packet_id] = 0;
        zero_id[packet_id + 1] = 0;
        assert_eq!(
            Recipe::decode_canonical(&zero_id, 4, 64),
            Err(RecipeError::InvalidField("packet_id"))
        );
        let qos = 7 + 96 + 26 + 8;
        let mut bad_qos = bytes.clone();
        bad_qos[qos] = 3;
        assert_eq!(
            Recipe::decode_canonical(&bad_qos, 4, 64),
            Err(RecipeError::InvalidField("qos"))
        );
        let mut bad_retain = bytes.clone();
        bad_retain[qos + 1] = 2;
        assert_eq!(
            Recipe::decode_canonical(&bad_retain, 4, 64),
            Err(RecipeError::InvalidField("retain"))
        );
        assert_eq!(
            Recipe::decode_canonical(&bytes, 1, 64),
            Err(RecipeError::TooManyTargets { count: 2, max: 1 })
        );
        assert_eq!(
            Recipe::decode_canonical(&bytes, 4, 9),
            Err(RecipeError::TopicTooLong(10))
        );
        let last = bytes.len() - 1;
        let mut bad_cause = bytes.clone();
        bad_cause[last] = 9;
        assert_eq!(
            Recipe::decode_canonical(&bad_cause, 4, 64),
            Err(RecipeError::InvalidField("cause"))
        );
    }

    #[test]
    fn ill_formed_recipes_cannot_be_frozen() {
        let (incarnation, epoch, owner) = scope();
        let foreign = Target {
            delivery: DeliveryId {
                publication: PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(99)),
                index: 0,
            },
            ..target(11, 0)
        };
        assert_eq!(
            FrozenRecipe::freeze(admission(&[foreign])),
            Err(RecipeError::ForeignDelivery)
        );
        let Recipe::AdmitPublication(mut admit) = admission(&[target(11, 0)]) else {
            panic!("kind changed");
        };
        admit.source.exchange.session = SessionId::new(999);
        assert_eq!(
            FrozenRecipe::freeze(Recipe::AdmitPublication(admit)),
            Err(RecipeError::ForeignExchange)
        );
    }

    #[test]
    fn frozen_recipes_share_one_immutable_value() {
        let frozen = FrozenRecipe::freeze(admission(&[target(11, 0)])).expect("well formed");
        let kept = frozen.clone();
        assert_eq!(kept, frozen);
        assert_eq!(kept.operation(), frozen.get().operation());
        assert_eq!(encode(kept.get()), encode(frozen.get()));
    }

    #[test]
    fn claimed_publication_canonical_roundtrip_and_guards() {
        let Recipe::AdmitPublication(admit) = admission(&[target(11, 0)]) else {
            panic!("expected AdmitPublication");
        };
        let claimed = Recipe::ClaimedPublication(ClaimedPublication {
            admission: admit,
            claim: InlineClaim {
                target_index: 0,
                packet_id: OutboundPacketId::new(17).expect("non-zero"),
            },
        });
        assert_eq!(claimed.operation(), claimed.admission().unwrap().operation);
        let bytes = encode(&claimed);
        assert_eq!(bytes[6], KIND_CLAIMED_PUBLICATION);
        let decoded = Recipe::decode_canonical(&bytes, 4, 64).expect("decode claimed");
        assert_eq!(decoded, claimed);

        // AnnotatedPublication wrapping ClaimedPublication also round-trips cleanly.
        let props = crate::properties::PublishProperties {
            content_type: Some(SharedBytes::copy_from(b"text/plain", 64).unwrap()),
            ..Default::default()
        };
        let annotated = Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(decoded),
            properties: Arc::new(props),
        });
        let ann_bytes = encode(&annotated);
        assert_eq!(
            Recipe::decode_canonical(&ann_bytes, 4, 64).expect("decode annotated claimed"),
            annotated
        );

        // Out-of-range target index is refused.
        let Recipe::AdmitPublication(admit) = admission(&[target(11, 0)]) else {
            panic!("expected AdmitPublication");
        };
        assert_eq!(
            FrozenRecipe::freeze(Recipe::ClaimedPublication(ClaimedPublication {
                admission: admit,
                claim: InlineClaim {
                    target_index: 1,
                    packet_id: OutboundPacketId::new(1).unwrap(),
                },
            })),
            Err(RecipeError::InvalidField("inline_claim_target"))
        );

        // QoS 0 target is refused.
        let mut qos0_target = target(11, 0);
        qos0_target.effective_qos = Qos::AtMostOnce;
        let Recipe::AdmitPublication(admit) = admission(&[qos0_target]) else {
            panic!("expected AdmitPublication");
        };
        assert_eq!(
            FrozenRecipe::freeze(Recipe::ClaimedPublication(ClaimedPublication {
                admission: admit,
                claim: InlineClaim {
                    target_index: 0,
                    packet_id: OutboundPacketId::new(1).unwrap(),
                },
            })),
            Err(RecipeError::InvalidField("inline_claim_qos"))
        );

        // Retain=true is refused for ClaimedPublication.
        let Recipe::AdmitPublication(mut admit) = admission(&[target(11, 0)]) else {
            panic!("expected AdmitPublication");
        };
        admit.retain = true;
        assert_eq!(
            FrozenRecipe::freeze(Recipe::ClaimedPublication(ClaimedPublication {
                admission: admit,
                claim: InlineClaim {
                    target_index: 0,
                    packet_id: OutboundPacketId::new(1).unwrap(),
                },
            })),
            Err(RecipeError::InvalidField("inline_claim_retain"))
        );
    }

    fn retained(targets: &[Target]) -> RetainedPublication {
        let Recipe::AdmitPublication(mut admission) = admission(targets) else {
            panic!("an admission");
        };
        admission.retain = true;
        RetainedPublication {
            admission,
            retain_targets: RetainMask::from_predicate(targets.len(), |i| i == 1).unwrap(),
        }
    }

    fn with(inner: Recipe, claims: &[(u16, u16)]) -> Recipe {
        let claims: Vec<_> = (claims.iter())
            .map(|&(target_index, packet_id)| InlineClaim {
                target_index,
                packet_id: OutboundPacketId::new(packet_id).unwrap(),
            })
            .collect();
        Recipe::WithClaims(WithClaims {
            inner: Box::new(inner),
            claims: BoundedVec::from_slice(&claims, claims.len()).unwrap(),
        })
    }

    fn expiring(admission: ExpiringAdmission) -> Recipe {
        Recipe::ExpiringPublication(ExpiringPublication {
            admission,
            expiry: MessageExpiry {
                observed: MessageTime { logical: 5 },
                interval: 9,
            },
        })
    }

    fn will(targets: &[Target], live_retain: Option<RetainMask>) -> Recipe {
        let (incarnation, epoch, owner) = scope();
        Recipe::WillPublication(crate::will::WillPublication {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            will: OperationId::new(incarnation, epoch, owner, OperationSeq::new(1)),
            publication: publication(),
            route_revision: Revision::new(1),
            topic: SharedBytes::copy_from(b"p1/will", 64).unwrap(),
            payload: PayloadRef {
                id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(targets.len() as u64 + 1),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: BoundedVec::from_slice(targets, targets.len()).unwrap(),
            live_retain,
            now: Default::default(),
        })
    }

    fn annotated(inner: Recipe) -> Recipe {
        Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(inner),
            properties: Arc::new(crate::properties::PublishProperties {
                payload_format_indicator: Some(1),
                ..Default::default()
            }),
        })
    }

    /// `ids`: the place of a receiver, and an identifier.
    fn identified(inner: Recipe, ids: &[(u32, u32)]) -> Recipe {
        let ids = ids.iter().map(|&(place, id)| (place, id_of(id))).collect();
        Recipe::WithIdentifiers(WithIdentifiers {
            inner: Box::new(inner),
            identifiers: ReceiverIds::new(ids).unwrap().unwrap(),
        })
    }

    fn id_of(id: u32) -> crate::subscription_id::SubscriptionId {
        crate::subscription_id::SubscriptionId::new(id).unwrap()
    }

    /// A publication of any form, or that of a Will, has the identifiers of its
    /// receivers around it, once, and is read through them.
    #[test]
    fn with_identifiers_canonical_roundtrip_and_guards() {
        use crate::admission::Admission;
        use crate::receipts::ReceiptClass;
        let targets = [target(11, 0), target(12, 1), target(13, 2)];
        let ids = [(2, 300), (0, 7), (2, 1), (0, 7)];
        let of_retained = || Recipe::RetainedPublication(retained(&targets));
        for inner in [
            || admission(&[target(11, 0), target(12, 1), target(13, 2)]),
            || annotated(admission(&[target(11, 0), target(12, 1), target(13, 2)])),
            || Recipe::RetainedPublication(retained(&[target(1, 0), target(2, 1), target(3, 2)])),
            || {
                let retained = retained(&[target(1, 0), target(2, 1), target(3, 2)]);
                let retained = expiring(ExpiringAdmission::Qos12(retained));
                annotated(with(retained, &[(0, 17), (2, 29)]))
            },
            || will(&[target(1, 0), target(2, 1), target(3, 2)], None),
            || {
                with(
                    will(&[target(1, 0), target(2, 1), target(3, 2)], None),
                    &[(1, 5)],
                )
            },
        ] {
            let (alone, recipe) = (inner(), identified(inner(), &ids));
            let bytes = encode(&recipe);
            assert_eq!(bytes[6], KIND_WITH_IDENTIFIERS);
            assert!(bytes.len() <= recipe.receipt_most());
            let read = |bytes: &[u8]| Recipe::decode_up_to(LAST_KIND, bytes, 4, 64);
            assert_eq!(read(&bytes).as_ref(), Ok(&recipe));
            assert!((0..bytes.len()).all(|cut| read(&bytes[..cut]).is_err()));

            assert_eq!(recipe.operation(), alone.operation());
            assert_eq!(recipe.claims(), alone.claims());
            assert_eq!(recipe.properties(), alone.properties());
            assert_eq!(recipe.inner_publication(), alone.inner_publication());
            assert_eq!(ReceiptClass::of(&recipe), ReceiptClass::of(&alone));
            let of = |recipe: &Recipe| recipe.identifiers().and_then(|ids| ids.of(0));
            assert_eq!(of(&recipe).unwrap().as_block(), [0x0b, 7, 0x0b, 7]);
            assert_eq!(of(&alone), None);
            assert_eq!(
                Admission::of(&recipe).map(|admission| admission.identifiers),
                Admission::of(&alone).map(|_| recipe.identifiers()),
            );
        }

        let error = |name| Err(RecipeError::InvalidField(name));
        let refused = |inner, ids: &[(u32, u32)]| FrozenRecipe::freeze(identified(inner, ids));
        assert_eq!(refused(of_retained(), &[(3, 1)]), error("identifier_place"));
        let kind = "with_identifiers_inner_kind";
        assert_eq!(refused(identified(of_retained(), &ids), &ids), error(kind));
        let (incarnation, epoch, owner) = scope();
        let other = Recipe::ConsumeDelivery(ConsumeDelivery {
            operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
            delivery: target(11, 0).delivery,
            target: SessionId::new(11),
            target_revision: Revision::new(1),
        });
        assert_eq!(refused(other, &ids), error(kind));
        // The identifiers are those of the copies, never of the message.
        let ids = crate::subscription_id::SubscriptionIds::one(id_of(1));
        let of_a_copy = Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(of_retained()),
            properties: crate::properties::PublishProperties::of_copy(None, Some(ids)).unwrap(),
        });
        let refused = RecipeError::InvalidField("subscription_identifier");
        assert_eq!(of_a_copy.check(), Err(refused));
    }

    /// A publication with RETAIN or an expiry, or that of a Will, has its claims
    /// beside it, under the rules of `MultiClaimedPublication`.
    #[test]
    fn with_claims_canonical_roundtrip_and_guards() {
        let targets = [target(11, 0), target(12, 1), target(13, 2)];
        let inners = [
            Recipe::RetainedPublication(retained(&targets)),
            expiring(ExpiringAdmission::Qos12(retained(&targets))),
            will(&targets, None),
            will(&targets, Some(retained(&targets).retain_targets)),
        ];
        for inner in inners {
            let (of_a_will, operation) = (inner.admission().is_none(), inner.operation());
            let recipe = with(inner, &[(0, 17), (2, 29)]);
            assert_eq!(recipe.claims().len(), 2);
            assert_eq!(recipe.operation(), operation);
            assert!(!matches!(recipe.inner_publication(), Recipe::WithClaims(_)));
            let bytes = encode(&recipe);
            assert_eq!(bytes[6], KIND_WITH_CLAIMS);
            assert!(bytes.len() <= recipe.receipt_most());
            let read = |bytes: &[u8]| Recipe::decode_up_to(LAST_KIND, bytes, 4, 64);
            assert_eq!(read(&bytes).as_ref(), Ok(&recipe));
            let unknown = Recipe::decode_canonical(&bytes, 4, 64);
            assert_eq!(unknown, Err(RecipeError::UnknownKind(KIND_WITH_CLAIMS)));
            let annotated = annotated(recipe);
            if of_a_will {
                let refused = FrozenRecipe::freeze(annotated);
                let name = "annotated_publication_inner_kind";
                assert_eq!(refused, Err(RecipeError::InvalidField(name)));
                continue;
            }
            let bytes = encode(&annotated);
            assert_eq!(read(&bytes).as_ref(), Ok(&annotated));
            assert_eq!(annotated.claims().len(), 2);
        }

        let refused = |inner, claims: &[(u16, u16)]| FrozenRecipe::freeze(with(inner, claims));
        let of = |targets: &[Target]| Recipe::RetainedPublication(retained(targets));
        let error = |name| Err(RecipeError::InvalidField(name));
        assert_eq!(refused(of(&targets), &[]), error("inline_claim_count"));
        assert_eq!(
            refused(of(&targets), &[(1, 1), (0, 2)]),
            error("inline_claim_order")
        );
        assert_eq!(
            refused(of(&targets), &[(3, 1)]),
            error("inline_claim_target")
        );
        let mut at_qos0 = targets;
        at_qos0[0].effective_qos = Qos::AtMostOnce;
        assert_eq!(refused(of(&at_qos0), &[(0, 1)]), error("inline_claim_qos"));
        let twice = [target(11, 0), target(11, 1)];
        assert_eq!(
            refused(of(&twice), &[(0, 1), (1, 2)]),
            error("inline_claim_duplicate_session")
        );
        // Those that have a form of their own, or no such copies.
        for inner in [admission(&targets), with(of(&targets), &[(0, 1)])] {
            assert_eq!(refused(inner, &[(0, 1)]), error("with_claims_inner_kind"));
        }
    }

    #[test]
    fn stack_fast_path_matches_encode_canonical_byte_for_byte() {
        let (incarnation, epoch, owner) = scope();
        let op = |seq: u64| OperationId::new(incarnation, epoch, owner, OperationSeq::new(seq));
        let assert_parity = |recipe: Recipe| {
            let mut expected = Vec::new();
            recipe.encode_canonical(&mut expected).unwrap();
            assert!(expected.len() <= recipe.receipt_most());
            let frozen = FrozenRecipe::freeze(recipe).unwrap();
            assert_eq!(frozen.to_canonical_bytes(), expected);
            assert_eq!(frozen.canonical_len(), expected.len());
        };

        let claim = ClaimDelivery {
            operation: op(10),
            delivery: DeliveryId {
                publication: publication(),
                index: 2,
            },
            target: SessionId::new(9),
            target_revision: Revision::new(3),
            packet_id: OutboundPacketId::new(42).unwrap(),
        };
        assert_parity(Recipe::ClaimDelivery(claim));

        let finish = FinishDelivery {
            operation: op(11),
            delivery: DeliveryId {
                publication: publication(),
                index: 2,
            },
            target: SessionId::new(9),
            target_revision: Revision::new(3),
            packet_id: OutboundPacketId::new(42).unwrap(),
            claim: op(10),
        };
        assert_parity(Recipe::FinishDelivery(finish));
        assert_parity(Recipe::PreparePubrel(finish));

        assert_parity(Recipe::ConsumeDelivery(ConsumeDelivery {
            operation: op(12),
            delivery: DeliveryId {
                publication: publication(),
                index: 0,
            },
            target: SessionId::new(9),
            target_revision: Revision::new(3),
        }));

        assert_parity(Recipe::ReleaseInbound(ReleaseInbound {
            operation: op(13),
            source_session: SessionId::new(7),
            packet_id: InboundPacketId::new(17).unwrap(),
            exchange: ExchangeId {
                session: SessionId::new(7),
                generation: ExchangeGeneration::new(99),
            },
        }));

        assert_parity(admission(&[target(11, 0)]));
        let Recipe::AdmitPublication(admit) = admission(&[target(11, 0), target(12, 1)]) else {
            panic!("expected AdmitPublication");
        };
        assert_parity(Recipe::ClaimedPublication(ClaimedPublication {
            admission: admit,
            claim: InlineClaim {
                target_index: 1,
                packet_id: OutboundPacketId::new(77).unwrap(),
            },
        }));
        let Recipe::AdmitPublication(admit) =
            admission(&[target(11, 0), target(12, 1), target(13, 2)])
        else {
            panic!("expected AdmitPublication");
        };
        assert_parity(Recipe::MultiClaimedPublication(MultiClaimedPublication {
            admission: admit,
            claims: BoundedVec::from_slice(
                &[
                    InlineClaim {
                        target_index: 0,
                        packet_id: OutboundPacketId::new(11).unwrap(),
                    },
                    InlineClaim {
                        target_index: 2,
                        packet_id: OutboundPacketId::new(33).unwrap(),
                    },
                ],
                2,
            )
            .unwrap(),
        }));
    }

    #[test]
    fn multi_claimed_publication_canonical_roundtrip_and_guards() {
        let Recipe::AdmitPublication(admit) =
            admission(&[target(11, 0), target(12, 1), target(13, 2)])
        else {
            panic!("expected AdmitPublication");
        };
        let multi = Recipe::MultiClaimedPublication(MultiClaimedPublication {
            admission: admit,
            claims: BoundedVec::from_slice(
                &[
                    InlineClaim {
                        target_index: 0,
                        packet_id: OutboundPacketId::new(17).unwrap(),
                    },
                    InlineClaim {
                        target_index: 2,
                        packet_id: OutboundPacketId::new(29).unwrap(),
                    },
                ],
                2,
            )
            .unwrap(),
        });
        assert_eq!(multi.operation(), multi.admission().unwrap().operation);
        let bytes = encode(&multi);
        assert_eq!(bytes[6], KIND_MULTI_CLAIMED_PUBLICATION);
        let decoded = Recipe::decode_canonical(&bytes, 4, 64).expect("decode multi claimed");
        assert_eq!(decoded, multi);

        // AnnotatedPublication wrapping MultiClaimedPublication also round-trips.
        let props = crate::properties::PublishProperties {
            content_type: Some(SharedBytes::copy_from(b"application/octet-stream", 64).unwrap()),
            ..Default::default()
        };
        let annotated = Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(decoded),
            properties: Arc::new(props),
        });
        let ann_bytes = encode(&annotated);
        assert_eq!(
            Recipe::decode_canonical(&ann_bytes, 4, 64).expect("decode annotated multi"),
            annotated
        );

        // Fewer than 2 claims is refused (single claim uses ClaimedPublication).
        let Recipe::AdmitPublication(admit) = admission(&[target(11, 0), target(12, 1)]) else {
            panic!("expected AdmitPublication");
        };
        assert_eq!(
            FrozenRecipe::freeze(Recipe::MultiClaimedPublication(MultiClaimedPublication {
                admission: admit,
                claims: BoundedVec::from_slice(
                    &[InlineClaim {
                        target_index: 0,
                        packet_id: OutboundPacketId::new(1).unwrap(),
                    }],
                    1
                )
                .unwrap(),
            })),
            Err(RecipeError::InvalidField("inline_claim_count"))
        );

        // Non-ascending target_index is refused.
        let Recipe::AdmitPublication(admit) = admission(&[target(11, 0), target(12, 1)]) else {
            panic!("expected AdmitPublication");
        };
        assert_eq!(
            FrozenRecipe::freeze(Recipe::MultiClaimedPublication(MultiClaimedPublication {
                admission: admit,
                claims: BoundedVec::from_slice(
                    &[
                        InlineClaim {
                            target_index: 1,
                            packet_id: OutboundPacketId::new(1).unwrap(),
                        },
                        InlineClaim {
                            target_index: 0,
                            packet_id: OutboundPacketId::new(2).unwrap(),
                        },
                    ],
                    2
                )
                .unwrap(),
            })),
            Err(RecipeError::InvalidField("inline_claim_order"))
        );

        // Duplicate target session across claims is refused.
        let Recipe::AdmitPublication(admit) = admission(&[target(11, 0), target(11, 1)]) else {
            panic!("expected AdmitPublication");
        };
        assert_eq!(
            FrozenRecipe::freeze(Recipe::MultiClaimedPublication(MultiClaimedPublication {
                admission: admit,
                claims: BoundedVec::from_slice(
                    &[
                        InlineClaim {
                            target_index: 0,
                            packet_id: OutboundPacketId::new(1).unwrap(),
                        },
                        InlineClaim {
                            target_index: 1,
                            packet_id: OutboundPacketId::new(2).unwrap(),
                        },
                    ],
                    2
                )
                .unwrap(),
            })),
            Err(RecipeError::InvalidField("inline_claim_duplicate_session"))
        );
    }

    #[test]
    fn retain_mask_wide_refuses_empty_and_inline_sized_slices() {
        use crate::retained::{RetainMask, RetainedPublication, RetainedQos0};
        use crate::will::WillPublication;

        let wide_empty = RetainMask::Wide(Arc::from(&[][..]));
        let wide_short = RetainMask::Wide(Arc::from(&[1u8][..]));
        let wide_eight = RetainMask::Wide(Arc::from(&[0, 0, 0, 0, 0, 0, 0, 1u8][..]));

        // On 17 targets (kind 20), RetainMask::Wide(&[1]) used to pass check(),
        // encode identically to RetainMask::Inline(1), and decode back unequal.
        let seventeen: Vec<Target> = (0..17).map(|i| target(100 + i as u64, i as u32)).collect();
        for bad_mask in [wide_empty.clone(), wide_short.clone(), wide_eight.clone()] {
            let Recipe::AdmitPublication(mut admit) = admission(&seventeen) else {
                panic!("expected AdmitPublication");
            };
            admit.retain = true;
            let recipe = Recipe::RetainedPublication(RetainedPublication {
                admission: admit,
                retain_targets: bad_mask.clone(),
            });
            assert_eq!(
                recipe.check(),
                Err(RecipeError::InvalidField("retain_targets")),
                "kind 20 accepted non-canonical {bad_mask:?}"
            );
        }

        // On 1 target (kind 10 / kind 11 / kind 18), RetainMask::Wide(&[1]) used
        // to pass freeze() and then either fail encode_canonical() (producing
        // truncated bytes from FrozenRecipe::to_canonical_bytes) or silently
        // encode mask 0 in WillPublication.
        let Recipe::AdmitPublication(mut admit) = admission(&[target(11, 0)]) else {
            panic!("expected AdmitPublication");
        };
        admit.retain = true;
        assert_eq!(
            FrozenRecipe::freeze(Recipe::RetainedPublication(RetainedPublication {
                admission: admit,
                retain_targets: wide_short.clone(),
            })),
            Err(RecipeError::InvalidField("retain_targets"))
        );

        let Recipe::AdmitPublication(a) = admission(&[target(11, 0)]) else {
            panic!("expected AdmitPublication");
        };
        assert_eq!(
            FrozenRecipe::freeze(Recipe::RetainedQos0(RetainedQos0 {
                operation: a.operation,
                request: a.request,
                publication: a.publication,
                session: a.source.session,
                session_revision: a.source.session_revision,
                connection: crate::ids::ConnectionGeneration::new(1),
                ingress_order: 1,
                route_revision: a.route_revision,
                topic: a.topic,
                payload: a.payload,
                costs: a.costs,
                targets: a.targets.into_bounded(),
                retain_targets: wide_short.clone(),
            })),
            Err(RecipeError::InvalidField("retain_targets"))
        );

        let (incarnation, epoch, owner) = scope();
        assert_eq!(
            FrozenRecipe::freeze(Recipe::WillPublication(WillPublication {
                operation: OperationId::new(incarnation, epoch, owner, OperationSeq::new(3)),
                will: OperationId::new(incarnation, epoch, owner, OperationSeq::new(1)),
                publication: publication(),
                route_revision: Revision::new(1),
                topic: SharedBytes::copy_from(b"p1/will", 64).unwrap(),
                payload: PayloadRef {
                    id: PayloadId::new(incarnation, epoch, owner, PayloadSeq::new(6)),
                    length: PayloadBytes::new(7),
                },
                costs: Costs {
                    payload_bytes: PayloadBytes::new(7),
                    references: References::new(2),
                    exchange_slots: ExchangeSlots::ZERO,
                    receipt_slots: ReceiptSlots::new(1),
                },
                targets: BoundedVec::from_slice(&[target(11, 0)], 1).unwrap(),
                live_retain: Some(wide_short),
                now: Default::default(),
            })),
            Err(RecipeError::InvalidField("will_live_retain"))
        );
    }

    #[test]
    fn decoders_reject_truncated_item_counts_before_allocating() {
        // Kind 30 (WithClaims): 9-byte input declares 65,535 claims and 1 bad
        // claim (packet_id = 0) with far fewer than 65,535 * 4 bytes left.
        let mut with_claims = Vec::new();
        with_claims.extend_from_slice(b"MQDR\0\x01");
        with_claims.push(KIND_WITH_CLAIMS);
        with_claims.extend_from_slice(&u16::MAX.to_be_bytes());
        with_claims.extend_from_slice(&[0, 0, 0, 0]);
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &with_claims, 1_000_000, 65_535),
            Err(RecipeError::Truncated)
        );

        // Kind 1 (AdmitPublication): truncated after declaring 65,535 targets
        // with one malformed target entry (cause = 9). Must fail Truncated
        // before allocating TargetVec::with_capacity(65_535).
        let mut admit_bytes = encode(&admission(&[target(11, 0)]));
        let count_pos = admit_bytes.len() - 22 - 2;
        admit_bytes[count_pos..count_pos + 2].copy_from_slice(&u16::MAX.to_be_bytes());
        *admit_bytes.last_mut().unwrap() = 9;
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &admit_bytes, 1_000_000, 65_535),
            Err(RecipeError::Truncated)
        );

        // Kind 3 (ChangeSubscriptions): count = 8 with only 1 bad entry byte.
        let mut change_bytes = Vec::new();
        change_bytes.extend_from_slice(b"MQDR\0\x01");
        change_bytes.push(KIND_CHANGE_SUBSCRIPTIONS);
        change_bytes.extend_from_slice(&[0u8; 32 + 8 + 8 + 8]);
        change_bytes.push(8);
        change_bytes.push(9);
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &change_bytes, 16, 64),
            Err(RecipeError::Truncated)
        );

        // Kind 7 (UpdateSubscriptions): count = 8 with only 1 bad entry byte.
        let mut update_bytes = change_bytes.clone();
        update_bytes[6] = KIND_UPDATE_SUBSCRIPTIONS;
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &update_bytes, 16, 64),
            Err(RecipeError::Truncated)
        );

        // Kind 21 (wide RetainedQos0): declares 1,000 targets with 1 bad target
        // entry (cause = 9) and fewer than 1,000 * 22 bytes left.
        let mut wide_qos0 = Vec::new();
        wide_qos0.extend_from_slice(b"MQDR\0\x01");
        wide_qos0.push(21);
        wide_qos0.extend_from_slice(&[0u8; 32 * 3 + 8 * 5]); // ids + revs
        wide_qos0.extend_from_slice(&1u16.to_be_bytes());
        wide_qos0.push(b'a');
        wide_qos0.extend_from_slice(&[0u8; 32 + 8 * 5]); // payload + costs
        wide_qos0.extend_from_slice(&1_000u16.to_be_bytes());
        wide_qos0.extend_from_slice(&[0u8; 21]);
        wide_qos0.push(9); // bad cause on entry 0
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &wide_qos0, 1_000_000, 65_535),
            Err(RecipeError::Truncated)
        );

        // Kind 21 with count > MAX_RETAIN_MASK_TARGETS refuses before allocating.
        let count_at = wide_qos0.len() - 22 - 2;
        wide_qos0[count_at..count_at + 2].copy_from_slice(&u16::MAX.to_be_bytes());
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &wide_qos0, 1_000_000, 65_535),
            Err(RecipeError::InvalidField("retain_targets"))
        );

        // Kind 22 (wide WillPublication): declares 1,000 targets with 1 bad entry.
        let mut wide_will = Vec::new();
        wide_will.extend_from_slice(b"MQDR\0\x01");
        wide_will.push(22);
        wide_will.extend_from_slice(&[0u8; 32 * 2 + 8 + 32 + 8]); // op, will, now, pub, route_rev
        wide_will.extend_from_slice(&1u16.to_be_bytes());
        wide_will.push(b'a');
        wide_will.extend_from_slice(&[0u8; 32 + 8 * 5]); // payload + costs
        wide_will.extend_from_slice(&1_000u16.to_be_bytes());
        wide_will.extend_from_slice(&[0u8; 21]);
        wide_will.push(9); // bad cause on entry 0
        assert_eq!(
            Recipe::decode_up_to(LAST_KIND, &wide_will, 1_000_000, 65_535),
            Err(RecipeError::Truncated)
        );
    }
}
