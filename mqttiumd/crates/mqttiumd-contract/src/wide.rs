//! Publications to more than 1,024 targets: recipe kinds 26, 27 and 28.
//!
//! The other publication kinds hold one structure for each target, and their
//! RETAIN flags in a mask of at most 1,024 bits. Here a target takes 17 bytes
//! of one buffer, checked as a whole when the list is built and read in place
//! afterwards. A publication has one encoding: these kinds refuse a list that
//! the others hold, and the others refuse a longer one.
//!
//! Canonical layout, after the header that all kinds share. All integers are
//! big-endian.
//!
//! ```text
//! kind 26, WideAdmit:
//!   operation:32 request:32 publication:32
//!   source.session:8 source.session_revision:8 source.packet_id:2
//!   source.exchange_generation:8
//!   route_revision:8 qos:u8 retain:u8 message
//! kind 27, WideRetainedQos0:
//!   operation:32 request:32 publication:32
//!   session:8 session_revision:8 connection:8 ingress_order:8
//!   route_revision:8 message
//! kind 28, WideWill:
//!   operation:32 will:32 publication:32
//!   route_revision:8 retain:u8 message
//! message:
//!   topic_len:u16 topic
//!   payload.id:32 payload.length:8
//!   costs: payload_bytes:8 references:8 exchange_slots:8 receipt_slots:8
//!   target_count:u32, then per target, by ascending session, which has
//!   several in a row if it gets copies for groups:
//!     session:8 session_revision:8 flags:u8 (bits 0-1 QoS, bit 2 RETAIN)
//! ```

use alloc::vec::Vec;

use crate::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
use crate::command::{Costs, PayloadRef, Reader, RecipeError, Source};
use crate::ids::{
    ConnectionGeneration, ExchangeGeneration, ExchangeId, OperationId, PayloadId, PublicationId,
    RequestId, Revision, SessionId,
};
use crate::message_expiry::MessageTime;
use crate::packet::{Qos, SharedBytes};
use crate::retained::MAX_RETAIN_MASK_TARGETS;
use crate::will::{MAX_WILL_PAYLOAD_BYTES, MAX_WILL_TOPIC_BYTES};

/// The fewest targets of a wide publication: one more than the most that the
/// other kinds hold.
pub const MIN_WIDE_TARGETS: usize = MAX_RETAIN_MASK_TARGETS + 1;
/// The most targets the format can express, whatever the limits of a store.
pub const FORMAT_MAX_TARGETS: usize = 1_000_000;
/// The longest payload of a wide publication, whatever the limits of a store.
pub const FORMAT_MAX_PAYLOAD_BYTES: u64 = 32 * 1024 * 1024;

pub(crate) const KIND_WIDE_ADMIT: u8 = 26;
pub(crate) const KIND_WIDE_RETAINED_QOS0: u8 = 27;
pub(crate) const KIND_WIDE_WILL: u8 = 28;

const TARGET_BYTES: usize = 17;
const FLAG_QOS: u8 = 0x03;
const FLAG_RETAIN: u8 = 0x04;

/// One destination of a wide publication. Its place in the list is the index
/// of its delivery, and its cause is always a live publication.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WideTarget {
    pub session: SessionId,
    pub session_revision: Revision,
    pub effective_qos: Qos,
    /// The RETAIN flag of the copy this target receives.
    pub retain: bool,
}

impl WideTarget {
    fn pack(self) -> [u8; TARGET_BYTES] {
        let mut entry = [0; TARGET_BYTES];
        entry[..8].copy_from_slice(&self.session.to_be_bytes());
        entry[8..16].copy_from_slice(&self.session_revision.to_be_bytes());
        entry[16] = self.effective_qos.to_wire() | if self.retain { FLAG_RETAIN } else { 0 };
        entry
    }

    /// Reads an entry whose flags were checked.
    fn unpack(entry: &[u8; TARGET_BYTES]) -> Self {
        let number = |bytes: &[u8]| {
            bytes
                .iter()
                .fold(0u64, |value, byte| value << 8 | u64::from(*byte))
        };
        Self {
            session: SessionId::new(number(&entry[..8])),
            session_revision: Revision::new(number(&entry[8..16])),
            effective_qos: match entry[16] & FLAG_QOS {
                0 => Qos::AtMostOnce,
                1 => Qos::AtLeastOnce,
                _ => Qos::ExactlyOnce,
            },
            retain: entry[16] & FLAG_RETAIN != 0,
        }
    }
}

/// The targets of a wide publication, in one buffer.
///
/// A value of this type holds between [`MIN_WIDE_TARGETS`] and
/// [`FORMAT_MAX_TARGETS`] targets, by ascending session, each with valid flags:
/// every way to build one checks it. A session has a target for its own
/// subscriptions, and one for each group that chose it ([`crate::topic::shared`]).
#[derive(PartialEq, Eq, Debug)]
pub struct WideTargets {
    packed: Vec<[u8; TARGET_BYTES]>,
    highest_qos: Qos,
    any_retain: bool,
}

impl WideTargets {
    /// Packs `targets`, which must come by ascending session.
    pub fn pack(targets: impl IntoIterator<Item = WideTarget>) -> Result<Self, RecipeError> {
        let targets = targets.into_iter();
        let mut packed = Vec::new();
        packed
            .try_reserve_exact(targets.size_hint().0.min(FORMAT_MAX_TARGETS))
            .map_err(|_| RecipeError::AllocationFailed)?;
        for target in targets.take(FORMAT_MAX_TARGETS + 1) {
            packed
                .try_reserve(1)
                .map_err(|_| RecipeError::AllocationFailed)?;
            packed.push(target.pack());
        }
        check_count(packed.len(), FORMAT_MAX_TARGETS)?;
        let (highest_qos, any_retain) = check_entries(&packed)?;
        Ok(Self {
            packed,
            highest_qos,
            any_retain,
        })
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.len() as u32).to_be_bytes());
        out.extend_from_slice(self.as_bytes());
    }

    fn decode(r: &mut Reader<'_>, max_targets: usize) -> Result<Self, RecipeError> {
        let count = r.u32()? as usize;
        check_count(count, max_targets)?;
        let (entries, _) = r.take(count * TARGET_BYTES)?.as_chunks();
        let (highest_qos, any_retain) = check_entries(entries)?;
        let mut packed = Vec::new();
        packed
            .try_reserve_exact(count)
            .map_err(|_| RecipeError::AllocationFailed)?;
        packed.extend_from_slice(entries);
        Ok(Self {
            packed,
            highest_qos,
            any_retain,
        })
    }

    /// How many targets, never zero.
    #[must_use]
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.packed.len()
    }

    /// The target of the delivery of this index.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<WideTarget> {
        self.packed.get(index).map(WideTarget::unpack)
    }

    /// The targets by ascending session, which is the order of their
    /// delivery indexes.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = WideTarget> + '_ {
        self.packed.iter().map(WideTarget::unpack)
    }

    /// The canonical bytes of the list, 17 for each target, without its count.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.packed.as_flattened()
    }
}

pub(crate) fn check_count(count: usize, max_targets: usize) -> Result<(), RecipeError> {
    if count < MIN_WIDE_TARGETS {
        return Err(RecipeError::InvalidField("noncanonical_wide_targets"));
    }
    let max = max_targets.min(FORMAT_MAX_TARGETS);
    if count > max {
        return Err(RecipeError::TooManyTargets { count, max });
    }
    Ok(())
}

/// Checks the flags and the order of a list; returns its highest QoS and
/// whether a target has RETAIN.
fn check_entries(entries: &[[u8; TARGET_BYTES]]) -> Result<(Qos, bool), RecipeError> {
    let mut highest_qos = Qos::AtMostOnce;
    let mut any_retain = false;
    let mut last = None;
    for entry in entries {
        let flags = entry[16];
        if flags & !(FLAG_QOS | FLAG_RETAIN) != 0 || flags & FLAG_QOS == FLAG_QOS {
            return Err(RecipeError::InvalidField("wide_target_flags"));
        }
        let target = WideTarget::unpack(entry);
        if last.is_some_and(|last| last > target.session) {
            return Err(RecipeError::InvalidField("wide_target_order"));
        }
        last = Some(target.session);
        highest_qos = highest_qos.max(target.effective_qos);
        any_retain |= target.retain;
    }
    Ok((highest_qos, any_retain))
}

/// What the three wide kinds have in common: what is published, what it costs
/// and to whom it goes.
#[derive(PartialEq, Eq, Debug)]
pub struct WideMessage {
    pub topic: SharedBytes,
    pub payload: PayloadRef,
    /// Counts of what the publication adds, not a weighted budget: the bytes
    /// of its payload, one reference to it for each target and for the
    /// retained value, one exchange if it was received at QoS 2, and one
    /// receipt. The recipe is refused with any other value.
    pub costs: Costs,
    pub targets: WideTargets,
}

impl WideMessage {
    /// Checks the message of a publication of this QoS and RETAIN flag, which
    /// opens `exchanges` inbound exchanges.
    fn check(&self, qos: Qos, retain: bool, exchanges: u64) -> Result<(), RecipeError> {
        if !crate::topic::valid_name(self.topic.as_slice()) {
            return Err(RecipeError::InvalidField("topic_name"));
        }
        if self.targets.highest_qos > qos {
            return Err(RecipeError::InvalidField("effective_qos"));
        }
        if self.targets.any_retain && !retain {
            return Err(RecipeError::InvalidField("final_retain"));
        }
        check_payload(
            self.payload,
            &self.costs,
            self.targets.len(),
            retain,
            exchanges,
        )
    }

    /// All but the targets.
    fn encode_head(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.topic.len() as u16).to_be_bytes());
        out.extend_from_slice(self.topic.as_slice());
        out.extend_from_slice(&self.payload.id.to_be_bytes());
        out.extend_from_slice(&self.payload.length.get().to_be_bytes());
        out.extend_from_slice(&self.costs.payload_bytes.get().to_be_bytes());
        out.extend_from_slice(&self.costs.references.get().to_be_bytes());
        out.extend_from_slice(&self.costs.exchange_slots.get().to_be_bytes());
        out.extend_from_slice(&self.costs.receipt_slots.get().to_be_bytes());
    }

    fn decode(
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        let topic_len = usize::from(r.u16()?);
        let topic = SharedBytes::copy_from(r.take(topic_len)?, max_topic)
            .map_err(|error| RecipeError::TopicTooLong(error.len))?;
        let (payload, costs) = decode_payload(r)?;
        Ok(Self {
            topic,
            payload,
            costs,
            targets: WideTargets::decode(r, max_targets)?,
        })
    }
}

/// Checks the payload and the costs of a publication to `targets` targets,
/// which opens `exchanges` inbound exchanges.
pub(crate) fn check_payload(
    payload: PayloadRef,
    costs: &Costs,
    targets: usize,
    retain: bool,
    exchanges: u64,
) -> Result<(), RecipeError> {
    // An empty retained payload clears the value: nothing refers to it.
    let retained = retain && payload.length != PayloadBytes::ZERO;
    if payload.length.get() > FORMAT_MAX_PAYLOAD_BYTES
        || costs.payload_bytes != payload.length
        || costs.references.get() != targets as u64 + u64::from(retained)
        || costs.exchange_slots.get() != exchanges
        || costs.receipt_slots.get() != 1
    {
        return Err(RecipeError::InvalidField("wide_costs"));
    }
    Ok(())
}

pub(crate) fn decode_payload(r: &mut Reader<'_>) -> Result<(PayloadRef, Costs), RecipeError> {
    let payload = PayloadRef {
        id: PayloadId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?,
        length: PayloadBytes::new(r.u64()?),
    };
    let costs = Costs {
        payload_bytes: PayloadBytes::new(r.u64()?),
        references: References::new(r.u64()?),
        exchange_slots: ExchangeSlots::new(r.u64()?),
        receipt_slots: ReceiptSlots::new(r.u64()?),
    };
    Ok((payload, costs))
}

/// A publication of the kinds 26 to 28, whatever wraps it.
#[derive(Clone, Copy, Debug)]
pub enum Wide<'a> {
    Admit(&'a WideAdmit),
    RetainedQos0(&'a WideRetainedQos0),
    Will(&'a WideWill),
}

impl<'a> Wide<'a> {
    #[must_use]
    pub const fn message(self) -> &'a WideMessage {
        match self {
            Self::Admit(value) => &value.message,
            Self::RetainedQos0(value) => &value.message,
            Self::Will(value) => &value.message,
        }
    }

    #[must_use]
    pub const fn publication(self) -> PublicationId {
        match self {
            Self::Admit(value) => value.publication,
            Self::RetainedQos0(value) => value.publication,
            Self::Will(value) => value.publication,
        }
    }
}

/// Kind 26: the admission of a QoS 1 or QoS 2 publication, without claims.
#[derive(PartialEq, Eq, Debug)]
pub struct WideAdmit {
    pub operation: OperationId,
    pub request: RequestId,
    pub publication: PublicationId,
    pub source: Source,
    pub route_revision: Revision,
    pub qos: Qos,
    pub retain: bool,
    pub message: WideMessage,
}

impl WideAdmit {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if self.source.exchange.session != self.source.session {
            return Err(RecipeError::ForeignExchange);
        }
        if self.qos == Qos::AtMostOnce {
            return Err(RecipeError::InvalidField("wide_admit_qos"));
        }
        let exchanges = u64::from(self.qos == Qos::ExactlyOnce);
        self.message.check(self.qos, self.retain, exchanges)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        self.encode_head(out);
        self.message.targets.encode(out);
    }

    /// The recipe from its kind to its costs.
    pub(crate) fn encode_head(&self, out: &mut Vec<u8>) {
        out.push(KIND_WIDE_ADMIT);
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
        self.message.encode_head(out);
    }

    pub(crate) fn decode(
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        let operation = r.operation()?;
        let request = RequestId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let publication =
            PublicationId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let session = SessionId::new(r.u64()?);
        Ok(Self {
            operation,
            request,
            publication,
            source: Source {
                session,
                session_revision: Revision::new(r.u64()?),
                packet_id: r.packet_id()?,
                exchange: ExchangeId {
                    session,
                    generation: ExchangeGeneration::new(r.u64()?),
                },
            },
            route_revision: Revision::new(r.u64()?),
            qos: r.qos()?,
            retain: r.boolean("retain")?,
            message: WideMessage::decode(r, max_targets, max_topic)?,
        })
    }
}

/// Kind 27: a retained QoS 0 publication. Like [`crate::retained::RetainedQos0`]
/// it has an order on its connection and neither packet identifier nor
/// exchange.
#[derive(PartialEq, Eq, Debug)]
pub struct WideRetainedQos0 {
    pub operation: OperationId,
    pub request: RequestId,
    pub publication: PublicationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub connection: ConnectionGeneration,
    pub ingress_order: u64,
    pub route_revision: Revision,
    pub message: WideMessage,
}

impl WideRetainedQos0 {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if self.ingress_order == 0 {
            return Err(RecipeError::InvalidField("ingress_order"));
        }
        self.message.check(Qos::AtMostOnce, true, 0)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        self.encode_head(out);
        self.message.targets.encode(out);
    }

    /// The recipe from its kind to its costs.
    pub(crate) fn encode_head(&self, out: &mut Vec<u8>) {
        out.push(KIND_WIDE_RETAINED_QOS0);
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.request.to_be_bytes());
        out.extend_from_slice(&self.publication.to_be_bytes());
        out.extend_from_slice(&self.session.to_be_bytes());
        out.extend_from_slice(&self.session_revision.to_be_bytes());
        out.extend_from_slice(&self.connection.to_be_bytes());
        out.extend_from_slice(&self.ingress_order.to_be_bytes());
        out.extend_from_slice(&self.route_revision.to_be_bytes());
        self.message.encode_head(out);
    }

    pub(crate) fn decode(
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        Ok(Self {
            operation: r.operation()?,
            request: RequestId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?,
            publication: PublicationId::from_be_slice(r.take(32)?)
                .map_err(|_| RecipeError::Truncated)?,
            session: SessionId::new(r.u64()?),
            session_revision: Revision::new(r.u64()?),
            connection: ConnectionGeneration::new(r.u64()?),
            ingress_order: r.u64()?,
            route_revision: Revision::new(r.u64()?),
            message: WideMessage::decode(r, max_targets, max_topic)?,
        })
    }
}

/// Kind 28: the publication of a Will, which consumes its intent. The recipe
/// does not hold the QoS the Will was armed with: the store compares the
/// QoS of the targets with its intent.
#[derive(PartialEq, Eq, Debug)]
pub struct WideWill {
    pub operation: OperationId,
    pub will: OperationId,
    /// The instant of the publication (`WillPublication::now`).
    pub now: MessageTime,
    pub publication: PublicationId,
    pub route_revision: Revision,
    pub retain: bool,
    pub message: WideMessage,
}

impl WideWill {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if self.message.topic.len() > MAX_WILL_TOPIC_BYTES {
            return Err(RecipeError::InvalidField("will_topic"));
        }
        if self.message.payload.length.get() > MAX_WILL_PAYLOAD_BYTES as u64 {
            return Err(RecipeError::InvalidField("will_payload"));
        }
        self.message.check(Qos::ExactlyOnce, self.retain, 0)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        self.encode_head(out);
        self.message.targets.encode(out);
    }

    /// The recipe from its kind to its costs.
    pub(crate) fn encode_head(&self, out: &mut Vec<u8>) {
        out.push(KIND_WIDE_WILL);
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.will.to_be_bytes());
        self.now.encode(out);
        out.extend_from_slice(&self.publication.to_be_bytes());
        out.extend_from_slice(&self.route_revision.to_be_bytes());
        out.push(u8::from(self.retain));
        self.message.encode_head(out);
    }

    pub(crate) fn decode(
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        Ok(Self {
            operation: r.operation()?,
            will: r.operation()?,
            now: MessageTime::decode(r)?,
            publication: PublicationId::from_be_slice(r.take(32)?)
                .map_err(|_| RecipeError::Truncated)?,
            route_revision: Revision::new(r.u64()?),
            retain: r.boolean("retain")?,
            message: WideMessage::decode(r, max_targets, max_topic.min(MAX_WILL_TOPIC_BYTES))?,
        })
    }
}
