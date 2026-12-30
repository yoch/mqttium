//! Validated packets and frames of the S0 subset (DEM-008, DEM-022).
//!
//! The decoder turns bytes into these values only after validation; a
//! malformed scenario supplies bytes and never builds an impossible value
//! here. The subset includes durable incoming QoS 1 and QoS 2.

use alloc::sync::Arc;
use alloc::vec::Vec;

use crate::ids::{InboundPacketId, OutboundPacketId};
use crate::outcome::RejectReason;
use crate::pubsub::{FilterList, FilterResults, SubscriptionFilter};

/// MQTT quality of service.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Qos {
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
}

impl Qos {
    /// Decodes the two-bit wire value; `3` is not a QoS.
    #[must_use]
    pub const fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::AtMostOnce),
            1 => Some(Self::AtLeastOnce),
            2 => Some(Self::ExactlyOnce),
            _ => None,
        }
    }

    /// The wire value.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        self as u8
    }
}

/// The slice exceeds the bound given by the caller.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TooLarge {
    pub len: usize,
    pub max: usize,
}

/// Immutable shared bytes: a payload or a topic name.
///
/// Cloning shares the same allocation. No method mutates the content, and
/// the inner `Arc` is private, so immutability is a property of this wrapper
/// rather than a convention (DEM-009). The physical cost stays charged until
/// the last clone is dropped; each clone has its own reference cost.
#[derive(Clone)]
pub struct SharedBytes(Storage);

/// Where the content lives. Equality, order and `Debug` read the content
/// only, never the storage.
#[derive(Clone)]
enum Storage {
    /// An allocation of its own.
    Whole(Arc<[u8]>),
    /// The tail of a received frame: the payload shares the frame's
    /// allocation instead of being copied out of it. One thin pointer, so
    /// that the value keeps the size of an `Arc<[u8]>`.
    Tail(Arc<FrameTail>),
}

/// A received frame and where its shared tail starts.
struct FrameTail {
    frame: Vec<u8>,
    start: usize,
}

impl core::borrow::Borrow<[u8]> for SharedBytes {
    #[inline]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for SharedBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for SharedBytes {}

impl PartialOrd for SharedBytes {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SharedBytes {
    #[inline]
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl core::fmt::Debug for SharedBytes {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("SharedBytes")
            .field(&self.as_slice())
            .finish()
    }
}

impl SharedBytes {
    /// Copies `bytes` once into shared storage, refusing more than `max`.
    pub fn copy_from(bytes: &[u8], max: usize) -> Result<Self, TooLarge> {
        if bytes.len() > max {
            return Err(TooLarge {
                len: bytes.len(),
                max,
            });
        }
        Ok(Self(Storage::Whole(Arc::from(bytes))))
    }

    /// Takes `frame` and shares its bytes from `start` to its end, without
    /// copying them, refusing more than `max`. The frame's whole
    /// allocation stays alive as long as a clone does, while budgets count
    /// only the shared content. The broker's decoder (`decode_frame`)
    /// therefore shares a frame only when the bytes before `start` are at
    /// most 64 or at most a quarter of the content: the memory no budget
    /// counts is bounded by max(64 bytes, 25 % of the content) per frame.
    /// A `start` beyond the end gives the empty content.
    pub fn tail_of(frame: Vec<u8>, start: usize, max: usize) -> Result<Self, TooLarge> {
        let len = frame.len().saturating_sub(start);
        if len > max {
            return Err(TooLarge { len, max });
        }
        let start = start.min(frame.len());
        Ok(Self(Storage::Tail(Arc::new(FrameTail { frame, start }))))
    }

    /// The content.
    #[inline]
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match &self.0 {
            Storage::Whole(bytes) => bytes,
            Storage::Tail(tail) => &tail.frame[tail.start..],
        }
    }

    /// Length in bytes.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    /// Whether the content is empty.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    /// How many values share the allocation, this one included.
    #[must_use]
    pub fn holders(&self) -> usize {
        match &self.0 {
            Storage::Whole(bytes) => Arc::strong_count(bytes),
            Storage::Tail(tail) => Arc::strong_count(tail),
        }
    }

    /// Whether both values share one allocation.
    #[must_use]
    pub fn shares_storage_with(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Storage::Whole(a), Storage::Whole(b)) => Arc::ptr_eq(a, b),
            (Storage::Tail(a), Storage::Tail(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

/// A validated packet received from a client.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum InboundPacket {
    /// CONNECT resuming a session prepared by the fixture.
    ConnectResume { client_id: SharedBytes },
    /// PUBLISH. `packet_id` is present exactly when `qos` is above zero.
    Publish {
        topic: SharedBytes,
        qos: Qos,
        retain: bool,
        dup: bool,
        packet_id: Option<InboundPacketId>,
        /// Original receipt observation, anchored by the clock adapter.
        expiry: Option<crate::message_expiry::MessageExpiry>,
        /// Optional MQTT 5 PUBLISH application properties (ADR 0053).
        properties: Option<Arc<crate::properties::PublishProperties>>,
        payload: SharedBytes,
    },
    /// PUBREL of an inbound QoS 2 exchange.
    Pubrel { packet_id: InboundPacketId },
    /// A validated MQTT PINGREQ, without a body.
    Pingreq,
    Subscribe {
        packet_id: InboundPacketId,
        filters: FilterList<SubscriptionFilter>,
        /// Authorization facts attached by the transport adapter. Bit i
        /// denies filter i; the wire decoder starts with an empty mask.
        denied: u8,
    },
    Unsubscribe {
        packet_id: InboundPacketId,
        filters: FilterList<SharedBytes>,
    },
    /// The decoder accepts only the MQTT 5 PUBACK reason-code domain.
    Puback {
        packet_id: OutboundPacketId,
        reason: u8,
    },
    /// Acknowledgement of a broker-originated QoS 2 exchange.
    Qos2Ack {
        kind: Qos2Ack,
        packet_id: OutboundPacketId,
        reason: u8,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Qos2Ack {
    Pubrec,
    Pubcomp,
}

impl Qos2Ack {
    #[must_use]
    pub const fn accepts(self, reason: u8) -> bool {
        match self {
            Self::Pubrec => matches!(
                reason,
                0 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
            ),
            Self::Pubcomp => matches!(reason, 0 | 0x92),
        }
    }
}

/// Outcome carried by a PUBREC or PUBCOMP of the subset.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AckReason {
    Success,
    /// PUBCOMP for a PUBREL whose identifier is not in use.
    PacketIdentifierNotFound,
    /// PUBREC refusing the admission for lack of capacity (MQTT 5
    /// section 3.5.2.1, reason code 0x97). It answers a certain rejection
    /// for `CapacityExceeded` and no other: it tells the client that a
    /// quota is the cause.
    QuotaExceeded,
    /// PUBREC refusing an admission that is valid and that the broker
    /// does not accept (MQTT 5 section 3.5.2.1, reason code 0x83,
    /// "Implementation specific error: the PUBLISH is valid but the
    /// receiver does not accept it"). It answers the certain rejections
    /// in which no quota is involved: `Fenced`, `PreconditionFailed` and
    /// `EpochClosed`.
    ImplementationSpecificError,
    /// PUBREC refusing a PUBLISH its client may not write on that topic
    /// (MQTT 5 section 3.5.2.1, reason code 0x87). Nothing was admitted and
    /// the exchange ends. MQTT 3.1.1 has no reason code: the PUBREC is the
    /// plain one and the publication is routed nowhere.
    NotAuthorized,
    /// PUBREC refusing a payload over `message_size_limit` (0x97 in MQTT 5).
    /// Unlike [`Self::QuotaExceeded`] it would be refused at every attempt:
    /// MQTT 3.1.1 answers it as it does a refused right, since a client whose
    /// connection is closed instead sends the message again at each return.
    OverSizeLimit,
}

impl AckReason {
    /// The reason of the PUBREC that refuses an admission the store
    /// certainly rejected. Nothing was admitted, the exchange ends and the
    /// Packet Identifier is free again (MQTT 5 section 4.3.3).
    #[must_use]
    pub const fn refusing(rejection: RejectReason) -> Self {
        match rejection {
            RejectReason::CapacityExceeded(_) | RejectReason::SessionCapacityExceeded => {
                Self::QuotaExceeded
            }
            RejectReason::Fenced
            | RejectReason::PreconditionFailed
            | RejectReason::EpochClosed
            | RejectReason::OwnerMismatch => Self::ImplementationSpecificError,
        }
    }
}

/// PUBACK reasons implemented by the incoming QoS 1 receiver. Kept separate
/// from PUBCOMP: Packet Identifier not found (0x92) is not valid in PUBACK.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PubackReason {
    Success,
    /// The publication was accepted and matched no subscription (MQTT 5
    /// section 3.4.2.1, reason code 0x10; record 0049). A PUBACK only: the
    /// PUBREC of such a publication stays the plain success, as the
    /// reference broker's does.
    NoMatchingSubscribers,
    QuotaExceeded,
    ImplementationSpecificError,
    /// The client may not write on that topic (MQTT 5 section 3.4.2.1,
    /// reason code 0x87): the publication is routed nowhere. MQTT 3.1.1 has
    /// no reason code: the PUBACK is the plain one.
    NotAuthorized,
    /// The payload is over `message_size_limit`: 0x97 in MQTT 5, the plain
    /// PUBACK in MQTT 3.1.1 (see [`AckReason::OverSizeLimit`]).
    OverSizeLimit,
}

impl PubackReason {
    /// Whether the PUBACK accepts the publication.
    #[must_use]
    pub const fn is_success(self) -> bool {
        matches!(self, Self::Success | Self::NoMatchingSubscribers)
    }

    #[must_use]
    pub const fn refusing(rejection: RejectReason) -> Self {
        match rejection {
            RejectReason::CapacityExceeded(_) | RejectReason::SessionCapacityExceeded => {
                Self::QuotaExceeded
            }
            RejectReason::Fenced
            | RejectReason::PreconditionFailed
            | RejectReason::EpochClosed
            | RejectReason::OwnerMismatch => Self::ImplementationSpecificError,
        }
    }

    /// MQTT 5 section 3.4.2.1. No reason belonging only to another ACK can
    /// be represented by this type.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        match self {
            Self::Success => 0,
            Self::NoMatchingSubscribers => 0x10,
            Self::QuotaExceeded | Self::OverSizeLimit => 0x97,
            Self::ImplementationSpecificError => 0x83,
            Self::NotAuthorized => 0x87,
        }
    }
}

/// A frame the core may make eligible on a connection.
///
/// PUBREC and PUBCOMP answer the client's exchange, so they carry the
/// client's Packet Identifier space.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OutboundFrame {
    Suback {
        packet_id: InboundPacketId,
        results: FilterResults,
    },
    Unsuback {
        packet_id: InboundPacketId,
        results: FilterResults,
    },
    /// Response to a validated PINGREQ on a connected session.
    Pingresp,
    Connack {
        session_present: bool,
    },
    Puback {
        packet_id: InboundPacketId,
        reason: PubackReason,
    },
    Pubrec {
        packet_id: InboundPacketId,
        reason: AckReason,
    },
    Pubcomp {
        packet_id: InboundPacketId,
        reason: AckReason,
    },
    Pubrel {
        packet_id: OutboundPacketId,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capacity::Resource;

    // MQTT 5 section 3.5.2.1: a refusal says that a quota is exceeded only
    // when one is.
    #[test]
    fn a_refusal_names_a_quota_only_for_a_lack_of_capacity() {
        for resource in [
            Resource::PayloadBytes,
            Resource::References,
            Resource::ExchangeSlots,
            Resource::ReceiptSlots,
        ] {
            assert_eq!(
                AckReason::refusing(RejectReason::CapacityExceeded(resource)),
                AckReason::QuotaExceeded,
                "{resource:?}"
            );
        }
        for rejection in [
            RejectReason::Fenced,
            RejectReason::PreconditionFailed,
            RejectReason::EpochClosed,
        ] {
            assert_eq!(
                AckReason::refusing(rejection),
                AckReason::ImplementationSpecificError,
                "{rejection:?}: no quota is involved"
            );
        }
    }

    // Record 0081: a PUBLISH without the write right is refused with 0x87,
    // a reason both acknowledgements may carry, and never a success.
    #[test]
    fn not_authorized_is_a_refusal_with_0x87() {
        assert_eq!(PubackReason::NotAuthorized.to_wire(), 0x87);
        assert!(!PubackReason::NotAuthorized.is_success());
        assert!(Qos2Ack::Pubrec.accepts(0x87));
        assert!(!Qos2Ack::Pubcomp.accepts(0x87));
        assert_ne!(
            AckReason::NotAuthorized,
            AckReason::ImplementationSpecificError
        );
    }

    // Record 0049: 0x10 is a success of the PUBACK, and no refusal maps to
    // it.
    #[test]
    fn no_matching_subscribers_is_a_success_and_never_a_refusal() {
        assert_eq!(PubackReason::NoMatchingSubscribers.to_wire(), 0x10);
        assert!(PubackReason::NoMatchingSubscribers.is_success());
        assert!(PubackReason::Success.is_success());
        for refusal in [
            PubackReason::QuotaExceeded,
            PubackReason::ImplementationSpecificError,
        ] {
            assert!(!refusal.is_success(), "{refusal:?}");
        }
        for rejection in [
            RejectReason::CapacityExceeded(Resource::PayloadBytes),
            RejectReason::SessionCapacityExceeded,
            RejectReason::Fenced,
            RejectReason::PreconditionFailed,
            RejectReason::EpochClosed,
        ] {
            assert!(!PubackReason::refusing(rejection).is_success());
        }
    }

    #[test]
    fn qos_wire_values_are_closed() {
        for value in 0..=2 {
            assert_eq!(Qos::from_wire(value).map(Qos::to_wire), Some(value));
        }
        assert_eq!(Qos::from_wire(3), None);
    }

    #[test]
    fn shared_bytes_respect_the_bound_and_share_storage() {
        assert_eq!(
            SharedBytes::copy_from(b"abc", 2),
            Err(TooLarge { len: 3, max: 2 })
        );
        let payload = SharedBytes::copy_from(b"abc", 3).expect("fits");
        let reference = payload.clone();
        assert!(payload.shares_storage_with(&reference));
        assert_eq!(payload.holders(), 2);
        assert_eq!(reference.as_slice(), b"abc");
        let copy = SharedBytes::copy_from(b"abc", 3).expect("fits");
        assert_eq!(copy, payload);
        assert!(!copy.shares_storage_with(&payload));
        drop(reference);
        assert_eq!(payload.holders(), 1);
    }

    #[test]
    fn a_frame_tail_is_shared_without_a_copy_and_compares_by_content() {
        use core::fmt::Write;
        let frame = b"\x00\x01tpayload".to_vec();
        assert_eq!(
            SharedBytes::tail_of(frame.clone(), 3, 6),
            Err(TooLarge { len: 7, max: 6 })
        );
        let tail = SharedBytes::tail_of(frame.clone(), 3, 7).expect("fits");
        assert_eq!(tail.as_slice(), b"payload");
        assert_eq!(tail.len(), 7);
        let copy = SharedBytes::copy_from(b"payload", 7).expect("fits");
        assert_eq!(tail, copy);
        assert_eq!(tail.cmp(&copy), core::cmp::Ordering::Equal);
        let (mut shown_tail, mut shown_copy) = (String::new(), String::new());
        write!(shown_tail, "{tail:?}").expect("formats");
        write!(shown_copy, "{copy:?}").expect("formats");
        assert_eq!(shown_tail, shown_copy);
        assert!(tail.shares_storage_with(&tail.clone()));
        let other = tail.clone();
        assert_eq!(tail.holders(), 2);
        drop(other);
        assert_eq!(tail.holders(), 1);
        assert!(!tail.shares_storage_with(&copy));
        let empty = SharedBytes::tail_of(frame, 99, 0).expect("empty");
        assert!(empty.is_empty());
        // Either storage fits the size of one `Arc<[u8]>`.
        assert_eq!(size_of::<SharedBytes>(), size_of::<Arc<[u8]>>());
    }
}
