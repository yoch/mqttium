//! Bounded subscription and outgoing QoS 1 data (ADR 0025).
use crate::command::DeliveryCause;
use crate::ids::{
    ConnectionKey, DeliveryId, EffectId, OperationId, OutboundPacketId, Revision, SessionId,
};
use crate::packet::{Qos, SharedBytes, TooLarge};
use crate::subscription_id::SubscriptionId;
use alloc::sync::Arc;

pub const MAX_FILTERS: usize = 8;
pub const MAX_SUBSCRIPTIONS: usize = 16_384;
pub const WORK_PAGE_LIMIT: u32 = 8;

/// Immutable bounded filters, cheaply cloned with a validated packet. The
/// capacity primitive is unchanged; this owns at most eight shared entries.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct FilterList<T>(Arc<[T]>);

impl<T: Clone> FilterList<T> {
    pub fn copy_from(items: &[T]) -> Result<Self, TooLarge> {
        if items.len() > MAX_FILTERS {
            return Err(TooLarge {
                len: items.len(),
                max: MAX_FILTERS,
            });
        }
        Ok(Self(Arc::from(items)))
    }

    #[must_use]
    pub fn as_slice(&self) -> &[T] {
        &self.0
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SubscriptionFilter {
    pub filter: SharedBytes,
    pub qos: Qos,
    pub options: SubscriptionOptions,
    /// That of the packet, which is the same for each of its filters.
    pub identifier: Option<SubscriptionId>,
}

/// Ordered packet-specific reason codes, with a fixed bounded representation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FilterResults {
    pub codes: [u8; MAX_FILTERS],
    pub len: u8,
}

impl FilterResults {
    pub fn new(codes: &[u8]) -> Result<Self, TooLarge> {
        if codes.len() > MAX_FILTERS {
            return Err(TooLarge {
                len: codes.len(),
                max: MAX_FILTERS,
            });
        }
        let mut result = Self {
            codes: [0; MAX_FILTERS],
            len: codes.len() as u8,
        };
        result.codes[..codes.len()].copy_from_slice(codes);
        Ok(result)
    }

    #[must_use]
    pub fn as_slice(&self) -> Option<&[u8]> {
        self.codes.get(..usize::from(self.len))
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SubscriptionChange {
    pub topic: SharedBytes,
    pub subscribe: bool,
}
/// New subscription semantics; legacy kind 3 retains its implicit QoS 1.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct GrantedSubscriptionChange {
    pub topic: SharedBytes,
    pub granted: Option<Qos>,
    pub options: SubscriptionOptions,
    pub identifier: Option<SubscriptionId>,
}
/// A publication occurrence in one live connection, with no MQTT identifier.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct VolatilePublicationId {
    pub source: ConnectionKey,
    pub ingress_order: u64,
}
/// Where a message comes from that is given at QoS 0 without being stored.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LiveOrigin {
    Volatile {
        publication: VolatilePublicationId,
    },
    /// The Will the operation `will` installed.
    Will {
        will: OperationId,
    },
    /// A copy of a retained message, which the operation `consumed` took out of
    /// the store.
    Copy {
        consumed: OperationId,
    },
    /// The broker, on a topic of its own (`$SYS`). `present`: the value that a
    /// new subscription is given, as it is given a retained message.
    Broker {
        present: bool,
    },
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Qos0Origin {
    Live(LiveOrigin),
    Consumed {
        delivery: DeliveryId,
        operation: OperationId,
    },
}
impl Qos0Origin {
    /// Whether it is a value that a new subscription is given, with RETAIN 1 in
    /// each version of the protocol (MQTT 3.1.1, MQTT-3.3.1-8).
    #[must_use]
    pub const fn is_present_value(self) -> bool {
        matches!(self, Self::Live(LiveOrigin::Broker { present: true }))
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Qos0DropReason {
    MessageExpired,
    NoSubscribers,
    DestinationAbsent,
    CapacityExceeded,
    PacketTooLarge,
    ConnectionClosed,
    OutputSaturated,
    /// A reload of the access rules took the right to read its topic while
    /// it waited.
    AccessRevoked,
    WriteFailed,
}
impl Qos0DropReason {
    pub const fn code(self) -> &'static str {
        match self {
            Self::MessageExpired => "message_expired",
            Self::NoSubscribers => "no_subscribers",
            Self::DestinationAbsent => "destination_absent",
            Self::CapacityExceeded => "capacity_exceeded",
            Self::PacketTooLarge => "packet_too_large",
            Self::ConnectionClosed => "connection_closed",
            Self::OutputSaturated => "output_saturated",
            Self::AccessRevoked => "access_revoked",
            Self::WriteFailed => "write_failed",
        }
    }
}

/// Why the owner ended a claimed QoS 1 or 2 delivery without sending it
/// (ADR 0025, amendment of 21 November 2026). The obligation ends through
/// its guarded `FinishDelivery`; no PUBLISH and no acknowledgement exist. One
/// kept in memory for its session has none, and just goes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum DeliveryDiscardReason {
    /// The only encoding of its PUBLISH exceeds the Maximum Packet Size of
    /// the receiving connection (MQTT-3.1.2-25).
    PacketTooLarge,
    /// The client of a session kept in memory has lost the right to read the
    /// topic since the message was accepted.
    AccessRevoked,
}
impl DeliveryDiscardReason {
    pub const fn code(self) -> &'static str {
        match self {
            Self::PacketTooLarge => "packet_too_large",
            Self::AccessRevoked => "access_revoked",
        }
    }
}

/// Durable intent that a QoS 1 or 2 delivery may have begun. It is not proof of
/// socket write or peer receipt. Its operation is also its slot generation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct DeliveryClaim {
    pub operation: OperationId,
    pub packet_id: OutboundPacketId,
    /// Positive PUBREC committed. The next transmission is PUBREL.
    pub await_pubcomp: bool,
}

impl DeliveryClaim {
    #[must_use]
    pub const fn valid_for(self, qos: Qos) -> bool {
        !matches!(qos, Qos::AtMostOnce) && (!self.await_pubcomp || matches!(qos, Qos::ExactlyOnce))
    }
}

/// An immutable association of a validated PUBACK observation with one
/// outgoing occurrence (ADR 0028). The Packet Identifier is recyclable;
/// none of these causal identities is. The connection and packet number
/// travel in `Input::ObservedPuback` alongside this target.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PubackTarget {
    pub delivery: DeliveryId,
    pub claim: OperationId,
    pub frame: EffectId,
}

/// The `order_rev` of a delivery whose commit is not known. It is the lowest
/// one, and that of no commit.
pub const NO_ORDER_REV: Revision = Revision::new(0);

/// The place of a delivery in the work of its session. A session is served in
/// this order: that of the commits, and that of the identities within one.
///
/// A publication does not always commit in the order of its identity: that of
/// a Will is chosen when the Will is armed, long before it is published.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct WorkCursor {
    /// The revision at which the store committed the delivery; for a page of
    /// a retained replay, that of the subscription it answers.
    pub order_rev: Revision,
    pub delivery: DeliveryId,
}

impl WorkCursor {
    /// The place of a delivery whose commit is not known: before every one
    /// whose commit is.
    #[must_use]
    pub const fn unordered(delivery: DeliveryId) -> Self {
        Self {
            order_rev: NO_ORDER_REV,
            delivery,
        }
    }
}

/// A coherent bounded work read; payload is loaded only for online work,
/// never repeated in the startup metadata inventory.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct WorkItem {
    /// With `delivery`, the place of this item (`cursor`).
    pub order_rev: Revision,
    pub delivery: DeliveryId,
    pub target: SessionId,
    pub target_revision: Revision,
    pub qos: Qos,
    pub cause: DeliveryCause,
    pub retain: bool,
    pub expiry: Option<crate::message_expiry::MessageExpiry>,
    /// Those of the message, with the Subscription Identifiers of this copy.
    pub properties: Option<Arc<crate::properties::PublishProperties>>,
    pub topic: SharedBytes,
    pub payload: SharedBytes,
    pub claim: Option<DeliveryClaim>,
}

impl WorkItem {
    #[must_use]
    pub const fn cursor(&self) -> WorkCursor {
        WorkCursor {
            order_rev: self.order_rev,
            delivery: self.delivery,
        }
    }
}

/// MQTT 5 subscription options excluding QoS.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct SubscriptionOptions(u8);
impl SubscriptionOptions {
    pub const DEFAULT: Self = Self(0);
    #[must_use]
    pub const fn from_bits(bits: u8) -> Option<Self> {
        if bits & 0xc3 != 0 || (bits >> 4) & 3 == 3 {
            None
        } else {
            Some(Self(bits))
        }
    }
    #[must_use]
    pub const fn bits(self) -> u8 {
        self.0
    }
    #[must_use]
    pub const fn retain_as_published(self) -> bool {
        self.0 & 8 != 0
    }
    #[must_use]
    pub const fn retain_handling(self) -> u8 {
        (self.0 >> 4) & 3
    }
    #[must_use]
    pub const fn no_local(self) -> bool {
        self.0 & 4 != 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{LogicalOwnerId, PublicationId, PublicationSeq, RunEpoch, StoreIncarnation};

    /// The commit comes first, whatever the identities; those of one commit
    /// follow their identities.
    #[test]
    fn work_follows_the_order_of_the_commits() {
        let place = |order_rev, publication, index| WorkCursor {
            order_rev: Revision::new(order_rev),
            delivery: DeliveryId {
                publication: PublicationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(1),
                    LogicalOwnerId::new(0),
                    PublicationSeq::new(publication),
                ),
                index,
            },
        };
        let ordered = [
            place(3, 9, 7),
            place(4, 2, 0),
            place(4, 2, 1),
            place(4, 5, 0),
            place(256, 1, 0),
        ];
        assert!(ordered.is_sorted_by(|a, b| a < b));
        for known in ordered {
            assert!(WorkCursor::unordered(ordered[0].delivery) < known);
        }
    }
}
