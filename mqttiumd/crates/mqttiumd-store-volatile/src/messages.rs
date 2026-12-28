//! The stored messages: one row for a publication, its content and its
//! deliveries.

use std::ops::Bound;
use std::sync::Arc;

use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::flat_map::shared::ScopedSharedMap;
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, OperationSeq, OutboundPacketId, PayloadId, PayloadSeq, PublicationId,
    Revision, SessionId,
};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_store_api::{
    ObligationPhase, ObligationRecord, OutboundRecord, PublicationRecord, publication_bytes,
};

use crate::content::Content;
use crate::tables::VSession;

pub(crate) type Messages = ScopedSharedMap<PublicationId, Message>;

/// The contents of the messages whose RETAIN flag is set: the copies of a
/// retained message share its content.
pub(crate) type SharedContents = ScopedSharedMap<PayloadId, SharedContent>;

/// The operation that claimed a delivery, where it is not the one that stored
/// the message.
pub(crate) type Claims = ScopedSharedMap<DeliveryId, OperationId>;

/// A message. It does not have its own identity, which its methods ask for.
#[derive(Clone, Debug)]
pub(crate) struct Message {
    /// The numbers of its operation and of its payload, both of its scope
    /// unless `More::names` says others.
    operation: OperationSeq,
    payload: PayloadSeq,
    pub source: SessionId,
    /// The revision of the commit that made its deliveries.
    pub order_rev: Revision,
    pub topic: SharedBytes,
    /// `Apart` if nobody holds it any more, or if the RETAIN flag is set.
    pub content: Content,
    /// Its delivery of the lowest index, until that one ends.
    first: Option<(u32, Delivery)>,
    pub qos: Qos,
    pub retain: bool,
    more: Option<Box<More>>,
}

/// What few messages have.
#[derive(Clone, Debug, Default)]
struct More {
    properties: Option<Arc<PublishProperties>>,
    expiry: Option<MessageExpiry>,
    names: Option<Box<Names>>,
    /// The deliveries after the first, by index.
    deliveries: OrderedMap<u32, Delivery>,
}

#[derive(Clone, Debug)]
struct Names {
    operation: OperationId,
    payload: PayloadId,
    /// The retained message it is a copy of.
    retained_version: Option<PublicationId>,
    /// The number of its own content in the file.
    number: u64,
}

/// A live delivery of a message, to its session as it is.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Delivery {
    /// The place of the session in its table, which it keeps as long as it
    /// has a delivery.
    pub target: u32,
    /// That of its claim, if it is claimed.
    pub packet_id: Option<OutboundPacketId>,
    pub stage: Stage,
    pub retain: bool,
}

/// The QoS of a delivery, and whether it waits for a PUBCOMP.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Stage {
    AtMostOnce,
    AtLeastOnce,
    ExactlyOnce,
    AwaitPubcomp,
}

impl Stage {
    pub(crate) const fn qos(self) -> Qos {
        match self {
            Self::AtMostOnce => Qos::AtMostOnce,
            Self::AtLeastOnce => Qos::AtLeastOnce,
            Self::ExactlyOnce | Self::AwaitPubcomp => Qos::ExactlyOnce,
        }
    }
}

impl From<Qos> for Stage {
    #[inline]
    fn from(qos: Qos) -> Self {
        match qos {
            Qos::AtMostOnce => Self::AtMostOnce,
            Qos::AtLeastOnce => Self::AtLeastOnce,
            Qos::ExactlyOnce => Self::ExactlyOnce,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SharedContent {
    /// Its number in the file: the revision of the commit that stored it. A
    /// commit stores one content at most.
    pub number: u64,
    pub content: Content,
    /// How many deliveries and retained values hold it.
    pub holders: u64,
}

impl SharedContent {
    #[inline]
    pub(crate) fn held(&self) -> HeldContent<'_> {
        HeldContent {
            number: self.number,
            content: &self.content,
            holders: self.holders,
        }
    }
}

/// The content of a message, wherever it is.
#[derive(Clone, Copy)]
pub(crate) struct HeldContent<'a> {
    pub number: u64,
    pub content: &'a Content,
    pub holders: u64,
}

impl Message {
    /// The message `id`, without a content nor a delivery.
    #[inline]
    pub(crate) fn new(
        id: PublicationId,
        (operation, payload): (OperationId, PayloadId),
        source: SessionId,
        topic: SharedBytes,
        (qos, retain): (Qos, bool),
        order_rev: Revision,
    ) -> Self {
        let mut message = Self {
            operation: operation.sequence(),
            payload: payload.sequence(),
            source,
            order_rev,
            topic,
            content: Content::Apart,
            first: None,
            qos,
            retain,
            more: None,
        };
        if operation.scope() != id.scope() || payload.scope() != id.scope() {
            let names = message.names(id);
            (names.operation, names.payload) = (operation, payload);
        }
        message
    }

    /// The copy `id` that `operation` makes of this message, the retained
    /// `version`, without its delivery.
    pub(crate) fn copy(
        &self,
        id: PublicationId,
        operation: OperationId,
        version: PublicationId,
        order_rev: Revision,
    ) -> Self {
        let mut copy = Self::new(
            id,
            (operation, self.payload(version)),
            self.source,
            self.topic.clone(),
            (self.qos, true),
            order_rev,
        );
        copy.names(id).retained_version = Some(version);
        copy.set_properties(self.properties().cloned());
        copy.set_expiry(self.expiry());
        copy
    }

    #[cold]
    fn names(&mut self, id: PublicationId) -> &mut Names {
        let names = Names {
            operation: self.operation(id),
            payload: self.payload(id),
            retained_version: None,
            number: self.number(),
        };
        let more = self.more.get_or_insert_default();
        more.names.get_or_insert_with(|| Box::new(names))
    }

    fn named(&self) -> Option<&Names> {
        self.more.as_ref()?.names.as_deref()
    }

    #[inline]
    pub(crate) fn operation(&self, id: PublicationId) -> OperationId {
        self.named().map_or_else(
            || OperationId::from_parts(id.scope(), self.operation),
            |names| names.operation,
        )
    }

    #[inline]
    pub(crate) fn payload(&self, id: PublicationId) -> PayloadId {
        self.named().map_or_else(
            || PayloadId::from_parts(id.scope(), self.payload),
            |names| names.payload,
        )
    }

    #[inline]
    pub(crate) fn retained_version(&self) -> Option<PublicationId> {
        self.named().and_then(|names| names.retained_version)
    }

    pub(crate) fn set_retained_version(&mut self, id: PublicationId, version: PublicationId) {
        self.names(id).retained_version = Some(version);
    }

    /// The number of its own content in the file: that of the commit, but in
    /// a file that an older build wrote.
    #[inline]
    fn number(&self) -> u64 {
        self.named()
            .map_or(self.order_rev.get(), |names| names.number)
    }

    /// Its deliveries are of the commit `order_rev`, its content is not.
    pub(crate) fn set_order_rev(&mut self, id: PublicationId, order_rev: Revision) {
        if !matches!(self.content, Content::Apart) && self.order_rev != order_rev {
            self.names(id);
        }
        self.order_rev = order_rev;
    }

    #[inline]
    pub(crate) fn expiry(&self) -> Option<MessageExpiry> {
        self.more.as_ref()?.expiry
    }

    pub(crate) fn set_expiry(&mut self, expiry: Option<MessageExpiry>) {
        if expiry.is_some() {
            self.more.get_or_insert_default().expiry = expiry;
        }
    }

    #[inline]
    pub(crate) fn properties(&self) -> Option<&Arc<PublishProperties>> {
        self.more.as_ref()?.properties.as_ref()
    }

    pub(crate) fn set_properties(&mut self, properties: Option<Arc<PublishProperties>>) {
        if properties.is_some() {
            self.more.get_or_insert_default().properties = properties;
        }
    }

    /// What it holds beside its content (`publication_bytes`).
    #[inline]
    pub(crate) fn own_bytes(&self) -> u64 {
        publication_bytes(self.topic.as_slice(), self.properties().map(Arc::as_ref))
    }

    /// Its content, unless it has left.
    #[inline]
    pub(crate) fn held<'a>(
        &'a self,
        id: PublicationId,
        shared: &'a SharedContents,
    ) -> Option<HeldContent<'a>> {
        if let Content::Apart = self.content {
            return shared.get(&self.payload(id)).map(SharedContent::held);
        }
        self.own_content()
    }

    /// Its content, if it is in its row.
    #[inline]
    pub(crate) fn own_content(&self) -> Option<HeldContent<'_>> {
        (!matches!(self.content, Content::Apart)).then(|| HeldContent {
            number: self.number(),
            content: &self.content,
            holders: self.count() as u64,
        })
    }

    pub(crate) fn record(&self, id: PublicationId) -> PublicationRecord {
        PublicationRecord {
            expiry: self.expiry(),
            properties: self.properties().cloned(),
            retained_version: self.retained_version(),
            operation: self.operation(id),
            source: self.source,
            topic: self.topic.as_slice().to_vec(),
            qos: self.qos,
            retain: self.retain,
            payload: self.payload(id),
        }
    }

    /// The number of its live deliveries.
    #[inline]
    pub(crate) fn count(&self) -> usize {
        let more = self.more.as_ref().map_or(0, |more| more.deliveries.len());
        usize::from(self.first.is_some()) + more
    }

    /// Its live deliveries whose index is more than `after`, or all, in order.
    pub(crate) fn deliveries_after(
        &self,
        after: Option<u32>,
    ) -> impl Iterator<Item = (u32, &Delivery)> + '_ {
        let first = self.first.iter().map(|(index, delivery)| (index, delivery));
        let first = first.filter(move |(index, _)| Some(**index) > after);
        let more = self.more.iter().flat_map(move |more| {
            (more.deliveries).from(after.as_ref().map_or(Bound::Unbounded, Bound::Excluded))
        });
        (first.chain(more)).map(|(index, delivery)| (*index, delivery))
    }

    #[inline]
    pub(crate) fn delivery(&self, index: u32) -> Option<&Delivery> {
        match &self.first {
            Some((first, delivery)) if *first == index => Some(delivery),
            _ => self.more.as_ref()?.deliveries.get(&index),
        }
    }

    #[inline]
    pub(crate) fn delivery_mut(&mut self, index: u32) -> Option<&mut Delivery> {
        match &mut self.first {
            Some((first, delivery)) if *first == index => Some(delivery),
            _ => self.more.as_mut()?.deliveries.get_mut(&index),
        }
    }

    /// Adds a delivery of a message that has lost none.
    #[inline]
    pub(crate) fn add_delivery(&mut self, index: u32, delivery: Delivery) {
        let Some(first) = &mut self.first else {
            self.first = Some((index, delivery));
            return;
        };
        let mut further = (index, delivery);
        if index < first.0 {
            std::mem::swap(first, &mut further);
        }
        let more = self.more.get_or_insert_default();
        more.deliveries.insert(further.0, further.1);
    }

    #[inline]
    pub(crate) fn end_delivery(&mut self, index: u32) -> Option<Delivery> {
        if let Some((_, delivery)) = self.first.take_if(|(first, _)| *first == index) {
            return Some(delivery);
        }
        self.more.as_mut()?.deliveries.remove(&index)
    }

    /// The row of `delivery`, which is to `session`.
    pub(crate) fn obligation(
        &self,
        delivery: &Delivery,
        (target, session): &(SessionId, VSession),
    ) -> ObligationRecord {
        ObligationRecord {
            retain: delivery.retain,
            target: *target,
            target_revision: session.revision,
            qos: delivery.stage.qos(),
            cause: self.cause(),
            phase: match delivery.stage {
                Stage::AwaitPubcomp => ObligationPhase::AwaitPubcomp,
                _ => ObligationPhase::Pending,
            },
            order_rev: self.order_rev,
        }
    }

    /// Why its deliveries were made.
    #[inline]
    pub(crate) fn cause(&self) -> DeliveryCause {
        match self.retained_version() {
            Some(_) => DeliveryCause::RetainedReplay,
            None => DeliveryCause::LiveExact,
        }
    }

    /// The claim of `delivery`, which is `id`, to `session`.
    pub(crate) fn claim(
        &self,
        id: DeliveryId,
        delivery: &Delivery,
        claims: &Claims,
        (target, session): &(SessionId, VSession),
    ) -> Option<OutboundRecord> {
        Some(OutboundRecord {
            target: *target,
            target_revision: session.revision,
            packet_id: delivery.packet_id?,
            claim: self.claimant(id, claims),
        })
    }

    /// The operation that claimed the delivery `id`, which is claimed.
    #[inline]
    pub(crate) fn claimant(&self, id: DeliveryId, claims: &Claims) -> OperationId {
        let other = claims.get(&id).copied();
        other.unwrap_or_else(|| self.operation(id.publication))
    }
}

/// The live deliveries of `messages`.
pub(crate) fn deliveries(
    messages: &Messages,
) -> impl Iterator<Item = (DeliveryId, &Message, &Delivery)> + '_ {
    messages.iter().flat_map(|(publication, message)| {
        (message.deliveries_after(None))
            .map(move |(index, delivery)| (DeliveryId { publication, index }, message, delivery))
    })
}

/// Every content, with its identity.
pub(crate) fn contents<'a>(
    messages: &'a Messages,
    shared: &'a SharedContents,
) -> impl Iterator<Item = (PayloadId, HeldContent<'a>)> + 'a {
    let own = messages.iter();
    own.filter_map(|(id, message)| Some((message.payload(id), message.own_content()?)))
        .chain(shared.iter().map(|(id, row)| (id, row.held())))
}

#[cfg(test)]
mod tests;
