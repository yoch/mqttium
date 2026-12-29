//! The stored messages: one row for a publication, its content and its
//! deliveries. What never changes of it is behind a pointer, and leaves the
//! memory once the file holds it for good (`content`).

use std::ops::Bound;
use std::sync::Arc;

use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::flat_map::shared::{ScopedSharedMap, Walk};
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, OperationSeq, OutboundPacketId, PayloadId, PayloadSeq, PublicationId,
    Revision, SessionId,
};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_contract::subscription_id::SubscriptionIds;
use mqttiumd_store_api::{
    ObligationPhase, ObligationRecord, OutboundRecord, PublicationRecord, identifiers_bytes,
    publication_bytes,
};

use crate::tables::VSession;

pub(crate) type Messages = ScopedSharedMap<PublicationId, Message>;

/// The contents of the messages whose RETAIN flag is set: the copies of a
/// retained message share its content.
pub(crate) type SharedContents = ScopedSharedMap<PayloadId, SharedContent>;

/// The operation that claimed a delivery, where the message does not say it:
/// it is another than the one that stored it, or the rest has left.
pub(crate) type Claims = ScopedSharedMap<DeliveryId, OperationId>;

/// A message. It does not have its own identity, which its methods ask for.
#[derive(Clone, Debug)]
pub(crate) struct Message {
    /// The revision of the commit that made its deliveries.
    pub order_rev: Revision,
    /// None once the file alone has it.
    rest: Option<Arc<Rest>>,
    more: Option<Box<More>>,
    /// Of its content.
    length: u32,
    /// What it holds beside its content (`publication_bytes`).
    own: u32,
    /// Its delivery of index 0, until that one ends.
    first: Option<Delivery>,
}

/// What never changes of a message, and is needed to send it, not to end it.
#[derive(Clone, Debug)]
pub(crate) struct Rest {
    /// The numbers of its operation and of its payload, both of its scope
    /// unless `others` says them.
    operation: OperationSeq,
    payload: PayloadSeq,
    others: Option<Box<(OperationId, PayloadId)>>,
    pub source: SessionId,
    pub topic: SharedBytes,
    pub properties: Option<Arc<PublishProperties>>,
    /// None if no delivery holds it, or if the RETAIN flag is set
    /// (`SharedContents`).
    pub content: Option<SharedBytes>,
    /// The CRC-32C of its content when it was stored, in a store that follows a
    /// file (`VolatileStore::check_of`).
    pub check: u32,
    pub qos: Qos,
    pub retain: bool,
}

/// What few messages have.
#[derive(Clone, Debug, Default)]
struct More {
    expiry: Option<MessageExpiry>,
    names: Option<Box<Names>>,
    /// The deliveries after that of index 0, by index.
    deliveries: OrderedMap<u32, Delivery>,
    /// The Subscription Identifiers of those that have some, by index. Unlike
    /// the rest, they stay in memory.
    identifiers: OrderedMap<u32, SubscriptionIds>,
}

#[derive(Clone, Debug)]
struct Names {
    /// The content it shares, if its rest has left.
    shared: Option<PayloadId>,
    /// Its topic, whose retained value it is, if its rest has left. The tree
    /// of the retained values has the same bytes.
    topic: Option<SharedBytes>,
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
    /// None once the file alone has them.
    pub bytes: Option<SharedBytes>,
    /// As `Rest::check`.
    pub check: u32,
    pub length: u32,
    /// How many deliveries and retained values hold it. The accounts count it
    /// as long as one does.
    pub holders: u64,
    /// A value that a replay still owes has it too (`KeptValues`).
    pub kept: bool,
}

impl SharedContent {
    #[inline]
    pub(crate) fn held(&self) -> HeldContent<'_> {
        HeldContent {
            number: self.number,
            bytes: self.bytes.as_ref(),
            check: self.check,
            length: self.length,
            holders: self.holders,
            kept: self.kept,
        }
    }
}

/// The content of a message, wherever it is.
#[derive(Clone, Copy)]
pub(crate) struct HeldContent<'a> {
    pub number: u64,
    /// None if the file alone has them.
    pub bytes: Option<&'a SharedBytes>,
    /// That of `bytes`, as `Rest::check`.
    pub check: u32,
    pub length: u32,
    pub holders: u64,
    pub kept: bool,
}

impl HeldContent<'_> {
    /// All those that refer to it in the file.
    #[inline]
    pub(crate) fn references(&self) -> u64 {
        self.holders + u64::from(self.kept)
    }
}

impl Rest {
    /// That of the message `id`, without a content.
    #[inline]
    pub(crate) fn new(
        id: PublicationId,
        (operation, payload): (OperationId, PayloadId),
        source: SessionId,
        topic: SharedBytes,
        properties: Option<Arc<PublishProperties>>,
        (qos, retain): (Qos, bool),
    ) -> Self {
        let others = operation.scope() != id.scope() || payload.scope() != id.scope();
        Self {
            operation: operation.sequence(),
            payload: payload.sequence(),
            others: others.then(|| Box::new((operation, payload))),
            source,
            topic,
            properties,
            content: None,
            check: 0,
            qos,
            retain,
        }
    }

    /// That of the message `id`, whose row in the file is `row`.
    pub(crate) fn of(id: PublicationId, row: &PublicationRecord) -> Self {
        let topic = SharedBytes::copy_from(&row.topic, row.topic.len());
        Self::new(
            id,
            (row.operation, row.payload),
            row.source,
            topic.expect("a topic fits its own length"),
            row.properties.clone(),
            (row.qos, row.retain),
        )
    }

    #[inline]
    pub(crate) fn operation(&self, id: PublicationId) -> OperationId {
        let of_scope = || OperationId::from_parts(id.scope(), self.operation);
        (self.others.as_ref()).map_or_else(of_scope, |others| others.0)
    }

    #[inline]
    pub(crate) fn payload(&self, id: PublicationId) -> PayloadId {
        let of_scope = || PayloadId::from_parts(id.scope(), self.payload);
        (self.others.as_ref()).map_or_else(of_scope, |others| others.1)
    }

    fn own_bytes(&self) -> u64 {
        publication_bytes(self.topic.as_slice(), self.properties.as_deref())
    }
}

impl Message {
    /// A message without a delivery, whose content has this length.
    #[inline]
    pub(crate) fn new(order_rev: Revision, rest: Rest, length: u32) -> Self {
        let own = u32::try_from(rest.own_bytes());
        Self {
            order_rev,
            own: own.expect("a topic and its properties are bounded"),
            rest: Some(Arc::new(rest)),
            more: None,
            length,
            first: None,
        }
    }

    /// The copy `id` that `operation` makes of this message, the retained
    /// `version`, without its delivery. It shares its topic and its properties.
    pub(crate) fn copy(
        &self,
        id: PublicationId,
        operation: OperationId,
        version: PublicationId,
        order_rev: Revision,
    ) -> Option<Self> {
        let rest = self.rest()?;
        let rest = Rest::new(
            id,
            (operation, rest.payload(version)),
            rest.source,
            rest.topic.clone(),
            rest.properties.clone(),
            (rest.qos, true),
        );
        let mut copy = Self::new(order_rev, rest, self.length);
        copy.set_retained_version(version);
        copy.set_expiry(self.expiry());
        Some(copy)
    }

    #[cold]
    fn names(&mut self) -> &mut Names {
        let names = Names {
            shared: None,
            topic: None,
            retained_version: None,
            number: self.number(),
        };
        let more = self.more.get_or_insert_default();
        more.names.get_or_insert_with(|| Box::new(names))
    }

    fn named(&self) -> Option<&Names> {
        self.more.as_ref()?.names.as_deref()
    }

    /// What never changes of it, if it is in memory.
    #[inline]
    pub(crate) fn rest(&self) -> Option<&Rest> {
        self.rest.as_deref()
    }

    /// What never changes of the message `id` leaves the memory: the file
    /// holds it for good, with the claims of its operation. The retained value
    /// of a topic keeps that topic, as long as it is one or a replay owes it.
    pub(crate) fn leave_memory(&mut self, id: PublicationId, has_topic: bool, claims: &mut Claims) {
        let Some(rest) = self.rest.take() else {
            if !has_topic && self.topic().is_some() {
                self.names().topic = None;
            }
            return;
        };
        for (index, delivery) in self.deliveries_after(None) {
            let delivery_id = DeliveryId {
                publication: id,
                index,
            };
            if delivery.packet_id.is_some() && !claims.contains_key(&delivery_id) {
                claims.insert(delivery_id, rest.operation(id));
            }
        }
        if rest.retain {
            let names = self.names();
            names.shared = Some(rest.payload(id));
            names.topic = has_topic.then(|| rest.topic.clone());
        }
    }

    /// The rest that left the memory is there again.
    pub(crate) fn come_back(&mut self, mut rest: Rest) {
        if let Some(topic) = self.topic() {
            rest.topic = topic.clone();
        }
        self.rest = Some(Arc::new(rest));
    }

    /// Its topic, if it is in memory: that of a retained value always is.
    #[inline]
    pub(crate) fn topic(&self) -> Option<&SharedBytes> {
        match self.rest() {
            Some(rest) => Some(&rest.topic),
            None => self.named()?.topic.as_ref(),
        }
    }

    /// Nobody holds its own content any more.
    pub(crate) fn drop_content(&mut self) {
        if let Some(rest) = &mut self.rest
            && rest.content.is_some()
        {
            Arc::make_mut(rest).content = None;
        }
    }

    /// Its RETAIN flag.
    #[inline]
    pub(crate) fn retain(&self) -> bool {
        match self.rest() {
            Some(rest) => rest.retain,
            None => self.named().is_some_and(|names| names.shared.is_some()),
        }
    }

    /// The content it shares, if its RETAIN flag is set.
    #[inline]
    pub(crate) fn shared_payload(&self, id: PublicationId) -> Option<PayloadId> {
        match self.rest() {
            Some(rest) => rest.retain.then(|| rest.payload(id)),
            None => self.named()?.shared,
        }
    }

    #[inline]
    pub(crate) fn retained_version(&self) -> Option<PublicationId> {
        self.named().and_then(|names| names.retained_version)
    }

    pub(crate) fn set_retained_version(&mut self, version: PublicationId) {
        self.names().retained_version = Some(version);
    }

    /// The number of its own content in the file: that of the commit, but in
    /// a file that an older build wrote.
    #[inline]
    pub(crate) fn number(&self) -> u64 {
        self.named()
            .map_or(self.order_rev.get(), |names| names.number)
    }

    /// Its deliveries are of the commit `order_rev`, its content may not be.
    pub(crate) fn set_order_rev(&mut self, order_rev: Revision) {
        if self.order_rev != order_rev && !self.retain() {
            self.names();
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

    /// What it holds beside its content (`publication_bytes`).
    #[inline]
    pub(crate) fn own_bytes(&self) -> u64 {
        u64::from(self.own)
    }

    /// The length of its content.
    #[inline]
    pub(crate) fn length(&self) -> u32 {
        self.length
    }

    /// Its content, unless it has left.
    #[inline]
    pub(crate) fn held<'a>(
        &'a self,
        id: PublicationId,
        shared: &'a SharedContents,
    ) -> Option<HeldContent<'a>> {
        match self.shared_payload(id) {
            Some(payload) => shared.get(&payload).map(SharedContent::held),
            None => self.own_content(),
        }
    }

    /// Its content, if it does not share it: its deliveries hold it.
    #[inline]
    pub(crate) fn own_content(&self) -> Option<HeldContent<'_>> {
        let (bytes, check) = match self.rest() {
            Some(rest) => (Some(rest.content.as_ref()?), rest.check),
            None if self.retain() => return None,
            None => (None, 0),
        };
        let holders = self.count() as u64;
        (holders != 0).then(|| HeldContent {
            number: self.number(),
            bytes,
            check,
            length: self.length,
            holders,
            kept: false,
        })
    }

    /// The row of the message `id` in the file; `rest` is its own.
    pub(crate) fn record(&self, id: PublicationId, rest: &Rest) -> PublicationRecord {
        PublicationRecord {
            expiry: self.expiry(),
            properties: rest.properties.clone(),
            retained_version: self.retained_version(),
            operation: rest.operation(id),
            source: rest.source,
            topic: rest.topic.as_slice().to_vec(),
            qos: rest.qos,
            retain: rest.retain,
            payload: rest.payload(id),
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
        let first = self.first.iter().filter(move |_| after.is_none());
        let more = self.more.iter().flat_map(move |more| {
            (more.deliveries).from(after.as_ref().map_or(Bound::Unbounded, Bound::Excluded))
        });
        (first.map(|delivery| (0, delivery)))
            .chain(more.map(|(index, delivery)| (*index, delivery)))
    }

    /// `with` on each of its live deliveries, in order, until one fails.
    #[inline]
    pub(crate) fn try_each<E>(
        &self,
        mut with: impl FnMut(u32, &Delivery) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some(first) = &self.first {
            with(0, first)?;
        }
        if let Some(more) = &self.more {
            for (index, delivery) in more.deliveries.iter() {
                with(*index, delivery)?;
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn delivery(&self, index: u32) -> Option<&Delivery> {
        match index {
            0 => self.first.as_ref(),
            _ => self.more.as_ref()?.deliveries.get(&index),
        }
    }

    #[inline]
    pub(crate) fn delivery_mut(&mut self, index: u32) -> Option<&mut Delivery> {
        match index {
            0 => self.first.as_mut(),
            _ => self.more.as_mut()?.deliveries.get_mut(&index),
        }
    }

    #[inline]
    pub(crate) fn add_delivery(&mut self, index: u32, delivery: Delivery) {
        if index == 0 {
            self.first = Some(delivery);
        } else {
            let more = self.more.get_or_insert_default();
            more.deliveries.insert(index, delivery);
        }
    }

    /// Its identifiers go with it.
    #[inline]
    pub(crate) fn end_delivery(&mut self, index: u32) -> Option<Delivery> {
        if let Some(more) = &mut self.more {
            more.identifiers.remove(&index);
        }
        match index {
            0 => self.first.take(),
            _ => self.more.as_mut()?.deliveries.remove(&index),
        }
    }

    /// The Subscription Identifiers of its delivery `index`.
    #[inline]
    pub(crate) fn identifiers(&self, index: u32) -> Option<&SubscriptionIds> {
        self.more.as_ref()?.identifiers.get(&index)
    }

    pub(crate) fn set_identifiers(&mut self, index: u32, ids: Option<SubscriptionIds>) {
        if let Some(ids) = ids {
            let more = self.more.get_or_insert_default();
            more.identifiers.insert(index, ids);
        }
    }

    /// What they hold, which that delivery gives back.
    #[inline]
    pub(crate) fn identifiers_bytes(&self, index: u32) -> u64 {
        let ids = self.identifiers(index);
        ids.map_or(0, |ids| identifiers_bytes(ids.as_block().len()))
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
            claim: self.claimant(id, claims)?,
        })
    }

    /// The operation that claimed the delivery `id`, which is claimed. It is in
    /// `claims` if the rest has left.
    #[inline]
    pub(crate) fn claimant(&self, id: DeliveryId, claims: &Claims) -> Option<OperationId> {
        let other = claims.get(&id).copied();
        other.or_else(|| Some(self.rest()?.operation(id.publication)))
    }
}

/// The live deliveries of the messages in the parts that `walk` visits.
pub(crate) fn deliveries(
    messages: &Messages,
    walk: Walk,
) -> impl Iterator<Item = (DeliveryId, &Message, &Delivery)> + '_ {
    messages.iter_of(walk).flat_map(|(publication, message)| {
        (message.deliveries_after(None))
            .map(move |(index, delivery)| (DeliveryId { publication, index }, message, delivery))
    })
}

/// The contents in the parts that `walk` visits, with their identity where the
/// memory has it.
pub(crate) fn contents<'a>(
    messages: &'a Messages,
    shared: &'a SharedContents,
    walk: Walk,
) -> impl Iterator<Item = (Option<PayloadId>, HeldContent<'a>)> + 'a {
    let own = messages.iter_of(walk).filter_map(|(id, message)| {
        let payload = message.rest().map(|rest| rest.payload(id));
        Some((payload, message.own_content()?))
    });
    own.chain(shared.iter_of(walk).map(|(id, row)| (Some(id), row.held())))
}

#[cfg(test)]
mod tests;
