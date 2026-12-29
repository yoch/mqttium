//! Bounded validation, recovery inventory, work paging, and snapshot builders
//! for `VolatileStore`, with the semantics of `MemoryStore`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use mqttiumd_contract::capacity::{BoundedVec, PayloadBytes};
use mqttiumd_contract::command::EpochLedger;
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::flat_map::shared::Walk;
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::outcome::{CommitFacts, Knowledge, RejectReason};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::properties::{MAX_CANONICAL_PROPERTY_BYTES, PublishProperties};
use mqttiumd_contract::pubsub::{
    DeliveryClaim, MAX_FILTERS, SubscriptionOptions, WORK_PAGE_LIMIT, WorkCursor, WorkItem,
};
use mqttiumd_contract::receipts::{MAX_RECEIPT_ORIGINS, ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::session::{MAX_SESSION_OWNER_BYTES, SessionExpiry};
use mqttiumd_contract::subscription_id::MAX_IDS_BYTES;
use mqttiumd_contract::topic::valid_name;
use mqttiumd_contract::will::{
    MAX_WILL_PAYLOAD_BYTES, MAX_WILL_TOPIC_BYTES, WillIntent, WillState,
};
use mqttiumd_store_api::{
    Accounts, Decision, DurableState, InboundRecord, InventoryRows, KeptRecord,
    MAX_CLIENT_ID_BYTES, OpenReceipts, OperationRecord, PayloadRecord, ReadBudget, ReadError,
    RecoveryCursor, RecoveryPage, RecoveryRefused, ReplayStreamRecord, RetainedRecord, RouteTarget,
    STORED_PAYLOAD_BYTES, STORED_TOPIC_BYTES, SessionClockAnchor, SessionState, WillPage, WorkPage,
    will_content,
};

use crate::VolatileStore;
use crate::messages::{
    Claims, Delivery, HeldContent, Message, Messages, SharedContents, Stage, deliveries,
};
use crate::replay::StreamKey;
use crate::tables::{RouteTargets, SessionRows, VSession};

/// The tables of a state, those of a store or those an image is written
/// from, as the rules that a state is held against read them.
pub(crate) struct StateTables<'a> {
    pub(crate) ledger: &'a EpochLedger,
    pub(crate) revision: u64,
    pub(crate) next_session: SessionId,
    pub(crate) session_clock: Option<&'a SessionClockAnchor>,
    pub(crate) accounts: &'a Accounts,
    pub(crate) sessions: SessionRows<'a>,
    pub(crate) wills: &'a OrderedMap<OperationId, WillIntent>,
    pub(crate) routes: &'a OrderedMap<SharedBytes, RouteTargets>,
    pub(crate) streams: &'a OrderedMap<StreamKey, ReplayStreamRecord>,
    pub(crate) kept: &'a OrderedMap<Revision, KeptRecord>,
    /// The receipts and the fences together.
    pub(crate) receipts: usize,
    pub(crate) open_receipts: OpenReceipts,
    pub(crate) receipt_frontiers: &'a BTreeMap<ReceiptOrigin, ReceiptClosure>,
    pub(crate) retained: &'a RetainedTrie<RetainedRecord>,
    pub(crate) messages: &'a Messages,
    pub(crate) shared: &'a SharedContents,
    pub(crate) claims: &'a Claims,
    pub(crate) inbound: &'a OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
}

impl VolatileStore {
    #[inline]
    pub(crate) fn tables(&self) -> StateTables<'_> {
        StateTables {
            ledger: &self.ledger,
            revision: self.revision,
            next_session: self.next_session,
            session_clock: self.session_clock.as_ref(),
            accounts: &self.accounts,
            sessions: self.sessions.rows(),
            wills: self.wills.rows(),
            routes: &self.routes,
            streams: self.streams.rows(),
            kept: self.kept.rows(),
            receipts: self.operations.len() + self.fences.len(),
            open_receipts: self.open_receipts,
            receipt_frontiers: &self.receipt_frontiers,
            retained: &self.retained,
            messages: &self.messages,
            shared: &self.shared,
            claims: &self.claims,
            inbound: &self.inbound,
        }
    }
}

impl<'a> StateTables<'a> {
    /// The session `id`, unless it ended.
    fn active(&self, id: &SessionId) -> Option<&'a VSession> {
        (self.sessions.get(id)).filter(|session| session.state == SessionState::Active)
    }
}

/// A row of a read of the whole state: a step of the opening, or of the
/// image, that reads it.
fn step() -> Result<(), ReadError> {
    if mqttiumd_store_api::progress::advance() {
        Ok(())
    } else {
        Err(ReadError::Unavailable)
    }
}

pub(crate) struct ReadMeter {
    budget: ReadBudget,
    rows: usize,
    bytes: usize,
}

impl ReadMeter {
    pub(crate) fn new(budget: ReadBudget) -> Self {
        Self {
            budget,
            rows: 0,
            bytes: 0,
        }
    }

    /// Whether a page that has rows ends before one of `bytes`.
    pub(crate) fn ends_before(&self, bytes: usize) -> bool {
        self.rows != 0 && bytes > self.budget.max_bytes.saturating_sub(self.bytes)
    }

    pub(crate) fn charge(&mut self, bytes: usize) -> Result<(), ReadError> {
        self.rows = self.rows.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .ok_or(ReadError::LimitExceeded)?;
        self.budget.check_totals(self.rows, self.bytes)
    }

    /// Charges a row of a read of the whole state.
    fn step(&mut self, bytes: usize) -> Result<(), ReadError> {
        step()?;
        self.charge(bytes)
    }

    pub(crate) fn field(&self, bytes: usize, maximum: usize) -> Result<(), ReadError> {
        if bytes > maximum {
            return Err(ReadError::LimitExceeded);
        }
        self.budget.check_field(bytes)
    }
}

/// The claim of the delivery `id`, if it agrees with its session.
#[inline]
pub(crate) fn delivery_claim(
    tables: &StateTables<'_>,
    id: DeliveryId,
    message: &Message,
    delivery: &Delivery,
) -> Result<Option<DeliveryClaim>, ReadError> {
    if !(tables.sessions.at(delivery.target))
        .is_some_and(|(_, session)| session.state == SessionState::Active)
    {
        return Err(ReadError::InvalidData);
    }
    let await_pubcomp = delivery.stage == Stage::AwaitPubcomp;
    let Some(packet_id) = delivery.packet_id else {
        return if await_pubcomp {
            Err(ReadError::InvalidData)
        } else {
            Ok(None)
        };
    };
    let claim = DeliveryClaim {
        operation: (message.claimant(id, tables.claims)).ok_or(ReadError::InvalidData)?,
        packet_id,
        await_pubcomp,
    };
    if claim.operation.incarnation() != tables.ledger.incarnation()
        || !claim.valid_for(delivery.stage.qos())
    {
        return Err(ReadError::InvalidData);
    }
    Ok(Some(claim))
}

/// Whether `delivery` is one that its message `id` can have made.
pub(crate) fn check_delivery(
    id: PublicationId,
    message: &Message,
    delivery: &Delivery,
) -> Result<(), ReadError> {
    let replayed = message.retained_version();
    if (delivery.retain && !message.retain())
        || replayed.is_some_and(|version| version == id || !delivery.retain)
    {
        return Err(ReadError::InvalidData);
    }
    Ok(())
}

pub(crate) fn validate_wills(tables: &StateTables<'_>) -> Result<(), ReadError> {
    tables.open_receipts.within()?;
    let mut clients = BTreeSet::new();
    for (id, intent) in tables.wills.iter() {
        if intent.client_id.len() > mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES
            || intent.spec.topic.len() > MAX_WILL_TOPIC_BYTES
            || intent.spec.payload.len() > MAX_WILL_PAYLOAD_BYTES
        {
            return Err(ReadError::LimitExceeded);
        }
        if *id != intent.id
            || id.incarnation() != tables.ledger.incarnation()
            || id.sequence().get() == 0
            || id.epoch().get() == 0
            || id.epoch() > tables.ledger.last_opened()
            || intent.session.get() == 0
            || intent.session >= tables.next_session
            || intent.client_id.is_empty()
            || intent.client_id.as_slice().contains(&0)
            || std::str::from_utf8(intent.client_id.as_slice()).is_err()
            || !clients.insert(intent.client_id.as_slice())
            || intent.spec.check().is_err()
        {
            return Err(ReadError::InvalidData);
        }
        if intent.state == WillState::Armed
            && !tables.active(&intent.session).is_some_and(|s| {
                tables.sessions.opened_by(intent.session, s) == Some(*id)
                    && s.client_id.as_slice() == intent.client_id.as_slice()
                    && s.detached.is_none()
            })
        {
            return Err(ReadError::InvalidData);
        }
    }
    Ok(())
}

pub(crate) fn validate_retained(
    tables: &StateTables<'_>,
    budget: ReadBudget,
) -> Result<(), ReadError> {
    let mut meter = ReadMeter::new(budget);
    let kept = tables.kept.iter().map(|(end, row)| {
        let whole = row.value.stored_rev < *end && end.get() <= tables.revision;
        (whole, (row.topic.as_slice(), &row.value))
    });
    let retained = tables.retained.iter().map(|row| (true, row));
    for (whole, (topic, record)) in retained.chain(kept) {
        if !whole {
            return Err(ReadError::InvalidData);
        }
        meter.field(topic.len(), STORED_TOPIC_BYTES)?;
        meter.field(record.producer_client_id.len(), MAX_CLIENT_ID_BYTES)?;
        meter.charge(
            256usize
                .checked_add(topic.len())
                .and_then(|n| n.checked_add(record.producer_client_id.len()))
                .and_then(|n| n.checked_add(record.producer_owner.as_ref().map_or(0, Vec::len)))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        let message = tables.messages.get(&record.publication);
        let message = message.ok_or(ReadError::InvalidData)?;
        let held = message.held(record.publication, tables.shared);
        let held = held.ok_or(ReadError::InvalidData)?;
        if topic.is_empty()
            || topic.contains(&0)
            || std::str::from_utf8(topic).is_err()
            || topic.iter().any(|b| matches!(*b, b'+' | b'#'))
            || record.producer_client_id.is_empty()
            || record.producer_client_id.contains(&0)
            || std::str::from_utf8(&record.producer_client_id).is_err()
            || message.topic().map(SharedBytes::as_slice) != Some(topic)
            || !message.retain()
            || message.retained_version().is_some()
            || held.length == 0
            || held.references() == 0
        {
            return Err(ReadError::InvalidData);
        }
        if held.length as usize > STORED_PAYLOAD_BYTES {
            return Err(ReadError::LimitExceeded);
        }
    }
    Ok(())
}

/// What the first page of a recovery refuses.
pub(crate) fn check_inventory_bound(tables: &StateTables<'_>) -> Result<(), ReadError> {
    let mut held = Held::default();
    deliveries(tables.messages, Walk::All).try_for_each(|(id, message, delivery)| {
        held.obligations += 1;
        if delivery.packet_id.is_some() {
            held.claims += 1;
            delivery_claim(tables, id, message, delivery)?;
        }
        Ok(())
    })?;
    check_inventory(tables, &held)
}

/// What the messages of a state hold, counted in one walk.
#[derive(Default)]
struct Held {
    /// Their deliveries, and those that are claimed.
    obligations: usize,
    claims: usize,
    contents: usize,
    content_bytes: u64,
    own_bytes: u64,
}

impl Held {
    fn content(&mut self, length: u32) -> Result<(), ReadError> {
        if length as usize > STORED_PAYLOAD_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        self.contents += 1;
        self.content_bytes += u64::from(length);
        Ok(())
    }
}

/// Every rule of an inventory but those of the claims.
fn check_inventory(tables: &StateTables<'_>, messages: &Held) -> Result<(), ReadError> {
    validate_wills(tables)?;
    // An instant says something only beside the broker's time.
    if tables.session_clock.is_none()
        && (tables.messages.iter()).any(|(_, row)| row.expiry().is_some())
    {
        return Err(ReadError::InvalidData);
    }
    for (id, row) in tables.sessions.iter() {
        let opened_by = tables.sessions.opened_by(id, row);
        if matches!(row.expiry, SessionExpiry::After(_)) && tables.session_clock.is_none() {
            return Err(ReadError::InvalidData);
        }
        if let SessionExpiry::After(seconds) = row.expiry
            && (seconds == 0 || seconds == u32::MAX)
        {
            return Err(ReadError::InvalidData);
        }
        if let Some(detached) = row.detached()
            && (opened_by.is_none()
                || detached.operation.incarnation() != tables.ledger.incarnation()
                || detached.operation.epoch().get() == 0
                || detached.operation.epoch() > tables.ledger.last_opened()
                || !detached.valid_for(row.expiry))
        {
            return Err(ReadError::InvalidData);
        }
        if opened_by.is_some_and(|id| {
            id.incarnation() != tables.ledger.incarnation()
                || id.epoch().get() == 0
                || id.epoch() > tables.ledger.last_opened()
        }) {
            return Err(ReadError::InvalidData);
        }
    }
    if tables.receipt_frontiers.len() > MAX_RECEIPT_ORIGINS {
        return Err(ReadError::LimitExceeded);
    }
    for (origin, closure) in tables.receipt_frontiers {
        if *origin != closure.origin
            || origin.incarnation != tables.ledger.incarnation()
            || origin.epoch.get() == 0
            || origin.epoch > tables.ledger.last_opened()
        {
            return Err(ReadError::InvalidData);
        }
    }
    let held = InventoryRows {
        routes: tables
            .routes
            .values()
            .fold(0usize, |rows, targets| rows.saturating_add(targets.len())),
        sessions: tables.sessions.len,
        replay_streams: tables.streams.len(),
        inbound: tables.inbound.len(),
        obligations: messages.obligations,
        receipts: tables.receipts,
        receipt_origins: tables.receipt_frontiers.len(),
        claims: messages.claims,
        retained: tables.retained.len() + tables.kept.len(),
        wills: tables.wills.len(),
    };
    if !held.within_format() {
        return Err(ReadError::LimitExceeded);
    }
    for (filter, targets) in tables.routes.iter() {
        if filter.len() > STORED_TOPIC_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        if !mqttiumd_contract::topic::valid_filter(filter.as_slice())
            || targets.iter().any(|target| {
                SubscriptionOptions::from_bits(target.options.bits()) != Some(target.options)
            })
        {
            return Err(ReadError::InvalidData);
        }
    }
    let mut last = None;
    for ((session, cutoff, change), stream) in tables.streams.iter() {
        // It ends with its subscription, and started with a commit. The first
        // of its session alone has served pages.
        let first = last.replace(*session) != Some(*session);
        let targets = tables.routes.get(stream.filter.as_slice());
        if targets.is_none_or(|targets| targets.get(*session).is_none())
            || cutoff.get() > tables.revision
            || usize::from(*change) >= MAX_FILTERS
            || SubscriptionOptions::from_bits(stream.options.bits()) != Some(stream.options)
            || (stream.after_topic.is_some() && !first)
        {
            return Err(ReadError::InvalidData);
        }
    }
    Ok(())
}

/// An owner that no opening refuses: at most `MAX_SESSION_OWNER_BYTES` of
/// UTF-8 without NUL.
fn check_owner(owner: Option<&[u8]>) -> Result<(), ReadError> {
    let Some(owner) = owner else { return Ok(()) };
    if owner.len() > MAX_SESSION_OWNER_BYTES {
        return Err(ReadError::LimitExceeded);
    }
    if owner.contains(&0) || std::str::from_utf8(owner).is_err() {
        return Err(ReadError::InvalidData);
    }
    Ok(())
}

/// Refuses a state whose file no opening would accept: what the reading of
/// the file refuses (`mqttiumd_store_sqlite::StoredState::read`), then what
/// the pages of the recovery do. The receipts of the openings are counted
/// by the caller (`StateTables::open_receipts`).
///
/// What the file holds is counted as its reading does (`check_row_counts` of
/// `mqttiumd-store-sqlite`): the messages, the Wills and the retained messages.
pub(crate) fn check_state(tables: &StateTables<'_>) -> Result<(), ReadError> {
    let mut messages = Held::default();
    (tables.messages.iter())
        .try_for_each(|(id, message)| check_message(tables, id, message, &mut messages))?;
    for (_, content) in tables.shared.iter() {
        step()?;
        if content.holders != 0 {
            messages.content(content.length)?;
        }
    }
    check_inventory(tables, &messages)?;
    validate_retained(tables, ReadBudget::complete())?;
    let most = InventoryRows::FORMAT;
    if tables.messages.len() > most.publications() || messages.contents > most.obligations {
        return Err(ReadError::LimitExceeded);
    }
    for (_, session) in tables.sessions.iter() {
        step()?;
        if session.client_id.len() > MAX_CLIENT_ID_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        check_owner(session.owner.as_ref().map(SharedBytes::as_slice))?;
    }
    let mut held = Accounts {
        payloads: messages.contents as u64,
        payload_bytes: PayloadBytes::new(messages.content_bytes),
        publication_bytes: (tables.streams.values())
            .map(ReplayStreamRecord::own_bytes)
            .fold(messages.own_bytes, |held, bytes| held + bytes),
        wills: tables.wills.len() as u64,
        will_bytes: 0,
        retained: 0,
        retained_bytes: 0,
        kept: 0,
        kept_bytes: 0,
        ..*tables.accounts
    };
    for intent in tables.wills.values() {
        check_owner(intent.owner.as_ref().map(SharedBytes::as_slice))?;
        held.will_bytes += will_content(&intent.spec, &intent.client_id, intent.owner.as_ref());
    }
    for record in tables.retained.values() {
        check_owner(record.producer_owner.as_deref())?;
        let message = tables.messages.get(&record.publication);
        let message = message.ok_or(ReadError::InvalidData)?;
        let content = message.held(record.publication, tables.shared);
        let content = content.ok_or(ReadError::InvalidData)?;
        let bytes = u64::from(content.length) + message.own_bytes();
        let more = held.with(record.accounts(bytes));
        held = more.map_err(|_| ReadError::InvalidData)?;
    }
    // What a kept value takes is counted apart, unless a delivery or an
    // exchange has its message too.
    let exchanged = tables.inbound.values().map(|row| row.publication);
    let exchanged: BTreeSet<_> = exchanged.filter(|_| !tables.kept.is_empty()).collect();
    for KeptRecord { value, .. } in tables.kept.values() {
        check_owner(value.producer_owner.as_deref())?;
        let message = tables.messages.get(&value.publication);
        let message = message.ok_or(ReadError::InvalidData)?;
        let content = message.held(value.publication, tables.shared);
        let content = content.filter(|content| content.kept);
        let content = content.ok_or(ReadError::InvalidData)?;
        if message.count() == 0 && !exchanged.contains(&value.publication) {
            held.publication_bytes -= message.own_bytes();
        }
        let bytes = u64::from(content.length) + message.own_bytes();
        let more = held.with(value.kept_accounts(bytes));
        held = more.map_err(|_| ReadError::InvalidData)?;
    }
    for target in tables.routes.values().flat_map(RouteTargets::iter) {
        if tables.active(&target.session).is_none() {
            return Err(ReadError::InvalidData);
        }
    }
    if held != *tables.accounts {
        return Err(ReadError::InvalidData);
    }
    Ok(())
}

/// The rules of the message `id`, of its own content and of its deliveries,
/// which `held` then counts.
#[inline]
fn check_message(
    tables: &StateTables<'_>,
    id: PublicationId,
    message: &Message,
    held: &mut Held,
) -> Result<(), ReadError> {
    step()?;
    held.own_bytes += message.own_bytes();
    // One that the file holds for good was checked before it left.
    if let Some(rest) = message.rest() {
        let (topic, properties) = (&rest.topic, rest.properties.as_deref());
        let bytes = properties.map_or(0, PublishProperties::wire_len);
        if topic.len() > STORED_TOPIC_BYTES || bytes > MAX_CANONICAL_PROPERTY_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        if !valid_name(topic.as_slice()) || properties.is_some_and(PublishProperties::is_empty) {
            return Err(ReadError::InvalidData);
        }
    }
    let own = message.own_content();
    if let Some(own) = &own {
        held.content(own.length)?;
    }
    let stored = match message.shared_payload(id) {
        Some(shared) => tables.shared.contains_key(&shared),
        None => own.is_some(),
    };
    if !stored && message.count() != 0 {
        return Err(ReadError::InvalidData);
    }
    message.try_each(|index, delivery| {
        if index != 0 {
            step()?;
        }
        held.own_bytes += message.identifiers_bytes(index);
        let id = DeliveryId {
            publication: id,
            index,
        };
        held.obligations += 1;
        held.claims += usize::from(delivery.packet_id.is_some());
        check_delivery(id.publication, message, delivery)?;
        delivery_claim(tables, id, message, delivery).map(drop)
    })
}

/// Whether a sweep can read the message `id`, `visited` copies of which it
/// visits.
pub(crate) fn check_message_candidate(
    store: &VolatileStore,
    id: PublicationId,
    visited: u64,
) -> Result<(), ReadError> {
    let publication = store.messages.get(&id).ok_or(ReadError::InvalidData)?;
    // One that is not in memory was checked before it left.
    let topic = publication.topic().map(SharedBytes::as_slice);
    if topic.is_some_and(|topic| {
        topic.is_empty()
            || topic.len() > STORED_TOPIC_BYTES
            || topic.contains(&0)
            || topic.iter().any(|b| matches!(b, b'+' | b'#'))
            || std::str::from_utf8(topic).is_err()
    }) {
        return Err(ReadError::InvalidData);
    }
    let mut references = visited;
    let mut retained = false;
    if store.validated {
        if store.is_retained(id) {
            retained = true;
            references = references.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        }
    } else {
        let kept = store.kept.rows().values();
        let kept = kept.map(|row| (row.topic.as_slice(), &row.value));
        for (rtopic, value) in store.retained.iter().chain(kept) {
            if value.publication != id {
                continue;
            }
            if retained
                || !publication.retain()
                || publication.retained_version().is_some()
                || topic != Some(rtopic)
                || value.producer_client_id.is_empty()
                || value.producer_client_id.len() > MAX_CLIENT_ID_BYTES
                || value.producer_client_id.contains(&0)
                || std::str::from_utf8(&value.producer_client_id).is_err()
            {
                return Err(ReadError::InvalidData);
            }
            retained = true;
            references = references.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        }
    }
    if references > 0 {
        let held = publication.held(id, &store.shared);
        let held = held.ok_or(ReadError::InvalidData)?;
        if held.references() < references
            || held.length as usize > STORED_PAYLOAD_BYTES
            || retained && held.length == 0
        {
            return Err(ReadError::InvalidData);
        }
    }
    Ok(())
}

pub(crate) fn will_page(
    store: &mut VolatileStore,
    after: Option<OperationId>,
    now: u64,
    limit: usize,
    budget: ReadBudget,
) -> Result<WillPage, ReadError> {
    if !store.validated {
        validate_wills(&store.tables())?;
    }
    if limit == 0 || limit > budget.max_rows {
        return Err(ReadError::LimitExceeded);
    }
    let mut items = BoundedVec::with_capacity(limit).map_err(|_| ReadError::AllocationFailed)?;
    let mut meter = ReadMeter::new(budget);
    let mut more = false;
    let wills = store.wills.unwritten();
    for intent in wills.due_after(after, now) {
        let bytes = 128usize
            .checked_add(intent.client_id.len())
            .and_then(|n| n.checked_add(intent.spec.topic.len()))
            .and_then(|n| n.checked_add(intent.spec.payload.len()))
            .and_then(|n| n.checked_add(intent.spec.properties.message_len()))
            .ok_or(ReadError::LimitExceeded)?;
        if items.len() == limit || meter.ends_before(bytes) {
            more = true;
            break;
        }
        for field in [&intent.client_id, &intent.spec.topic, &intent.spec.payload] {
            budget.check_field(field.len())?;
        }
        meter.charge(bytes)?;
        items
            .try_push(intent.clone())
            .map_err(|_| ReadError::AllocationFailed)?;
    }
    let next = more
        .then(|| items.as_slice().last().map(|i| i.id))
        .flatten();
    let next_due = wills.next_due();
    Ok(WillPage {
        items,
        next,
        next_due,
    })
}

pub(crate) fn will_of(
    store: &VolatileStore,
    client: &[u8],
) -> Result<Option<WillIntent>, ReadError> {
    if !store.validated {
        validate_wills(&store.tables())?;
    }
    Ok(store.wills.of_client(client).cloned())
}

pub(crate) fn work_page(
    store: &VolatileStore,
    session: SessionId,
    after: Option<WorkCursor>,
    until: Option<DeliveryId>,
    limit: usize,
    bytes: u64,
) -> Result<WorkPage, ReadError> {
    if limit == 0 || limit > WORK_PAGE_LIMIT as usize {
        return Err(ReadError::LimitExceeded);
    }
    let tables = &store.tables();
    if !store.validated {
        check_inventory_bound(tables)?;
        let place = store.sessions.place(&session);
        for (id, message, delivery) in deliveries(&store.messages, Walk::All) {
            if Some(delivery.target) == place {
                check_delivery(id.publication, message, delivery)?;
            }
        }
    }
    let mut taken = 0;
    let mut left_out = 0;
    let mut items = BoundedVec::with_capacity(limit).map_err(|_| ReadError::AllocationFailed)?;
    let mut more = false;
    let mut end = None;
    let frontier = store.streams.frontier(session);
    if let Some(set) = store.obligations_by_target.get(&session) {
        for place in set.iter_after(after) {
            let WorkCursor {
                order_rev,
                delivery,
            } = place;
            // The rows come in this order: none after it is within the frontier.
            if frontier.is_some_and(|frontier| order_rev > frontier) {
                break;
            }
            if until == Some(delivery) {
                end = Some(place);
                break;
            }
            if items.len() == limit {
                more = true;
                break;
            }
            let id = delivery.publication;
            let message = store.messages.get(&id).ok_or(ReadError::InvalidData)?;
            let row = message.delivery(delivery.index);
            let row = row.ok_or(ReadError::InvalidData)?;
            let held = message.held(id, &store.shared);
            let held = held.ok_or(ReadError::InvalidData)?;
            let rest = store.rest_of(id, message)?;
            let properties = rest.properties.as_ref().map_or(0, |p| p.wire_len());
            let ids = message.identifiers(delivery.index);
            if rest.topic.len() > STORED_TOPIC_BYTES
                || held.length as usize > STORED_PAYLOAD_BYTES
                || properties > MAX_CANONICAL_PROPERTY_BYTES
            {
                return Err(ReadError::LimitExceeded);
            }
            let properties = properties + ids.map_or(0, |ids| ids.as_block().len());
            let (topic, payload_len) = (rest.topic.len(), held.length as usize);
            match mqttiumd_store_api::work_row(bytes, taken, topic, payload_len, properties) {
                Ok(total) => taken = total,
                Err(row) => {
                    left_out = row;
                    more = true;
                    break;
                }
            }
            let claim = delivery_claim(tables, delivery, message, row)?;
            let (target, record) = store.sessions.at(row.target).expect("it is active");
            items
                .try_push(WorkItem {
                    order_rev,
                    delivery,
                    target: *target,
                    target_revision: record.revision,
                    qos: row.stage.qos(),
                    cause: message.cause(),
                    retain: row.retain,
                    expiry: message.expiry(),
                    properties: PublishProperties::of_copy(rest.properties.clone(), ids.cloned()),
                    topic: rest.topic.clone(),
                    payload: store.bytes_of(rest.payload(id), held)?,
                    claim,
                })
                .map_err(|_| ReadError::LimitExceeded)?;
        }
    }
    let next = if more {
        items.as_slice().last().map(WorkItem::cursor)
    } else {
        end
    };
    Ok(WorkPage {
        items,
        next,
        left_out,
        frontier,
        read_rev: Revision::new(store.revision),
    })
}

enum FactRef<'a> {
    Epoch(
        mqttiumd_contract::ids::StoreIncarnation,
        mqttiumd_contract::ids::RunEpoch,
    ),
    Limits,
    Table,
    Route(&'a SharedBytes, &'a RouteTarget),
    Session(SessionId, &'a VSession),
    ReplayStream(StreamKey, &'a SharedBytes),
    Inbound(InboundPacketId, &'a InboundRecord),
    Operation(OperationId, &'a crate::VOperation),
    Fence(OperationId),
    Outbound(DeliveryId, &'a Message, &'a Delivery),
    ReceiptFrontier(ReceiptClosure),
}

impl FactRef<'_> {
    fn build(
        self,
        store: &VolatileStore,
        meter: &mut ReadMeter,
    ) -> Result<RecoveredFact, ReadError> {
        let dynamic = match self {
            Self::Route(topic, _) => topic.len(),
            Self::Session(_, record) => record.client_id.len(),
            Self::ReplayStream(_, filter) => filter.len(),
            _ => 0,
        };
        meter.charge(
            128usize
                .checked_add(dynamic)
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        Ok(match self {
            Self::ReceiptFrontier(closure) => RecoveredFact::ReceiptFrontier(closure),
            Self::Epoch(incarnation, epoch) => RecoveredFact::Epoch { incarnation, epoch },
            Self::Limits => RecoveredFact::Limits {
                max_targets_per_admission: u32::try_from(store.limits.max_targets_per_admission)
                    .map_err(|_| ReadError::LimitExceeded)?,
                max_topic_bytes: u32::try_from(store.limits.max_topic_bytes)
                    .map_err(|_| ReadError::LimitExceeded)?,
                max_payload_bytes: PayloadBytes::new(
                    u64::try_from(store.limits.max_payload_bytes)
                        .map_err(|_| ReadError::LimitExceeded)?,
                ),
            },
            Self::Table => RecoveredFact::RouteTable {
                revision: store.route_revision,
            },
            Self::Route(topic, target) => {
                meter.field(topic.len(), STORED_TOPIC_BYTES)?;
                let session = store
                    .sessions
                    .get(&target.session)
                    .filter(|record| record.state == SessionState::Active)
                    .ok_or(ReadError::InvalidData)?;
                RecoveredFact::Route {
                    topic: topic.clone(),
                    target: target.session,
                    target_revision: session.revision,
                    max_qos: target.qos,
                    options: target.options,
                    identifier: target.identifier,
                }
            }
            Self::Session(session, record) => {
                meter.field(record.client_id.len(), MAX_CLIENT_ID_BYTES)?;
                RecoveredFact::Session {
                    session,
                    client_id: record.client_id.clone(),
                    revision: record.revision,
                    expiry: record.expiry,
                    opened_by: store.sessions.opened_by(session, record),
                    detached: record.detached(),
                    owner: record.owner.clone(),
                }
            }
            Self::ReplayStream((session, cutoff, change), filter) => {
                meter.field(filter.len(), STORED_TOPIC_BYTES)?;
                RecoveredFact::ReplayStream {
                    session,
                    filter: filter.clone(),
                    cutoff,
                    change,
                }
            }
            Self::Inbound(packet_id, marker) => {
                meter.field(32, 32)?;
                RecoveredFact::InboundExchange {
                    exchange: marker.exchange,
                    packet_id,
                    publication: marker.publication,
                    phase: marker.phase,
                    digest: marker.digest,
                }
            }
            Self::Operation(operation, record) => {
                meter.field(32, 32)?;
                RecoveredFact::Operation {
                    operation,
                    knowledge: match record.decision {
                        Decision::Committed(facts) => Knowledge::Committed(facts),
                        Decision::Rejected(reason) => Knowledge::RejectedCertain(reason),
                    },
                }
            }
            Self::Outbound(id, message, delivery) => {
                meter.field(32, 32)?;
                let claim = delivery_claim(&store.tables(), id, message, delivery)?;
                let session = store.sessions.at(delivery.target);
                let (target, session) = session.ok_or(ReadError::InvalidData)?;
                RecoveredFact::OutboundDelivery {
                    delivery: id,
                    target: *target,
                    target_revision: session.revision,
                    qos: delivery.stage.qos(),
                    expiry: message.expiry(),
                    claim,
                    cause: message.cause(),
                    order_rev: message.order_rev,
                }
            }
            Self::Fence(operation) => {
                meter.field(32, 32)?;
                RecoveredFact::Operation {
                    operation,
                    knowledge: Knowledge::RejectedCertain(RejectReason::Fenced),
                }
            }
        })
    }
}

/// Names one row a recovery serves after the routes. A recovery serves
/// them in the order of this type.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum RowKey {
    Session(SessionId),
    ReplayStream(StreamKey),
    Inbound(SessionId, InboundPacketId),
    Outbound(DeliveryId),
    ReceiptFrontier(ReceiptOrigin),
    Operation(OperationId),
    Fence(OperationId),
}

impl RowKey {
    fn row(self, store: &VolatileStore) -> Option<FactRef<'_>> {
        Some(match self {
            Self::Session(id) => FactRef::Session(id, store.sessions.get(&id)?),
            Self::ReplayStream(key) => {
                FactRef::ReplayStream(key, &store.streams.rows().get(&key)?.filter)
            }
            Self::Inbound(session, packet) => {
                FactRef::Inbound(packet, store.inbound.get(&(session, packet))?)
            }
            Self::Outbound(id) => {
                let message = store.messages.get(&id.publication)?;
                FactRef::Outbound(id, message, message.delivery(id.index)?)
            }
            Self::ReceiptFrontier(origin) => {
                FactRef::ReceiptFrontier(*store.receipt_frontiers.get(&origin)?)
            }
            Self::Operation(id) => FactRef::Operation(id, store.operations.get(&id)?),
            Self::Fence(id) => FactRef::Fence(id),
        })
    }
}

/// What a recovery serves of one revision, established by the page that
/// starts it: the state is within its bounds, and the rows after the routes
/// are in their order, which the tables that hold them do not keep. A page
/// then costs what it serves, wherever it starts. The last page drops it.
#[derive(Debug)]
pub(crate) struct RecoveryRows {
    revision: u64,
    /// The facts before the routes: the open epoch, if any, the limits and
    /// the revision of the route table.
    fixed: usize,
    routes: usize,
    rows: Vec<RowKey>,
    /// The first route no page has served: its place among the routes, its
    /// topic and its place among the targets of the topic.
    next_route: (usize, Vec<u8>, usize),
}

impl RecoveryRows {
    fn of(store: &VolatileStore) -> Result<Self, ReadError> {
        check_inventory_bound(&store.tables())?;
        let open = store.ledger.open_epoch();
        let older = |operation: &OperationId| {
            Some(operation.epoch()) != open
                && !(operation.epoch().get() != 0 && operation.epoch() <= store.collected_through)
                && !store
                    .receipt_frontiers
                    .get(&ReceiptOrigin::of(*operation))
                    .is_some_and(|closure| operation.sequence() <= closure.through)
        };
        let room = store.sessions.len()
            + store.streams.len()
            + store.inbound.len()
            + deliveries(&store.messages, Walk::All).count()
            + store.receipt_frontiers.len()
            + store.operations.len()
            + store.fences.len();
        let mut rows = Vec::new();
        rows.try_reserve_exact(room)
            .map_err(|_| ReadError::AllocationFailed)?;
        rows.extend(
            store
                .sessions
                .iter()
                .filter(|(_, record)| record.state == SessionState::Active)
                .map(|(id, _)| RowKey::Session(*id)),
        );
        rows.extend((store.streams.rows().keys()).map(|key| RowKey::ReplayStream(*key)));
        rows.extend(
            store
                .inbound
                .keys()
                .map(|(session, packet)| RowKey::Inbound(*session, *packet)),
        );
        rows.extend(deliveries(&store.messages, Walk::All).map(|(id, ..)| RowKey::Outbound(id)));
        rows.extend(
            store
                .receipt_frontiers
                .keys()
                .map(|origin| RowKey::ReceiptFrontier(*origin)),
        );
        rows.extend(
            store
                .operations
                .iter_ordered()
                .into_iter()
                .filter(|(id, _)| older(id))
                .map(|(id, _)| RowKey::Operation(id)),
        );
        rows.extend(
            store
                .fences
                .keys()
                .filter(|id| older(id))
                .map(|id| RowKey::Fence(*id)),
        );
        debug_assert!(rows.len() <= room, "rows without their room");
        rows.sort_unstable();
        Ok(Self {
            revision: store.revision,
            fixed: 2 + usize::from(open.is_some()),
            routes: store.routes.values().map(RouteTargets::len).sum(),
            rows,
            next_route: (0, Vec::new(), 0),
        })
    }

    fn total(&self) -> usize {
        self.fixed + self.routes + self.rows.len()
    }

    /// The routes from the one at `place` on, each with its place among the
    /// targets of its topic.
    fn routes_from<'a>(
        &self,
        store: &'a VolatileStore,
        place: usize,
    ) -> impl Iterator<Item = (&'a SharedBytes, usize, &'a RouteTarget)> + use<'a> {
        let (served, topic, target) = &self.next_route;
        let (topic, skip) = match place.checked_sub(*served) {
            Some(past) => (topic.as_slice(), target + past),
            None => (&[][..], place),
        };
        store
            .routes
            .from(Bound::Included(topic))
            .flat_map(|(topic, targets)| {
                targets
                    .iter()
                    .enumerate()
                    .map(move |(place, target)| (topic, place, target))
            })
            .skip(skip)
    }

    /// The facts at the positions `page`, which are within `total`.
    fn serve(
        &mut self,
        store: &VolatileStore,
        page: core::ops::Range<usize>,
        meter: &mut ReadMeter,
        facts: &mut BoundedVec<RecoveredFact>,
    ) -> Result<(), ReadError> {
        let after_routes = self.fixed + self.routes;
        let mut routes = self.routes_from(store, page.start.saturating_sub(self.fixed));
        for position in page.clone() {
            let fact = if position < self.fixed {
                match (self.fixed - position, store.ledger.open_epoch()) {
                    (1, _) => FactRef::Table,
                    (2, _) => FactRef::Limits,
                    (_, Some(epoch)) => FactRef::Epoch(store.ledger.incarnation(), epoch),
                    (_, None) => return Err(ReadError::InvalidData),
                }
            } else if position < after_routes {
                let (topic, _, target) = routes.next().ok_or(ReadError::InvalidData)?;
                FactRef::Route(topic, target)
            } else {
                self.rows[position - after_routes]
                    .row(store)
                    .ok_or(ReadError::InvalidData)?
            };
            facts
                .try_push(fact.build(store, meter)?)
                .map_err(|_| ReadError::LimitExceeded)?;
        }
        if (self.fixed..after_routes).contains(&page.end) {
            let (topic, target, _) = routes.next().ok_or(ReadError::InvalidData)?;
            self.next_route = (page.end - self.fixed, topic.as_slice().to_vec(), target);
        }
        Ok(())
    }
}

pub(crate) fn recover_page(
    store: &VolatileStore,
    cursor: Option<RecoveryCursor>,
    limit: usize,
    budget: ReadBudget,
) -> Result<RecoveryPage, RecoveryRefused> {
    let refused = RecoveryRefused::Read;
    if limit == 0 {
        return Err(RecoveryRefused::EmptyPage);
    }
    budget.check_field(8).map_err(refused)?;
    budget
        .check_totals(
            limit,
            limit
                .checked_mul(128)
                .ok_or_else(|| refused(ReadError::LimitExceeded))?,
        )
        .map_err(refused)?;
    let revision = store.revision;
    let current = store.recovery_read.get();
    let (read, start) = match cursor {
        Some(cursor) if cursor.revision() != revision || cursor.read() != current => {
            return Err(RecoveryRefused::FrontierMoved);
        }
        Some(cursor) => (current, cursor.position()),
        None => (
            current
                .checked_add(1)
                .ok_or_else(|| refused(ReadError::LimitExceeded))?,
            0,
        ),
    };
    // A recovery that starts reads the state again, whatever was held.
    let held = store
        .recovery
        .take()
        .filter(|rows| start > 0 && rows.revision == revision);
    let mut rows = match held {
        Some(rows) => rows,
        None => RecoveryRows::of(store).map_err(refused)?,
    };
    if start > InventoryRows::FORMAT.facts() {
        return Err(refused(ReadError::LimitExceeded));
    }
    let total = rows.total();
    if start > total {
        return Err(refused(ReadError::InvalidData));
    }
    let end = total.min(start.saturating_add(limit));
    let mut facts =
        BoundedVec::with_capacity(limit).map_err(|_| refused(ReadError::AllocationFailed))?;
    let mut meter = ReadMeter::new(budget);
    rows.serve(store, start..end, &mut meter, &mut facts)
        .map_err(refused)?;
    let next = (end < total).then(|| RecoveryCursor::new(read, revision, end));
    if next.is_some() {
        store.recovery.replace(Some(rows));
    }
    store.recovery_read.set(read);
    Ok(RecoveryPage { facts, next })
}

pub(crate) fn build_snapshot(
    store: &VolatileStore,
    budget: ReadBudget,
) -> Result<DurableState, ReadError> {
    check_state(&store.tables())?;
    let mut meter = ReadMeter::new(budget);
    budget.check_field(8)?;
    if store.ledger.opened_by().is_some() {
        budget.check_field(24)?;
    }
    meter.step(256)?;
    if store.session_clock.is_some() {
        budget.check_field(32)?;
        meter.step(184)?;
    }
    for intent in store.wills.rows().values() {
        for field in [&intent.client_id, &intent.spec.topic, &intent.spec.payload] {
            budget.check_field(field.len())?;
        }
        meter.step(
            128usize
                .checked_add(intent.client_id.len())
                .and_then(|n| n.checked_add(intent.spec.topic.len()))
                .and_then(|n| n.checked_add(intent.spec.payload.len()))
                .and_then(|n| n.checked_add(intent.spec.properties.message_len()))
                .and_then(|n| n.checked_add(intent.owner.as_ref().map_or(0, |o| o.len())))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
    }
    for record in store.sessions.values() {
        meter.field(record.client_id.len(), MAX_CLIENT_ID_BYTES)?;
        meter.step(
            160usize
                .checked_add(if record.detached.is_some() { 40 } else { 0 })
                .and_then(|n| n.checked_add(if record.has_opened_by() { 32 } else { 0 }))
                .and_then(|n| n.checked_add(record.client_id.len()))
                .and_then(|n| n.checked_add(record.owner.as_ref().map_or(0, |o| o.len())))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
    }
    for (topic, targets) in store.routes.iter() {
        meter.field(topic.len(), STORED_TOPIC_BYTES)?;
        for _ in targets.iter() {
            meter.step(
                152usize
                    .checked_add(topic.len())
                    .ok_or(ReadError::LimitExceeded)?,
            )?;
        }
    }
    let mut replay_streams = BTreeMap::new();
    for (key, stream) in store.streams.rows().iter() {
        let filter = &stream.filter;
        let after = stream.after_topic.as_ref().map_or(0, Vec::len);
        meter.field(filter.len(), STORED_TOPIC_BYTES)?;
        meter.field(after, STORED_TOPIC_BYTES)?;
        meter.step(
            128usize
                .checked_add(filter.len())
                .and_then(|n| n.checked_add(after))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        replay_streams.insert(*key, stream.clone());
    }
    for record in store.operations.values() {
        let rlen = record.canonical_len as usize;
        meter.field(32, 32)?;
        meter.field(rlen, budget.max_field_bytes)?;
        let decision_bytes = match record.decision {
            Decision::Committed(CommitFacts::PublicationAdmitted { .. }) => 56,
            Decision::Committed(CommitFacts::InboundReleased { .. }) => 24,
            Decision::Committed(_) => 96,
            Decision::Rejected(RejectReason::CapacityExceeded(_)) => 24,
            Decision::Rejected(_) => 16,
        };
        meter.step(
            160usize
                .checked_add(decision_bytes)
                .and_then(|n| n.checked_add(rlen))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
    }
    for _ in store.fences.keys() {
        meter.field(32, 32)?;
        meter.step(160)?;
    }
    for _ in store.receipt_frontiers.keys() {
        meter.field(8, 8)?;
        meter.step(168)?;
    }
    for (topic, record) in store.retained.iter() {
        meter.field(topic.len(), STORED_TOPIC_BYTES)?;
        meter.field(record.producer_client_id.len(), MAX_CLIENT_ID_BYTES)?;
        meter.step(
            256usize
                .checked_add(topic.len())
                .and_then(|n| n.checked_add(record.producer_client_id.len()))
                .and_then(|n| n.checked_add(record.producer_owner.as_ref().map_or(0, Vec::len)))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
    }
    let mut publications = BTreeMap::new();
    let mut payloads = BTreeMap::new();
    let mut add_content = |id, held: HeldContent<'_>, meter: &mut ReadMeter| {
        let length = held.length as usize;
        meter.field(32, 32)?;
        meter.field(length, STORED_PAYLOAD_BYTES)?;
        let charged = 168usize.checked_add(length);
        meter.step(charged.ok_or(ReadError::LimitExceeded)?)?;
        let record = PayloadRecord {
            bytes: store.bytes_of(id, held)?,
            references: held.references(),
        };
        payloads.insert(id, record);
        Ok::<_, ReadError>(())
    };
    for (id, message) in store.messages.iter() {
        let rest = store.rest_of(id, message)?;
        meter.field(32, 32)?;
        meter.field(rest.topic.len(), STORED_TOPIC_BYTES)?;
        let props_bytes = rest.properties.as_ref().map_or(0, |p| p.wire_len());
        if props_bytes > 0 {
            meter.field(props_bytes, MAX_CANONICAL_PROPERTY_BYTES)?;
        }
        meter.step(
            248usize
                .checked_add(if message.expiry().is_some() { 12 } else { 0 })
                .and_then(|n| n.checked_add(rest.topic.len()))
                .and_then(|n| n.checked_add(props_bytes))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        publications.insert(id, message.record(id, &rest));
        if let Some(own) = message.own_content() {
            add_content(rest.payload(id), own, &mut meter)?;
        }
    }
    for (id, shared) in store.shared.iter() {
        add_content(id, shared.held(), &mut meter)?;
    }
    let (mut obligations, mut outbound) = (BTreeMap::new(), BTreeMap::new());
    let mut identifiers = BTreeMap::new();
    for (id, message, delivery) in deliveries(&store.messages, Walk::All) {
        meter.field(32, 32)?;
        meter.step(208)?;
        let session = store.sessions.at(delivery.target);
        let session = session.ok_or(ReadError::InvalidData)?;
        obligations.insert(id, message.obligation(delivery, session));
        if let Some(ids) = message.identifiers(id.index) {
            meter.field(ids.as_block().len(), MAX_IDS_BYTES)?;
            meter.step(ids.as_block().len())?;
            identifiers.insert(id, ids.clone());
        }
        if let Some(claim) = message.claim(id, delivery, &store.claims, session) {
            meter.step(232)?;
            outbound.insert(id, claim);
        }
    }
    for _ in store.inbound.values() {
        meter.field(32, 32)?;
        meter.step(200)?;
    }
    let mut operations = BTreeMap::new();
    for (op, record) in store.operations.iter_ordered() {
        operations.insert(
            op,
            OperationRecord {
                recipe: record.recipe.to_canonical_vec(),
                decision: record.decision,
            },
        );
    }
    let mut sessions = BTreeMap::new();
    for (&id, row) in store.sessions.iter() {
        sessions.insert(id, store.sessions.to_record(id, row));
    }
    Ok(DurableState {
        ledger: store.ledger,
        collected_through: store.collected_through,
        revision: store.revision,
        limits: store.limits,
        accounts: store.accounts,
        next_session: store.next_session,
        session_clock: store.session_clock,
        route_revision: store.route_revision,
        sessions,
        routes: store
            .routes
            .iter()
            .map(|(topic, targets)| (topic.as_slice().to_vec(), targets.iter().copied().collect()))
            .collect(),
        replay_streams,
        operations,
        fences: store.fences.keys().copied().collect(),
        receipt_frontiers: store.receipt_frontiers.clone(),
        retained: (store.retained.iter())
            .map(|(topic, record)| (topic.to_vec(), record.clone()))
            .collect(),
        kept: store.kept.rows().to_btree(),
        wills: store.wills.rows().to_btree(),
        publications,
        payloads,
        obligations,
        identifiers,
        inbound: store.inbound.to_btree(),
        outbound,
    })
}

#[cfg(test)]
mod recovery_read_tests {
    use mqttiumd_contract::ids::StoreIncarnation;
    use mqttiumd_store_api::DurableStore;

    use super::*;

    /// The last read number is used, and none after it: a first page is
    /// then refused, and the current read goes on.
    #[test]
    fn an_exhausted_read_number_refuses_a_new_read() {
        let store = VolatileStore::create(
            StoreIncarnation::new(7),
            mqttiumd_lab::store::conformance::fixture_limits(),
        );
        store.recovery_read.set(u64::MAX - 1);
        let last = store.recover(None, 1).expect("the last read");
        assert_eq!(last.next.map(RecoveryCursor::read), Some(u64::MAX));
        assert_eq!(
            store.recover(None, 1),
            Err(RecoveryRefused::Read(ReadError::LimitExceeded))
        );
        store.recover(last.next, 1).expect("the read goes on");
    }
}
