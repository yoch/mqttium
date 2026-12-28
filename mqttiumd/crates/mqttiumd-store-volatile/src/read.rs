//! Bounded validation, recovery inventory, work paging, and snapshot builders
//! for `VolatileStore`, matching `MemoryStore` and `SqliteStore` semantics.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound;

use mqttiumd_contract::capacity::{BoundedVec, PayloadBytes};
use mqttiumd_contract::command::{DeliveryCause, EpochLedger};
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::flat_map::shared::ScopedSharedMap;
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::outcome::{CommitFacts, Knowledge, RejectReason};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::properties::{MAX_CANONICAL_PROPERTY_BYTES, PublishProperties};
use mqttiumd_contract::pubsub::{
    DeliveryClaim, SubscriptionOptions, WORK_PAGE_LIMIT, WorkCursor, WorkItem,
};
use mqttiumd_contract::receipts::{MAX_RECEIPT_ORIGINS, ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::session::{MAX_SESSION_OWNER_BYTES, SessionExpiry};
use mqttiumd_contract::topic::valid_name;
use mqttiumd_contract::will::{
    MAX_WILL_PAYLOAD_BYTES, MAX_WILL_TOPIC_BYTES, WillIntent, WillState,
};
use mqttiumd_store_api::{
    Accounts, Decision, DurableState, InboundRecord, InventoryRows, MAX_CLIENT_ID_BYTES,
    ObligationPhase, ObligationRecord, OpenReceipts, OperationRecord, OutboundRecord,
    PayloadRecord, ReadBudget, ReadError, RecoveryCursor, RecoveryPage, RecoveryRefused,
    ReplayStreamRecord, RetainedRecord, RouteTarget, STORED_PAYLOAD_BYTES, STORED_TOPIC_BYTES,
    SessionClockAnchor, SessionState, WillPage, WorkPage, publication_bytes, will_content,
};

use crate::message::{VPayload, VPublication};
use crate::obligations::Obligations;
use crate::tables::{RouteTargets, SessionRows, VSession};
use crate::{InlineLive, VolatileStore};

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
    pub(crate) streams: &'a OrderedMap<(SessionId, SharedBytes), ReplayStreamRecord>,
    /// The receipts and the fences together.
    pub(crate) receipts: usize,
    pub(crate) open_receipts: OpenReceipts,
    pub(crate) receipt_frontiers: &'a BTreeMap<ReceiptOrigin, ReceiptClosure>,
    pub(crate) retained: &'a RetainedTrie<RetainedRecord>,
    pub(crate) publications: &'a ScopedSharedMap<PublicationId, VPublication>,
    pub(crate) payloads: &'a ScopedSharedMap<PayloadId, VPayload>,
    pub(crate) obligations: &'a Obligations,
    pub(crate) inline_live: &'a ScopedSharedMap<PublicationId, InlineLive>,
    /// The inbound exchanges.
    pub(crate) inbound: usize,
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
            receipts: self.operations.len() + self.fences.len(),
            open_receipts: self.open_receipts,
            receipt_frontiers: &self.receipt_frontiers,
            retained: &self.retained,
            publications: &self.publications,
            payloads: &self.payloads,
            obligations: &self.obligations,
            inline_live: &self.inline_live,
            inbound: self.inbound.len(),
        }
    }
}

/// The one delivery of an inline row.
pub(crate) const fn inline_delivery(publication: PublicationId) -> DeliveryId {
    DeliveryId {
        publication,
        index: 0,
    }
}

impl<'a> StateTables<'a> {
    /// The publication row of `id`, general or inline.
    pub(crate) fn publication(&self, id: &PublicationId) -> Option<Cow<'a, VPublication>> {
        match self.publications.get(id) {
            Some(row) => Some(Cow::Borrowed(row)),
            None => (self.inline_live.get(id)).map(|row| Cow::Owned(row.publication(*id))),
        }
    }

    /// The payload row `payload` of publication `publication`, general or
    /// inline.
    pub(crate) fn payload(
        &self,
        publication: &PublicationId,
        payload: &PayloadId,
    ) -> Option<Cow<'a, VPayload>> {
        match self.payloads.get(payload) {
            Some(row) => Some(Cow::Borrowed(row)),
            None => (self.inline_live.get(publication))
                .filter(|row| row.payload_id == *payload)
                .map(|row| Cow::Owned(row.payload_row())),
        }
    }

    /// The obligation of `delivery`, general or inline.
    pub(crate) fn obligation(&self, delivery: &DeliveryId) -> Option<ObligationRecord> {
        match self.obligations.get(delivery) {
            Some(row) => Some(*row),
            None if delivery.index == 0 => {
                (self.inline_live.get(&delivery.publication)).map(InlineLive::obligation)
            }
            None => None,
        }
    }

    /// The outbound claim of `delivery`, general or inline.
    fn claim(&self, delivery: &DeliveryId) -> Option<OutboundRecord> {
        match self.obligations.claim(delivery) {
            Some(claim) => Some(claim),
            None if delivery.index == 0 => {
                (self.inline_live.get(&delivery.publication)).map(InlineLive::outbound)
            }
            None => None,
        }
    }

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

pub(crate) fn delivery_claim(
    tables: &StateTables<'_>,
    delivery: DeliveryId,
    record: &ObligationRecord,
) -> Result<Option<DeliveryClaim>, ReadError> {
    if !(tables.active(&record.target))
        .is_some_and(|session| session.revision == record.target_revision)
    {
        return Err(ReadError::InvalidData);
    }
    let Some(claim) = tables.claim(&delivery) else {
        return if record.phase == ObligationPhase::Pending {
            Ok(None)
        } else {
            Err(ReadError::InvalidData)
        };
    };
    if claim.target != record.target
        || claim.target_revision != record.target_revision
        || claim.claim.incarnation() != tables.ledger.incarnation()
    {
        return Err(ReadError::InvalidData);
    }
    let claim = DeliveryClaim {
        operation: claim.claim,
        packet_id: claim.packet_id,
        await_pubcomp: record.phase == ObligationPhase::AwaitPubcomp,
    };
    if !claim.valid_for(record.qos) {
        return Err(ReadError::InvalidData);
    }
    Ok(Some(claim))
}

/// The message of the copy `delivery`, if the two agree.
pub(crate) fn check_delivery_metadata<'a>(
    tables: &StateTables<'a>,
    delivery: DeliveryId,
    record: &ObligationRecord,
) -> Result<Cow<'a, VPublication>, ReadError> {
    let publication = tables
        .publication(&delivery.publication)
        .ok_or(ReadError::InvalidData)?;
    if (record.retain && !publication.retain)
        || (record.cause == DeliveryCause::RetainedReplay
            && (!record.retain
                || publication.retained_version().is_none()
                || publication.retained_version() == Some(delivery.publication)))
        || (record.cause == DeliveryCause::LiveExact && publication.retained_version().is_some())
    {
        return Err(ReadError::InvalidData);
    }
    Ok(publication)
}

pub(crate) fn validate_wills(tables: &StateTables<'_>) -> Result<(), ReadError> {
    tables.open_receipts.within()?;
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
    for (topic, record) in tables.retained.iter() {
        meter.field(topic.len(), STORED_TOPIC_BYTES)?;
        meter.field(record.producer_client_id.len(), MAX_CLIENT_ID_BYTES)?;
        meter.charge(
            256usize
                .checked_add(topic.len())
                .and_then(|n| n.checked_add(record.producer_client_id.len()))
                .and_then(|n| n.checked_add(record.producer_owner.as_ref().map_or(0, Vec::len)))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        let publication = tables
            .publications
            .get(&record.publication)
            .ok_or(ReadError::InvalidData)?;
        let payload = tables
            .payloads
            .get(&publication.payload(record.publication))
            .ok_or(ReadError::InvalidData)?;
        if topic.is_empty()
            || topic.contains(&0)
            || std::str::from_utf8(topic).is_err()
            || topic.iter().any(|b| matches!(*b, b'+' | b'#'))
            || record.producer_client_id.is_empty()
            || record.producer_client_id.contains(&0)
            || std::str::from_utf8(&record.producer_client_id).is_err()
            || publication.topic.as_slice() != topic
            || !publication.retain
            || publication.retained_version().is_some()
            || payload.bytes.is_empty()
            || payload.references == 0
        {
            return Err(ReadError::InvalidData);
        }
        if payload.bytes.len() > STORED_PAYLOAD_BYTES {
            return Err(ReadError::LimitExceeded);
        }
    }
    Ok(())
}

/// What the first page of a recovery refuses.
pub(crate) fn check_inventory_bound(tables: &StateTables<'_>) -> Result<(), ReadError> {
    check_inventory(tables)?;
    for delivery in tables.obligations.claimed_ids() {
        let record = tables
            .obligations
            .get(&delivery)
            .ok_or(ReadError::InvalidData)?;
        delivery_claim(tables, delivery, record)?;
    }
    check_inline(tables)
}

/// The claims of the inline rows.
fn check_inline(tables: &StateTables<'_>) -> Result<(), ReadError> {
    for (publication, row) in tables.inline_live.iter() {
        delivery_claim(tables, inline_delivery(publication), &row.obligation())?;
    }
    Ok(())
}

/// Every rule of an inventory but those of the claims.
fn check_inventory(tables: &StateTables<'_>) -> Result<(), ReadError> {
    validate_wills(tables)?;
    // An instant says something only beside the broker's time.
    if tables.session_clock.is_none()
        && (tables.publications.iter()).any(|(_, row)| row.expiry().is_some())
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
    let inline = tables.inline_live.len();
    let held = InventoryRows {
        routes: tables
            .routes
            .values()
            .fold(0usize, |rows, targets| rows.saturating_add(targets.len())),
        sessions: tables.sessions.len,
        replay_streams: tables.streams.len(),
        inbound: tables.inbound,
        obligations: tables.obligations.len().saturating_add(inline),
        receipts: tables.receipts,
        receipt_origins: tables.receipt_frontiers.len(),
        claims: tables.obligations.claims().saturating_add(inline),
        retained: tables.retained.len(),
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
    // The replay of each session that is served next.
    let mut first: BTreeMap<SessionId, (Revision, &SharedBytes)> = BTreeMap::new();
    for ((session, filter), stream) in tables.streams.iter() {
        let place = (stream.cutoff_rev, filter);
        let first = first.entry(*session).or_insert(place);
        *first = place.min(*first);
    }
    for ((session, filter), stream) in tables.streams.iter() {
        // It ends with its subscription, and started with a commit. The first
        // of its session alone has served pages.
        let targets = tables.routes.get(filter.as_slice());
        if targets.is_none_or(|targets| targets.get(*session).is_none())
            || stream.cutoff_rev.get() > tables.revision
            || (stream.after_topic.is_some() && first[session] != (stream.cutoff_rev, filter))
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
/// the SQLite store): the messages, the Wills and the retained messages.
pub(crate) fn check_state(tables: &StateTables<'_>) -> Result<(), ReadError> {
    check_inventory(tables)?;
    validate_retained(tables, ReadBudget::complete())?;
    let inline = tables.inline_live.len();
    let payloads = tables.payloads.len().saturating_add(inline);
    let most = InventoryRows::FORMAT;
    if tables.publications.len().saturating_add(inline) > most.publications()
        || payloads > most.obligations
    {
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
        payloads: payloads as u64,
        payload_bytes: PayloadBytes::ZERO,
        publication_bytes: (tables.streams.values())
            .map(ReplayStreamRecord::own_bytes)
            .sum(),
        wills: tables.wills.len() as u64,
        will_bytes: 0,
        retained: 0,
        retained_bytes: 0,
        ..*tables.accounts
    };
    for intent in tables.wills.values() {
        check_owner(intent.owner.as_ref().map(SharedBytes::as_slice))?;
        held.will_bytes += will_content(&intent.spec, &intent.client_id, intent.owner.as_ref());
    }
    for record in tables.retained.values() {
        check_owner(record.producer_owner.as_deref())?;
        let publication = tables.publications.get(&record.publication);
        let publication = publication.ok_or(ReadError::InvalidData)?;
        let payload = tables
            .payloads
            .get(&publication.payload(record.publication));
        let payload = payload.ok_or(ReadError::InvalidData)?;
        let message = payload.bytes.len() as u64 + publication.own_bytes();
        let more = held.with(record.accounts(message));
        held = more.map_err(|_| ReadError::InvalidData)?;
    }
    for target in tables.routes.values().flat_map(RouteTargets::iter) {
        if tables.active(&target.session).is_none() {
            return Err(ReadError::InvalidData);
        }
    }
    let inline = tables.inline_live.iter().map(|(_, row)| (&row.topic, None));
    let general = tables.publications.iter();
    let general = general.map(|(_, row)| (&row.topic, row.properties.as_deref()));
    for (topic, properties) in general.chain(inline) {
        step()?;
        let bytes = properties.map_or(0, PublishProperties::wire_len);
        if topic.len() > STORED_TOPIC_BYTES || bytes > MAX_CANONICAL_PROPERTY_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        if !valid_name(topic.as_slice()) || properties.is_some_and(PublishProperties::is_empty) {
            return Err(ReadError::InvalidData);
        }
        held.publication_bytes += publication_bytes(topic.as_slice(), properties);
    }
    let inline = tables.inline_live.iter().map(|(_, row)| &row.payload);
    let general = tables.payloads.iter().map(|(_, row)| &row.bytes);
    let mut payload_bytes = 0u64;
    for payload in general.chain(inline) {
        step()?;
        if payload.len() > STORED_PAYLOAD_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        payload_bytes += payload.len() as u64;
    }
    held.payload_bytes = PayloadBytes::new(payload_bytes);
    if held != *tables.accounts {
        return Err(ReadError::InvalidData);
    }
    // Each claim is read with its copy: one that no copy has is left over.
    let mut claims = 0;
    for (delivery, record) in tables.obligations.iter() {
        step()?;
        let message = check_delivery_metadata(tables, delivery, record)?;
        let payload = message.payload(delivery.publication);
        if tables.payloads.get(&payload).is_none() {
            return Err(ReadError::InvalidData);
        }
        claims += usize::from(delivery_claim(tables, delivery, record)?.is_some());
    }
    if claims != tables.obligations.claims() {
        return Err(ReadError::InvalidData);
    }
    check_inline(tables)
}

/// Whether a sweep can read the message `id`, `visited` copies of which it
/// visits. Called after the inline rows moved to the general tables.
pub(crate) fn check_message_candidate(
    store: &VolatileStore,
    id: PublicationId,
    visited: u64,
) -> Result<(), ReadError> {
    debug_assert!(store.inline_live.is_empty(), "sweep reads general rows");
    let publication = store.publications.get(&id).ok_or(ReadError::InvalidData)?;
    let topic = publication.topic.as_slice();
    if topic.is_empty()
        || topic.len() > STORED_TOPIC_BYTES
        || topic.contains(&0)
        || topic.iter().any(|b| matches!(b, b'+' | b'#'))
        || std::str::from_utf8(topic).is_err()
    {
        return Err(ReadError::InvalidData);
    }
    let mut references = visited;
    if !store.validated {
        for (delivery, _) in store.obligations.claims_apart() {
            if delivery.publication == id && !store.obligations.contains_key(&delivery) {
                return Err(ReadError::InvalidData);
            }
        }
    }
    let mut retained = false;
    if store.validated {
        if store.is_retained(id) {
            retained = true;
            references = references.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        }
    } else {
        for (rtopic, value) in store.retained.iter() {
            if value.publication != id {
                continue;
            }
            if retained
                || !publication.retain
                || publication.retained_version().is_some()
                || rtopic != topic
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
        let payload = store
            .payloads
            .get(&publication.payload(id))
            .ok_or(ReadError::InvalidData)?;
        if payload.references < references
            || payload.bytes.len() > STORED_PAYLOAD_BYTES
            || retained && payload.bytes.is_empty()
        {
            return Err(ReadError::InvalidData);
        }
    }
    Ok(())
}

pub(crate) fn will_page(
    store: &VolatileStore,
    after: Option<OperationId>,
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
    for intent in store.wills.pending_after(after) {
        let bytes = 128usize
            .checked_add(intent.client_id.len())
            .and_then(|n| n.checked_add(intent.spec.topic.len()))
            .and_then(|n| n.checked_add(intent.spec.payload.len()))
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
    Ok(WillPage { items, next })
}

pub(crate) fn will_of(
    store: &VolatileStore,
    client: &[u8],
) -> Result<Option<WillIntent>, ReadError> {
    if !store.has_will_for_client(client)? {
        return Ok(None);
    }
    let mut wills = store.wills.rows().values();
    Ok(wills.find(|w| w.client_id.as_slice() == client).cloned())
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
        // Inline rows are only created in a validated store.
        debug_assert!(store.inline_live.is_empty());
        check_inventory_bound(tables)?;
        for (delivery, record) in store.obligations.iter() {
            if record.target == session {
                check_delivery_metadata(tables, delivery, record)?;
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
            let record = tables.obligation(&delivery).ok_or(ReadError::InvalidData)?;
            let record = &record;
            let publication = tables
                .publication(&delivery.publication)
                .ok_or(ReadError::InvalidData)?;
            let payload_id = publication.payload(delivery.publication);
            let payload = tables
                .payload(&delivery.publication, &payload_id)
                .ok_or(ReadError::InvalidData)?;
            let properties = publication.properties.as_ref().map_or(0, |p| p.wire_len());
            if publication.topic.len() > STORED_TOPIC_BYTES
                || payload.bytes.len() > STORED_PAYLOAD_BYTES
                || properties > MAX_CANONICAL_PROPERTY_BYTES
            {
                return Err(ReadError::LimitExceeded);
            }
            let (topic, payload_len) = (publication.topic.len(), payload.bytes.len());
            match mqttiumd_store_api::work_row(bytes, taken, topic, payload_len, properties) {
                Ok(total) => taken = total,
                Err(row) => {
                    left_out = row;
                    more = true;
                    break;
                }
            }
            if !store.validated {
                check_delivery_metadata(tables, delivery, record)?;
            }
            let claim = delivery_claim(tables, delivery, record)?;
            items
                .try_push(WorkItem {
                    order_rev,
                    delivery,
                    target: record.target,
                    target_revision: record.target_revision,
                    qos: record.qos,
                    cause: record.cause,
                    retain: record.retain,
                    expiry: publication.expiry(),
                    properties: publication.properties.clone(),
                    // Zero-copy Arc clone on the hot delivery path!
                    topic: publication.topic.clone(),
                    payload: store.bytes_of(payload_id, payload.number, &payload.bytes)?,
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
    ReplayStream(SessionId, &'a SharedBytes, Revision),
    Inbound(InboundPacketId, &'a InboundRecord),
    Operation(OperationId, &'a crate::VOperation),
    Fence(OperationId),
    Outbound(DeliveryId, ObligationRecord),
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
            Self::ReplayStream(_, filter, _) => filter.len(),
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
            Self::ReplayStream(session, filter, cutoff_rev) => {
                meter.field(filter.len(), STORED_TOPIC_BYTES)?;
                RecoveredFact::ReplayStream {
                    session,
                    filter: filter.clone(),
                    cutoff_rev,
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
            Self::Outbound(delivery, record) => {
                meter.field(32, 32)?;
                let tables = &store.tables();
                let claim = delivery_claim(tables, delivery, &record)?;
                RecoveredFact::OutboundDelivery {
                    delivery,
                    target: record.target,
                    target_revision: record.target_revision,
                    qos: record.qos,
                    expiry: tables
                        .publication(&delivery.publication)
                        .ok_or(ReadError::InvalidData)?
                        .expiry(),
                    claim,
                    cause: record.cause,
                    order_rev: record.order_rev,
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
    /// By its cut-off and its place among those of that cut-off.
    ReplayStream(SessionId, Revision, usize),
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
            Self::ReplayStream(session, cutoff, place) => {
                let filter = store.streams.at(session, cutoff, place)?;
                FactRef::ReplayStream(session, filter, cutoff)
            }
            Self::Inbound(session, packet) => {
                FactRef::Inbound(packet, store.inbound.get(&(session, packet))?)
            }
            Self::Outbound(id) => FactRef::Outbound(id, store.tables().obligation(&id)?),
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
        let mut rows = Vec::new();
        rows.try_reserve_exact(
            store.sessions.len()
                + store.streams.len()
                + store.inbound.len()
                + store.obligations.len()
                + store.inline_live.len()
                + store.receipt_frontiers.len()
                + store.operations.len()
                + store.fences.len(),
        )
        .map_err(|_| ReadError::AllocationFailed)?;
        rows.extend(
            store
                .sessions
                .iter()
                .filter(|(_, record)| record.state == SessionState::Active)
                .map(|(id, _)| RowKey::Session(*id)),
        );
        rows.extend(
            (store.streams.in_order())
                .map(|(session, cutoff, place)| RowKey::ReplayStream(session, cutoff, place)),
        );
        rows.extend(
            store
                .inbound
                .keys()
                .map(|(session, packet)| RowKey::Inbound(*session, *packet)),
        );
        rows.extend(store.obligations.iter().map(|(id, _)| RowKey::Outbound(id)));
        rows.extend(store.inline_live.iter().map(|(publication, _)| {
            RowKey::Outbound(DeliveryId {
                publication,
                index: 0,
            })
        }));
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
    for ((session, filter), stream) in store.streams.rows().iter() {
        let after = stream.after_topic.as_ref().map_or(0, Vec::len);
        meter.field(filter.len(), STORED_TOPIC_BYTES)?;
        meter.field(after, STORED_TOPIC_BYTES)?;
        meter.step(
            128usize
                .checked_add(filter.len())
                .and_then(|n| n.checked_add(after))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        replay_streams.insert((*session, filter.as_slice().to_vec()), stream.clone());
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
    for (id, record) in store.publications.iter() {
        meter.field(32, 32)?;
        meter.field(record.topic.len(), STORED_TOPIC_BYTES)?;
        let props_bytes = record.properties.as_ref().map_or(0, |p| p.wire_len());
        if props_bytes > 0 {
            meter.field(props_bytes, MAX_CANONICAL_PROPERTY_BYTES)?;
        }
        meter.step(
            248usize
                .checked_add(if record.expiry().is_some() { 12 } else { 0 })
                .and_then(|n| n.checked_add(record.topic.len()))
                .and_then(|n| n.checked_add(props_bytes))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        publications.insert(id, record.record(id));
    }
    for (id, row) in store.inline_live.iter() {
        meter.field(32, 32)?;
        meter.field(row.topic.len(), STORED_TOPIC_BYTES)?;
        meter.step(
            248usize
                .checked_add(row.topic.len())
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        publications.insert(id, row.publication(id).record(id));
    }
    let mut payloads = BTreeMap::new();
    for (id, record) in store.payloads.iter() {
        meter.field(32, 32)?;
        meter.field(record.bytes.len(), STORED_PAYLOAD_BYTES)?;
        meter.step(
            168usize
                .checked_add(record.bytes.len())
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        payloads.insert(
            id,
            PayloadRecord {
                bytes: store.bytes_of(id, record.number, &record.bytes)?,
                references: record.references,
            },
        );
    }
    for (_, row) in store.inline_live.iter() {
        meter.field(32, 32)?;
        meter.field(row.payload.len(), STORED_PAYLOAD_BYTES)?;
        meter.step(
            168usize
                .checked_add(row.payload.len())
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        payloads.insert(
            row.payload_id,
            PayloadRecord {
                bytes: store.bytes_of(row.payload_id, row.order_rev.get(), &row.payload)?,
                references: 1,
            },
        );
    }
    let mut obligations = BTreeMap::new();
    for (delivery, record) in store.obligations.iter() {
        meter.field(32, 32)?;
        meter.step(208)?;
        obligations.insert(delivery, *record);
    }
    for (publication, row) in store.inline_live.iter() {
        meter.field(32, 32)?;
        meter.step(208)?;
        obligations.insert(inline_delivery(publication), row.obligation());
    }
    let mut outbound = BTreeMap::new();
    for delivery in store.obligations.claimed_ids() {
        meter.field(32, 32)?;
        meter.step(232)?;
        outbound.extend(
            store
                .obligations
                .claim(&delivery)
                .map(|out| (delivery, out)),
        );
    }
    for (publication, row) in store.inline_live.iter() {
        meter.field(32, 32)?;
        meter.step(232)?;
        outbound.insert(inline_delivery(publication), row.outbound());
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
        wills: store.wills.rows().to_btree(),
        publications,
        payloads,
        obligations,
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
