//! The rows of a stored state, given one at a time.
//!
//! A start builds the tables of a store in memory from them: a state read
//! whole first would be in memory twice, and leave its memory in pieces
//! between the payloads, which stay.

use std::collections::BTreeMap;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, Row};

use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, OutboundPacketId, PayloadId, PublicationId, Revision,
    SessionId,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::{MAX_CANONICAL_PROPERTY_BYTES, PublishProperties};
use mqttiumd_contract::receipts::ReceiptClosure;
use mqttiumd_contract::session::SessionExpiry;
use mqttiumd_contract::subscription_id::SubscriptionIds;
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::{
    DurableState, InboundRecord, InventoryRows, KeptRecord, ObligationPhase, ObligationRecord,
    OperationRecord, OutboundRecord, PayloadRecord, PayloadSize, PublicationRecord, ReadBudget,
    ReadError, ReplayStreamRecord, RetainedRecord, RouteTarget, STORED_PAYLOAD_BYTES,
    STORED_TOPIC_BYTES, SessionClockAnchor, SessionRecord,
};

use crate::codec::{
    blob_digest, blob_exchange, blob_u64, code_cause, code_inbound_phase, code_obligation_phase,
    code_qos, code_session_state,
};
use crate::contents::Contents;
use crate::counts::check_row_counts;
use crate::error::Fault;
use crate::meta::{Meta, read_meta};
use crate::receipts::decision_of;
use crate::{
    OpenError, StateMeta, StateRows, Written, message_expiry, reader, receipts, retained, routes,
    sessions, will,
};

/// What a read of the whole state takes of each payload.
pub(crate) trait ReadPayload: Clone {
    /// The rows, the identity and the references first.
    const SELECT: &'static str;
    /// The bytes of `contents` that the rows give, and the most of one row.
    fn given(contents: &Contents) -> (u64, u64);

    fn read(row: &Row<'_>, references: u64, budget: ReadBudget) -> Result<Self, Fault>;
}

impl ReadPayload for PayloadRecord {
    const SELECT: &'static str =
        "SELECT id, refs, bytes, number, crc FROM payloads ORDER BY number";

    fn given(contents: &Contents) -> (u64, u64) {
        (contents.bytes, contents.longest)
    }

    fn read(row: &Row<'_>, references: u64, budget: ReadBudget) -> Result<Self, Fault> {
        let most = budget.max_field_bytes;
        let bytes = SharedBytes::tail_of(reader::copy_blob(row, 2, most)?, 0, most)
            .map_err(|_| Fault::Read(ReadError::LimitExceeded))?;
        let record = Self {
            bytes,
            references,
            check: row.get("crc")?,
        };
        if !record.is_whole() {
            return Err(Fault::Corrupt);
        }
        Ok(record)
    }
}

/// SQLite finds the length of a value without its pages.
impl ReadPayload for PayloadSize {
    const SELECT: &'static str =
        "SELECT id, refs, length(bytes), number FROM payloads ORDER BY number";

    fn given(contents: &Contents) -> (u64, u64) {
        (8 * contents.count() as u64, 8)
    }

    fn read(row: &Row<'_>, references: u64, _: ReadBudget) -> Result<Self, Fault> {
        let length = u64::try_from(row.get::<_, i64>(2)?).map_err(|_| Fault::Corrupt)?;
        if length > STORED_PAYLOAD_BYTES as u64 {
            return Err(Fault::Read(ReadError::LimitExceeded));
        }
        Ok(Self { length, references })
    }
}

/// The rows of a stored state, under the read transaction of its caller. Each
/// is decoded, and held against the rows it depends on, before it is given.
pub struct StoredRows<'c> {
    conn: &'c Connection,
    meta: Meta,
    session_clock: Option<SessionClockAnchor>,
    budget: ReadBudget,
}

impl std::fmt::Debug for StoredRows<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("StoredRows").field(&self.meta()).finish()
    }
}

impl<'c> StoredRows<'c> {
    /// Counts and measures the rows of every table: one that is over a bound
    /// is refused before any is given.
    pub(crate) fn measured<P: ReadPayload>(
        conn: &'c Connection,
        budget: ReadBudget,
    ) -> Result<Self, Fault> {
        let meta = read_meta(conn)?;
        let contents = check_row_counts(conn, &meta)?;
        reader::snapshot::<P>(conn, &meta, &contents, budget)?;
        drop(contents);
        message_expiry::validate(conn, InventoryRows::FORMAT.publications())?;
        Ok(Self {
            conn,
            session_clock: sessions::clock(conn)?,
            meta,
            budget,
        })
    }

    /// Gives each row that `sql` finds to `take`.
    fn each(&self, sql: &str, mut take: impl FnMut(&Row<'_>) -> Written) -> Written {
        let mut statement = self.conn.prepare(sql).map_err(Fault::from)?;
        let mut rows = statement.query([]).map_err(Fault::from)?;
        while let Some(row) = rows.next().map_err(Fault::from)? {
            take(row)?;
        }
        Ok(())
    }

    /// The publications, each with its content if that is still stored: its
    /// number and its length, without its bytes.
    pub fn publications_and_sizes(
        &self,
        mut write: impl FnMut(PublicationId, &PublicationRecord, Option<(u64, PayloadSize)>) -> Written,
    ) -> Written {
        let sql = "SELECT p.id, p.operation, p.source, p.topic, p.qos, p.retain, p.payload, \
                   p.retained_version, p.expiry_from, p.expiry_interval, p.properties, \
                   c.number, length(c.bytes), c.refs FROM publications p LEFT JOIN payloads c \
                   ON c.number = p.content AND c.id = p.payload ORDER BY p.id";
        self.each(sql, |row| {
            let (id, record) = publication(row, self.budget)?;
            let content = match row.get(11)? {
                None => None,
                Some(at) => {
                    let length =
                        u64::try_from(row.get::<_, i64>(12)?).map_err(|_| Fault::Corrupt)?;
                    let references = number(row, 13)?;
                    Some((content_number(at)?, PayloadSize { length, references }))
                }
            };
            write(id, &record, content)
        })
    }

    fn payloads_as<P: ReadPayload>(
        &self,
        mut write: impl FnMut(u64, PayloadId, &P) -> Written,
    ) -> Written {
        self.each(P::SELECT, |row| {
            let (id, record) = payload(row, self.budget)?;
            write(content_number(row.get(3)?)?, id, &record)
        })
    }

    /// The whole state.
    pub(crate) fn state<P: ReadPayload>(&self) -> Result<DurableState<P>, OpenError> {
        let mut state = DurableState {
            ledger: self.meta.ledger,
            collected_through: self.meta.collected_through,
            revision: self.meta.revision,
            limits: self.meta.limits,
            accounts: self.meta.accounts,
            next_session: self.meta.next_session,
            session_clock: self.session_clock,
            route_revision: self.meta.route_revision,
            sessions: BTreeMap::new(),
            routes: BTreeMap::new(),
            replay_streams: BTreeMap::new(),
            operations: BTreeMap::new(),
            fences: std::collections::BTreeSet::new(),
            receipt_frontiers: BTreeMap::new(),
            retained: BTreeMap::new(),
            kept: BTreeMap::new(),
            wills: BTreeMap::new(),
            publications: BTreeMap::new(),
            payloads: BTreeMap::new(),
            obligations: BTreeMap::new(),
            identifiers: BTreeMap::new(),
            inbound: BTreeMap::new(),
            outbound: BTreeMap::new(),
        };
        self.sessions(|id, row| {
            state.sessions.insert(id, row.clone());
            Ok(())
        })?;
        self.routes(|topic, _, target| {
            match state.routes.get_mut(topic) {
                Some(targets) => targets.push(*target),
                None => drop(state.routes.insert(topic.to_vec(), vec![*target])),
            }
            Ok(())
        })?;
        self.operations(|id, row| {
            state.operations.insert(id, row.clone());
            Ok(())
        })?;
        self.fences(|id| {
            state.fences.insert(id);
            Ok(())
        })?;
        self.publications(|id, row, _| {
            state.publications.insert(id, row.clone());
            Ok(())
        })?;
        self.payloads_as(|_, id, row: &P| {
            if state.payloads.insert(id, row.clone()).is_some() {
                return Err(Fault::Corrupt.into());
            }
            Ok(())
        })?;
        self.obligations(|id, row, ids| {
            state.obligations.insert(id, *row);
            state.identifiers.extend(ids.map(|ids| (id, ids.clone())));
            Ok(())
        })?;
        self.outbound(|id, row| {
            state.outbound.insert(id, *row);
            Ok(())
        })?;
        self.inbound(|session, packet, row| {
            state.inbound.insert((session, packet), *row);
            Ok(())
        })?;
        self.replay_streams(|session, cutoff, change, row| {
            (state.replay_streams).insert((session, cutoff, change), row.clone());
            Ok(())
        })?;
        self.receipt_frontiers(|row| {
            state.receipt_frontiers.insert(row.origin, *row);
            Ok(())
        })?;
        self.retained(|topic, row| {
            state.retained.insert(topic.to_vec(), row.clone());
            Ok(())
        })?;
        self.kept(|end, row| {
            state.kept.insert(end, row.clone());
            Ok(())
        })?;
        self.wills(|id, row| {
            state.wills.insert(id, row.clone());
            Ok(())
        })?;
        Ok(state)
    }
}

impl StateRows for StoredRows<'_> {
    fn meta(&self) -> StateMeta {
        StateMeta {
            ledger: self.meta.ledger,
            collected_through: self.meta.collected_through,
            revision: self.meta.revision,
            limits: self.meta.limits,
            accounts: self.meta.accounts,
            next_session: self.meta.next_session,
            session_clock: self.session_clock,
            route_revision: self.meta.route_revision,
        }
    }

    fn sessions(&self, mut write: impl FnMut(SessionId, &SessionRecord) -> Written) -> Written {
        let sql = "SELECT id, client_id, revision, state, expiry, opened_by, detached_by, \
                   deadline, owner FROM sessions ORDER BY id";
        self.each(sql, |row| {
            let (id, record) = session(row, &self.meta, self.budget)?;
            if self.session_clock.is_none() && matches!(record.expiry, SessionExpiry::After(_)) {
                return Err(Fault::Corrupt.into());
            }
            write(id, &record)
        })
    }

    fn wills(&self, write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written {
        will::each(self.conn, &self.meta, self.budget, write)
    }

    fn routes(&self, mut write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written {
        let sql = "SELECT topic, session, qos, options, sub_id FROM routes \
                   ORDER BY topic, position";
        let (mut topic, mut at) = (Vec::<u8>::new(), 0);
        self.each(sql, |row| {
            let (filter, target) = route(row, self.budget)?;
            if topic == filter {
                at += 1;
            } else {
                topic.clear();
                topic.extend_from_slice(filter);
                at = 0;
            }
            write(filter, at, &target)
        })
    }

    fn operations(
        &self,
        mut write: impl FnMut(OperationId, &OperationRecord) -> Written,
    ) -> Written {
        let sql = "SELECT id, recipe, decision, publication, exchange, reason, resource, facts \
                   FROM operations ORDER BY id";
        self.each(sql, |row| {
            let (id, record) = operation(row, self.budget)?;
            write(id, &record)
        })
    }

    fn fences(&self, mut write: impl FnMut(OperationId) -> Written) -> Written {
        self.each("SELECT id FROM fences ORDER BY id", |row| {
            write(operation_id(row, 0)?)
        })
    }

    fn receipt_frontiers(&self, write: impl FnMut(&ReceiptClosure) -> Written) -> Written {
        let rows = receipts::all_frontiers(self.conn, &self.meta, self.budget)?;
        rows.values().try_for_each(write)
    }

    fn publications(
        &self,
        mut write: impl FnMut(PublicationId, &PublicationRecord, Option<u64>) -> Written,
    ) -> Written {
        let sql = "SELECT id, operation, source, topic, qos, retain, payload, retained_version, \
                   expiry_from, expiry_interval, properties, content FROM publications ORDER BY id";
        self.each(sql, |row| {
            let (id, record) = publication(row, self.budget)?;
            let content = row.get::<_, Option<i64>>(11)?.map(content_number);
            write(id, &record, content.transpose()?)
        })
    }

    fn retained(&self, write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written {
        retained::each(self.conn, write)
    }

    fn kept(&self, write: impl FnMut(Revision, &KeptRecord) -> Written) -> Written {
        retained::each_kept(self.conn, self.meta.revision, write)
    }

    fn payloads(&self, write: impl FnMut(u64, PayloadId, &PayloadRecord) -> Written) -> Written {
        self.payloads_as(write)
    }

    fn obligations(
        &self,
        mut write: impl FnMut(DeliveryId, &ObligationRecord, Option<&SubscriptionIds>) -> Written,
    ) -> Written {
        let sql = "SELECT o.publication, o.idx, o.target, o.target_revision, o.qos, o.cause, \
                   o.phase, o.retain, o.order_rev, p.retain, p.retained_version, c.idx, \
                   o.sub_ids \
                   FROM obligations o LEFT JOIN publications p ON p.id = o.publication \
                   LEFT JOIN outbound c ON c.publication = o.publication AND c.idx = o.idx \
                   ORDER BY o.publication, o.idx";
        self.each(sql, |row| {
            let (id, record) = obligation(row)?;
            let ids = routes::identifiers(row, 12)?;
            write(id, &record, ids.as_ref())
        })
    }

    fn replay_streams(
        &self,
        mut write: impl FnMut(SessionId, Revision, u8, &ReplayStreamRecord) -> Written,
    ) -> Written {
        let sql = "SELECT session, cutoff_rev, change, qos, options, sub_id, filter, \
                   after_topic FROM replay_streams ORDER BY session, cutoff_rev, change";
        self.each(sql, |row| {
            let change = u8::try_from(row.get::<_, i64>(2)?).map_err(|_| Fault::Corrupt)?;
            let cutoff = Revision::new(number(row, 1)?);
            write(session_id(row, 0)?, cutoff, change, &replay_stream(row)?)
        })
    }

    fn outbound(&self, mut write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written {
        // Its obligation is that of the copy it claims (`message_expiry::validate`).
        let sql = "SELECT publication, idx, target, target_revision, packet_id, claim \
                   FROM outbound ORDER BY publication, idx";
        self.each(sql, |row| {
            let (id, record) = outbound(row, &self.meta)?;
            write(id, &record)
        })
    }

    fn inbound(
        &self,
        mut write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written {
        let sql = "SELECT session, packet_id, exchange, publication, phase, digest FROM inbound \
                   ORDER BY session, packet_id";
        self.each(sql, |row| {
            let (session, packet, record) = inbound(row)?;
            write(session, packet, &record)
        })
    }
}

fn session_id(row: &Row<'_>, index: usize) -> Result<SessionId, Fault> {
    SessionId::from_be_slice(reader::borrow_blob(row, index, 8)?).map_err(|_| Fault::Corrupt)
}

fn operation_id(row: &Row<'_>, index: usize) -> Result<OperationId, Fault> {
    OperationId::from_be_slice(reader::borrow_blob(row, index, 32)?).map_err(|_| Fault::Corrupt)
}

fn publication_id(row: &Row<'_>, index: usize) -> Result<PublicationId, Fault> {
    PublicationId::from_be_slice(reader::borrow_blob(row, index, 32)?).map_err(|_| Fault::Corrupt)
}

fn optional_publication_id(row: &Row<'_>, index: usize) -> Result<Option<PublicationId>, Fault> {
    match row.get_ref(index)? {
        ValueRef::Null => Ok(None),
        _ => publication_id(row, index).map(Some),
    }
}

fn payload_id(row: &Row<'_>, index: usize) -> Result<PayloadId, Fault> {
    PayloadId::from_be_slice(reader::borrow_blob(row, index, 32)?).map_err(|_| Fault::Corrupt)
}

/// The number SQLite has for a content.
fn content_number(number: i64) -> Result<u64, Fault> {
    u64::try_from(number).map_err(|_| Fault::Corrupt)
}

fn number(row: &Row<'_>, index: usize) -> Result<u64, Fault> {
    Ok(blob_u64(reader::borrow_blob(row, index, 8)?)?)
}

fn flag(row: &Row<'_>, index: usize) -> Result<bool, Fault> {
    match row.get::<_, i64>(index)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Fault::Corrupt),
    }
}

/// The copy that the first two columns name.
fn delivery_id(row: &Row<'_>) -> Result<DeliveryId, Fault> {
    Ok(DeliveryId {
        publication: publication_id(row, 0)?,
        index: u32::try_from(row.get::<_, i64>(1)?).map_err(|_| Fault::Corrupt)?,
    })
}

fn session(
    row: &Row<'_>,
    meta: &Meta,
    budget: ReadBudget,
) -> Result<(SessionId, SessionRecord), Fault> {
    let expiry = sessions::decode_expiry(row.get(4)?)?;
    let opened_by = sessions::attachment(reader::optional_blob(row, 5, 32)?.as_deref(), meta)?;
    let record = SessionRecord {
        client_id: reader::copy_blob(row, 1, budget.max_field_bytes)?,
        revision: Revision::new(number(row, 2)?),
        state: code_session_state(row.get(3)?)?,
        expiry,
        opened_by,
        detached: sessions::detachment(row, 6, 7, expiry, opened_by, meta)?,
        owner: sessions::owner(row, 8)?,
    };
    Ok((session_id(row, 0)?, record))
}

fn route<'r>(row: &'r Row<'_>, budget: ReadBudget) -> Result<(&'r [u8], RouteTarget), Fault> {
    let filter = reader::borrow_blob(row, 0, STORED_TOPIC_BYTES.min(budget.max_field_bytes))?;
    routes::route_filter(filter)?;
    let target = RouteTarget {
        session: session_id(row, 1)?,
        qos: code_qos(row.get(2)?)?,
        options: routes::route_options(row.get(3)?)?,
        identifier: routes::route_identifier(row.get(4)?)?,
    };
    Ok((filter, target))
}

fn operation(row: &Row<'_>, budget: ReadBudget) -> Result<(OperationId, OperationRecord), Fault> {
    let record = OperationRecord {
        recipe: reader::copy_blob(row, 1, budget.max_field_bytes)?,
        decision: decision_of(row, 2)?.decode()?,
    };
    Ok((operation_id(row, 0)?, record))
}

pub(crate) fn publication(
    row: &Row<'_>,
    budget: ReadBudget,
) -> Result<(PublicationId, PublicationRecord), Fault> {
    let most = MAX_CANONICAL_PROPERTY_BYTES.min(budget.max_field_bytes);
    let properties = match reader::optional_blob(row, 10, most)? {
        None => None,
        Some(raw) => {
            let parsed = PublishProperties::decode_canonical(&raw).map_err(|_| Fault::Corrupt)?;
            if parsed.is_empty() {
                return Err(Fault::Corrupt);
            }
            Some(std::sync::Arc::new(parsed))
        }
    };
    let record = PublicationRecord {
        expiry: message_expiry::decode(row, 8)?,
        properties,
        retained_version: optional_publication_id(row, 7)?,
        operation: operation_id(row, 1)?,
        source: session_id(row, 2)?,
        topic: reader::topic_name(row, 3, budget.max_field_bytes)?.to_vec(),
        qos: code_qos(row.get(4)?)?,
        retain: flag(row, 5)?,
        payload: payload_id(row, 6)?,
    };
    Ok((publication_id(row, 0)?, record))
}

pub(crate) fn payload<P: ReadPayload>(
    row: &Row<'_>,
    budget: ReadBudget,
) -> Result<(PayloadId, P), Fault> {
    let id = payload_id(row, 0)?;
    let references = number(row, 1)?;
    Ok((id, P::read(row, references, budget)?))
}

/// Refuses a copy that its message cannot have made. `row` gives the `retain`
/// of the message in the column `at`, and its `retained_version` in the next.
fn copy_of_its_message(
    row: &Row<'_>,
    at: usize,
    publication: PublicationId,
    cause: DeliveryCause,
    retain: bool,
) -> Result<(), Fault> {
    let retained = flag(row, at)?;
    let version = optional_publication_id(row, at + 1)?;
    let made = match cause {
        DeliveryCause::RetainedReplay => {
            retain && version.is_some_and(|version| version != publication)
        }
        DeliveryCause::LiveExact => version.is_none(),
    };
    if made && (retained || !retain) {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}

/// A copy, held against its message, and against its claim when it waits for
/// a PUBCOMP.
fn obligation(row: &Row<'_>) -> Result<(DeliveryId, ObligationRecord), Fault> {
    let id = delivery_id(row)?;
    let record = ObligationRecord {
        retain: flag(row, 7)?,
        target: session_id(row, 2)?,
        target_revision: Revision::new(number(row, 3)?),
        qos: code_qos(row.get(4)?)?,
        cause: code_cause(row.get(5)?)?,
        phase: code_obligation_phase(row.get(6)?)?,
        order_rev: Revision::new(number(row, 8)?),
    };
    copy_of_its_message(row, 9, id.publication, record.cause, record.retain)?;
    let claimed = !matches!(row.get_ref(11)?, ValueRef::Null);
    if record.phase == ObligationPhase::AwaitPubcomp && (record.qos != Qos::ExactlyOnce || !claimed)
    {
        return Err(Fault::Corrupt);
    }
    Ok((id, record))
}

fn outbound(row: &Row<'_>, meta: &Meta) -> Result<(DeliveryId, OutboundRecord), Fault> {
    let id = delivery_id(row)?;
    let record = OutboundRecord {
        target: session_id(row, 2)?,
        target_revision: Revision::new(number(row, 3)?),
        packet_id: u16::try_from(row.get::<_, i64>(4)?)
            .ok()
            .and_then(OutboundPacketId::new)
            .ok_or(Fault::Corrupt)?,
        claim: operation_id(row, 5)?,
    };
    if record.claim.incarnation() != meta.ledger.incarnation() {
        return Err(Fault::Corrupt);
    }
    Ok((id, record))
}

fn inbound(row: &Row<'_>) -> Result<(SessionId, InboundPacketId, InboundRecord), Fault> {
    let packet = u16::try_from(row.get::<_, i64>(1)?)
        .ok()
        .and_then(InboundPacketId::new)
        .ok_or(Fault::Corrupt)?;
    let record = InboundRecord {
        exchange: blob_exchange(reader::borrow_blob(row, 2, 16)?)?,
        publication: publication_id(row, 3)?,
        phase: code_inbound_phase(row.get(4)?)?,
        digest: blob_digest(reader::borrow_blob(row, 5, 8)?)?,
    };
    Ok((session_id(row, 0)?, packet, record))
}

fn replay_stream(row: &Row<'_>) -> Result<ReplayStreamRecord, Fault> {
    let filter = reader::borrow_blob(row, 6, STORED_TOPIC_BYTES)?;
    routes::route_filter(filter)?;
    Ok(ReplayStreamRecord {
        filter: SharedBytes::copy_from(filter, STORED_TOPIC_BYTES).map_err(|_| Fault::Corrupt)?,
        qos: code_qos(row.get(3)?)?,
        options: routes::route_options(row.get(4)?)?,
        identifier: routes::route_identifier(row.get(5)?)?,
        after_topic: reader::optional_blob(row, 7, STORED_TOPIC_BYTES)?,
    })
}
