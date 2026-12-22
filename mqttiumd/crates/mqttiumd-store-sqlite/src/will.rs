//! Bounded durable Will intentions; the installing Open is their causal identity.
use super::*;
use mqttiumd_contract::session::{SessionAction, SessionChange, SessionLifecycle};
use mqttiumd_contract::will::{
    MAX_WILL_INTENTS, MAX_WILL_PAYLOAD_BYTES, MAX_WILL_TOPIC_BYTES, WillIntent, WillPublication,
    WillSpec, WillState,
};
use mqttiumd_store_api::WillPage;

fn state(raw: i64) -> Result<WillState, Fault> {
    match raw {
        1 => Ok(WillState::Armed),
        2 => Ok(WillState::Pending),
        _ => Err(Fault::Corrupt),
    }
}
fn retain(raw: i64) -> Result<bool, Fault> {
    match raw {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Fault::Corrupt),
    }
}
fn qos(raw: i64) -> Result<Qos, Fault> {
    u8::try_from(raw)
        .ok()
        .and_then(Qos::from_wire)
        .ok_or(Fault::Corrupt)
}
fn metadata(
    conn: &Connection,
    row: &rusqlite::Row<'_>,
    meta: &Meta,
) -> Result<(OperationId, SessionId, WillState, bool, usize), Fault> {
    let id = OperationId::from_be_slice(reader::borrow_blob(row, 0, 32)?).map_err(|_| Corrupt)?;
    if id.incarnation() != meta.ledger.incarnation()
        || id.sequence().get() == 0
        || id.epoch().get() == 0
        || id.epoch() > meta.ledger.last_opened()
    {
        return Err(Fault::Corrupt);
    }
    let session = SessionId::from_be_slice(reader::borrow_blob(row, 1, 8)?).map_err(|_| Corrupt)?;
    if session.get() == 0 || session >= meta.next_session {
        return Err(Fault::Corrupt);
    }
    let state = state(row.get(2)?)?;
    let retain = retain(row.get(6)?)?;
    qos(row.get(7)?)?;
    sessions::owner(row, 8)?;
    let client = reader::borrow_blob(row, 3, mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES)?;
    let topic = reader::borrow_blob(row, 4, MAX_WILL_TOPIC_BYTES)?;
    let payload = reader::borrow_blob(row, 5, MAX_WILL_PAYLOAD_BYTES)?;
    if client.is_empty()
        || client.contains(&0)
        || std::str::from_utf8(client).is_err()
        || topic.is_empty()
        || topic.iter().any(|b| matches!(*b, 0 | b'+' | b'#'))
        || std::str::from_utf8(topic).is_err()
    {
        return Err(Fault::Corrupt);
    }
    if state == WillState::Armed {
        let mut statement = conn.prepare_cached(
            "SELECT opened_by,client_id FROM sessions \
             WHERE id=?1 AND state=1 AND detached_by IS NULL",
        )?;
        let mut rows = statement.query([session.to_be_bytes().as_slice()])?;
        let Some(binding) = rows.next()? else {
            return Err(Fault::Corrupt);
        };
        if reader::borrow_blob(binding, 0, 32)? != id.to_be_bytes()
            || reader::borrow_blob(
                binding,
                1,
                mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES,
            )? != client
        {
            return Err(Fault::Corrupt);
        }
    }
    let bytes = 128usize
        .checked_add(client.len())
        .and_then(|n| n.checked_add(topic.len()))
        .and_then(|n| n.checked_add(payload.len()))
        .ok_or(ReadError::LimitExceeded)?;
    Ok((id, session, state, retain, bytes))
}
fn build(
    conn: &Connection,
    row: &rusqlite::Row<'_>,
    meta: &Meta,
    budget: ReadBudget,
) -> Result<WillIntent, Fault> {
    let (id, session, state, retain, bytes) = metadata(conn, row, meta)?;
    budget.check_totals(1, bytes)?;
    for (index, maximum) in [
        (3, mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES),
        (4, MAX_WILL_TOPIC_BYTES),
        (5, MAX_WILL_PAYLOAD_BYTES),
    ] {
        budget.check_field(reader::borrow_blob(row, index, maximum)?.len())?;
    }
    let copy = |index, maximum| -> Result<SharedBytes, Fault> {
        SharedBytes::copy_from(reader::borrow_blob(row, index, maximum)?, maximum)
            .map_err(|_| Fault::Read(ReadError::AllocationFailed))
    };
    let owner = sessions::owner(row, 8)?
        .map(|name| {
            SharedBytes::copy_from(&name, mqttiumd_contract::session::MAX_SESSION_OWNER_BYTES)
                .map_err(|_| Fault::Read(ReadError::AllocationFailed))
        })
        .transpose()?;
    Ok(WillIntent {
        id,
        session,
        state,
        client_id: copy(3, mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES)?,
        owner,
        spec: WillSpec {
            retain,
            qos: qos(row.get(7)?)?,
            topic: copy(4, MAX_WILL_TOPIC_BYTES)?,
            payload: copy(5, MAX_WILL_PAYLOAD_BYTES)?,
        },
    })
}
/// Columns 0..=6 as before the Will QoS; 7 is the QoS, 8 the owner.
const SELECT: &str = "SELECT id,session,state,client_id,topic,payload,retain,qos,owner \
                      FROM wills ORDER BY id LIMIT 1025";

/// What the Will of a row of `SELECT` holds (`will_content`).
fn content_of(row: &rusqlite::Row<'_>) -> Result<u64, Fault> {
    let topic = reader::borrow_blob(row, 4, MAX_WILL_TOPIC_BYTES)?;
    let payload = reader::borrow_blob(row, 5, MAX_WILL_PAYLOAD_BYTES)?;
    Ok((topic.len() + payload.len()) as u64)
}

pub(super) fn snapshot(
    conn: &Connection,
    meta: &Meta,
    budget: ReadBudget,
) -> Result<BTreeMap<OperationId, WillIntent>, Fault> {
    let mut statement = conn.prepare_cached(SELECT)?;
    let mut rows = statement.query([])?;
    let mut out = BTreeMap::new();
    let mut meter = reader::Meter::new(budget);
    let mut content = 0u64;
    while let Some(row) = rows.next()? {
        if out.len() >= MAX_WILL_INTENTS {
            return Err(ReadError::LimitExceeded.into());
        }
        let (id, _, _, _, bytes) = metadata(conn, row, meta)?;
        meter.charge(bytes)?;
        content = content
            .checked_add(content_of(row)?)
            .ok_or(ReadError::LimitExceeded)?;
        if message_bytes(out.len() as u64 + 1, content) > meta.limits.will_bytes() {
            return Err(ReadError::LimitExceeded.into());
        }
        let intent = build(conn, row, meta, budget)?;
        out.insert(id, intent);
    }
    Ok(out)
}

pub(super) fn page(
    conn: &Connection,
    meta: &Meta,
    after: Option<OperationId>,
    limit: usize,
    budget: ReadBudget,
) -> Result<WillPage, Fault> {
    if limit == 0 || limit > MAX_WILL_INTENTS || limit > budget.max_rows {
        return Err(ReadError::LimitExceeded.into());
    }
    let mut items = BoundedVec::with_capacity(limit).map_err(|_| ReadError::AllocationFailed)?;
    let mut statement = conn.prepare_cached(SELECT)?;
    let mut rows = statement.query([])?;
    let mut meter = reader::Meter::new(budget);
    let mut count = 0usize;
    let mut content = 0u64;
    let mut more = false;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > MAX_WILL_INTENTS {
            return Err(ReadError::LimitExceeded.into());
        }
        // Validate before filtering: corrupt state is never interpreted as no work.
        let (id, _, state, _, bytes) = metadata(conn, row, meta)?;
        content = content
            .checked_add(content_of(row)?)
            .ok_or(ReadError::LimitExceeded)?;
        if message_bytes(count as u64, content) > meta.limits.will_bytes() {
            return Err(ReadError::LimitExceeded.into());
        }
        if state != WillState::Pending || after.is_some_and(|a| id <= a) {
            continue;
        }
        if items.len() == limit {
            more = true;
            continue;
        }
        meter.charge(bytes)?;
        items
            .try_push(build(conn, row, meta, budget)?)
            .map_err(|_| ReadError::AllocationFailed)?;
    }
    let next = more
        .then(|| items.as_slice().last().map(|i| i.id))
        .flatten();
    Ok(WillPage { items, next })
}

/// Whether `client` still has a Will, every Will being checked on the way.
///
/// `meta` is the metadata the rows are judged against: inside a
/// transaction, the metadata of that transaction. The stored metadata is
/// older there: a group writes it once, before its commit, so a Will a
/// member before installed names a session the stored `next_session` does
/// not count yet.
pub(super) fn has_client(conn: &Connection, meta: &Meta, client: &[u8]) -> Result<bool, Fault> {
    let mut statement=conn.prepare_cached("SELECT \
                                           w.state,w.client_id,length(w.topic),length(w.payload),w.id,w.session,s.opened_by,s.client_id,s.detached_by,w.retain \
                                           FROM wills w LEFT JOIN sessions s ON s.id=w.session \
                                           LIMIT 1025")?;
    let mut rows = statement.query([])?;
    let mut count = 0usize;
    let mut found = false;
    let mut content = 0u64;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > MAX_WILL_INTENTS {
            return Err(ReadError::LimitExceeded.into());
        }
        let phase = state(row.get(0)?)?;
        retain(row.get(9)?)?;
        let id =
            OperationId::from_be_slice(reader::borrow_blob(row, 4, 32)?).map_err(|_| Corrupt)?;
        let session =
            SessionId::from_be_slice(reader::borrow_blob(row, 5, 8)?).map_err(|_| Corrupt)?;
        if id.incarnation() != meta.ledger.incarnation()
            || id.epoch().get() == 0
            || id.epoch() > meta.ledger.last_opened()
            || id.sequence().get() == 0
            || session.get() == 0
            || session >= meta.next_session
        {
            return Err(Fault::Corrupt);
        }
        let stored =
            reader::borrow_blob(row, 1, mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES)?;
        if stored.is_empty() || stored.contains(&0) || std::str::from_utf8(stored).is_err() {
            return Err(Fault::Corrupt);
        }
        if phase == WillState::Armed
            && (reader::borrow_blob(row, 6, 32)? != id.to_be_bytes()
                || reader::borrow_blob(
                    row,
                    7,
                    mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES,
                )? != stored
                || !matches!(row.get_ref(8)?, rusqlite::types::ValueRef::Null))
        {
            return Err(Fault::Corrupt);
        }
        let topic: i64 = row.get(2)?;
        let payload: i64 = row.get(3)?;
        if topic <= 0
            || topic > MAX_WILL_TOPIC_BYTES as i64
            || payload < 0
            || payload > MAX_WILL_PAYLOAD_BYTES as i64
        {
            return Err(ReadError::LimitExceeded.into());
        }
        content = content
            .checked_add((payload + topic) as u64)
            .ok_or(ReadError::LimitExceeded)?;
        if message_bytes(count as u64, content) > meta.limits.will_bytes() {
            return Err(ReadError::LimitExceeded.into());
        }
        found |= stored == client;
    }
    Ok(found)
}

pub(super) fn recover(conn: &Connection, meta: &Meta) -> Result<(), Fault> {
    let mut statement = conn.prepare_cached(SELECT)?;
    let mut rows = statement.query([])?;
    let mut count = 0usize;
    let mut content = 0u64;
    while let Some(row) = rows.next()? {
        count = count.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        if count > MAX_WILL_INTENTS {
            return Err(ReadError::LimitExceeded.into());
        }
        metadata(conn, row, meta)?;
        content = content
            .checked_add(content_of(row)?)
            .ok_or(ReadError::LimitExceeded)?;
        if message_bytes(count as u64, content) > meta.limits.will_bytes() {
            return Err(ReadError::LimitExceeded.into());
        }
    }
    drop(rows);
    drop(statement);
    conn.prepare_cached("UPDATE wills SET state=2 WHERE state=1")?
        .execute([])?;
    Ok(())
}

pub(super) fn open(
    conn: &Connection,
    meta: &mut Meta,
    stored: &mut counts::Stored,
    command: &SessionLifecycle,
) -> Guard<CommitFacts> {
    let SessionAction::OpenWillAt {
        owner,
        client_id,
        expected,
        clean_start,
        expiry,
        now,
        will,
    } = &command.action
    else {
        return refused(RejectReason::PreconditionFailed);
    };
    let owner = owner.as_ref().map(SharedBytes::as_slice);
    // Before anything else is decided for this Open, and before any delete.
    let current = sessions::owned_session(conn, meta, client_id.as_slice(), owner)?;
    if has_client(conn, meta, client_id.as_slice())? {
        return refused(RejectReason::PreconditionFailed);
    }
    if let Some(spec) = will
        && (spec.topic.len() > meta.limits.max_topic_bytes
            || spec.payload.len() > meta.limits.max_payload_bytes)
    {
        return refused(RejectReason::PreconditionFailed);
    }
    let legacy = SessionLifecycle {
        operation: command.operation,
        action: SessionAction::OpenAt {
            client_id: client_id.clone(),
            expected: *expected,
            clean_start: *clean_start,
            expiry: *expiry,
            now: *now,
        },
    };
    let facts = sessions::stage_owned(conn, meta, stored, &legacy, owner, Some(current))?;
    if let (Some(spec), CommitFacts::SessionLifecycle(SessionChange::Opened { session, .. })) =
        (will, facts)
    {
        // The deliveries of the session this one replaces have left.
        charge(meta, Accounts::will(will_content(spec)))?;
        if meta.accounts.wills > MAX_WILL_INTENTS as u64
            || message_bytes(meta.accounts.wills, meta.accounts.will_bytes)
                > meta.limits.will_bytes()
        {
            return refused(RejectReason::CapacityExceeded(Resource::PayloadBytes));
        }
        conn.prepare_cached(
            "INSERT INTO wills(id,session,state,retain,qos,owner,client_id,topic,payload) \
             VALUES(?1,?2,1,?3,?4,?5,?6,?7,?8)",
        )?
        .execute(params![
            command.operation.to_be_bytes().as_slice(),
            session.to_be_bytes().as_slice(),
            i64::from(spec.retain),
            i64::from(spec.qos.to_wire()),
            owner,
            client_id.as_slice(),
            spec.topic.as_slice(),
            spec.payload.as_slice(),
        ])?;
    }
    Ok(facts)
}

/// Removes the Wills a `DELETE … RETURNING length(payload)+length(topic)`
/// names, and what they take from the account; how many there were.
pub(super) fn remove(
    conn: &Connection,
    meta: &mut Meta,
    delete: &str,
    key: impl rusqlite::Params,
) -> Result<u64, Fault> {
    let mut statement = conn.prepare_cached(delete)?;
    let mut rows = statement.query(key)?;
    let mut removed = 0;
    while let Some(row) = rows.next()? {
        let content = u64::try_from(row.get::<_, i64>(0)?).map_err(|_| Corrupt)?;
        meta.accounts = meta
            .accounts
            .released(Accounts::will(content))
            .ok_or(Fault::Corrupt)?;
        removed += 1;
    }
    Ok(removed)
}

pub(super) fn end(
    conn: &Connection,
    meta: &mut Meta,
    stored: &mut counts::Stored,
    command: &SessionLifecycle,
) -> Guard<CommitFacts> {
    let SessionAction::EndWill {
        guard,
        expiry,
        observed_at,
        publish,
    } = command.action
    else {
        return refused(RejectReason::PreconditionFailed);
    };
    let binding: Option<Vec<u8>> = conn
        .query_row(
            "SELECT opened_by FROM sessions WHERE id=?1 AND state=1 AND detached_by IS NULL",
            [guard.session.to_be_bytes().as_slice()],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if binding.as_deref()
        != guard
            .opened_by
            .as_ref()
            .map(|id| id.to_be_bytes())
            .as_ref()
            .map(<[u8; 32]>::as_slice)
        || guard.opened_by.is_none()
    {
        return refused(RejectReason::PreconditionFailed);
    }
    let key = guard
        .opened_by
        .ok_or(Abort::Refused(RejectReason::PreconditionFailed))?
        .to_be_bytes();
    if publish {
        conn.prepare_cached("UPDATE wills SET state=2 WHERE id=?1 AND session=?2 AND state=1")?
            .execute(params![
                key.as_slice(),
                guard.session.to_be_bytes().as_slice()
            ])?;
    } else {
        remove(
            conn,
            meta,
            "DELETE FROM wills WHERE id=?1 AND session=?2 AND state=1 RETURNING length(payload)+length(topic)",
            params![key.as_slice(), guard.session.to_be_bytes().as_slice()],
        )?;
    }
    let detach = SessionLifecycle {
        operation: command.operation,
        action: SessionAction::Detach {
            guard,
            expiry,
            observed_at,
        },
    };
    sessions::stage(conn, meta, stored, &detach)
}

pub(super) fn publish(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    member_delta: &mut TxDelta,
    value: &WillPublication,
    payload: Option<&SharedBytes>,
) -> Guard<CommitFacts> {
    let mut statement = conn.prepare_cached(
        "SELECT id,session,state,client_id,topic,payload,retain,qos,owner FROM wills WHERE id=?1",
    )?;
    let mut rows = statement.query([value.will.to_be_bytes().as_slice()])?;
    let Some(row) = rows.next()? else {
        return refused(RejectReason::PreconditionFailed);
    };
    let intent = build(conn, row, meta, ReadBudget::PAGE)?;
    // A receiver gets the Will at most at the QoS its client asked for.
    if intent.state != WillState::Pending
        || value
            .targets
            .as_slice()
            .iter()
            .any(|target| target.effective_qos > intent.spec.qos)
        || (value.live_retain.is_some() && !intent.spec.retain)
        || (value.live_retain.is_none() && intent.spec.retain && !value.targets.is_empty())
        || value.topic != intent.spec.topic
        || payload != Some(&intent.spec.payload)
        || value.payload.length.get() != intent.spec.payload.len() as u64
    {
        return refused(RejectReason::PreconditionFailed);
    }
    drop(rows);
    drop(statement);
    // The message takes the place its Will held.
    if remove(
        conn,
        meta,
        "DELETE FROM wills WHERE id=?1 AND state=2 RETURNING length(payload)+length(topic)",
        [value.will.to_be_bytes().as_slice()],
    )? != 1
    {
        return refused(RejectReason::PreconditionFailed);
    }
    let admit = Admission {
        expiry: None,
        properties: None,
        operation: value.operation,
        request: None,
        will_source: Some((intent.client_id.as_slice(), intent.owner.as_ref())),
        publication: value.publication,
        source_session: intent.session,
        source_revision: Revision::new(0),
        inbound: None,
        route_revision: value.route_revision,
        qos: intent.spec.qos,
        // A refused retained Will writes no retained value.
        retain: value.live_retain.is_some(),
        topic: &value.topic,
        payload: value.payload,
        costs: value.costs,
        targets: value.targets.as_slice(),
    };
    stage_publication(
        conn,
        meta,
        caches,
        delta,
        member_delta,
        admit,
        value.live_retain.as_ref(),
        payload,
    )?;
    Ok(CommitFacts::WillPublished {
        will: value.will,
        publication: value.publication,
    })
}

pub(super) fn is_open_will_recipe(canonical: &[u8]) -> bool {
    canonical.get(6) == Some(&8) && matches!(canonical.get(39), Some(5 | 7 | 8))
}

/// The receipts of the openings a file holds, counted no further than one
/// past what a store admits.
fn open_receipts(conn: &Connection) -> Result<OpenReceipts, Fault> {
    let mut held = OpenReceipts::default();
    let mut statement = conn.prepare_cached(
        "SELECT length(recipe) FROM operations \
         WHERE substr(recipe,7,1)=x'08' AND substr(recipe,40,1) IN (x'05',x'07',x'08')",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let length: i64 = row.get(0)?;
        held = held.and(usize::try_from(length).map_err(|_| Corrupt)?);
        held.within()?;
    }
    Ok(held)
}

/// Refuses a file that holds more of them than a store admits.
pub(super) fn check_open_receipts(conn: &Connection) -> Result<(), Fault> {
    open_receipts(conn).map(drop)
}

/// Whether there is room for the receipt of `canonical`. The openings are
/// bounded before a new receipt is created: exhaustion returns unknown,
/// leaving the small reserved fence path available. The count is guarded by
/// `StoreCaches` (`PRAGMA data_version` + staged delta).
pub(super) fn receipt_capacity_cached(
    conn: &Connection,
    canonical: &[u8],
    caches: &mut StoreCaches,
    delta: &TxDelta,
) -> Result<bool, Fault> {
    let held = match caches.open_receipts {
        Some(held) => held,
        None => *caches.open_receipts.insert(open_receipts(conn)?),
    };
    let opening = is_open_will_recipe(canonical).then_some(canonical.len());
    Ok(held.plus(delta.open_receipts).has_room(opening)?)
}
