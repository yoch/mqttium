//! Immutable lifetime metadata and receiptless bounded maintenance.
use super::*;
use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::message_expiry::{ExpiryState, MessageExpiry, MessageTime};
use mqttiumd_store_api::{
    ExpiredDelivery, MESSAGE_EXPIRY_SWEEP_DELIVERIES, MESSAGE_EXPIRY_SWEEP_PUBLICATIONS,
    MessageExpirySweep,
};
use rusqlite::types::ValueRef;

/// Decode the complete nullable shape before using any temporal predicate.
pub(super) fn decode(
    row: &rusqlite::Row<'_>,
    first: usize,
) -> Result<Option<MessageExpiry>, Fault> {
    let interval = match (row.get_ref(first)?, row.get_ref(first + 1)?) {
        (ValueRef::Null, ValueRef::Null) => return Ok(None),
        (_, ValueRef::Integer(value)) => u32::try_from(value).map_err(|_| Fault::Corrupt)?,
        _ => return Err(Fault::Corrupt),
    };
    Ok(Some(MessageExpiry {
        observed: MessageTime {
            logical: blob_u64(reader::borrow_blob(row, first, 8)?)?,
        },
        interval,
    }))
}

pub(super) fn publication(
    conn: &Connection,
    id: PublicationId,
) -> Result<Option<MessageExpiry>, Fault> {
    let mut statement =
        conn.prepare_cached("SELECT expiry_from,expiry_interval FROM publications WHERE id=?1")?;
    let mut rows = statement.query([id.to_be_bytes().as_slice()])?;
    let row = rows.next()?.ok_or(Fault::Corrupt)?;
    decode(row, 0)
}

/// Refuses a stored state whose messages or whose claims are damaged, or that
/// holds more than `bound` messages. No payload is read.
pub(super) fn validate(conn: &Connection, bound: usize) -> Result<(), Fault> {
    let mut statement =
        conn.prepare_cached("SELECT p.expiry_from,p.expiry_interval FROM publications p LIMIT ?1")?;
    let mut rows = statement.query([past(bound)])?;
    let mut count = 0usize;
    let mut expiring = false;
    while let Some(row) = rows.next()? {
        count = count.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        if count > bound {
            return Err(ReadError::LimitExceeded.into());
        }
        expiring |= decode(row, 0)?.is_some();
    }
    if expiring && sessions::clock(conn)?.is_none() {
        return Err(Fault::Corrupt);
    }
    let invalid: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM outbound c \
         LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
         WHERE (o.publication IS NULL OR o.target!=c.target OR \
         o.target_revision!=c.target_revision OR o.qos NOT IN (1,2) OR (o.phase=2 AND o.qos!=2) \
         OR o.cause NOT IN (1,2)) LIMIT 1)",
        [],
        |row| row.get(0),
    )?;
    if invalid {
        return Err(Fault::Corrupt);
    }
    Ok(())
}

fn guard_failure<R>(error: Abort<R>) -> Fault {
    match error {
        Abort::Read(fault) => fault,
        Abort::Fault | Abort::Refused(_) => Fault::Corrupt,
    }
}

/// What a page reads of a message before its copies.
struct Message {
    retain: bool,
    version: Option<PublicationId>,
    payload: PayloadId,
    expiry: Option<MessageExpiry>,
    /// Whether it is the retained message of its topic.
    retained: bool,
}

/// The message `id`, whether it has expired or not. SQLite keeps its topic and
/// its payload.
fn message(conn: &Connection, id: PublicationId) -> Result<Message, Fault> {
    let id = id.to_be_bytes();
    let mut statement = conn.prepare_cached(
        "SELECT qos,retain,retained_version,topic,payload,expiry_from,expiry_interval \
         FROM publications WHERE id=?1",
    )?;
    let mut rows = statement.query([id.as_slice()])?;
    let row = rows.next()?.ok_or(Fault::Corrupt)?;
    code_qos(row.get(0)?)?;
    let retain = match row.get::<_, i64>(1)? {
        0 => false,
        1 => true,
        _ => return Err(Fault::Corrupt),
    };
    let version = reader::optional_blob(row, 2, 32)?
        .as_deref()
        .map(PublicationId::from_be_slice)
        .transpose()
        .map_err(|_| Fault::Corrupt)?;
    let topic = reader::borrow_blob(row, 3, STORED_TOPIC_BYTES)?;
    if topic.is_empty()
        || topic.contains(&0)
        || topic.iter().any(|b| matches!(b, b'+' | b'#'))
        || std::str::from_utf8(topic).is_err()
    {
        return Err(Fault::Corrupt);
    }
    let payload =
        PayloadId::from_be_slice(reader::borrow_blob(row, 4, 32)?).map_err(|_| Fault::Corrupt)?;
    let expiry = decode(row, 5)?;
    let mut entry = conn.prepare_cached(
        "SELECT producer_client_id FROM retained WHERE topic=?1 AND publication=?2",
    )?;
    let mut entry = entry.query(params![topic, id.as_slice()])?;
    let entry = entry.next()?;
    if let Some(row) = entry {
        let client = reader::borrow_blob(row, 0, MAX_CLIENT_ID_BYTES)?;
        if !retain
            || version.is_some()
            || client.is_empty()
            || client.contains(&0)
            || std::str::from_utf8(client).is_err()
        {
            return Err(Fault::Corrupt);
        }
    }
    Ok(Message {
        retain,
        version,
        payload,
        expiry,
        retained: entry.is_some(),
    })
}

/// The copies of one message that a page visits: those of the indexes after
/// `after`, up to `through`.
struct Visited {
    after: i64,
    through: i64,
    copies: usize,
    /// Those that no transmission has claimed.
    unclaimed: u64,
    /// The last of them, when the message has others.
    stopped: Option<u32>,
}

/// The copies of a message after an index, each with its claim and its session.
pub(super) const COPIES: &str = "SELECT \
     o.idx,o.target,o.target_revision,o.qos,o.cause,o.phase,o.retain,\
     c.target,c.target_revision,c.packet_id,c.claim,s.revision,s.state \
     FROM obligations o \
     LEFT JOIN outbound c ON c.publication=o.publication AND c.idx=o.idx \
     LEFT JOIN sessions s ON s.id=o.target \
     WHERE o.publication=?1 AND o.idx>?2 ORDER BY o.idx LIMIT ?3";

/// Reads at most `room` copies of the expired message `id`, after the index
/// `after`, and says in `result` which ones end.
fn visit(
    conn: &Connection,
    meta: &Meta,
    id: PublicationId,
    message: &Message,
    after: Option<u32>,
    room: usize,
    result: &mut MessageExpirySweep,
) -> Result<Visited, Fault> {
    let after = after.map_or(-1, i64::from);
    let mut visited = Visited {
        after,
        through: i64::MAX,
        copies: 0,
        unclaimed: 0,
        stopped: None,
    };
    let mut last = None;
    let mut statement = conn.prepare_cached(COPIES)?;
    let mut rows = statement.query(params![id.to_be_bytes().as_slice(), after, past(room)])?;
    while let Some(row) = rows.next()? {
        if visited.copies == room {
            visited.through = last.map_or(after, i64::from);
            visited.stopped = last;
            break;
        }
        visited.copies += 1;
        let index = u32::try_from(row.get::<_, i64>(0)?).map_err(|_| Fault::Corrupt)?;
        last = Some(index);
        let target = SessionId::from_be_slice(reader::borrow_blob(row, 1, 8)?)
            .map_err(|_| Fault::Corrupt)?;
        let revision = blob_u64(reader::borrow_blob(row, 2, 8)?)?;
        let qos = code_qos(row.get(3)?)?;
        let cause = code_cause(row.get(4)?)?;
        let await_pubcomp = code_obligation_phase(row.get(5)?)? == ObligationPhase::AwaitPubcomp;
        let kept_retain = match row.get::<_, i64>(6)? {
            0 => false,
            1 => true,
            _ => return Err(Fault::Corrupt),
        };
        if (kept_retain && !message.retain)
            || (cause == DeliveryCause::LiveExact && message.version.is_some())
            || (cause == DeliveryCause::RetainedReplay
                && (!kept_retain || message.version.is_none_or(|version| version == id)))
            || code_session_state(row.get(12)?)? != SessionState::Active
            || blob_u64(reader::borrow_blob(row, 11, 8)?)? != revision
        {
            return Err(Fault::Corrupt);
        }
        if !matches!(row.get_ref(9)?, ValueRef::Null) {
            u16::try_from(row.get::<_, i64>(9)?)
                .ok()
                .and_then(OutboundPacketId::new)
                .ok_or(Fault::Corrupt)?;
            let claim = OperationId::from_be_slice(reader::borrow_blob(row, 10, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            if qos == Qos::AtMostOnce
                || (await_pubcomp && qos != Qos::ExactlyOnce)
                || claim.incarnation() != meta.ledger.incarnation()
                || reader::borrow_blob(row, 7, 8)? != target.to_be_bytes()
                || blob_u64(reader::borrow_blob(row, 8, 8)?)? != revision
            {
                return Err(Fault::Corrupt);
            }
            continue;
        }
        if await_pubcomp
            || !matches!(row.get_ref(7)?, ValueRef::Null)
            || !matches!(row.get_ref(8)?, ValueRef::Null)
            || !matches!(row.get_ref(10)?, ValueRef::Null)
        {
            return Err(Fault::Corrupt);
        }
        visited.unclaimed += 1;
        let ended = ExpiredDelivery {
            delivery: DeliveryId {
                publication: id,
                index,
            },
            target,
            payload_len: 0,
            qos,
        };
        (result.removed.try_push(ended)).map_err(|_| ReadError::LimitExceeded)?;
    }
    Ok(visited)
}

/// Whether the claims of the copies visited are those of the table: one
/// without its copy would stay when the message leaves.
fn check_claims(conn: &Connection, id: PublicationId, visited: &Visited) -> Result<(), Fault> {
    let claims: i64 = conn
        .prepare_cached(
            "SELECT count(*) FROM outbound WHERE publication=?1 AND idx>?2 AND idx<=?3",
        )?
        .query_row(
            params![id.to_be_bytes().as_slice(), visited.after, visited.through],
            |row| row.get(0),
        )?;
    if u64::try_from(claims).ok() != (visited.copies as u64).checked_sub(visited.unclaimed) {
        return Err(Fault::Corrupt);
    }
    Ok(())
}

/// Whether the payload of `message` is held by its `copies` that were visited
/// and by its retained value.
fn check_payload(conn: &Connection, message: &Message, copies: usize) -> Result<(), Fault> {
    let holders = copies as u64 + u64::from(message.retained);
    if holders == 0 {
        return Ok(());
    }
    let mut statement =
        conn.prepare_cached("SELECT refs,length,length(bytes) FROM payloads WHERE id=?1")?;
    let mut rows = statement.query([message.payload.to_be_bytes().as_slice()])?;
    let row = rows.next()?.ok_or(Fault::Corrupt)?;
    let refs = blob_u64(reader::borrow_blob(row, 0, 8)?)?;
    let length = blob_u64(reader::borrow_blob(row, 1, 8)?)?;
    if refs < holders
        || length > STORED_PAYLOAD_BYTES as u64
        || u64::try_from(row.get::<_, i64>(2)?).map_err(|_| Fault::Corrupt)? != length
        || (message.retained && length == 0)
    {
        return Err(Fault::Corrupt);
    }
    Ok(())
}

/// Ends the copies visited that no transmission has claimed.
fn end_copies(
    conn: &Connection,
    meta: &mut Meta,
    id: PublicationId,
    visited: &Visited,
) -> Result<(), Fault> {
    let publication = id.to_be_bytes();
    let ended = conn
        .prepare_cached(
            "DELETE FROM obligations WHERE publication=?1 AND idx>?2 AND idx<=?3 \
             AND NOT EXISTS(SELECT 1 FROM outbound c \
             WHERE c.publication=?1 AND c.idx=obligations.idx)",
        )?
        .execute(params![
            publication.as_slice(),
            visited.after,
            visited.through
        ])?;
    if ended as u64 != visited.unclaimed {
        return Err(Fault::Corrupt);
    }
    release_copies(conn, meta, &publication, visited.unclaimed)
        .map(drop)
        .map_err(guard_failure)
}

/// The publications after an identity, and those from one. The empty blob is
/// before every identity: two statements whose range has always a start, as a
/// plan fixed at its first compilation cannot seek a cursor that may be absent.
pub(super) const AFTER: &str = "SELECT id FROM publications WHERE id>?1 ORDER BY id LIMIT ?2";
pub(super) const FROM: &str = "SELECT id FROM publications WHERE id>=?1 ORDER BY id LIMIT ?2";

pub(super) fn sweep(
    conn: &Connection,
    meta: &mut Meta,
    now: MessageTime,
    after: Option<ExpiryCursor>,
    limit: u32,
) -> Result<MessageExpirySweep, Fault> {
    if limit == 0 || limit > MESSAGE_EXPIRY_SWEEP_PUBLICATIONS {
        return Err(ReadError::LimitExceeded.into());
    }
    let limit = limit as usize;
    // The place where the last page stopped, whether what stood there is still
    // stored or not.
    let (following, place, within) = match after {
        None => (AFTER, None, None),
        Some(ExpiryCursor::AfterPublication(id)) => (AFTER, Some(id), None),
        Some(ExpiryCursor::WithinPublication(copy)) => (FROM, Some(copy.publication), Some(copy)),
    };
    // Those of the page and one more, which tells whether another page follows.
    let mut ids = BoundedVec::with_capacity(limit + 1).map_err(|_| ReadError::AllocationFailed)?;
    {
        let place = place.map(PublicationId::to_be_bytes);
        let place = place.as_ref().map_or(&[][..], |place| place.as_slice());
        let mut statement = conn.prepare_cached(following)?;
        let mut rows = statement.query(params![place, past(limit)])?;
        while let Some(row) = rows.next()? {
            let id = PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            ids.try_push(id).map_err(|_| ReadError::LimitExceeded)?;
        }
    }
    let ids = ids.as_slice();
    let mut result = MessageExpirySweep::default();
    let mut room = MESSAGE_EXPIRY_SWEEP_DELIVERIES;
    for &id in ids.iter().take(limit) {
        result.next = Some(ExpiryCursor::AfterPublication(id));
        meta.released.settle(conn)?;
        let message = message(conn, id)?;
        // The copies of a message that has not expired are not read.
        if (message.expiry).is_none_or(|expiry| expiry.state(now) != ExpiryState::Expired) {
            check_payload(conn, &message, 0)?;
            continue;
        }
        result.reserve()?;
        let after = within.filter(|copy| copy.publication == id);
        let after = after.map(|copy| copy.index);
        let visited = visit(conn, meta, id, &message, after, room, &mut result)?;
        check_claims(conn, id, &visited)?;
        check_payload(conn, &message, visited.copies)?;
        if visited.unclaimed > 0 {
            end_copies(conn, meta, id, &visited)?;
        }
        room -= visited.copies;
        if let Some(index) = visited.stopped {
            result.next = Some(ExpiryCursor::WithinPublication(DeliveryId {
                publication: id,
                index,
            }));
            break;
        }
        // The retained value goes with the last copies.
        if message.retained {
            let client: i64 = conn
                .prepare_cached(
                    "DELETE FROM retained WHERE publication=?1 \
                     AND topic=(SELECT topic FROM publications WHERE id=?1) \
                     RETURNING length(producer_client_id)+coalesce(length(producer_owner),0)",
                )?
                .query_row([id.to_be_bytes().as_slice()], |row| row.get(0))
                .optional()?
                .ok_or(Fault::Corrupt)?;
            let client = u64::try_from(client).map_err(|_| Fault::Corrupt)?;
            retained::release(conn, meta, id, client).map_err(guard_failure)?;
            result.retained_removed += 1;
        }
        if room == 0 {
            break;
        }
    }
    if result.next == ids.last().copied().map(ExpiryCursor::AfterPublication) {
        result.next = None;
    }
    result.more = result.next.is_some();
    Ok(result)
}
