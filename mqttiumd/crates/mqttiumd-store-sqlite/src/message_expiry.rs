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

pub(super) fn started(row: &rusqlite::Row<'_>, column: usize) -> Result<bool, Fault> {
    match row.get_ref(column)? {
        rusqlite::types::ValueRef::Integer(0) => Ok(false),
        rusqlite::types::ValueRef::Integer(1) => Ok(true),
        _ => Err(Fault::Corrupt),
    }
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

/// Preflight metadata before a cursor or QoS filter can hide corruption. No
/// payload BLOB is selected, and at most `bound` publications are inspected.
///
/// For one target, the publications are those its obligations reach, each
/// once and in the order of their identities, and the claims are its own:
/// both are found through the indexes by target, so the check reads the
/// rows of that target only. Without a target, every publication and
/// every claim.
pub(super) fn validate(
    conn: &Connection,
    bound: usize,
    target: Option<SessionId>,
) -> Result<(), Fault> {
    let target = target.map(|s| s.to_be_bytes());
    let ceiling = past(bound);
    let mut statement;
    let mut rows = match &target {
        None => {
            statement = conn.prepare_cached(
                "SELECT p.expiry_from,p.expiry_interval \
                 FROM publications p LIMIT ?1",
            )?;
            statement.query(params![ceiling])?
        }
        Some(target) => {
            statement = conn.prepare_cached(
                "SELECT p.expiry_from,p.expiry_interval \
                 FROM publications p WHERE p.id IN (SELECT o.publication \
                 FROM obligations o WHERE o.target=?1) ORDER BY p.id LIMIT ?2",
            )?;
            statement.query(params![target.as_slice(), ceiling])?
        }
    };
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
    let invalid: bool = match &target {
        None => conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM outbound c \
             LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
             WHERE (typeof(c.started)!='integer' OR c.started NOT IN \
             (0,1) OR o.publication IS NULL OR o.target!=c.target OR \
             o.target_revision!=c.target_revision OR o.qos NOT IN (1,2) OR (o.phase=2 AND o.qos!=2) \
             OR o.cause NOT IN (1,2)) LIMIT 1)",
            [],
            |row| row.get(0),
        )?,
        Some(target) => conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM outbound c \
                 LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
                 WHERE c.target=?1 AND (typeof(c.started)!='integer' OR c.started NOT IN \
                 (0,1) OR o.publication IS NULL OR o.target!=c.target OR \
                 o.target_revision!=c.target_revision OR o.qos NOT IN (1,2) OR (o.phase=2 AND o.qos!=2) \
                 OR o.cause NOT IN (1,2)) LIMIT 1)",
            )?
            .query_row([target.as_slice()], |row| row.get(0))?,
    };
    if invalid {
        return Err(Fault::Corrupt);
    }
    Ok(())
}

/// The check `validate` made before it read a target's rows through the
/// indexes by target: one statement for both forms, every publication
/// and every claim visited. The reference of the tests.
#[cfg(test)]
pub(super) fn validate_by_scan(
    conn: &Connection,
    bound: usize,
    target: Option<SessionId>,
) -> Result<(), Fault> {
    let target = target.map(|s| s.to_be_bytes());
    // `+`: by the few deliveries of the publication, not the many of the target.
    let mut statement = conn.prepare_cached(
        "SELECT p.expiry_from,p.expiry_interval \
         FROM publications p WHERE ?1 IS NULL OR EXISTS(SELECT 1 \
         FROM obligations o WHERE o.publication=p.id AND +o.target=?1) \
         LIMIT ?2",
    )?;
    let mut rows = statement.query(params![target.as_ref().map(|b| b.as_slice()), past(bound)])?;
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
         WHERE (?1 IS NULL OR c.target=?1) AND (typeof(c.started)!='integer' OR c.started NOT IN \
         (0,1) OR o.publication IS NULL OR o.target!=c.target OR \
         o.target_revision!=c.target_revision OR o.qos NOT IN (1,2) OR (o.phase=2 AND o.qos!=2) \
         OR o.cause NOT IN (1,2)) LIMIT 1)",
        [target.as_ref().map(|b| b.as_slice())],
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
     c.target,c.target_revision,c.packet_id,c.claim,c.started,s.revision,s.state \
     FROM obligations o \
     LEFT JOIN outbound c ON c.publication=o.publication AND c.idx=o.idx \
     LEFT JOIN sessions s ON s.id=o.target \
     WHERE o.publication=?1 AND o.idx>?2 ORDER BY o.idx LIMIT ?3";

/// Reads at most `room` copies of the expired message `id`, after the index
/// `after`, and says in `result` which ones end and which claimed ones are not
/// known to have started.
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
            || code_session_state(row.get(13)?)? != SessionState::Active
            || blob_u64(reader::borrow_blob(row, 12, 8)?)? != revision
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
            result.quarantined += u32::from(!started(row, 11)?);
            continue;
        }
        if await_pubcomp
            || !matches!(row.get_ref(7)?, ValueRef::Null)
            || !matches!(row.get_ref(8)?, ValueRef::Null)
            || !matches!(row.get_ref(10)?, ValueRef::Null)
            || !matches!(row.get_ref(11)?, ValueRef::Null)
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
    release_copies(conn, meta, &publication, visited.unclaimed).map_err(guard_failure)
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
    let mut result = MessageExpirySweep {
        removed: BoundedVec::with_capacity(MESSAGE_EXPIRY_SWEEP_DELIVERIES)
            .map_err(|_| ReadError::AllocationFailed)?,
        ..MessageExpirySweep::default()
    };
    let mut room = MESSAGE_EXPIRY_SWEEP_DELIVERIES;
    for &id in ids.iter().take(limit) {
        result.next = Some(ExpiryCursor::AfterPublication(id));
        let message = message(conn, id)?;
        // The copies of a message that has not expired are not read.
        if (message.expiry).is_none_or(|expiry| expiry.state(now) != ExpiryState::Expired) {
            check_payload(conn, &message, 0)?;
            continue;
        }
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
            let removed = conn
                .prepare_cached(
                    "DELETE FROM retained WHERE publication=?1 \
                     AND topic=(SELECT topic FROM publications WHERE id=?1)",
                )?
                .execute([id.to_be_bytes().as_slice()])?;
            if removed != 1 {
                return Err(Fault::Corrupt);
            }
            retained::release(conn, meta, id).map_err(guard_failure)?;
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

#[cfg(test)]
mod target_validation_tests {
    use super::*;

    /// The most publications the checks compared here inspect.
    const BOUND: usize = 65_536;

    const A: u64 = 1;
    const B: u64 = 2;
    const C: u64 = 3;

    fn store() -> Connection {
        let conn = Connection::open_in_memory().expect("memory");
        conn.execute_batch(schema::TABLES).expect("tables");
        conn.execute_batch(schema::INDEXES).expect("indexes");
        // The stamps a test damages are none the schema lets in.
        conn.execute_batch(
            "PRAGMA ignore_check_constraints=ON; \
             INSERT INTO session_clock VALUES(1,zeroblob(32),zeroblob(8),zeroblob(8),zeroblob(8))",
        )
        .expect("clock");
        conn
    }

    fn id(seq: u64) -> Vec<u8> {
        let mut bytes = vec![0u8; 24];
        bytes.extend_from_slice(&seq.to_be_bytes());
        bytes
    }

    fn publication(conn: &Connection, seq: u64, expiry: Option<(&[u8], i64)>) {
        conn.prepare_cached(
            "INSERT INTO publications(id,operation,source,qos,retain,payload,expiry_from,\
             expiry_interval,topic) VALUES (?1,?1,zeroblob(8),1,0,?1,?2,?3,x'61')",
        )
        .expect("statement")
        .execute(params![
            id(seq),
            expiry.map(|(from, _)| from),
            expiry.map(|(_, interval)| interval)
        ])
        .expect("publication");
    }

    fn obligation(conn: &Connection, seq: u64, idx: i64, target: u64) {
        conn.prepare_cached(
            "INSERT INTO obligations(publication,idx,target,target_revision,qos,cause,phase,order_rev) \
             VALUES (?1,?2,?3,?4,1,1,1,zeroblob(8))",
        )
        .expect("statement")
        .execute(params![
            id(seq),
            idx,
            target.to_be_bytes().as_slice(),
            target.to_be_bytes().as_slice()
        ])
        .expect("obligation");
    }

    fn outbound(conn: &Connection, seq: u64, idx: i64, target: u64, revision: u64) {
        conn.execute(
            "INSERT INTO outbound(publication,idx,target,target_revision,packet_id,claim) \
             VALUES (?1,?2,?3,?4,?5,?1)",
            params![
                id(seq),
                idx,
                target.to_be_bytes().as_slice(),
                revision.to_be_bytes().as_slice(),
                i64::try_from(seq).expect("small")
            ],
        )
        .expect("outbound");
    }

    /// The verdicts of both forms, for every target and for none.
    fn verdicts(conn: &Connection) -> Vec<(Option<u64>, String, String)> {
        [None, Some(A), Some(B), Some(C)]
            .into_iter()
            .map(|target| {
                let session = target.map(SessionId::new);
                (
                    target,
                    format!("{:?}", validate(conn, BOUND, session)),
                    format!("{:?}", validate_by_scan(conn, BOUND, session)),
                )
            })
            .collect()
    }

    fn agree(conn: &Connection) -> Vec<(Option<u64>, String)> {
        verdicts(conn)
            .into_iter()
            .map(|(target, indexed, scanned)| {
                assert_eq!(indexed, scanned, "target {target:?}");
                (target, indexed)
            })
            .collect()
    }

    const OK: &str = "Ok(())";

    /// A shares publication 1 with B, twice (two obligations of one
    /// target); publication 2 is B's alone; C has none.
    fn shared() -> Connection {
        let conn = store();
        let fine = Some((&[7; 8][..], 60));
        publication(&conn, 1, fine);
        publication(&conn, 2, None);
        obligation(&conn, 1, 0, A);
        obligation(&conn, 1, 1, A);
        obligation(&conn, 1, 2, B);
        obligation(&conn, 2, 0, B);
        outbound(&conn, 1, 0, A, A);
        conn
    }

    #[test]
    fn the_indexed_check_of_a_target_decides_as_the_scan() {
        let conn = shared();
        assert!(agree(&conn).iter().all(|(_, verdict)| verdict == OK));

        // A corrupt expiry of B's own publication: B and the whole store.
        let conn = shared();
        publication(&conn, 3, Some((&[7; 7], 60)));
        obligation(&conn, 3, 0, B);
        let found = agree(&conn);
        assert_eq!(found[1].1, OK, "A");
        assert_ne!(found[2].1, OK, "B");
        assert_ne!(found[0].1, OK, "every target");
        assert_eq!(found[3].1, OK, "C");

        // An interval that no message has, on the shared publication.
        let conn = store();
        publication(&conn, 1, Some((&[7; 8], 4_294_967_296)));
        obligation(&conn, 1, 0, A);
        obligation(&conn, 1, 1, B);
        let found = agree(&conn);
        assert!(found[..3].iter().all(|(_, verdict)| verdict != OK));
        assert_eq!(found[3].1, OK, "C");

        // A corrupt expiry no obligation reaches: only the whole store.
        let conn = shared();
        publication(&conn, 9, Some((&[], 1)));
        let found = agree(&conn);
        assert_ne!(found[0].1, OK);
        assert!(found[1..].iter().all(|(_, verdict)| verdict == OK));

        // A claim whose revision is not its obligation's: A only.
        let conn = store();
        publication(&conn, 1, None);
        obligation(&conn, 1, 0, A);
        obligation(&conn, 1, 1, B);
        outbound(&conn, 1, 0, A, 99);
        let found = agree(&conn);
        assert!(found[0].1 != OK && found[1].1 != OK);
        assert!(found[2].1 == OK && found[3].1 == OK);
    }

    /// The check of a target reads its rows through the indexes by target:
    /// it scans no table.
    #[test]
    fn the_check_of_a_target_scans_no_table() {
        let conn = store();
        let plan = |sql: &str| -> Vec<String> {
            let mut statement = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .expect("plan");
            let unbound = vec![rusqlite::types::Value::Null; statement.parameter_count()];
            statement
                .query_map(rusqlite::params_from_iter(unbound), |row| {
                    row.get::<_, String>(3)
                })
                .expect("rows")
                .collect::<Result<_, _>>()
                .expect("details")
        };
        for sql in [
            "SELECT p.expiry_from,p.expiry_interval \
             FROM publications p WHERE p.id IN (SELECT o.publication \
             FROM obligations o WHERE o.target=?1) ORDER BY p.id LIMIT ?2",
            "SELECT EXISTS(SELECT 1 FROM outbound c \
             LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
             WHERE c.target=?1 AND (o.publication IS NULL) LIMIT 1)",
        ] {
            let details = plan(sql);
            assert!(
                details
                    .iter()
                    .all(|d| (d == "SCAN CONSTANT ROW" || !d.starts_with("SCAN"))
                        && !d.contains("TEMP B-TREE")),
                "{details:?}"
            );
        }
    }

    #[test]
    fn the_ceiling_of_the_check_of_a_target_counts_publications() {
        let conn = store();
        let rows = u64::try_from(BOUND).expect("fits");
        conn.execute_batch("BEGIN").expect("begin");
        // A reaches exactly the ceiling, one publication twice; B one more
        // publication, so the whole store is over.
        for seq in 1..=rows {
            publication(&conn, seq, None);
            obligation(&conn, seq, 0, A);
        }
        obligation(&conn, 1, 1, A);
        publication(&conn, rows + 1, None);
        obligation(&conn, rows + 1, 0, B);
        conn.execute_batch("COMMIT").expect("commit");
        let found = agree(&conn);
        assert_eq!(found[1].1, OK, "A at the ceiling");
        assert_eq!(found[2].1, OK, "B");
        assert_ne!(found[0].1, OK, "the whole store over it");
        // One more publication of A: A over the ceiling.
        publication(&conn, rows + 2, None);
        obligation(&conn, rows + 2, 0, A);
        let found = agree(&conn);
        assert_ne!(found[1].1, OK, "A over the ceiling");
        assert_eq!(found[2].1, OK, "B");
    }
}
