//! Immutable lifetime metadata and receiptless bounded maintenance.
use super::*;
use mqttiumd_contract::message_expiry::{ExpiryState, MessageExpiry, MessageTime};
use mqttiumd_store_api::{
    ExpiredDelivery, MESSAGE_EXPIRY_SWEEP_DELIVERIES, MESSAGE_EXPIRY_SWEEP_PUBLICATIONS,
    MessageExpirySweep,
};

/// Decode the complete nullable shape before using any temporal predicate.
pub(super) fn decode(
    row: &rusqlite::Row<'_>,
    first: usize,
) -> Result<Option<MessageExpiry>, Fault> {
    use rusqlite::types::ValueRef;
    if matches!(row.get_ref(first)?, ValueRef::Null) {
        if !matches!(row.get_ref(first + 1)?, ValueRef::Null)
            || !matches!(row.get_ref(first + 2)?, ValueRef::Null)
        {
            return Err(Fault::Corrupt);
        }
        return Ok(None);
    }
    let domain: [u8; 32] = reader::borrow_blob(row, first, 32)?
        .try_into()
        .map_err(|_| Fault::Corrupt)?;
    if domain == [0; 32] {
        return Err(Fault::Corrupt);
    }
    let interval = match row.get_ref(first + 2)? {
        ValueRef::Integer(value) => u32::try_from(value).map_err(|_| Fault::Corrupt)?,
        _ => return Err(Fault::Corrupt),
    };
    let expiry = MessageExpiry {
        observed: MessageTime {
            domain,
            tick: blob_u64(reader::borrow_blob(row, first + 1, 8)?)?,
        },
        interval,
    };
    expiry.deadline().map_err(|_| Fault::Corrupt)?;
    Ok(Some(expiry))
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
    let mut statement = conn.prepare_cached(
        "SELECT expiry_domain,expiry_tick,expiry_interval FROM publications WHERE id=?1",
    )?;
    let mut rows = statement.query([id.to_be_bytes().as_slice()])?;
    let row = rows.next()?.ok_or(Fault::Corrupt)?;
    decode(row, 0)
}

/// A command's observation can precede the latest checkpoint. The current boot
/// domain establishes its authority; the per-message comparison checks elapsed
/// time. Logical session deadlines cannot authorize message deletion.
pub(super) fn check_observation(conn: &Connection, now: MessageTime) -> Result<(), Fault> {
    let anchor = sessions::clock(conn)?.ok_or(Fault::Corrupt)?;
    if now.domain == [0; 32] || now.domain != anchor.reading.domain {
        return Err(Fault::Corrupt);
    }
    Ok(())
}

/// An inadmissible input domain is a business guard; an unreadable durable
/// clock remains a typed read failure rather than a fabricated rejection.
pub(super) fn guard_observation(conn: &Connection, now: MessageTime) -> Guard<()> {
    let failed = RejectReason::PreconditionFailed;
    let anchor = sessions::clock(conn)?.ok_or(Abort::Refused(failed))?;
    if now.domain == [0; 32] || now.domain != anchor.reading.domain {
        return refused(failed);
    }
    Ok(())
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
                "SELECT p.expiry_domain,p.expiry_tick,p.expiry_interval \
                 FROM publications p LIMIT ?1",
            )?;
            statement.query(params![ceiling])?
        }
        Some(target) => {
            statement = conn.prepare_cached(
                "SELECT p.expiry_domain,p.expiry_tick,p.expiry_interval \
                 FROM publications p WHERE p.id IN (SELECT o.publication \
                 FROM obligations o WHERE o.target=?1) ORDER BY p.id LIMIT ?2",
            )?;
            statement.query(params![target.as_slice(), ceiling])?
        }
    };
    let mut count = 0usize;
    while let Some(row) = rows.next()? {
        count = count.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        if count > bound {
            return Err(ReadError::LimitExceeded.into());
        }
        decode(row, 0)?;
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
        "SELECT p.expiry_domain,p.expiry_tick,p.expiry_interval \
         FROM publications p WHERE ?1 IS NULL OR EXISTS(SELECT 1 \
         FROM obligations o WHERE o.publication=p.id AND +o.target=?1) \
         LIMIT ?2",
    )?;
    let mut rows = statement.query(params![target.as_ref().map(|b| b.as_slice()), past(bound)])?;
    let mut count = 0usize;
    while let Some(row) = rows.next()? {
        count = count.checked_add(1).ok_or(ReadError::LimitExceeded)?;
        if count > bound {
            return Err(ReadError::LimitExceeded.into());
        }
        decode(row, 0)?;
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

fn guard_failure(error: Abort<RejectReason>) -> Fault {
    match error {
        Abort::Read(fault) => fault,
        Abort::Fault | Abort::Refused(_) => Fault::Corrupt,
    }
}

/// Inspect one selected publication and its bounded responsibilities before any
/// freshness filter. The payload remains borrowed by SQLite; only topic keys
/// needed for a conditional retained deletion are copied.
fn candidate(
    conn: &Connection,
    meta: &Meta,
    id: PublicationId,
) -> Result<(Option<MessageExpiry>, Option<Vec<u8>>), Fault> {
    let mut statement = conn.prepare_cached("SELECT \
                                             qos,retain,retained_version,topic,payload,expiry_domain,expiry_tick,expiry_interval \
                                             FROM publications \
                                             WHERE id=?1")?;
    let mut rows = statement.query([id.to_be_bytes().as_slice()])?;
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
    let mut retained_topic = None;
    let mut retained = conn.prepare_cached(
        "SELECT topic,producer_client_id FROM retained WHERE publication=?1 LIMIT 2",
    )?;
    let mut entries = retained.query([id.to_be_bytes().as_slice()])?;
    if let Some(row) = entries.next()? {
        let name = reader::borrow_blob(row, 0, STORED_TOPIC_BYTES)?;
        let client = reader::borrow_blob(row, 1, MAX_CLIENT_ID_BYTES)?;
        if name != topic
            || !retain
            || version.is_some()
            || client.is_empty()
            || client.contains(&0)
            || std::str::from_utf8(client).is_err()
        {
            return Err(Fault::Corrupt);
        }
        retained_topic = Some(reader::copy_blob(row, 0, STORED_TOPIC_BYTES)?);
        if entries.next()?.is_some() {
            return Err(Fault::Corrupt);
        }
    }
    let orphan: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM outbound c \
             LEFT JOIN obligations o ON o.publication=c.publication AND o.idx=c.idx \
             WHERE c.publication=?1 AND o.publication IS NULL \
             LIMIT 1)",
        )?
        .query_row([id.to_be_bytes().as_slice()], |row| row.get(0))?;
    if orphan {
        return Err(Fault::Corrupt);
    }
    let mut obligations = conn.prepare_cached("SELECT \
                                               o.idx,o.target,o.target_revision,o.qos,o.cause,o.phase,o.retain,c.target,c.target_revision,c.packet_id,c.claim,c.started,s.revision,s.state \
                                               FROM obligations o \
                                               LEFT JOIN outbound c \
                                               ON c.publication=o.publication AND c.idx=o.idx \
                                               LEFT JOIN sessions s ON s.id=o.target \
                                               WHERE o.publication=?1 \
                                               ORDER BY o.idx LIMIT ?2")?;
    let mut obligations = obligations.query(params![
        id.to_be_bytes().as_slice(),
        MESSAGE_EXPIRY_SWEEP_DELIVERIES as i64 + 1
    ])?;
    let mut count = 0usize;
    while let Some(row) = obligations.next()? {
        count += 1;
        if count > MESSAGE_EXPIRY_SWEEP_DELIVERIES {
            return Err(ReadError::LimitExceeded.into());
        }
        u32::try_from(row.get::<_, i64>(0)?).map_err(|_| Fault::Corrupt)?;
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
        if (kept_retain && !retain)
            || (cause == mqttiumd_contract::command::DeliveryCause::LiveExact && version.is_some())
            || (cause == mqttiumd_contract::command::DeliveryCause::RetainedReplay
                && (!kept_retain || version.is_none() || version == Some(id)))
            || code_session_state(row.get(13)?)? != SessionState::Active
            || blob_u64(reader::borrow_blob(row, 12, 8)?)? != revision
        {
            return Err(Fault::Corrupt);
        }
        if !matches!(row.get_ref(9)?, rusqlite::types::ValueRef::Null) {
            let packet = u16::try_from(row.get::<_, i64>(9)?)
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
            let _ = packet;
            started(row, 11)?;
        } else if await_pubcomp
            || !matches!(row.get_ref(7)?, rusqlite::types::ValueRef::Null)
            || !matches!(row.get_ref(8)?, rusqlite::types::ValueRef::Null)
            || !matches!(row.get_ref(10)?, rusqlite::types::ValueRef::Null)
            || !matches!(row.get_ref(11)?, rusqlite::types::ValueRef::Null)
        {
            return Err(Fault::Corrupt);
        }
    }
    if count != 0 || retained_topic.is_some() {
        let mut statement =
            conn.prepare_cached("SELECT refs,length,length(bytes) FROM payloads WHERE id=?1")?;
        let mut rows = statement.query([payload.to_be_bytes().as_slice()])?;
        let row = rows.next()?.ok_or(Fault::Corrupt)?;
        let refs = blob_u64(reader::borrow_blob(row, 0, 8)?)?;
        let length = blob_u64(reader::borrow_blob(row, 1, 8)?)?;
        if refs < count as u64 + u64::from(retained_topic.is_some())
            || length > STORED_PAYLOAD_BYTES as u64
            || u64::try_from(row.get::<_, i64>(2)?).map_err(|_| Fault::Corrupt)? != length
            || (retained_topic.is_some() && length == 0)
        {
            return Err(Fault::Corrupt);
        }
    }
    Ok((expiry, retained_topic))
}

/// The first publications of a sweep, and those after a cursor: two
/// statements, as a plan fixed at its first compilation cannot seek a
/// cursor that may be absent (`?1 IS NULL OR id>?1` scans the prefix).
pub(super) const FIRST: &str = "SELECT id FROM publications ORDER BY id LIMIT ?1";
pub(super) const AFTER: &str = "SELECT id FROM publications WHERE id>?1 ORDER BY id LIMIT ?2";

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
    let after = after.map(ExpiryCursor::publication).transpose()?;
    check_observation(conn, now)?;
    let mut candidates =
        BoundedVec::with_capacity(limit as usize).map_err(|_| ReadError::AllocationFailed)?;
    {
        let mut statement;
        let mut rows = match after {
            None => {
                statement = conn.prepare_cached(FIRST)?;
                statement.query([i64::from(limit)])?
            }
            Some(after) => {
                statement = conn.prepare_cached(AFTER)?;
                statement.query(params![after.to_be_bytes().as_slice(), i64::from(limit)])?
            }
        };
        while let Some(row) = rows.next()? {
            let id = PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let (expiry, retained_topic) = candidate(conn, meta, id)?;
            candidates
                .try_push((id, expiry, retained_topic))
                .map_err(|_| ReadError::LimitExceeded)?;
        }
    }
    let last = candidates.as_slice().last().map(|(id, _, _)| *id);
    let more = if let Some(last) = last {
        conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM publications WHERE id>?1 LIMIT 1)")?
            .query_row([last.to_be_bytes().as_slice()], |row| row.get(0))?
    } else {
        false
    };
    let mut result = MessageExpirySweep {
        removed: BoundedVec::with_capacity(MESSAGE_EXPIRY_SWEEP_DELIVERIES)
            .map_err(|_| ReadError::AllocationFailed)?,
        more,
        next: last.filter(|_| more).map(ExpiryCursor::AfterPublication),
        ..MessageExpirySweep::default()
    };
    for (id, expiry, topic) in candidates.as_slice() {
        let Some(expiry) = expiry else {
            continue;
        };
        // This request may be a retry of an earlier frozen observation.
        // Later admissions are outside its as-of range, not clock regressions.
        if expiry.observed.domain == now.domain && expiry.observed.tick > now.tick {
            continue;
        }
        match expiry.state(now).map_err(|_| Fault::Corrupt)? {
            ExpiryState::Fresh { .. } => (),
            ExpiryState::TemporalUncertain => {
                result.quarantined += 1;
            }
            ExpiryState::Expired => {
                let uncertain: i64 = conn
                    .prepare_cached(
                        "SELECT count(*) FROM (SELECT 1 \
                         FROM outbound WHERE publication=?1 AND started=0 \
                         LIMIT ?2)",
                    )?
                    .query_row(
                        params![
                            id.to_be_bytes().as_slice(),
                            MESSAGE_EXPIRY_SWEEP_DELIVERIES as i64 + 1
                        ],
                        |row| row.get(0),
                    )?;
                let uncertain = u32::try_from(uncertain).map_err(|_| Fault::Corrupt)?;
                if uncertain as usize > MESSAGE_EXPIRY_SWEEP_DELIVERIES {
                    return Err(ReadError::LimitExceeded.into());
                }
                result.quarantined = result
                    .quarantined
                    .checked_add(uncertain)
                    .ok_or(ReadError::LimitExceeded)?;
                if let Some(topic) = topic {
                    // The topic and exact version are checked in this transaction.
                    let client: Option<i64> = conn
                        .prepare_cached(
                            "DELETE FROM retained WHERE topic=?1 AND publication=?2 \
                             RETURNING length(producer_client_id)+coalesce(length(producer_owner),0)",
                        )?
                        .query_row(params![topic, id.to_be_bytes().as_slice()], |row| row.get(0))
                        .optional()?;
                    if let Some(client) = client {
                        let client = u64::try_from(client).map_err(|_| Fault::Corrupt)?;
                        retained::release(conn, meta, *id, client).map_err(guard_failure)?;
                        result.retained_removed += 1;
                    }
                }
                let mut deliveries = BoundedVec::with_capacity(MESSAGE_EXPIRY_SWEEP_DELIVERIES)
                    .map_err(|_| ReadError::AllocationFailed)?;
                {
                    let mut statement = conn.prepare_cached(
                        "SELECT o.idx,o.target,o.qos FROM obligations o \
                         WHERE o.publication=?1 AND NOT EXISTS(SELECT 1 \
                         FROM outbound c WHERE c.publication=o.publication AND c.idx=o.idx) \
                         ORDER BY o.idx LIMIT ?2",
                    )?;
                    let mut rows = statement.query(params![
                        id.to_be_bytes().as_slice(),
                        MESSAGE_EXPIRY_SWEEP_DELIVERIES as i64 + 1
                    ])?;
                    while let Some(row) = rows.next()? {
                        let delivery = DeliveryId {
                            publication: *id,
                            index: u32::try_from(row.get::<_, i64>(0)?)
                                .map_err(|_| Fault::Corrupt)?,
                        };
                        let target = SessionId::from_be_slice(reader::borrow_blob(row, 1, 8)?)
                            .map_err(|_| Fault::Corrupt)?;
                        deliveries
                            .try_push(ExpiredDelivery {
                                delivery,
                                target,
                                payload_len: 0,
                                qos: crate::codec::code_qos(row.get(2)?)
                                    .map_err(|_| Fault::Corrupt)?,
                            })
                            .map_err(|_| ReadError::LimitExceeded)?;
                    }
                }
                for item in deliveries.as_slice() {
                    result
                        .removed
                        .try_push(*item)
                        .map_err(|_| ReadError::LimitExceeded)?;
                    end_obligation(
                        conn,
                        meta,
                        &id.to_be_bytes(),
                        i64::from(item.delivery.index),
                    )
                    .map_err(|error| match error {
                        Abort::Read(fault) => fault,
                        Abort::Fault | Abort::Refused(_) => Fault::Corrupt,
                    })?;
                }
            }
        }
    }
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
        conn.execute_batch(schema::CREATE).expect("schema");
        conn
    }

    fn id(seq: u64) -> Vec<u8> {
        let mut bytes = vec![0u8; 24];
        bytes.extend_from_slice(&seq.to_be_bytes());
        bytes
    }

    fn publication(conn: &Connection, seq: u64, expiry: Option<([u8; 32], u64, i64)>) {
        let (domain, tick, interval) = match expiry {
            Some((domain, tick, interval)) => (
                Some(domain.to_vec()),
                Some(tick.to_be_bytes().to_vec()),
                Some(interval),
            ),
            None => (None, None, None),
        };
        conn.prepare_cached(
            "INSERT INTO publications(id,operation,source,qos,retain,payload,expiry_domain,\
             expiry_tick,expiry_interval,topic) VALUES (?1,?1,zeroblob(8),1,0,?1,?2,?3,?4,x'61')",
        )
        .expect("statement")
        .execute(params![id(seq), domain, tick, interval])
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
        let fine = Some(([7; 32], 10, 60));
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
        publication(&conn, 3, Some(([0; 32], 10, 60)));
        obligation(&conn, 3, 0, B);
        let found = agree(&conn);
        assert_eq!(found[1].1, OK, "A");
        assert_ne!(found[2].1, OK, "B");
        assert_ne!(found[0].1, OK, "every target");
        assert_eq!(found[3].1, OK, "C");

        // A deadline that cannot be represented, on the shared publication.
        let conn = store();
        publication(&conn, 1, Some(([7; 32], u64::MAX, 4_294_967_295)));
        obligation(&conn, 1, 0, A);
        obligation(&conn, 1, 1, B);
        let found = agree(&conn);
        assert!(found[..3].iter().all(|(_, verdict)| verdict != OK));
        assert_eq!(found[3].1, OK, "C");

        // A corrupt expiry no obligation reaches: only the whole store.
        let conn = shared();
        publication(&conn, 9, Some(([0; 32], 1, 1)));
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
            "SELECT p.expiry_domain,p.expiry_tick,p.expiry_interval \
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
