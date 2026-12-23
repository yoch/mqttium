//! The store side of a policy reconcile: the receiptless purge of queued,
//! never-claimed deliveries a target may no longer read, and the per-target
//! count of durable QoS 1/2 obligations read at recovery.
//!
//! The purge is the sibling of message expiry's cancel of never-started
//! copies: a delivery with an `outbound` claim is kept and finishes (at most
//! the session's outgoing window of them), every other one the policy no
//! longer lets its target read ends through `end_obligation`, which releases
//! exactly what it held. There is no time guard and no receipt: a page run
//! again removes nothing more, so a lost answer is retried with its cursor.
use super::*;
use mqttiumd_contract::access::AccessCheck;
use mqttiumd_contract::message_expiry::ExpiredDelivery;
use mqttiumd_contract::session::MAX_SESSION_OWNER_BYTES;
use mqttiumd_store_api::{POLICY_PURGE_PAGE_ROWS, PolicyPurgePage, PurgeScope, QueuedCount};

/// The obligations of one page in key order after `after`, with what the
/// policy question needs: the target's owner and ClientID, the topic, the
/// payload length, and whether a claim holds the copy.
/// The first page, and a page after a cursor: two statements, as a plan
/// fixed at its first compilation cannot seek a cursor that may be absent
/// (an optional-cursor `OR` scans the prefix).
macro_rules! page {
    ($where:literal, $limit:literal) => {
        concat!(
            "SELECT o.publication,o.idx,o.target,s.id,s.owner,s.client_id,p.topic,y.length,\
             c.publication IS NOT NULL,o.qos \
             FROM obligations o \
             LEFT JOIN sessions s ON s.id=o.target \
             LEFT JOIN publications p ON p.id=o.publication \
             LEFT JOIN payloads y ON y.id=p.payload \
             LEFT JOIN outbound c ON c.publication=o.publication AND c.idx=o.idx ",
            $where,
            " ORDER BY o.publication,o.idx LIMIT ",
            $limit
        )
    };
}
pub(super) const PAGE_FIRST: &str = page!("", "?1");
pub(super) const PAGE_AFTER: &str = page!("WHERE (o.publication,o.idx)>(?1,?2)", "?3");

fn in_scope(scope: &PurgeScope, owner: Option<&[u8]>) -> bool {
    match scope {
        PurgeScope::All => true,
        PurgeScope::Principals(principals) => principals
            .iter()
            .any(|principal| principal.as_ref().map(SharedBytes::as_slice) == owner),
    }
}

pub(super) fn purge(
    conn: &Connection,
    meta: &mut Meta,
    policy: &dyn AccessCheck,
    scope: &PurgeScope,
    after: Option<DeliveryId>,
    limit: usize,
) -> Result<PolicyPurgePage, Fault> {
    if limit == 0 || limit > POLICY_PURGE_PAGE_ROWS {
        return Err(ReadError::LimitExceeded.into());
    }
    let mut ended = Vec::new();
    ended
        .try_reserve_exact(limit)
        .map_err(|_| ReadError::AllocationFailed)?;
    let mut visited = 0usize;
    let mut last = None;
    {
        let limit = i64::try_from(limit).map_err(|_| Fault::Corrupt)?;
        let mut statement;
        let mut rows = match after {
            None => {
                statement = conn.prepare_cached(PAGE_FIRST)?;
                statement.query([limit])?
            }
            Some(after) => {
                statement = conn.prepare_cached(PAGE_AFTER)?;
                statement.query(params![
                    after.publication.to_be_bytes().as_slice(),
                    i64::from(after.index),
                    limit
                ])?
            }
        };
        while let Some(row) = rows.next()? {
            visited += 1;
            let delivery = DeliveryId {
                publication: PublicationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                    .map_err(|_| Corrupt)?,
                index: u32::try_from(row.get::<_, i64>(1)?).map_err(|_| Corrupt)?,
            };
            last = Some(delivery);
            let target =
                SessionId::from_be_slice(reader::borrow_blob(row, 2, 8)?).map_err(|_| Corrupt)?;
            // Every obligation names a live session, a publication and a
            // payload: a missing one is corruption, never "nothing to purge".
            if matches!(row.get_ref(3)?, rusqlite::types::ValueRef::Null)
                || matches!(row.get_ref(6)?, rusqlite::types::ValueRef::Null)
                || matches!(row.get_ref(7)?, rusqlite::types::ValueRef::Null)
            {
                return Err(Fault::Corrupt);
            }
            if row.get::<_, bool>(8)? {
                // Claimed for sending: it finishes (the stated rule).
                continue;
            }
            let owner = reader::optional_blob(row, 4, MAX_SESSION_OWNER_BYTES)?;
            if !in_scope(scope, owner.as_deref()) {
                continue;
            }
            let client = reader::borrow_blob(row, 5, MAX_CLIENT_ID_BYTES)?;
            let topic = reader::borrow_blob(row, 6, STORED_TOPIC_BYTES)?;
            if policy.can_read(owner.as_deref(), client, topic) {
                continue;
            }
            let payload_len = blob_u64(reader::borrow_blob(row, 7, 8)?)?;
            ended.push(ExpiredDelivery {
                delivery,
                target,
                payload_len,
                qos: crate::codec::code_qos(row.get(9)?).map_err(|_| Corrupt)?,
            });
        }
    }
    let more = match last {
        Some(last) if visited == limit => conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM obligations WHERE publication>?1 \
                 OR (publication=?1 AND idx>?2))",
            )?
            .query_row(
                params![
                    last.publication.to_be_bytes().as_slice(),
                    i64::from(last.index)
                ],
                |row| row.get(0),
            )?,
        _ => false,
    };
    let mut removed =
        BoundedVec::with_capacity(ended.len()).map_err(|_| ReadError::AllocationFailed)?;
    for item in ended {
        end_obligation(
            conn,
            meta,
            &item.delivery.publication.to_be_bytes(),
            i64::from(item.delivery.index),
        )
        .map_err(|error| match error {
            Abort::Read(fault) => fault,
            Abort::Fault | Abort::Refused(_) => Fault::Corrupt,
        })?;
        removed
            .try_push(item)
            .map_err(|_| ReadError::LimitExceeded)?;
    }
    Ok(PolicyPurgePage {
        removed,
        more,
        next: if more { last } else { None },
    })
}

/// One grouped read: per target, its durable QoS 1/2 obligations, the
/// payload bytes they hold and its last obligation at QoS 0. A stored
/// session has at most one entry.
pub(super) fn queued_counts(conn: &Connection) -> Result<Vec<QueuedCount>, Fault> {
    let deliveries = InventoryRows::FORMAT.obligations;
    let mut out: Vec<QueuedCount> = Vec::new();
    // The payload length is an 8-byte big-endian BLOB, which SQL cannot
    // sum: one scan in the order of the index `obligations_by_target` is
    // grouped here instead.
    let mut statement = conn.prepare_cached(
        "SELECT o.target,y.length,o.qos,o.publication,o.idx FROM obligations o \
         JOIN publications p ON p.id=o.publication \
         JOIN payloads y ON y.id=p.payload \
         ORDER BY o.target,o.qos,o.publication,o.idx LIMIT ?1",
    )?;
    let mut rows = statement.query([past(deliveries)])?;
    let mut seen = 0usize;
    while let Some(row) = rows.next()? {
        seen += 1;
        if seen > deliveries {
            return Err(ReadError::LimitExceeded.into());
        }
        let target =
            SessionId::from_be_slice(reader::borrow_blob(row, 0, 8)?).map_err(|_| Corrupt)?;
        if out.last().is_none_or(|last| last.target != target) {
            out.try_reserve(1)
                .map_err(|_| ReadError::AllocationFailed)?;
            out.push(QueuedCount {
                target,
                messages: 0,
                payload_bytes: 0,
                last_qos0: None,
            });
        }
        let count = out.last_mut().ok_or(Corrupt)?;
        if row.get::<_, i64>(2)? == 0 {
            count.last_qos0 = Some(DeliveryId {
                publication: PublicationId::from_be_slice(reader::borrow_blob(row, 3, 32)?)
                    .map_err(|_| Corrupt)?,
                index: u32::try_from(row.get::<_, i64>(4)?).map_err(|_| Corrupt)?,
            });
        } else {
            let length = blob_u64(reader::borrow_blob(row, 1, 8)?)?;
            count.messages += 1;
            count.payload_bytes = count.payload_bytes.checked_add(length).ok_or(Corrupt)?;
        }
    }
    Ok(out)
}
