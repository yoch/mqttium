//! The rows of the retained messages.

use rusqlite::types::ValueRef;
use rusqlite::{Connection, Row};

use mqttiumd_contract::ids::{PayloadId, PublicationId, Revision, SessionId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::{
    KeptRecord, MAX_CLIENT_ID_BYTES, RetainedRecord, STORED_PAYLOAD_BYTES, STORED_TOPIC_BYTES,
};

use crate::codec::{blob_u64, code_qos};
use crate::error::Fault;
use crate::{Written, message_expiry, reader, sessions};

/// Whether a row may have this topic and this producer.
fn readable(topic: &[u8], client: &[u8]) -> bool {
    mqttiumd_contract::topic::valid_name(topic)
        && !client.is_empty()
        && !client.contains(&0)
        && std::str::from_utf8(client).is_ok()
}

/// Gives each retained message to `take`, in the order of their topics. The
/// lengths and the reference counts of their payloads are held against the rows
/// they depend on.
pub(crate) fn each(
    conn: &Connection,
    mut take: impl FnMut(&[u8], &RetainedRecord) -> Written,
) -> Written {
    each_row(conn, "NULL FROM retained r", "r.topic", |row| {
        let (topic, record) = record(row)?;
        take(topic, &record)
    })
}

/// As `each`, the values that a replay still owes, in the order they ended: each
/// by a commit after the one that stored it, `last` at most.
pub(crate) fn each_kept(
    conn: &Connection,
    last: u64,
    mut take: impl FnMut(Revision, &KeptRecord) -> Written,
) -> Written {
    each_row(conn, "r.ended_rev FROM kept r", "r.ended_rev", |row| {
        let (topic, value) = record(row)?;
        let end = reader::borrow_blob(row, 16, 8).map_err(Fault::from)?;
        let end = blob_u64(end).map_err(Fault::from)?;
        if end <= value.stored_rev.get() || end > last {
            return Err(Fault::Corrupt.into());
        }
        let topic = SharedBytes::copy_from(topic, STORED_TOPIC_BYTES);
        let topic = topic.map_err(|_| Fault::Corrupt)?;
        take(Revision::new(end), &KeptRecord { topic, value })
    })
}

/// Each row of the table `from`, which gives the last column, by `order`.
fn each_row(
    conn: &Connection,
    from: &str,
    order: &str,
    mut take: impl FnMut(&Row<'_>) -> Written,
) -> Written {
    let mut statement = conn
        .prepare_cached(&format!(
            "SELECT \
             r.topic,r.publication,r.producer_client_id,p.topic,p.qos,p.retain,p.retained_version,\
             y.number,y.refs,length(y.bytes),p.expiry_from,p.expiry_interval,\
             p.source,p.payload,r.producer_owner,r.stored_rev,{from} \
             LEFT JOIN publications p ON p.id=r.publication \
             LEFT JOIN payloads y ON y.number=p.content AND y.id=p.payload \
             ORDER BY {order}"
        ))
        .map_err(Fault::from)?;
    let mut rows = statement.query([]).map_err(Fault::from)?;
    while let Some(row) = rows.next().map_err(Fault::from)? {
        take(row)?;
    }
    Ok(())
}

fn record<'r>(row: &'r Row<'_>) -> Result<(&'r [u8], RetainedRecord), Fault> {
    let topic = reader::borrow_blob(row, 0, STORED_TOPIC_BYTES)?;
    let client = reader::borrow_blob(row, 2, MAX_CLIENT_ID_BYTES)?;
    let producer_owner = sessions::owner(row, 14)?;
    if !readable(topic, client)
        || reader::borrow_blob(row, 3, STORED_TOPIC_BYTES)? != topic
        || row.get::<_, i64>(5)? != 1
        || !matches!(row.get_ref(6)?, ValueRef::Null)
        || matches!(row.get_ref(7)?, ValueRef::Null)
    {
        return Err(Fault::Corrupt);
    }
    code_qos(row.get(4)?)?;
    message_expiry::decode(row, 10)?;
    let length = u64::try_from(row.get::<_, i64>(9)?).map_err(|_| Fault::Corrupt)?;
    if length == 0
        || length > STORED_PAYLOAD_BYTES as u64
        || blob_u64(reader::borrow_blob(row, 8, 8)?)? == 0
    {
        return Err(Fault::Corrupt);
    }
    SessionId::from_be_slice(reader::borrow_blob(row, 12, 8)?).map_err(|_| Fault::Corrupt)?;
    PayloadId::from_be_slice(reader::borrow_blob(row, 13, 32)?).map_err(|_| Fault::Corrupt)?;
    let publication = PublicationId::from_be_slice(reader::borrow_blob(row, 1, 32)?)
        .map_err(|_| Fault::Corrupt)?;
    let record = RetainedRecord {
        publication,
        stored_rev: Revision::new(blob_u64(reader::borrow_blob(row, 15, 8)?)?),
        producer_client_id: client.to_vec(),
        producer_owner,
    };
    Ok((topic, record))
}
