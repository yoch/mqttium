//! The lifetimes of the messages, and the claims of their copies.

use rusqlite::Connection;
use rusqlite::types::ValueRef;

use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_store_api::ReadError;

use crate::codec::blob_u64;
use crate::counts::past;
use crate::error::Fault;
use crate::{reader, sessions};

/// Refuses a stored state whose messages or whose claims are damaged, or that
/// holds more than `bound` messages. No payload is read.
pub(crate) fn validate(conn: &Connection, bound: usize) -> Result<(), Fault> {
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

/// Decode the complete nullable shape before using any temporal predicate.
pub(crate) fn decode(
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
