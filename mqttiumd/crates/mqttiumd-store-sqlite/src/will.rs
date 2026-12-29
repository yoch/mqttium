//! The rows of the Wills. The operation that opened its session is the identity
//! of each.

use std::sync::Arc;

use rusqlite::Connection;

use mqttiumd_contract::ids::{OperationId, SessionId};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::{MAX_CANONICAL_PROPERTY_BYTES, PublishProperties};
use mqttiumd_contract::will::{
    MAX_WILL_PAYLOAD_BYTES, MAX_WILL_TOPIC_BYTES, WillIntent, WillProperties, WillSpec, WillState,
};
use mqttiumd_store_api::{OpenReceipts, ReadBudget, ReadError};

use crate::codec::{Corrupt, blob_u64};
use crate::error::Fault;
use crate::meta::Meta;
use crate::{Written, reader, sessions};

fn state(row: &rusqlite::Row<'_>) -> Result<WillState, Fault> {
    let due = reader::optional_blob(row, 2, 8)?;
    Ok(match due {
        None => WillState::Armed,
        Some(at) => WillState::Due(blob_u64(&at)?),
    })
}

/// What its Will Properties asked.
fn asked(row: &rusqlite::Row<'_>) -> Result<WillProperties, Fault> {
    let seconds = |raw: i64| u32::try_from(raw).map_err(|_| Fault::Corrupt);
    let expiry: Option<i64> = row.get(10)?;
    let message = match reader::optional_blob(row, 11, MAX_CANONICAL_PROPERTY_BYTES)? {
        None => None,
        Some(raw) => {
            let properties = PublishProperties::decode_canonical(&raw);
            Some(Arc::new(properties.map_err(|_| Fault::Corrupt)?))
        }
    };
    Ok(WillProperties {
        delay: seconds(row.get(9)?)?,
        expiry: expiry.map(seconds).transpose()?,
        message,
    })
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
    let state = state(row)?;
    let retain = retain(row.get(6)?)?;
    qos(row.get(7)?)?;
    sessions::owner(row, 8)?;
    let client = reader::borrow_blob(row, 3, mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES)?;
    let topic = reader::borrow_blob(row, 4, MAX_WILL_TOPIC_BYTES)?;
    let payload = reader::borrow_blob(row, 5, MAX_WILL_PAYLOAD_BYTES)?;
    let properties = reader::optional_blob(row, 11, MAX_CANONICAL_PROPERTY_BYTES)?;
    let properties = properties.as_ref().map_or(0, Vec::len);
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
        .and_then(|n| n.checked_add(properties))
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
    let spec = WillSpec {
        retain,
        qos: qos(row.get(7)?)?,
        topic: copy(4, MAX_WILL_TOPIC_BYTES)?,
        payload: copy(5, MAX_WILL_PAYLOAD_BYTES)?,
        properties: asked(row)?,
    };
    spec.check().map_err(|_| Fault::Corrupt)?;
    Ok(WillIntent {
        id,
        session,
        state,
        client_id: copy(3, mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES)?,
        owner,
        spec,
    })
}

/// Gives each Will to `take`, in the order of their identities.
pub(crate) fn each(
    conn: &Connection,
    meta: &Meta,
    budget: ReadBudget,
    mut take: impl FnMut(OperationId, &WillIntent) -> Written,
) -> Written {
    let mut statement = conn
        .prepare(
            "SELECT id,session,due,client_id,topic,payload,retain,qos,owner,delay,\
             expiry_interval,properties FROM wills ORDER BY id",
        )
        .map_err(Fault::from)?;
    let mut rows = statement.query([]).map_err(Fault::from)?;
    let mut meter = reader::Meter::new(budget);
    while let Some(row) = rows.next().map_err(Fault::from)? {
        let (id, _, _, _, bytes) = metadata(conn, row, meta)?;
        meter.charge(bytes).map_err(Fault::from)?;
        take(id, &build(conn, row, meta, budget)?)?;
    }
    Ok(())
}

/// Refuses a file with more receipts of openings than a store admits, counted no
/// further than one past it.
pub(crate) fn check_open_receipts(conn: &Connection) -> Result<(), Fault> {
    let mut held = OpenReceipts::default();
    let mut statement = conn.prepare_cached(
        "SELECT length(recipe) FROM operations \
         WHERE substr(recipe,7,1)=x'08' AND substr(recipe,40,1) IN (x'05',x'07',x'08',x'09')",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let length: i64 = row.get(0)?;
        held = held.and(usize::try_from(length).map_err(|_| Corrupt)?);
        held.within()?;
    }
    Ok(())
}
