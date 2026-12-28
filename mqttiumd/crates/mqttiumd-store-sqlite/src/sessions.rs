//! The rows of the sessions and of their clock.

use rusqlite::{Connection, params};

use mqttiumd_contract::ids::{OperationId, Revision, SessionId};
use mqttiumd_contract::outcome::CommitFacts;
use mqttiumd_contract::session::{
    MAX_SESSION_OWNER_BYTES, SessionCancellations, SessionChange, SessionDetachment, SessionExpiry,
};
use mqttiumd_store_api::{SessionClockAnchor, SessionClockReading};

use crate::codec::{Corrupt, blob_u64, u64_blob};
use crate::error::Fault;
use crate::meta::Meta;
use crate::reader;

pub(crate) fn expiry_code(expiry: SessionExpiry) -> i64 {
    match expiry {
        SessionExpiry::OnDisconnect => 0,
        SessionExpiry::Never => 1,
        SessionExpiry::After(seconds) => 2 + i64::from(seconds),
    }
}

pub(crate) fn decode_expiry(value: i64) -> Result<SessionExpiry, Corrupt> {
    match value {
        0 => Ok(SessionExpiry::OnDisconnect),
        1 => Ok(SessionExpiry::Never),
        value if value >= 3 && value <= i64::from(u32::MAX) + 1 => Ok(SessionExpiry::After(
            u32::try_from(value - 2).map_err(|_| Corrupt)?,
        )),
        _ => Err(Corrupt),
    }
}

pub(crate) fn attachment(bytes: Option<&[u8]>, meta: &Meta) -> Result<Option<OperationId>, Fault> {
    bytes
        .map(|bytes| {
            let id = OperationId::from_be_slice(bytes).map_err(|_| Corrupt)?;
            if id.incarnation() != meta.ledger.incarnation()
                || id.epoch().get() == 0
                || id.epoch() > meta.ledger.last_opened()
            {
                return Err(Fault::Corrupt);
            }
            Ok(id)
        })
        .transpose()
}

pub(crate) fn detachment(
    row: &rusqlite::Row<'_>,
    token_index: usize,
    deadline_index: usize,
    expiry: SessionExpiry,
    opened_by: Option<OperationId>,
    meta: &Meta,
) -> Result<Option<SessionDetachment>, Fault> {
    let token = reader::optional_blob(row, token_index, 32)?;
    let deadline = reader::optional_blob(row, deadline_index, 8)?;
    match (token, deadline) {
        (None, None) => Ok(None),
        (Some(token), deadline) if opened_by.is_some() => {
            let operation = attachment(Some(&token), meta)?.ok_or(Corrupt)?;
            let deadline = deadline.as_deref().map(blob_u64).transpose()?;
            let detached = SessionDetachment {
                operation,
                deadline,
            };
            if !detached.valid_for(expiry) {
                return Err(Fault::Corrupt);
            }
            Ok(Some(detached))
        }
        _ => Err(Fault::Corrupt),
    }
}

/// A session's owner: None is the shared anonymous principal; a user name
/// is valid UTF-8 without NUL, at most `MAX_SESSION_OWNER_BYTES` long.
pub(crate) fn owner(row: &rusqlite::Row<'_>, index: usize) -> Result<Option<Vec<u8>>, Fault> {
    let owner = reader::optional_blob(row, index, MAX_SESSION_OWNER_BYTES)?;
    if owner
        .as_deref()
        .is_some_and(|name| name.contains(&0) || std::str::from_utf8(name).is_err())
    {
        return Err(Fault::Corrupt);
    }
    Ok(owner)
}

pub(crate) fn clock(conn: &Connection) -> Result<Option<SessionClockAnchor>, Fault> {
    let mut statement = conn.prepare_cached(
        "SELECT domain,tick,civil,logical FROM session_clock ORDER BY one LIMIT 2",
    )?;
    let mut rows = statement.query([])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let domain: [u8; 32] = reader::borrow_blob(row, 0, 32)?
        .try_into()
        .map_err(|_| Corrupt)?;
    let tick = blob_u64(reader::borrow_blob(row, 1, 8)?)?;
    let civil = blob_u64(reader::borrow_blob(row, 2, 8)?)?;
    let logical = blob_u64(reader::borrow_blob(row, 3, 8)?)?;
    if rows.next()?.is_some() {
        return Err(Fault::Corrupt);
    }
    Ok(Some(SessionClockAnchor {
        reading: SessionClockReading {
            domain,
            tick,
            civil,
        },
        logical,
    }))
}

pub(crate) fn write_clock(conn: &Connection, anchor: SessionClockAnchor) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO session_clock(one,domain,tick,civil,logical) VALUES(1,?1,?2,?3,?4)
         ON CONFLICT(one) DO UPDATE SET domain=excluded.domain,tick=excluded.tick,
           civil=excluded.civil,logical=excluded.logical",
    )?
    .execute(params![
        anchor.reading.domain.as_slice(),
        u64_blob(anchor.reading.tick).as_slice(),
        u64_blob(anchor.reading.civil).as_slice(),
        u64_blob(anchor.logical).as_slice(),
    ])
    .map(|_| ())
}

pub(crate) fn encode(change: SessionChange) -> Vec<u8> {
    let mut out = Vec::new();
    match change {
        SessionChange::Opened {
            session,
            revision,
            session_present,
            expiry,
            retired,
            route_revision,
            cancelled,
        } => {
            let finite = matches!(expiry, SessionExpiry::After(_));
            out.push(if finite { 2 } else { 0 });
            out.extend_from_slice(&session.to_be_bytes());
            out.extend_from_slice(&revision.to_be_bytes());
            out.push(u8::from(session_present));
            if finite {
                out.extend_from_slice(&expiry.to_wire().to_be_bytes())
            } else {
                out.push(expiry_code(expiry) as u8)
            }
            out.push(u8::from(retired.is_some()));
            out.extend_from_slice(&retired.map_or(0, SessionId::get).to_be_bytes());
            append_cancel(&mut out, route_revision, cancelled);
        }
        SessionChange::Closed {
            session,
            route_revision,
            cancelled,
        } => {
            out.push(1);
            out.extend_from_slice(&session.to_be_bytes());
            append_cancel(&mut out, route_revision, cancelled);
        }
        SessionChange::Detached {
            session,
            expiry,
            detached,
        } => {
            out.push(3);
            out.extend_from_slice(&session.to_be_bytes());
            out.extend_from_slice(&expiry.to_wire().to_be_bytes());
            out.extend_from_slice(&detached.operation.to_be_bytes());
            out.push(u8::from(detached.deadline.is_some()));
            out.extend_from_slice(&detached.deadline.unwrap_or(0).to_be_bytes());
        }
    }
    out
}
fn append_cancel(out: &mut Vec<u8>, revision: Revision, cancelled: SessionCancellations) {
    out.extend_from_slice(&revision.to_be_bytes());
    out.extend_from_slice(&cancelled.inbound.to_be_bytes());
    out.extend_from_slice(&cancelled.deliveries.to_be_bytes());
    out.extend_from_slice(&cancelled.routes.to_be_bytes());
}
pub(crate) fn decode(bytes: &[u8]) -> Result<CommitFacts, Corrupt> {
    fn id(bytes: &[u8]) -> Result<SessionId, Corrupt> {
        SessionId::from_be_slice(bytes).map_err(|_| Corrupt)
    }
    fn number(bytes: &[u8]) -> Result<u32, Corrupt> {
        Ok(u32::from_be_bytes(bytes.try_into().map_err(|_| Corrupt)?))
    }
    fn boolean(byte: u8) -> Result<bool, Corrupt> {
        match byte {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Corrupt),
        }
    }
    if bytes.first() == Some(&3) && bytes.len() == 54 {
        let expiry = SessionExpiry::from_wire(number(&bytes[9..13])?).ok_or(Corrupt)?;
        let operation = OperationId::from_be_slice(&bytes[13..45]).map_err(|_| Corrupt)?;
        let deadline = match bytes[45] {
            0 if blob_u64(&bytes[46..54])? == 0 => None,
            1 => Some(blob_u64(&bytes[46..54])?),
            _ => return Err(Corrupt),
        };
        let detached = SessionDetachment {
            operation,
            deadline,
        };
        if !detached.valid_for(expiry) {
            return Err(Corrupt);
        }
        return Ok(CommitFacts::SessionLifecycle(SessionChange::Detached {
            session: id(&bytes[1..9])?,
            expiry,
            detached,
        }));
    }
    let (offset, session, opened, finite) = match bytes.first() {
        Some(0) if bytes.len() == 48 => (28, id(&bytes[1..9])?, true, false),
        Some(1) if bytes.len() == 29 => (9, id(&bytes[1..9])?, false, false),
        Some(2) if bytes.len() == 51 => (31, id(&bytes[1..9])?, true, true),
        _ => return Err(Corrupt),
    };
    let route_revision = Revision::new(blob_u64(&bytes[offset..offset + 8])?);
    let cancelled = SessionCancellations {
        inbound: number(&bytes[offset + 8..offset + 12])?,
        deliveries: number(&bytes[offset + 12..offset + 16])?,
        routes: number(&bytes[offset + 16..offset + 20])?,
    };
    let change = if opened {
        let (expiry, retired_index) = if finite {
            let expiry = SessionExpiry::from_wire(number(&bytes[18..22])?).ok_or(Corrupt)?;
            if !matches!(expiry, SessionExpiry::After(_)) {
                return Err(Corrupt);
            }
            (expiry, 22)
        } else {
            (decode_expiry(i64::from(bytes[18]))?, 19)
        };
        let retired = match bytes[retired_index] {
            0 if blob_u64(&bytes[retired_index + 1..retired_index + 9])? == 0 => None,
            1 => Some(id(&bytes[retired_index + 1..retired_index + 9])?),
            _ => return Err(Corrupt),
        };
        SessionChange::Opened {
            session,
            revision: Revision::new(blob_u64(&bytes[9..17])?),
            session_present: boolean(bytes[17])?,
            expiry,
            retired,
            route_revision,
            cancelled,
        }
    } else {
        SessionChange::Closed {
            session,
            route_revision,
            cancelled,
        }
    };
    Ok(CommitFacts::SessionLifecycle(change))
}
