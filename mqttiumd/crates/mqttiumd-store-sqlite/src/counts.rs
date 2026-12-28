//! What a file holds, counted: what its accounts say is held against it when it
//! is read.

use rusqlite::Connection;

use mqttiumd_store_api::{Accounts, InventoryRows, ReadError};

use crate::contents::Contents;
use crate::error::Fault;
use crate::meta::Meta;

/// The `LIMIT` of a query that reads or counts at most `bound` rows and must
/// see one more.
pub(crate) fn past(bound: usize) -> i64 {
    i64::try_from(bound.saturating_add(1)).unwrap_or(i64::MAX)
}

/// The rows of `table`, counted no further than one past `bound`: a table
/// that holds more is refused.
fn count_within(conn: &Connection, table: &str, bound: usize) -> Result<usize, Fault> {
    let rows: i64 = conn
        .prepare_cached(&format!(
            "SELECT count(*) FROM (SELECT 1 FROM {table} LIMIT ?1)"
        ))?
        .query_row([past(bound)], |row| row.get(0))?;
    let rows = usize::try_from(rows).map_err(|_| Fault::Corrupt)?;
    if rows > bound {
        return Err(Fault::Read(ReadError::LimitExceeded));
    }
    Ok(rows)
}

/// Counts every table before any row of it is read into memory: one that
/// holds more rows than the format allows is refused. The messages, the
/// retained ones and the Wills are weighed too, by the lengths their rows give:
/// a file that counted others is damaged.
pub(crate) fn check_row_counts(conn: &Connection, meta: &Meta) -> Result<Contents, Fault> {
    let bounds = InventoryRows::FORMAT;
    count_within(conn, "routes", bounds.routes)?;
    count_within(conn, "sessions", bounds.sessions)?;
    count_within(conn, "inbound", bounds.inbound)?;
    count_within(conn, "outbound", bounds.claims)?;
    count_within(conn, "obligations", bounds.obligations)?;
    count_within(conn, "retained", bounds.retained)?;
    count_within(conn, "wills", bounds.wills)?;
    count_within(conn, "replay_streams", bounds.replay_streams)?;
    let receipts = count_within(conn, "operations", bounds.receipts)?;
    count_within(conn, "fences", bounds.receipts - receipts)?;
    count_within(conn, "receipt_origins", bounds.receipt_origins)?;
    if evidence_twice(conn)? {
        return Err(Fault::Corrupt);
    }
    let (publications, publication_bytes) = publications(conn, bounds.publications())?;
    if publications > bounds.publications() {
        return Err(Fault::Read(ReadError::LimitExceeded));
    }
    let contents = Contents::read(conn, &meta.accounts)?;
    let (wills, will_bytes) = wills(conn)?;
    let (retained, retained_bytes) = retained(conn, &contents)?;
    let counted = Accounts {
        publication_bytes: publication_bytes + replay_places(conn)?,
        wills,
        will_bytes,
        retained,
        retained_bytes,
        ..meta.accounts
    };
    if counted != meta.accounts {
        return Err(Fault::Corrupt);
    }
    contents.check_names(conn)?;
    Ok(contents)
}

/// Whether an operation has both a receipt and a fence.
fn evidence_twice(conn: &Connection) -> Result<bool, Fault> {
    let twice = "SELECT EXISTS(SELECT 1 FROM fences f \
                 WHERE EXISTS(SELECT 1 FROM operations o WHERE o.id=f.id))";
    Ok(conn.query_row(twice, [], |row| row.get(0))?)
}

/// The publications, counted up to one more than `bound`, and what the
/// messages hold beside their payloads (`Accounts::publication_bytes`).
fn publications(conn: &Connection, bound: usize) -> Result<(usize, u64), Fault> {
    let (rows, bytes): (i64, i64) = conn
        .prepare_cached(
            "SELECT count(*), coalesce(sum(held), 0) + (SELECT \
             coalesce(sum(length(producer_client_id)+coalesce(length(producer_owner),0)), 0) \
             FROM retained) \
             FROM (SELECT length(topic)+coalesce(length(properties),0) AS held \
             FROM publications LIMIT ?1)",
        )?
        .query_row([past(bound)], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok((
        usize::try_from(rows).map_err(|_| Fault::Corrupt)?,
        u64::try_from(bytes).map_err(|_| Fault::Corrupt)?,
    ))
}

/// The bytes of how far the replays have come
/// (`ReplayStreamRecord::own_bytes`).
fn replay_places(conn: &Connection) -> Result<u64, Fault> {
    let (_, bytes) = whole(
        conn,
        "SELECT count(*), coalesce(sum(length(after_topic)), 0) FROM replay_streams",
    )?;
    Ok(bytes)
}

/// The Wills and the bytes of their contents (`will_content`).
fn wills(conn: &Connection) -> Result<(u64, u64), Fault> {
    whole(
        conn,
        "SELECT count(*), coalesce(sum(length(payload)+length(topic)+length(client_id)\
         +coalesce(length(owner),0)), 0) FROM wills",
    )
}

/// The retained messages and the bytes of their contents
/// (`Accounts::retained`). Each names its content.
fn retained(conn: &Connection, contents: &Contents) -> Result<(u64, u64), Fault> {
    let mut statement = conn.prepare(
        "SELECT p.content,p.payload,length(p.topic)+coalesce(length(p.properties),0)\
         +length(r.producer_client_id)+coalesce(length(r.producer_owner),0) \
         FROM retained r JOIN publications p ON p.id=r.publication AND p.topic=r.topic",
    )?;
    let (mut retained, mut bytes) = (0, 0u64);
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let content = contents.named(row, 0)?.ok_or(Fault::Corrupt)?;
        let beside = u64::try_from(row.get::<_, i64>(2)?).map_err(|_| Fault::Corrupt)?;
        bytes = bytes.checked_add(content + beside).ok_or(Fault::Corrupt)?;
        retained += 1;
    }
    Ok((retained, bytes))
}

/// The rows of a whole table and what they hold, by the statement `counts`.
fn whole(conn: &Connection, counts: &str) -> Result<(u64, u64), Fault> {
    let (rows, bytes): (i64, i64) = conn
        .prepare_cached(counts)?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok((
        u64::try_from(rows).map_err(|_| Fault::Corrupt)?,
        u64::try_from(bytes).map_err(|_| Fault::Corrupt)?,
    ))
}
