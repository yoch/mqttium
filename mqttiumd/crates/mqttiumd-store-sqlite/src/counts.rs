//! What a file holds, counted: the stored sessions and routes for their limits,
//! without a query, and what the accounts count, for the check of an opening.
use super::*;

/// The active sessions, counted up to a bound.
pub(super) const SESSIONS: &str =
    "SELECT count(*) FROM (SELECT 1 FROM sessions WHERE state=1 LIMIT ?1)";
/// The routes, counted up to a bound.
pub(super) const ROUTES: &str = "SELECT count(*) FROM (SELECT 1 FROM routes LIMIT ?1)";

/// The routes of `session`, counted up to one more than its limit. None are
/// when the limit of all the routes is not above it: that one is enough.
pub(super) fn session_routes(
    conn: &Connection,
    limits: &Limits,
    session: SessionId,
) -> Result<usize, Fault> {
    let most = limits.max_subscriptions_per_session;
    if most >= limits.max_subscriptions {
        return Ok(0);
    }
    let routes: i64 = conn
        .prepare_cached("SELECT count(*) FROM (SELECT 1 FROM routes WHERE session=?1 LIMIT ?2)")?
        .query_row(
            params![session.to_be_bytes().as_slice(), past(most)],
            |row| row.get(0),
        )?;
    usize::try_from(routes).map_err(|_| Fault::Corrupt)
}

/// The publications, counted up to one more than `bound`, and what the
/// messages hold beside their payloads (`Accounts::publication_bytes`).
pub(super) fn publications(conn: &Connection, bound: usize) -> Result<(usize, u64), Fault> {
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
pub(super) fn replay_places(conn: &Connection) -> Result<u64, Fault> {
    let (_, bytes) = whole(
        conn,
        "SELECT count(*), coalesce(sum(length(after_topic)), 0) FROM replay_streams",
    )?;
    Ok(bytes)
}

/// The Wills and the bytes of their contents (`will_content`).
pub(super) fn wills(conn: &Connection) -> Result<(u64, u64), Fault> {
    whole(
        conn,
        "SELECT count(*), coalesce(sum(length(payload)+length(topic)+length(client_id)\
         +coalesce(length(owner),0)), 0) FROM wills",
    )
}

/// The retained messages and the bytes of their contents
/// (`Accounts::retained`). Each names its content.
pub(super) fn retained(
    conn: &Connection,
    contents: &contents::Contents,
) -> Result<(u64, u64), Fault> {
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

/// What an exact durable count is after a `COMMIT` was called on a
/// transaction that changed it by `staged`: moved when the call returned
/// success; when it failed the transaction may be durable, and a count it
/// changed is not known any more. `None` too on an impossible step.
pub(super) fn settled(count: u64, staged: i64, committed: bool) -> Option<u64> {
    if committed {
        count.checked_add_signed(staged)
    } else if staged != 0 {
        None
    } else {
        Some(count)
    }
}

/// The durable rows of a table a limit counts, when known. An open
/// transaction keeps its own change apart (`Meta::sessions_staged`,
/// `Meta::routes_staged`), so a transaction or a savepoint rolled back
/// leaves this as it was. Not known at opening, after a commit whose call
/// failed on a change of it, and after a commit of another connection
/// (`StoreCaches::sync`): the next transaction that needs it counts.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct Stored(Option<u64>);

impl Stored {
    /// The rows as the open transaction, which changed them by `staged`,
    /// leaves them; exact up to `limit`, and above it when they are.
    /// `count` is the statement that counts them when they are not known.
    pub(super) fn rows(
        &mut self,
        conn: &Connection,
        count: &str,
        limit: usize,
        staged: i64,
    ) -> Result<usize, Fault> {
        if let Some(rows) = self.0.and_then(|rows| rows.checked_add_signed(staged)) {
            return usize::try_from(rows).map_err(|_| Fault::Corrupt);
        }
        let bound = limit.checked_add(1).ok_or(Fault::Corrupt)?;
        let counted: i64 = conn
            .prepare_cached(count)?
            .query_row([i64::try_from(bound).map_err(|_| Fault::Corrupt)?], |row| {
                row.get(0)
            })?;
        let rows = usize::try_from(counted).map_err(|_| Fault::Corrupt)?;
        // A count that stopped at its bound says no more than that.
        self.0 = if rows < bound {
            u64::try_from(counted - staged).ok()
        } else {
            None
        };
        Ok(rows)
    }

    #[cfg(test)]
    pub(super) const fn known(rows: u64) -> Self {
        Self(Some(rows))
    }

    /// After a `COMMIT` was called on a transaction that changed the rows
    /// by `staged` (`settled`).
    pub(super) fn settle(&mut self, staged: i64, committed: bool) {
        self.0 = self.0.and_then(|rows| settled(rows, staged, committed));
    }
}
