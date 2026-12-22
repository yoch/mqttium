//! The stored sessions and routes, counted for their limits without a query.
use super::*;

/// The active sessions, counted up to a bound.
pub(super) const SESSIONS: &str =
    "SELECT count(*) FROM (SELECT 1 FROM sessions WHERE state=1 LIMIT ?1)";
/// The routes, counted up to a bound.
pub(super) const ROUTES: &str = "SELECT count(*) FROM (SELECT 1 FROM routes LIMIT ?1)";

/// What the accounts count of the messages, of the Wills and of the retained
/// messages beside the payloads and those who hold them, and the file does not
/// hold.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Messages {
    payloads: u64,
    publication_bytes: u64,
    wills: u64,
    will_bytes: u64,
    retained: u64,
    retained_bytes: u64,
}

impl Messages {
    pub(super) const fn of(accounts: &Accounts) -> Self {
        Self {
            payloads: accounts.payloads,
            publication_bytes: accounts.publication_bytes,
            wills: accounts.wills,
            will_bytes: accounts.will_bytes,
            retained: accounts.retained,
            retained_bytes: accounts.retained_bytes,
        }
    }

    pub(super) fn complete(self, accounts: &mut Accounts) {
        accounts.payloads = self.payloads;
        accounts.publication_bytes = self.publication_bytes;
        accounts.wills = self.wills;
        accounts.will_bytes = self.will_bytes;
        accounts.retained = self.retained;
        accounts.retained_bytes = self.retained_bytes;
    }

    /// Counted in the file: after a commit whose call failed on a change of
    /// them, or another connection's commit. The opening of a store has them
    /// from the rows it reads.
    pub(super) fn count(conn: &Connection) -> Result<Self, Fault> {
        let payloads: i64 =
            conn.query_row("SELECT count(*) FROM payloads", [], |row| row.get(0))?;
        let (_, publication_bytes) = publications(conn, usize::MAX - 1)?;
        let (wills, will_bytes) = wills(conn)?;
        let (retained, retained_bytes) = retained(conn)?;
        Ok(Self {
            payloads: u64::try_from(payloads).map_err(|_| Fault::Corrupt)?,
            publication_bytes,
            wills,
            will_bytes,
            retained,
            retained_bytes,
        })
    }
}

/// The publications, counted up to one more than `bound`, and what they hold
/// beside their payloads (`publication_bytes`).
pub(super) fn publications(conn: &Connection, bound: usize) -> Result<(usize, u64), Fault> {
    let (rows, bytes): (i64, i64) = conn
        .prepare_cached(
            "SELECT count(*), coalesce(sum(held), 0) \
             FROM (SELECT length(topic)+coalesce(length(properties),0) AS held \
             FROM publications LIMIT ?1)",
        )?
        .query_row([past(bound)], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok((
        usize::try_from(rows).map_err(|_| Fault::Corrupt)?,
        u64::try_from(bytes).map_err(|_| Fault::Corrupt)?,
    ))
}

/// The Wills and the bytes of their contents (`will_content`).
pub(super) fn wills(conn: &Connection) -> Result<(u64, u64), Fault> {
    whole(
        conn,
        "SELECT count(*), coalesce(sum(length(payload)+length(topic)), 0) FROM wills",
    )
}

/// The retained messages and the bytes of their contents: payload, topic and
/// properties.
pub(super) fn retained(conn: &Connection) -> Result<(u64, u64), Fault> {
    whole(
        conn,
        "SELECT count(*), \
         coalesce(sum(length(y.bytes)+length(p.topic)+coalesce(length(p.properties),0)), 0) \
         FROM retained r LEFT JOIN publications p ON p.id=r.publication \
         LEFT JOIN payloads y ON y.id=p.payload",
    )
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
