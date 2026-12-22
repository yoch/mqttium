//! The stored sessions and routes, counted for their limits without a query.
use super::*;

/// The active sessions, counted up to a bound.
pub(super) const SESSIONS: &str =
    "SELECT count(*) FROM (SELECT 1 FROM sessions WHERE state=1 LIMIT ?1)";
/// The routes, counted up to a bound.
pub(super) const ROUTES: &str = "SELECT count(*) FROM (SELECT 1 FROM routes LIMIT ?1)";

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
