//! The reading of a whole file: every page of it checked, then every row.

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};

use mqttiumd_store_api::{DurableState, Limits, PayloadRecord, PayloadSize, ReadBudget, ReadError};

use crate::changes::{settle_commit, sync_fully};
use crate::error::Fault;
use crate::lease::acquire_writer_lock;
use crate::meta::read_meta;
use crate::stored_rows::ReadPayload;
use crate::{
    OpenError, SCHEMA_VERSION, StoragePolicy, StoredContents, StoredRows, WriterLease, security,
};

/// The pages of a tree `quick_check` reads between two steps. One of
/// `payloads` leads to eight payloads at most, read whole: 32 MiB.
const CHECKED_PAGES: std::ffi::c_int = 4;

/// The instructions of SQLite a statement runs between two steps. A row takes
/// four at least: 25 payloads at most, 25 MiB.
pub(crate) const STATEMENT_STEPS: std::ffi::c_int = 100;

/// While the work of this thread is watched, the statements of `conn` count a
/// step every `every` instructions of SQLite, and the one under way ends when
/// the work must stop (`mqttiumd_store_api::progress`).
pub(crate) fn count_steps(conn: &mut Connection, every: std::ffi::c_int) -> rusqlite::Result<()> {
    if mqttiumd_store_api::progress::watched() {
        conn.progress_handler(every, Some(|| !mqttiumd_store_api::progress::advance()))?;
    }
    Ok(())
}

/// `PRAGMA quick_check`: the first thing it finds wrong, none in a sound file.
/// A damage the check itself trips over is a finding too, not an SQL error.
pub(crate) fn quick_check(conn: &Connection) -> Result<Option<String>, OpenError> {
    let first = conn.query_row("PRAGMA quick_check", [], |row| {
        let line = row.get_ref(0)?.as_str()?;
        Ok((line != "ok").then(|| finding(line)))
    });
    match first {
        Err(rusqlite::Error::SqliteFailure(failure, _))
            if matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
            ) =>
        {
            let code = failure.extended_code;
            Ok(Some(format!("the check ends with the code {code}")))
        }
        first => Ok(first?),
    }
}

/// The first line of a report of SQLite that says where the damage is, for an
/// operator. It names a page, a table or an index, never a value. A damaged
/// schema may hold anything: what is printed is bounded, and in plain letters.
fn finding(report: &str) -> String {
    const MOST: usize = 160;
    let line = report.lines().find(|line| !line.starts_with("***"));
    (line.unwrap_or_default().chars().take(MOST))
        .map(|c| {
            if c == ' ' || c.is_ascii_graphic() {
                c
            } else {
                '?'
            }
        })
        .collect()
}

/// An existing data set, checked and read under the writer's lease by a
/// connection that cannot write: a start that refuses it leaves it as it was.
#[derive(Debug)]
pub struct StoredState {
    path: PathBuf,
    /// Whether the file has a write-ahead log.
    logged: bool,
    lock: WriterLease,
}

impl StoredState {
    /// Checks the data set at `path` and gives its rows to `build`.
    pub fn read<T>(
        path: &Path,
        policy: Option<&StoragePolicy>,
        build: impl FnOnce(&StoredRows<'_>) -> Result<T, OpenError>,
    ) -> Result<(T, Self), OpenError> {
        Self::read_as::<PayloadRecord, T>(path, policy, build)
    }

    fn read_as<P: ReadPayload, T>(
        path: &Path,
        policy: Option<&StoragePolicy>,
        build: impl FnOnce(&StoredRows<'_>) -> Result<T, OpenError>,
    ) -> Result<(T, Self), OpenError> {
        let (stored, mut conn) = Self::checked(path, policy)?;
        count_steps(&mut conn, STATEMENT_STEPS)?;
        let read = conn.unchecked_transaction()?;
        let built = build(&StoredRows::measured::<P>(&read, ReadBudget::complete())?)?;
        drop(read);
        Ok((built, stored))
    }

    /// As `read`, without the bytes of the contents (`StoredRows::sizes`).
    pub fn read_sizes<T>(
        path: &Path,
        policy: Option<&StoragePolicy>,
        build: impl FnOnce(&StoredRows<'_>) -> Result<T, OpenError>,
    ) -> Result<(T, Self), OpenError> {
        Self::read_as::<PayloadSize, T>(path, policy, build)
    }

    /// The version of the data set, its policy, and every page of the file,
    /// not only those opening reads.
    fn checked(
        path: &Path,
        policy: Option<&StoragePolicy>,
    ) -> Result<(Self, Connection), OpenError> {
        let expected = security::version(policy);
        let lock = acquire_writer_lock(path)?;
        let read_only = || version_of(path, OpenFlags::SQLITE_OPEN_READ_ONLY);
        let (mut conn, version) = match read_only() {
            // A run stopped in the middle of a change of the file, as that of
            // its journal mode (`settle`). A connection that may write takes
            // the last committed content back from the journal, and no other
            // reads the file before.
            Err(error)
                if error.sqlite_error().is_some_and(|error| {
                    error.extended_code == rusqlite::ffi::SQLITE_READONLY_ROLLBACK
                }) =>
            {
                drop(version_of(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?);
                read_only()?
            }
            read => read?,
        };
        if version != expected {
            return Err(OpenError::SchemaVersion(version));
        }
        if let Some(policy) = policy {
            policy.verify(&conn)?;
        }
        count_steps(&mut conn, CHECKED_PAGES)?;
        if let Some(found) = quick_check(&conn)? {
            return Err(OpenError::Integrity(found));
        }
        let journal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        let stored = Self {
            path: path.to_path_buf(),
            logged: journal.eq_ignore_ascii_case("wal"),
            lock,
        };
        Ok((stored, conn))
    }

    /// Its contents, to read before anything is written.
    pub fn contents(&self) -> Result<StoredContents, OpenError> {
        StoredContents::unchanged(&self.path)
    }

    /// Hands the file over to an engine that writes it through its write-ahead
    /// log, and keeps the one that a killed run left. The state that was read
    /// survives a power cut from here on.
    pub fn into_lease_with_log(self) -> Result<WriterLease, OpenError> {
        let log = self.lock.entry("-wal")?;
        settle_commit(&self.path, Some(&log))?;
        Ok(self.lock)
    }

    /// Hands the file over to an engine that replaces it, under the same lease.
    /// That engine deletes its write-ahead log, which is therefore emptied into
    /// the file first: the close does it only when no other connection, a
    /// reader, is open. A reader that holds the log back makes the hand-over
    /// fail as unavailable. A file that has no such log, as an image, is not
    /// opened for writing: that would give it one, through a journal, for
    /// nothing.
    pub fn into_lease(self) -> Result<WriterLease, OpenError> {
        if self.logged {
            let mut conn = Connection::open_with_flags(
                &self.path,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            conn.busy_timeout(std::time::Duration::ZERO)?;
            count_steps(&mut conn, STATEMENT_STEPS)?;
            sync_fully(&conn)?;
            // The first read opens the log.
            read_meta(&conn)?;
            let held_back: i64 =
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
            if held_back != 0 {
                return Err(OpenError::Read(ReadError::Unavailable));
            }
            conn.close().map_err(|(_, error)| OpenError::Sql(error))?;
        }
        Ok(self.lock)
    }
}

/// A connection to the file at `path`, and the version the file holds.
fn version_of(path: &Path, access: OpenFlags) -> rusqlite::Result<(Connection, i64)> {
    let conn = Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    let version = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    Ok((conn, version))
}

/// The durable state of the file at `path`.
///
/// The file is opened read-only (`SQLITE_OPEN_READ_ONLY`, the flag of
/// `mode=ro`; never `immutable`, which would read without locks while
/// the WAL changes). No pragma that writes is set and no checkpoint is
/// run. The whole state is read in one read transaction, which ends,
/// and the connection is closed, before this returns: the inspector
/// holds nothing that would keep the writer's checkpoint back. It does
/// not take the writer's lock, and reads while a writer lives.
pub fn inspect(path: &Path) -> Result<DurableState, ReadError> {
    let read = || -> Result<DurableState, Fault> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::from_secs(1))?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version != SCHEMA_VERSION {
            return Err(Fault::Corrupt);
        }
        let read = conn.unchecked_transaction()?;
        let state = read_snapshot(&read, ReadBudget::SNAPSHOT)?;
        read.commit()?;
        Ok(state)
    };
    read().map_err(|fault| fault.read_error())
}

/// The limits of the last run on the store at `path`: they are always in its
/// file, or in the write-ahead log that SQLite has beside it. The file is read
/// as [`inspect`] reads it, without the lock of the writer. When a run was
/// killed in a commit, it is opened to be written, so that SQLite undoes that
/// commit first, as the next opening does.
pub fn last_limits(path: &Path) -> Result<Limits, OpenError> {
    let read = |access| -> Result<Limits, OpenError> {
        let (conn, _) = version_of(path, access)?;
        Ok(read_meta(&conn)?.limits)
    };
    read(OpenFlags::SQLITE_OPEN_READ_ONLY).or_else(|_| read(OpenFlags::SQLITE_OPEN_READ_WRITE))
}

/// Every table of the file, decoded, as one `DurableState`. The caller
/// holds the read transaction.
pub(crate) fn read_snapshot<P: ReadPayload>(
    conn: &Connection,
    budget: ReadBudget,
) -> Result<DurableState<P>, Fault> {
    let rows = StoredRows::measured::<P>(conn, budget)?;
    rows.state()
        .map_err(|error| Fault::Read(error.read_error()))
}

#[cfg(test)]
mod tests {
    use super::finding;

    /// What the check of the file found is printed for an operator: the first line
    /// that names a place, bounded, in plain letters.
    #[test]
    fn a_finding_is_one_bounded_line() {
        let report = "*** in database main ***\nTree 7 page 9: free\u{1b}[2J\nTree 8 page 1: more";
        assert_eq!(finding(report), "Tree 7 page 9: free?[2J");
        assert_eq!(finding(&"é".repeat(1000)), "?".repeat(160));
    }
}
