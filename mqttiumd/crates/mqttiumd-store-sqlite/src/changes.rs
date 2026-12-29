//! The writer of the changes of a state into the file that holds an earlier
//! one: in one transaction, so that the file holds one state or the other
//! whatever stops the writer. And the reader of the messages of that file,
//! while it is written.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};

use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::{PublicationRecord, ReadBudget, ReadError, crc32c};

use crate::error::Fault;
use crate::meta::{read_meta, write_meta, write_run};
use crate::snapshot::{
    ImageParts, content_number, fault_to_open, insert_rows, meta_of, sync_parent_dir,
};
use crate::stored_rows::publication;
use crate::stored_state::{STATEMENT_STEPS, count_steps};
use crate::{
    OpenError, StateRows, StoragePolicy, WriterLease, Written, contents, security, sessions,
};

/// The key of a row that a file may hold and that is no longer the same.
#[derive(Clone, Copy, Debug)]
pub enum StaleRow<'a> {
    Session(SessionId),
    Will(OperationId),
    /// Every target of a filter.
    Routes(&'a [u8]),
    Operation(OperationId),
    Fence(OperationId),
    Publication(PublicationId),
    /// A content, by its number.
    Payload(u64),
    Retained(&'a [u8]),
    Obligation(DeliveryId),
    Claim(DeliveryId),
    /// By its session, its cut-off and its change of the subscriptions.
    ReplayStream(SessionId, Revision, u8),
    /// By the revision that ended it.
    Kept(Revision),
    Inbound(SessionId, InboundPacketId),
}

/// What changed of a state since a file was written. Its rows are those that
/// the file lacks once the stale ones are deleted from it.
pub trait ChangedRows: StateRows {
    /// The revision of the state in that file.
    fn since(&self) -> u64;

    fn stale(&self, delete: impl FnMut(StaleRow<'_>) -> Written) -> Written;

    /// The contents of the file that stay: the number of each, and how many
    /// hold it now.
    fn counted(&self, count: impl FnMut(u64, u64) -> Written) -> Written;
}

/// Writes into the new file `copy` the state that the one at `path` holds now,
/// its journal included. It may be open and written.
pub fn copy_state(path: &Path, copy: &Path) -> Result<(), OpenError> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(READ_PATIENCE)?;
    let copy = copy.to_str().ok_or(OpenError::Corrupt)?;
    conn.execute("VACUUM INTO ?1", [copy])?;
    Ok(())
}

/// What makes a commit whole, and who may read the file meanwhile.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Journal {
    /// SQLite keeps the pages it replaces beside the file until the commit:
    /// whoever opens the file after a stop in between puts them back. Nobody
    /// reads the file meanwhile.
    Rollback,
    /// SQLite writes the new pages in a log beside the file, which the commit
    /// ends: until then the others read the file as it was. The pages go into
    /// the file after.
    WriteAhead,
}

/// The file of a state, open to take its changes in one commit.
#[derive(Debug)]
pub struct StateFile {
    conn: Connection,
    path: PathBuf,
    /// The write-ahead log beside it, if it has one.
    log: Option<PathBuf>,
    /// Closed after the connection: closing any descriptor of a file drops the
    /// locks SQLite holds on it.
    parts: ImageParts,
}

/// The changes, written and not committed. Dropped, they are undone.
#[derive(Debug)]
pub struct WrittenChanges<'a>(Transaction<'a>);

impl StateFile {
    /// Opens the file at `path`, which its lease's holder wrote.
    pub fn open(
        path: &Path,
        policy: Option<&StoragePolicy>,
        lease: &WriterLease,
        journal: Journal,
    ) -> Result<Self, OpenError> {
        let log = match journal {
            Journal::Rollback => None,
            Journal::WriteAhead => Some(lease.entry("-wal")?),
        };
        let parts = match &log {
            None => ImageParts::of(path)?,
            Some(log) => ImageParts::logged(log.clone()),
        };
        let mut conn = open_to_change(path, lease)?;
        count_steps(&mut conn, STATEMENT_STEPS)?;
        set_journal(&conn, journal)?;
        sync_fully(&conn)?;
        let version = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version != security::version(policy) {
            return Err(OpenError::SchemaVersion(version));
        }
        Ok(Self {
            conn,
            path: path.to_path_buf(),
            log,
            parts,
        })
    }

    /// The revision of the state in the file.
    pub fn revision(&self) -> Result<u64, OpenError> {
        (read_meta(&self.conn).map_err(fault_to_open)).map(|meta| meta.revision)
    }

    /// The state that the file holds now survives a power cut, whoever
    /// committed it.
    pub fn settle(&self) -> Result<(), OpenError> {
        settle_commit(&self.path, self.log.as_deref())
    }

    /// Brings what the write-ahead log holds into the file, and empties it. A
    /// program that reads the file may prevent it: the log then grows until the
    /// next time.
    pub fn empty_log(&self) -> Result<(), OpenError> {
        if self.log.is_some() {
            self.conn.busy_timeout(LOG_PATIENCE)?;
            (self.conn).query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        }
        Ok(())
    }

    /// Writes what changed since the state that the file holds. Without a
    /// write-ahead log, it fails at once where another program reads the file,
    /// and none can until the end.
    pub fn write(&mut self, state: &impl ChangedRows) -> Result<WrittenChanges<'_>, OpenError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Exclusive)?;
        let meta = meta_of(&state.meta());
        let held = read_meta(&tx).map_err(fault_to_open)?;
        if held.revision != state.since() || held.ledger.incarnation() != meta.ledger.incarnation()
        {
            return Err(OpenError::Corrupt);
        }
        delete_stale(&tx, state)?;
        state.counted(|number, held| {
            contents::count(&tx, content_number(number)?, held).map_err(fault_to_open)
        })?;
        tx.execute("DELETE FROM receipt_origins", [])?;
        write_run(&tx, &meta)
            .and_then(|()| write_meta(&tx, &meta))
            .map_err(fault_to_open)?;
        if let Some(anchor) = state.meta().session_clock {
            sessions::write_clock(&tx, anchor)?;
        }
        insert_rows(&tx, state, &mut self.parts)?;
        Ok(WrittenChanges(tx))
    }
}

impl WrittenChanges<'_> {
    /// Brings them into the file, and what they replace into its journal, as
    /// the commit does first.
    pub fn flush(&self) -> Result<(), OpenError> {
        Ok(self.0.cache_flush()?)
    }

    /// Commits them. They survive a power cut once `StateFile::settle` ended:
    /// the commit may be the end of the journal, a change of the directory. An
    /// error does not tell whether it took effect: `StateFile::revision` does,
    /// once the file is opened again.
    pub fn commit(self) -> Result<(), OpenError> {
        Ok(self.0.commit()?)
    }
}

/// How long the pages of the write-ahead log wait for a read to end.
const LOG_PATIENCE: Duration = Duration::from_millis(200);

/// How long a read of a message waits for the end of the log to move.
const READ_PATIENCE: Duration = Duration::from_secs(2);

/// Has each commit of `conn` synced, and reads it back.
pub(crate) fn sync_fully(conn: &Connection) -> Result<(), OpenError> {
    conn.execute_batch("PRAGMA synchronous = FULL")?;
    let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
    if synchronous != 2 {
        return Err(OpenError::Setting {
            name: "synchronous",
            read_back: synchronous.to_string(),
        });
    }
    Ok(())
}

fn set_journal(conn: &Connection, journal: Journal) -> Result<(), OpenError> {
    let (set, mode) = match journal {
        Journal::Rollback => ("PRAGMA journal_mode = DELETE", "delete"),
        Journal::WriteAhead => ("PRAGMA journal_mode = WAL", "wal"),
    };
    let read_back: String = conn.query_row(set, [], |row| row.get(0))?;
    if !read_back.eq_ignore_ascii_case(mode) {
        return Err(OpenError::Setting {
            name: "journal_mode",
            read_back,
        });
    }
    if journal == Journal::WriteAhead {
        // The log is brought into the file by `StateFile::empty_log` alone.
        conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    }
    Ok(())
}

/// Syncs the end of a commit into the file at `path`: that of its write-ahead
/// log if it has one, and the name of its journal.
pub(crate) fn settle_commit(path: &Path, log: Option<&Path>) -> Result<(), OpenError> {
    // SQLite has no lock on this file that the end of a descriptor would drop.
    match log.map(File::open) {
        Some(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
        Some(log) => (log.and_then(|log| log.sync_data())).map_err(OpenError::WriterLock)?,
        None => {}
    }
    sync_parent_dir(path)
}

/// Reads the messages of the file of a state while a `StateFile` with a
/// write-ahead log writes it. Each read sees the last commit.
#[derive(Debug)]
pub struct StoredContents {
    conn: Connection,
}

impl StoredContents {
    /// Those of a file that nobody writes yet: it is not changed either.
    pub(crate) fn unchanged(path: &Path) -> Result<Self, OpenError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(READ_PATIENCE)?;
        Ok(Self { conn })
    }

    pub fn open(path: &Path, lease: &WriterLease) -> Result<Self, OpenError> {
        let conn = open_to_change(path, lease)?;
        conn.busy_timeout(READ_PATIENCE)?;
        set_journal(&conn, Journal::WriteAhead)?;
        conn.pragma_update(None, "query_only", true)?;
        // From its first read on, the end of a `StateFile` is not that of the
        // last user of the write-ahead log, which removes it.
        conn.query_row("PRAGMA schema_version", [], |_| Ok(()))?;
        Ok(Self { conn })
    }

    /// The message `id`, without its content.
    pub fn publication(&self, id: PublicationId) -> Result<PublicationRecord, ReadError> {
        let sql = "SELECT id, operation, source, topic, qos, retain, payload, retained_version, \
                   expiry_from, expiry_interval, properties FROM publications WHERE id = ?1";
        let id = id.to_be_bytes();
        // The statement ends here, and its transaction with it: one left open
        // would read the file as it is now for ever.
        let found = (self.conn).prepare_cached(sql).and_then(|mut found| {
            found.query_row([id.as_slice()], |row| {
                Ok(publication(row, ReadBudget::complete()))
            })
        });
        let (_, record) = found
            .map_err(not_found)?
            .map_err(|fault| fault.read_error())?;
        Ok(record)
    }

    /// The bytes of the content `id`, which has this number and this length, as
    /// they were stored: a file that altered them is damaged.
    pub fn read(
        &self,
        number: u64,
        id: PayloadId,
        length: usize,
    ) -> Result<SharedBytes, ReadError> {
        let number = i64::try_from(number).map_err(|_| ReadError::InvalidData)?;
        let id = id.to_be_bytes();
        let found: Result<(u32, Vec<u8>), _> = (self.conn)
            .prepare_cached("SELECT crc, bytes FROM payloads WHERE number = ?1 AND id = ?2")
            .and_then(|mut found| {
                found.query_row(params![number, id.as_slice()], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
            });
        let (check, bytes) = found.map_err(not_found)?;
        if bytes.len() != length || crc32c(&bytes) != check {
            return Err(ReadError::InvalidData);
        }
        SharedBytes::tail_of(bytes, 0, length).map_err(|_| ReadError::InvalidData)
    }
}

/// The error of a read of one row, which the file must have.
fn not_found(error: rusqlite::Error) -> ReadError {
    match error {
        rusqlite::Error::QueryReturnedNoRows => ReadError::InvalidData,
        error => Fault::from(error).read_error(),
    }
}

fn open_to_change(path: &Path, lease: &WriterLease) -> Result<Connection, OpenError> {
    if !lease.holds(path) {
        return Err(OpenError::WriterAlive);
    }
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    conn.busy_timeout(Duration::ZERO)?;
    Ok(conn)
}

/// Undoes, for good, the commit that an attempt may have left in the middle in
/// the file at `path`. The file may only be replaced then: its journal would be
/// read into the one that follows.
pub fn undo_left_changes(path: &Path, lease: &WriterLease) -> Result<(), OpenError> {
    if std::fs::symlink_metadata(lease.entry("-journal")?).is_ok() {
        // The first read of a file puts back what its journal holds.
        read_meta(&open_to_change(path, lease)?).map_err(fault_to_open)?;
    }
    sync_parent_dir(path)
}

/// Deletes the stale rows of `state`. The file may hold none for a key.
fn delete_stale(tx: &Connection, state: &impl ChangedRows) -> Written {
    let mut sessions = tx.prepare("DELETE FROM sessions WHERE id = ?1")?;
    let mut wills = tx.prepare("DELETE FROM wills WHERE id = ?1")?;
    let mut routes = tx.prepare("DELETE FROM routes WHERE topic = ?1")?;
    let mut operations = tx.prepare("DELETE FROM operations WHERE id = ?1")?;
    let mut fences = tx.prepare("DELETE FROM fences WHERE id = ?1")?;
    let mut publications = tx.prepare("DELETE FROM publications WHERE id = ?1")?;
    let mut payloads = tx.prepare("DELETE FROM payloads WHERE number = ?1")?;
    let mut retained = tx.prepare("DELETE FROM retained WHERE topic = ?1")?;
    let mut obligations =
        tx.prepare("DELETE FROM obligations WHERE publication = ?1 AND idx = ?2")?;
    let mut outbound = tx.prepare("DELETE FROM outbound WHERE publication = ?1 AND idx = ?2")?;
    let mut streams = tx.prepare(
        "DELETE FROM replay_streams WHERE session = ?1 AND cutoff_rev = ?2 AND change = ?3",
    )?;
    let mut kept = tx.prepare("DELETE FROM kept WHERE ended_rev = ?1")?;
    let mut inbound = tx.prepare("DELETE FROM inbound WHERE session = ?1 AND packet_id = ?2")?;
    state.stale(|row| {
        match row {
            StaleRow::Session(id) => sessions.execute([id.to_be_bytes().as_slice()]),
            StaleRow::Will(id) => wills.execute([id.to_be_bytes().as_slice()]),
            StaleRow::Routes(filter) => routes.execute([filter]),
            StaleRow::Operation(id) => operations.execute([id.to_be_bytes().as_slice()]),
            StaleRow::Fence(id) => fences.execute([id.to_be_bytes().as_slice()]),
            StaleRow::Publication(id) => publications.execute([id.to_be_bytes().as_slice()]),
            StaleRow::Payload(number) => payloads.execute([content_number(number)?]),
            StaleRow::Retained(topic) => retained.execute([topic]),
            StaleRow::Obligation(id) => {
                let publication = id.publication.to_be_bytes();
                obligations.execute(params![publication.as_slice(), i64::from(id.index)])
            }
            StaleRow::Claim(id) => {
                let publication = id.publication.to_be_bytes();
                outbound.execute(params![publication.as_slice(), i64::from(id.index)])
            }
            StaleRow::ReplayStream(session, cutoff, change) => {
                let (session, cutoff) = (session.to_be_bytes(), cutoff.to_be_bytes());
                let change = i64::from(change);
                streams.execute(params![session.as_slice(), cutoff.as_slice(), change])
            }
            StaleRow::Kept(end) => kept.execute([end.to_be_bytes().as_slice()]),
            StaleRow::Inbound(session, packet) => {
                let packet = i64::from(packet.get());
                inbound.execute(params![session.to_be_bytes().as_slice(), packet])
            }
        }?;
        Ok(())
    })
}
