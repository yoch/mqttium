//! The writer of the changes of a state into the file that holds an earlier
//! one: in one transaction, so that the file holds one state or the other
//! whatever stops the writer.

use std::path::Path;

use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};

use mqttiumd_contract::ids::{DeliveryId, InboundPacketId, OperationId, PublicationId, SessionId};

use crate::snapshot::{
    ImageParts, content_number, fault_to_open, insert_rows, meta_of, sync_parent_dir,
};
use crate::{
    OpenError, STATEMENT_STEPS, StateRows, StoragePolicy, WriterLease, Written, contents,
    count_steps, read_meta, security, sessions, write_meta, write_run,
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
    /// A delivery, and its claim.
    Delivery(DeliveryId),
    ReplayStream(SessionId, &'a [u8]),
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

/// The file of a state, open to take its changes in one commit. SQLite keeps
/// the pages it replaces in a journal beside the file until then: whoever opens
/// the file after a stop in between puts them back.
#[derive(Debug)]
pub struct StateFile {
    conn: Connection,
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
    ) -> Result<Self, OpenError> {
        let parts = ImageParts::of(path)?;
        let mut conn = open_to_change(path, lease)?;
        count_steps(&mut conn, STATEMENT_STEPS)?;
        let journal_mode: String =
            conn.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
        if !journal_mode.eq_ignore_ascii_case("delete") {
            return Err(OpenError::Setting {
                name: "journal_mode",
                read_back: journal_mode,
            });
        }
        conn.execute_batch("PRAGMA synchronous = FULL")?;
        let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        if synchronous != 2 {
            return Err(OpenError::Setting {
                name: "synchronous",
                read_back: synchronous.to_string(),
            });
        }
        let version = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version != security::version(policy) {
            return Err(OpenError::SchemaVersion(version));
        }
        Ok(Self { conn, parts })
    }

    /// The revision of the state in the file.
    pub fn revision(&self) -> Result<u64, OpenError> {
        (read_meta(&self.conn).map_err(fault_to_open)).map(|meta| meta.revision)
    }

    /// Writes what changed since the state that the file holds. It fails at
    /// once where another program reads the file, and none can until the end.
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

    /// Commits them. They survive a power cut once the directory is synced: the
    /// commit is the end of the journal. An error does not tell whether it took
    /// effect: `StateFile::revision` does, once the file is opened again.
    pub fn commit(self) -> Result<(), OpenError> {
        Ok(self.0.commit()?)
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
    conn.busy_timeout(std::time::Duration::ZERO)?;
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
    let mut streams =
        tx.prepare("DELETE FROM replay_streams WHERE session = ?1 AND filter = ?2")?;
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
            StaleRow::Delivery(id) => {
                let publication = id.publication.to_be_bytes();
                let key = params![publication.as_slice(), i64::from(id.index)];
                outbound.execute(key)?;
                obligations.execute(key)
            }
            StaleRow::ReplayStream(session, filter) => {
                streams.execute(params![session.to_be_bytes().as_slice(), filter])
            }
            StaleRow::Inbound(session, packet) => {
                let packet = i64::from(packet.get());
                inbound.execute(params![session.to_be_bytes().as_slice(), packet])
            }
        }?;
        Ok(())
    })
}
