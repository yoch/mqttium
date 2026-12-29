//! Atomic snapshot writer for the rows of a state (`StateRows`), in the
//! schema of the store that opens it.
//!
//! Writes a complete, self-contained SQLite database image into a sibling
//! temporary file in `journal_mode = DELETE`, syncs the file descriptor,
//! removes any stale WAL/SHM sidecars under the caller's exclusive
//! `WriterLease`, atomically renames over the target path, and syncs the
//! parent directory.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, Permissions, remove_file};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};

use mqttiumd_contract::command::EpochLedger;
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, Revision, RunEpoch,
    SessionId,
};
use mqttiumd_contract::receipts::ReceiptClosure;
use mqttiumd_contract::subscription_id::{SubscriptionId, SubscriptionIds};
use mqttiumd_contract::will::{WillIntent, WillState};
use mqttiumd_store_api::progress::{advance, watched};
use mqttiumd_store_api::{
    Accounts, DurableState, InboundRecord, KeptRecord, Limits, ObligationRecord, OperationRecord,
    OutboundRecord, PayloadRecord, PublicationRecord, ReadError, ReplayStreamRecord,
    RetainedRecord, RouteTarget, SessionClockAnchor, SessionRecord,
};

use crate::codec::{
    cause_code, exchange_blob, inbound_phase_code, obligation_phase_code, qos_code,
    session_state_code, u64_blob,
};
use crate::error::Fault;
use crate::lease::parent_dir;
use crate::meta::{Meta, create_meta};
use crate::receipts::insert_operation;
use crate::stored_state::{STATEMENT_STEPS, count_steps};
use crate::{OpenError, StoragePolicy, WriterLease, schema, security, sessions};

static SNAPSHOT_SEQ: AtomicU64 = AtomicU64::new(0);

/// The values of a state that are not rows.
#[derive(Clone, Copy, Debug)]
pub struct StateMeta {
    pub ledger: EpochLedger,
    pub collected_through: RunEpoch,
    pub revision: u64,
    pub limits: Limits,
    pub accounts: Accounts,
    pub next_session: SessionId,
    pub session_clock: Option<SessionClockAnchor>,
    pub route_revision: Revision,
}

/// A state as the image writer reads it: each table in the order of its key,
/// but the payloads, which come in any order, a row at a time. The writer
/// borrows a record during its call, so that a source that keeps its rows in
/// another form may build each in the same place. A table ends at the first
/// error of the writer.
pub trait StateRows {
    fn meta(&self) -> StateMeta;
    fn sessions(&self, write: impl FnMut(SessionId, &SessionRecord) -> Written) -> Written;
    fn wills(&self, write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written;
    /// The targets of a topic with their positions, in the order they
    /// subscribed.
    fn routes(&self, write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written;
    fn operations(&self, write: impl FnMut(OperationId, &OperationRecord) -> Written) -> Written;
    fn fences(&self, write: impl FnMut(OperationId) -> Written) -> Written;
    fn receipt_frontiers(&self, write: impl FnMut(&ReceiptClosure) -> Written) -> Written;
    /// With the number of its content, if it is still stored.
    fn publications(
        &self,
        write: impl FnMut(PublicationId, &PublicationRecord, Option<u64>) -> Written,
    ) -> Written;
    fn retained(&self, write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written;
    /// The values before them that a replay still owes, by the revision that
    /// ended each.
    fn kept(&self, write: impl FnMut(Revision, &KeptRecord) -> Written) -> Written;
    /// The contents, each with its number.
    fn payloads(&self, write: impl FnMut(u64, PayloadId, &PayloadRecord) -> Written) -> Written;
    /// The copies, each with its Subscription Identifiers if it has some.
    fn obligations(
        &self,
        write: impl FnMut(DeliveryId, &ObligationRecord, Option<&SubscriptionIds>) -> Written,
    ) -> Written;
    fn replay_streams(
        &self,
        write: impl FnMut(SessionId, Revision, u8, &ReplayStreamRecord) -> Written,
    ) -> Written;
    fn outbound(&self, write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written;
    fn inbound(
        &self,
        write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written;
}

/// What the image writer answers to a row.
pub type Written = Result<(), OpenError>;

impl StateRows for DurableState {
    fn meta(&self) -> StateMeta {
        StateMeta {
            ledger: self.ledger,
            collected_through: self.collected_through,
            revision: self.revision,
            limits: self.limits,
            accounts: self.accounts,
            next_session: self.next_session,
            session_clock: self.session_clock,
            route_revision: self.route_revision,
        }
    }

    fn sessions(&self, mut write: impl FnMut(SessionId, &SessionRecord) -> Written) -> Written {
        (self.sessions.iter()).try_for_each(|(id, row)| write(*id, row))
    }

    fn wills(&self, mut write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written {
        (self.wills.iter()).try_for_each(|(id, intent)| write(*id, intent))
    }

    fn routes(&self, mut write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written {
        (self.routes.iter()).try_for_each(|(topic, targets)| {
            (targets.iter().enumerate()).try_for_each(|(at, target)| write(topic, at, target))
        })
    }

    fn operations(
        &self,
        mut write: impl FnMut(OperationId, &OperationRecord) -> Written,
    ) -> Written {
        (self.operations.iter()).try_for_each(|(id, record)| write(*id, record))
    }

    fn fences(&self, write: impl FnMut(OperationId) -> Written) -> Written {
        self.fences.iter().copied().try_for_each(write)
    }

    fn receipt_frontiers(&self, write: impl FnMut(&ReceiptClosure) -> Written) -> Written {
        self.receipt_frontiers.values().try_for_each(write)
    }

    fn publications(
        &self,
        mut write: impl FnMut(PublicationId, &PublicationRecord, Option<u64>) -> Written,
    ) -> Written {
        // The number of a content is its place, from 1.
        let numbers: BTreeMap<_, _> = self.payloads.keys().zip(1..).collect();
        (self.publications.iter())
            .try_for_each(|(id, row)| write(*id, row, numbers.get(&row.payload).copied()))
    }

    fn retained(&self, mut write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written {
        (self.retained.iter()).try_for_each(|(topic, row)| write(topic, row))
    }

    fn kept(&self, mut write: impl FnMut(Revision, &KeptRecord) -> Written) -> Written {
        (self.kept.iter()).try_for_each(|(end, row)| write(*end, row))
    }

    fn payloads(
        &self,
        mut write: impl FnMut(u64, PayloadId, &PayloadRecord) -> Written,
    ) -> Written {
        (self.payloads.iter().zip(1..))
            .try_for_each(|((id, payload), number)| write(number, *id, payload))
    }

    fn obligations(
        &self,
        mut write: impl FnMut(DeliveryId, &ObligationRecord, Option<&SubscriptionIds>) -> Written,
    ) -> Written {
        (self.obligations.iter())
            .try_for_each(|(id, row)| write(*id, row, self.identifiers.get(id)))
    }

    fn replay_streams(
        &self,
        mut write: impl FnMut(SessionId, Revision, u8, &ReplayStreamRecord) -> Written,
    ) -> Written {
        (self.replay_streams.iter())
            .try_for_each(|((session, cutoff, change), row)| write(*session, *cutoff, *change, row))
    }

    fn outbound(&self, mut write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written {
        (self.outbound.iter()).try_for_each(|(id, row)| write(*id, row))
    }

    fn inbound(
        &self,
        mut write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written {
        (self.inbound.iter()).try_for_each(|((session, packet), row)| write(*session, *packet, row))
    }
}

fn sibling_temp_path(path: &Path) -> PathBuf {
    let seq = SNAPSHOT_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut name = path.as_os_str().to_os_string();
    name.push(format!(".snapshot.{}.{seq}.tmp", std::process::id()));
    PathBuf::from(name)
}

fn remove_if_exists(path: &Path) -> Result<(), OpenError> {
    match remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(OpenError::WriterLock(error)),
    }
}

fn create_temp_with_permissions(
    tmp: &Path,
    existing: Option<&Permissions>,
) -> Result<(), OpenError> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    // A new image is private to the broker's user, as the database a new
    // store creates; one that replaces a file keeps that file's mode.
    #[cfg(unix)]
    opts.mode(existing.map_or(0o600, Permissions::mode));
    let file = opts.open(tmp).map_err(OpenError::WriterLock)?;
    let perms = existing
        .cloned()
        .unwrap_or_else(|| Permissions::from_mode(0o600));
    file.set_permissions(perms).map_err(OpenError::WriterLock)?;
    Ok(())
}

/// Makes durable the directory entry of `path`: opens its parent directory
/// (the current one for a bare name) and syncs it. Used after a rename
/// that replaces a file of the store.
pub fn sync_parent_dir(path: &Path) -> Result<(), OpenError> {
    File::open(parent_dir(path))
        .and_then(|handle| handle.sync_all())
        .map_err(OpenError::WriterLock)
}

/// Atomically writes `state` as a complete SQLite database at `path`, a
/// secured one when `policy` is `Some`.
///
/// The caller must hold the exclusive `WriterLease` for `path`.
/// Preserves existing file permissions on `path` and verifies `fsync` of both
/// the snapshot image and its parent directory.
///
/// An error does not prove that `path` was left unchanged: the directory
/// sync that follows the rename can fail after the rename took effect.
pub fn save_state_atomic(
    path: &Path,
    state: &impl StateRows,
    policy: Option<&StoragePolicy>,
    lease: &WriterLease,
) -> Result<(), OpenError> {
    let tmp = prepare_image_at(sibling_temp_path(path), path, state, policy, lease)?.path;
    if let Err(error) = remove_state_sidecars(path, lease) {
        let _ = remove_file(&tmp);
        return Err(error);
    }
    if let Err(error) = std::fs::rename(&tmp, path) {
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(error));
    }
    sync_parent_dir(path)?;
    Ok(())
}

/// A database image written and synced under a temporary name, with the
/// descriptor it was synced through: the identity of that descriptor is
/// the file written, whatever the name holds later.
#[derive(Debug)]
pub struct PreparedImage {
    pub path: PathBuf,
    pub file: File,
}

/// Writes `state` as a complete database image into a new temporary file
/// (`snapshot.<pid>.<seq>.tmp`) in `dir`, a directory of the caller on the
/// file system of `path`, synced, with its descriptor kept open.
/// Nothing at `path` changes: the caller installs the image by renaming it
/// over `path` after [`remove_state_sidecars`], then syncs the directory,
/// or removes it. The caller must hold the exclusive `WriterLease` for
/// `path`; the image takes the permissions of the file it will replace.
pub fn prepare_state_image_in(
    dir: &Path,
    path: &Path,
    state: &impl StateRows,
    policy: Option<&StoragePolicy>,
    lease: &WriterLease,
) -> Result<PreparedImage, OpenError> {
    let seq = SNAPSHOT_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!("snapshot.{}.{seq}.tmp", std::process::id()));
    prepare_image_at(tmp, path, state, policy, lease)
}

fn prepare_image_at(
    tmp: PathBuf,
    path: &Path,
    state: &impl StateRows,
    policy: Option<&StoragePolicy>,
    lease: &WriterLease,
) -> Result<PreparedImage, OpenError> {
    if !lease.holds(path) {
        return Err(OpenError::WriterAlive);
    }
    let expected = security::version(policy);
    if let Some(policy) = policy {
        policy.validate()?;
    }
    let existing_perms = match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(OpenError::Corrupt);
            }
            Some(meta.permissions())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(naming(path, OpenError::WriterLock(error))),
    };
    create_temp_with_permissions(&tmp, existing_perms.as_ref())
        .map_err(|error| naming(&tmp, error))?;
    let write_result = write_snapshot_file(&tmp, state, policy, expected);
    if let Err(error) = write_result {
        let _ = remove_file(&tmp);
        return Err(naming(&tmp, error));
    }
    match File::open(&tmp).and_then(|file| file.sync_all().map(|()| file)) {
        Ok(file) => Ok(PreparedImage { path: tmp, file }),
        Err(error) => {
            let _ = remove_file(&tmp);
            Err(naming(&tmp, OpenError::WriterLock(error)))
        }
    }
}

/// An I/O failure of the operation on `path`, with that path in its
/// message: the operator sees which file failed (a full file system, a
/// read-only medium). Other errors are kept as they are.
fn naming(path: &Path, error: OpenError) -> OpenError {
    match error {
        OpenError::WriterLock(io) => {
            let message = format!("{}: {io}", path.display());
            OpenError::WriterLock(std::io::Error::new(io.kind(), message))
        }
        other => other,
    }
}

/// Removes any stale sidecars of `path`, its write-ahead log or its journal,
/// before an image replaces it, so that no reader or next opener reads them
/// into the image.
/// The caller presents the exclusive `WriterLease` of `path`: a lease of
/// another store (another file name, or the same name in another
/// directory, however `path` spells it) is refused before anything is
/// removed. The sidecars are unlinked in the directory the lease was taken
/// in, reached through the lease, not through `path`.
pub fn remove_state_sidecars(path: &Path, lease: &WriterLease) -> Result<(), OpenError> {
    if !lease.holds(path) {
        return Err(OpenError::WriterAlive);
    }
    ["-wal", "-shm", "-journal"]
        .into_iter()
        .try_for_each(|end| remove_if_exists(&lease.entry(end)?))
}

/// What an image written by an opening hands to the medium at once.
const IMAGE_PART: usize = 16 * 1024 * 1024;

/// The parts of an image: the opening that writes one syncs it each time the
/// rows brought this much of the clients' bytes, and each part is a step. The
/// sync of a whole image can last longer than a start waits without a step.
/// It still ends the image (`prepare_image_at`), with less left to write.
#[derive(Debug)]
pub(crate) struct ImageParts {
    /// The image, when the work of this thread is watched.
    image: Option<Part>,
    unsynced: usize,
}

/// What holds the pages written so far.
#[derive(Debug)]
enum Part {
    File(File),
    /// The write-ahead log of the file, which the first page makes. SQLite has
    /// no lock on it that the end of this descriptor would drop.
    Log(PathBuf),
}

impl ImageParts {
    pub(crate) fn of(tmp: &Path) -> Result<Self, OpenError> {
        let image = watched().then(|| File::open(tmp).map(Part::File));
        Ok(Self {
            image: image.transpose().map_err(OpenError::WriterLock)?,
            unsynced: 0,
        })
    }

    /// Those of what is written through the write-ahead log `log`.
    pub(crate) fn logged(log: PathBuf) -> Self {
        Self {
            image: watched().then_some(Part::Log(log)),
            unsynced: 0,
        }
    }

    /// A row that carries `bytes` was written in the transaction of `conn`.
    fn written(&mut self, conn: &Connection, bytes: usize) -> Result<(), OpenError> {
        let Some(image) = &self.image else {
            return Ok(());
        };
        self.unsynced += bytes;
        if self.unsynced < IMAGE_PART {
            return Ok(());
        }
        self.unsynced = 0;
        // The pages SQLite still keeps in its cache go to the file first.
        conn.cache_flush()?;
        // A failure is the image's: the sync that ends it may not report it
        // again.
        let opened;
        let image = match image {
            Part::File(image) => image,
            Part::Log(log) => {
                opened = File::open(log).map_err(OpenError::WriterLock)?;
                &opened
            }
        };
        image.sync_data().map_err(OpenError::WriterLock)?;
        #[cfg(test)]
        tests::part_synced(image);
        if advance() {
            Ok(())
        } else {
            Err(OpenError::Read(ReadError::Unavailable))
        }
    }
}

fn write_snapshot_file(
    tmp: &Path,
    state: &impl StateRows,
    policy: Option<&StoragePolicy>,
    expected_version: i64,
) -> Result<(), OpenError> {
    // Closed after the connection: closing any descriptor of a file drops the
    // locks SQLite holds on it.
    let mut parts = ImageParts::of(tmp)?;
    let mut conn = Connection::open_with_flags(
        tmp,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    count_steps(&mut conn, STATEMENT_STEPS)?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    // Standalone self-contained image (no -wal/-shm sidecars). Durability is
    // enforced explicitly via File::sync_all on the closed temp file before
    // atomic rename.
    let _: String = conn.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
    conn.execute_batch("PRAGMA synchronous = OFF;")?;

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(schema::TABLES)?;
    let values = state.meta();
    create_meta(&tx, &meta_of(&values)).map_err(fault_to_open)?;
    if let Some(policy) = policy {
        policy.install(&tx)?;
    }
    if let Some(anchor) = values.session_clock {
        sessions::write_clock(&tx, anchor)?;
    }
    insert_rows(&tx, state, &mut parts)?;
    tx.pragma_update(None, "user_version", expected_version)?;
    tx.commit()?;
    conn.close().map_err(|(_, error)| OpenError::Sql(error))?;
    Ok(())
}

pub(crate) fn meta_of(values: &StateMeta) -> Meta {
    Meta {
        ledger: values.ledger,
        collected_through: values.collected_through,
        revision: values.revision,
        limits: values.limits,
        accounts: values.accounts,
        next_session: values.next_session,
        route_revision: values.route_revision,
    }
}

/// Inserts the rows of `state`.
pub(crate) fn insert_rows(
    tx: &Connection,
    state: &impl StateRows,
    parts: &mut ImageParts,
) -> Written {
    {
        let mut stmt = tx.prepare(
            "INSERT INTO sessions (id, revision, state, expiry, opened_by, detached_by, deadline, client_id, owner)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        )?;
        state.sessions(|id, row| {
            let opened = row.opened_by.map(|op| op.to_be_bytes());
            let detached_op = row.detached.map(|d| d.operation.to_be_bytes());
            let deadline = row.detached.and_then(|d| d.deadline).map(u64_blob);
            stmt.execute(params![
                id.to_be_bytes().as_slice(),
                u64_blob(row.revision.get()).as_slice(),
                session_state_code(row.state),
                sessions::expiry_code(row.expiry),
                opened.as_ref().map(|b| b.as_slice()),
                detached_op.as_ref().map(|b| b.as_slice()),
                deadline.as_ref().map(|b| b.as_slice()),
                row.client_id.as_slice(),
                row.owner.as_deref(),
            ])?;
            let owner = row.owner.as_ref().map_or(0, |name| name.len());
            parts.written(tx, row.client_id.len() + owner)
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO wills (id, session, due, client_id, topic, payload, retain, qos, owner,
                 delay, expiry_interval, properties)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        )?;
        state.wills(|id, intent| {
            let due = match intent.state {
                WillState::Armed => None,
                WillState::Due(at) => Some(at.to_be_bytes()),
            };
            let asked = &intent.spec.properties;
            let properties = (asked.message.as_ref()).map(|message| {
                let mut bytes = Vec::with_capacity(message.canonical_len());
                // A Will with properties that have no such form is not stored.
                let _ = message.encode_canonical(&mut bytes);
                bytes
            });
            stmt.execute(params![
                id.to_be_bytes().as_slice(),
                intent.session.to_be_bytes().as_slice(),
                due.as_ref().map(<[u8; 8]>::as_slice),
                intent.client_id.as_slice(),
                intent.spec.topic.as_slice(),
                intent.spec.payload.as_slice(),
                i64::from(intent.spec.retain),
                i64::from(intent.spec.qos.to_wire()),
                intent
                    .owner
                    .as_ref()
                    .map(mqttiumd_contract::packet::SharedBytes::as_slice),
                i64::from(asked.delay),
                asked.expiry.map(i64::from),
                properties,
            ])?;
            let owner = intent.owner.as_ref().map_or(0, |name| name.len());
            let properties = properties.as_ref().map_or(0, Vec::len);
            let will = intent.spec.topic.len() + intent.spec.payload.len() + properties;
            parts.written(tx, intent.client_id.len() + owner + will)
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO routes (topic, position, session, qos, options, sub_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )?;
        state.routes(|topic, position, target| {
            stmt.execute(params![
                topic,
                u64_blob(position as u64).as_slice(),
                target.session.to_be_bytes().as_slice(),
                qos_code(target.qos),
                i64::from(target.options.bits()),
                target.identifier.map(SubscriptionId::get),
            ])?;
            parts.written(tx, topic.len())
        })?;
    }

    state.operations(|operation, record| {
        insert_operation(tx, operation, &record.recipe, record.decision).map_err(fault_to_open)?;
        parts.written(tx, record.recipe.len())
    })?;

    {
        let mut stmt = tx.prepare("INSERT INTO fences (id) VALUES (?1)")?;
        state.fences(|fence| {
            stmt.execute([fence.to_be_bytes().as_slice()])?;
            Ok(())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO receipt_origins (epoch, owner, consumed_through, publication_through, payload_through)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        state.receipt_frontiers(|closure| {
            stmt.execute(params![
                closure.origin.epoch.to_be_bytes().as_slice(),
                closure.origin.owner.to_be_bytes().as_slice(),
                u64_blob(closure.through.get()).as_slice(),
                u64_blob(closure.publication_through.get()).as_slice(),
                u64_blob(closure.payload_through.get()).as_slice(),
            ])?;
            Ok(())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO payloads (number, id, refs, crc, bytes) VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        state.payloads(|number, id, payload| {
            // Altered in memory: the log, which nobody lets go then, has them whole.
            if !payload.is_whole() {
                return Err(OpenError::Corrupt);
            }
            stmt.execute(params![
                content_number(number)?,
                id.to_be_bytes().as_slice(),
                u64_blob(payload.references).as_slice(),
                payload.check,
                payload.bytes.as_slice(),
            ])?;
            parts.written(tx, payload.bytes.len())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO publications
                 (id, operation, source, qos, retain, payload, retained_version,
                  expiry_from, expiry_interval, topic, properties, content)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        )?;
        state.publications(|id, pub_row, content| {
            let rv = pub_row.retained_version.map(|v| v.to_be_bytes());
            let exp_from = pub_row.expiry.map(|e| u64_blob(e.observed.logical));
            let exp_interval = pub_row.expiry.map(|e| i64::from(e.interval));
            let props_blob = if let Some(props) = &pub_row.properties {
                if props.is_empty() {
                    return Err(OpenError::Corrupt);
                }
                let mut encoded = Vec::new();
                props
                    .encode_canonical(&mut encoded)
                    .map_err(|_| OpenError::Corrupt)?;
                Some(encoded)
            } else {
                None
            };
            stmt.execute(params![
                id.to_be_bytes().as_slice(),
                pub_row.operation.to_be_bytes().as_slice(),
                pub_row.source.to_be_bytes().as_slice(),
                qos_code(pub_row.qos),
                i64::from(pub_row.retain),
                pub_row.payload.to_be_bytes().as_slice(),
                rv.as_ref().map(|b| b.as_slice()),
                exp_from.as_ref().map(|b| b.as_slice()),
                exp_interval,
                pub_row.topic.as_slice(),
                props_blob.as_deref(),
                content.map(content_number).transpose()?,
            ])?;
            let properties = props_blob.as_ref().map_or(0, Vec::len);
            parts.written(tx, pub_row.topic.len() + properties)
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO retained (topic, publication, stored_rev, producer_client_id, producer_owner)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        state.retained(|topic, row| {
            stmt.execute(params![
                topic,
                row.publication.to_be_bytes().as_slice(),
                row.stored_rev.to_be_bytes().as_slice(),
                row.producer_client_id.as_slice(),
                row.producer_owner.as_deref(),
            ])?;
            Ok(())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO kept (ended_rev, topic, publication, stored_rev, producer_client_id,
                 producer_owner)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )?;
        state.kept(|end, KeptRecord { topic, value }| {
            stmt.execute(params![
                end.to_be_bytes().as_slice(),
                topic.as_slice(),
                value.publication.to_be_bytes().as_slice(),
                value.stored_rev.to_be_bytes().as_slice(),
                value.producer_client_id.as_slice(),
                value.producer_owner.as_deref(),
            ])?;
            parts.written(tx, topic.len())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO obligations (publication, idx, target, target_revision, qos, cause, retain, phase, order_rev, sub_ids)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        )?;
        state.obligations(|delivery, row, ids| {
            stmt.execute(params![
                delivery.publication.to_be_bytes().as_slice(),
                i64::from(delivery.index),
                row.target.to_be_bytes().as_slice(),
                u64_blob(row.target_revision.get()).as_slice(),
                qos_code(row.qos),
                cause_code(row.cause),
                i64::from(row.retain),
                obligation_phase_code(row.phase),
                row.order_rev.to_be_bytes().as_slice(),
                ids.map(SubscriptionIds::as_block),
            ])?;
            Ok(())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO replay_streams (session, cutoff_rev, change, qos, options, sub_id,
                 filter, after_topic)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )?;
        state.replay_streams(|session, cutoff, change, row| {
            stmt.execute(params![
                session.to_be_bytes().as_slice(),
                cutoff.to_be_bytes().as_slice(),
                i64::from(change),
                qos_code(row.qos),
                i64::from(row.options.bits()),
                row.identifier.map(SubscriptionId::get),
                row.filter.as_slice(),
                row.after_topic.as_deref(),
            ])?;
            let after = row.after_topic.as_ref().map_or(0, Vec::len);
            parts.written(tx, row.filter.len() + after)
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO outbound (publication, idx, target, target_revision, packet_id, claim)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )?;
        state.outbound(|delivery, row| {
            stmt.execute(params![
                delivery.publication.to_be_bytes().as_slice(),
                i64::from(delivery.index),
                row.target.to_be_bytes().as_slice(),
                u64_blob(row.target_revision.get()).as_slice(),
                i64::from(row.packet_id.get()),
                row.claim.to_be_bytes().as_slice(),
            ])?;
            Ok(())
        })?;
    }

    {
        let mut stmt = tx.prepare(
            "INSERT INTO inbound (session, packet_id, exchange, publication, phase, digest)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )?;
        state.inbound(|session, packet_id, row| {
            stmt.execute(params![
                session.to_be_bytes().as_slice(),
                i64::from(packet_id.get()),
                exchange_blob(row.exchange).as_slice(),
                row.publication.to_be_bytes().as_slice(),
                inbound_phase_code(row.phase),
                row.digest.to_be_bytes().as_slice(),
            ])?;
            Ok(())
        })?;
    }
    Ok(())
}

/// A content as SQLite numbers its row.
pub(crate) fn content_number(number: u64) -> Result<i64, OpenError> {
    i64::try_from(number).map_err(|_| OpenError::Corrupt)
}

pub(crate) fn fault_to_open(fault: Fault) -> OpenError {
    match fault {
        Fault::Sql(error) => OpenError::Sql(error),
        Fault::Corrupt => OpenError::Corrupt,
        Fault::Read(error) => OpenError::Read(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acquire_writer_lock;

    fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    }
    use mqttiumd_contract::capacity::ExchangeSlots;
    use mqttiumd_contract::ids::{
        LogicalOwnerId, OperationId, OperationSeq, PayloadId, PayloadSeq, RunEpoch, SessionId,
        StoreIncarnation,
    };
    use mqttiumd_contract::packet::{Qos, SharedBytes};
    use mqttiumd_contract::will::{MAX_WILL_PAYLOAD_BYTES, WillIntent, WillSpec};
    use mqttiumd_lab::store::durable::MemoryStore;
    use mqttiumd_store_api::progress::Progress;
    use mqttiumd_store_api::{Budget, DurableStore, Limits, PayloadRecord, ReceiptLimit, Shares};
    use std::cell::RefCell;
    use std::io::{Read, Seek};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// The byte the payloads of an image synced in parts are made of.
    const FILL: u8 = 0xa5;

    thread_local! {
        /// How many times the file held [`FILL`] at each part synced.
        static PARTS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn part_synced(image: &File) {
        let mut image = image;
        let mut held = Vec::new();
        image.rewind().expect("the image is read from its start");
        image.read_to_end(&mut held).expect("the image is read");
        let filled = held.iter().filter(|byte| **byte == FILL).count();
        PARTS.with_borrow_mut(|parts| parts.push(filled));
    }

    /// An image written by an opening is synced each time it holds sixteen
    /// more mebibytes, with nothing of them left in the cache of SQLite, and
    /// each time counts a step. One written while the store serves is synced
    /// at its end only.
    #[test]
    fn an_opening_syncs_its_image_in_parts() {
        const PAYLOAD: usize = 1024 * 1024;
        let dir = temp_dir("parts");
        let db = dir.join("state.sqlite");
        let incarnation = StoreIncarnation::new(3);
        let store = MemoryStore::create(incarnation, test_limits());
        let mut state = store.snapshot().unwrap();
        let lease = acquire_writer_lock(&db).unwrap();
        let owner = LogicalOwnerId::new(0);
        let mut wills = state.clone();
        for sequence in 1..=40 {
            let sequence = PayloadSeq::new(sequence);
            let bytes = SharedBytes::copy_from(&[FILL; PAYLOAD], PAYLOAD).unwrap();
            let row = PayloadRecord::new(bytes, 1);
            let id = PayloadId::new(incarnation, RunEpoch::new(1), owner, sequence);
            state.payloads.insert(id, row);
        }
        let write = || save_state_atomic(&db, &state, None, &lease).unwrap();
        write();
        assert!(PARTS.take().is_empty(), "no opening, one sync");
        let opening = Progress::default();
        opening.watch(write);
        let parts = PARTS.take();
        assert_eq!(parts.len(), 2);
        for (part, held) in (1..).zip(&parts) {
            assert!(*held >= part * 16 * PAYLOAD, "part {part}: {held} bytes");
        }
        assert!(opening.steps() >= 2);

        // The Wills count as the payloads do: 260 of them, 16.25 MiB.
        let bytes = |bytes: &[u8]| SharedBytes::copy_from(bytes, bytes.len()).unwrap();
        for sequence in 1..=260 {
            let sequence = OperationSeq::new(sequence);
            let id = OperationId::new(incarnation, RunEpoch::new(1), owner, sequence);
            let intent = WillIntent {
                id,
                session: SessionId::new(1),
                client_id: bytes(b"client"),
                owner: None,
                spec: WillSpec {
                    retain: false,
                    qos: Qos::AtLeastOnce,
                    topic: bytes(b"will"),
                    payload: bytes(&[FILL; MAX_WILL_PAYLOAD_BYTES]),
                    properties: Default::default(),
                },
                state: WillState::Armed,
            };
            wills.wills.insert(id, intent);
        }
        opening.watch(|| save_state_atomic(&db, &wills, None, &lease).unwrap());
        let parts = PARTS.take();
        assert_eq!(parts.len(), 1);
        assert!(parts[0] >= 16 * PAYLOAD, "the Wills: {} bytes", parts[0]);
        drop(lease);
        let _ = std::fs::remove_dir_all(&dir);
    }

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn test_limits() -> Limits {
        Limits {
            budget: Budget::of(1024 * 1024),
            references: Shares::of(256),
            exchange_slots: ExchangeSlots::new(64),
            receipt_slots: ReceiptLimit::of(256),
            max_targets_per_admission: 16,
            max_topic_bytes: 128,
            max_payload_bytes: 32_768,
            max_sessions: 32,
            max_subscriptions: 16_384,
            max_subscriptions_per_session: 16_384,
            max_route_targets: 16,
            max_retained_topics: 4_096,
            max_wills: 1_024,
        }
    }

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-snap-unit-{name}-{}-{}",
            std::process::id(),
            TEST_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    #[test]
    fn save_state_atomic_preserves_existing_permissions_and_rejects_symlinks() {
        let dir = temp_dir("perms");
        let db = dir.join("state.sqlite");
        let store = MemoryStore::create(StoreIncarnation::new(1), test_limits());
        let state = store.snapshot().unwrap();
        let lease = acquire_writer_lock(&db).unwrap();
        save_state_atomic(&db, &state, None, &lease).unwrap();

        for mode in [0o600u32, 0o640u32] {
            std::fs::set_permissions(&db, Permissions::from_mode(mode)).unwrap();
            save_state_atomic(&db, &state, None, &lease).unwrap();
            let got = std::fs::metadata(&db).unwrap().permissions().mode() & 0o777;
            assert_eq!(got, mode, "mode {mode:o} must be preserved across snapshot");
        }

        // Symlink target must be refused without modifying its target.
        let link = dir.join("link.sqlite");
        std::os::unix::fs::symlink(&db, &link).unwrap();
        let link_lease = acquire_writer_lock(&link).unwrap();
        assert!(matches!(
            save_state_atomic(&link, &state, None, &link_lease),
            Err(OpenError::Corrupt)
        ));
        drop(link_lease);
        drop(lease);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn removing_the_sidecars_requires_the_lease_of_the_store() {
        let dir = temp_dir("sidecars-lease");
        let db = dir.join("state.sqlite");
        let other = dir.join("other.sqlite");
        let other_lease = acquire_writer_lock(&other).unwrap();
        let wal = sidecar_path(&db, "-wal");
        let shm = sidecar_path(&db, "-shm");
        let journal = sidecar_path(&db, "-journal");
        let sidecars = [&wal, &shm, &journal];
        for sidecar in sidecars {
            std::fs::write(sidecar, b"live").unwrap();
        }
        assert!(matches!(
            remove_state_sidecars(&db, &other_lease),
            Err(OpenError::WriterAlive)
        ));
        assert!(sidecars.iter().all(|sidecar| sidecar.exists()));
        let lease = acquire_writer_lock(&db).unwrap();
        remove_state_sidecars(&db, &lease).unwrap();
        assert!(!sidecars.iter().any(|sidecar| sidecar.exists()));
        drop(lease);
        drop(other_lease);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn save_state_atomic_fails_cleanly_on_unwritable_dir_and_verifies_parent_fsync() {
        let dir = temp_dir("fsync");
        let db = dir.join("state.sqlite");
        let store = MemoryStore::create(StoreIncarnation::new(2), test_limits());
        let state = store.snapshot().unwrap();
        let lease = acquire_writer_lock(&db).unwrap();
        save_state_atomic(&db, &state, None, &lease).unwrap();
        let before = std::fs::read(&db).unwrap();

        // Non-existent parent dir fails parent fsync verification explicitly.
        assert!(sync_parent_dir(&dir.join("missing/file.sqlite")).is_err());

        // Read-only parent directory refuses temp snapshot creation while preserving prior DB.
        // Skip only if the effective user ignores 0o555 directory permissions (e.g. root).
        std::fs::set_permissions(&dir, Permissions::from_mode(0o555)).unwrap();
        let probe = dir.join("perm-probe");
        let dir_is_enforced = File::create(&probe).is_err();
        let _ = remove_file(&probe);
        if dir_is_enforced {
            let err = save_state_atomic(&db, &state, None, &lease);
            std::fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
            assert!(err.is_err(), "read-only parent dir must fail snapshot");
            assert_eq!(std::fs::read(&db).unwrap(), before);
        } else {
            std::fs::set_permissions(&dir, Permissions::from_mode(0o755)).unwrap();
        }

        drop(lease);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
