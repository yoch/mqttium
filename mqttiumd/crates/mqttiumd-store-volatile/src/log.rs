//! Log-first durable store (`LogStore`): CRC-32C-framed append-only decision
//! journal (`.mlog`) paired with an indexed in-memory [`VolatileStore`] and
//! atomic SQLite checkpoints.
//!
//! # Architecture
//! Every durable mutation in `mqttiumd` is already a deterministic, canonical
//! command (`Command`, `OpenEpoch`, `ResolveAndFence`, receipt collection,
//! session clock checkpoint, message expiry sweep, or `AdminCommand`).
//! Instead of translating each command into multiple SQL statements across
//! 12 B-tree tables and 4 KiB WAL pages, `LogStore`:
//! 1. Encodes one compact CRC-32C-framed group record (each recipe as
//!    its canonical bytes, `FrozenRecipe::encode_canonical_into`).
//! 2. Appends to `<path>.mlog` and calls `File::sync_data()` (`fdatasync`)
//!    **before** mutating in-memory state (`DUR-001`, `DUR-002`).
//! 3. Applies the deterministic transitions to `VolatileStore` in O(log N) RAM
//!    only after `sync_data()` succeeds. On any write/sync failure (or
//!    `Durability::Failing`), `.mlog` is truncated back to its prior offset
//!    and RAM remains untouched.
//! 4. Periodically compacts `.mlog` into an atomic SQLite checkpoint at
//!    `<path>`, rotating `<path>.mlog` with `base_revision = R`
//!    and `fsync`ing the parent directory.
//!
//! Recovery loads the SQLite checkpoint `<path>` (preserving all schema and
//! `StoragePolicy` validation) and replays every valid CRC-verified `.mlog`
//! frame in commit order. A truncated or torn tail frame at EOF (power loss
//! prior to `fdatasync`) is cleanly truncated; any mid-file corruption,
//! header mismatch, or invalid record fails closed with `OpenError::Corrupt`.

use std::fs::{File, OpenOptions, Permissions, remove_file};
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use mqttiumd_contract::command::{
    Command, EpochLedger, FrozenRecipe, LAST_KIND, LedgerOpening, OpenEpoch, OpeningAttempt, Recipe,
};
use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OperationSeq, PayloadSeq, PublicationId,
    PublicationSeq, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{OpeningOutcome, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::replay_page::InlineBounds;
use mqttiumd_contract::retained::MAX_REPLAYS;
use mqttiumd_contract::will::WillIntent;
pub use mqttiumd_store_api::log_frame::WAL_VERSION;
use mqttiumd_store_api::log_frame::{
    BEFORE_MAGIC, FOOTER_KEY_LEN, FOOTER_TAG_LEN, FRAME_FOOTER_MAGIC, FRAME_HEADER_LEN,
    FRAME_OVERHEAD, FrameStep, FrameStepError, HeaderError, MAX_FRAME_BYTES, SECTOR_BYTES,
    WAL_FLAG_KEYED_FOOTERS, WAL_FLAG_SEALED, WAL_HEADER_LEN, cut_write_span,
    decode_wal_header_with, encode_wal_header_with, finish_frame_with, read_frame_step,
    stamp_frame_tag, window_has_conflicting_footer,
};
#[cfg(test)]
use mqttiumd_store_api::log_frame::{FRAME_FOOTER_LEN, tags_equal};
use mqttiumd_store_api::progress::Progress;
use mqttiumd_store_api::{
    AdminCommand, AdminDone, AdminRefused, Applied, Durability, DurableState, DurableStore,
    ExpiryCursor, Limits, MESSAGE_EXPIRY_SWEEP_PUBLICATIONS, MessageExpirySweep, ReadBudget,
    ReadError, RecoveryCursor, RecoveryPage, RecoveryRefused, Resolved, RunLimits,
    STORED_PAYLOAD_BYTES, STORED_TARGETS, STORED_TOPIC_BYTES, SessionClockAnchor,
    SessionClockReading, UnknownCause, WillPage, WorkPage,
};
use mqttiumd_store_sqlite::{
    ChangedRows, Journal, OpenError, PreparedImage, StateFile, StateRows, StoragePolicy,
    StoredContents, StoredState, WriterLease, acquire_writer_lock, copy_state, inspect,
    prepare_state_image_in, remove_state_sidecars, sync_parent_dir, undo_left_changes,
};

use sha2::{Digest, Sha256};

use crate::content::Contents;
use crate::image::StateView;
use crate::replay::{Framed, Page, Replay};
use crate::{GroupRefused, Owners, Ruling, VolatileStore};

mod handover;

/// Exact I/O boundaries of one prepared journal frame in instrumented builds.
#[cfg(feature = "log-write-points")]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LogWritePoint {
    /// Before writing any byte of this frame.
    BeforeAppend,
    /// The complete frame is in the kernel page cache; sync_data has not run.
    BeforeSync,
    /// sync_data returned successfully, before publishing the frame in memory.
    AfterSync,
}

/// Points of the open and of the checkpoint, in instrumented builds: a hook
/// installed with [`LogStore::set_store_hook`] or
/// [`LogStore::open_or_create_with_store_hook`] is called at each, and an
/// error it returns stands for the failure the variant names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorePoint {
    /// The open found no checkpoint and is about to create the store,
    /// before it looks at the other names and takes the lease. An error is ignored: the point exists for
    /// another process acting meanwhile.
    Creating,
    /// When a rotation starts, before the identity of the log file is
    /// read. An error: that read fails, and the store repairs the log.
    Identifying,
    /// Before the header of `.mlog` is sealed. An error: the seal fails.
    Sealing,
    /// The header of `.mlog.next` is synced under its temporary name. An
    /// error: the rename fails and does not take effect.
    NextWritten,
    /// `.mlog.next` was renamed into place. An error: the rename is reported
    /// failed although it took effect.
    NextRenamed,
    /// Before the directory sync that makes `.mlog.next` durable. An error:
    /// that sync fails.
    NextDirSync,
    /// The worker of the checkpoint image was started, on the writer. An
    /// error is ignored: the point exists for a crash with a worker running.
    WorkerStarted,
    /// Before the changes since the last checkpoint are written into
    /// `<path>`, on the writer or in a recovery. An error, here as at the three
    /// points that follow: an image of the whole state replaces that file.
    ChangesDue,
    /// `<path>` is open to take the changes, on the worker or in a recovery
    /// as the two points that follow.
    ChangesOpened,
    /// The changes are in `<path>` and what they replace in its journal: an
    /// opening undoes them.
    ChangesWritten,
    /// They are committed, before the directory sync that makes the end of the
    /// journal durable.
    ChangesCommitted,
    /// The checkpoint image is synced under its temporary name. An error:
    /// its rename fails and does not take effect.
    ImageWritten,
    /// Before the identity of a synced image (its descriptor's device and
    /// inode) is read, at an installation or a save of the whole state. An
    /// error: that read fails.
    ImageIdentifying,
    /// The checkpoint image is under its temporary name, just before it is
    /// renamed over `<path>`. An error is ignored: the point exists for a
    /// change of the directory meanwhile.
    CheckpointRenaming,
    /// The checkpoint image was renamed over `<path>`. An error: the rename
    /// is reported failed although it took effect.
    CheckpointRenamed,
    /// Before the directory sync of the checkpoint. An error: it fails.
    CheckpointDirSync,
    /// Before `.mlog.next` is renamed over `.mlog`. An error: the rename
    /// fails and does not take effect.
    Promoting,
    /// `.mlog.next` was renamed over `.mlog`. An error: the rename is
    /// reported failed although it took effect.
    PromotedRenamed,
    /// Before the directory sync of the promotion. An error: it fails.
    PromotedDirSync,
    /// An open replayed the log it keeps (or the segment a rotation left),
    /// before it syncs that log and before any recovered outcome is
    /// exposed. An error: that sync fails.
    LogSync,
    /// An open found the temporary directory of the store, before the
    /// directory syncs that make it and its record durable. An error: that
    /// sync fails.
    TempDirSync,
    /// The ownership record is written in the temporary directory being
    /// built under its fresh name, before its sync. An error: the write
    /// fails.
    OwnerWritten,
    /// The built directory was renamed into place, before the parent
    /// directory's sync. An error: that sync fails.
    OwnerRenamed,
    /// Before a directory sync the store owes before it writes a frame or
    /// takes a step that relies on an earlier rename (after a failed one),
    /// before an open replaces a log a checkpoint made stale, or before an
    /// open exposes the frames it replayed from the log it keeps. An
    /// error: that sync fails.
    DirectorySync,
    /// Recovery, before it saves the checkpoint at the base of `.mlog.next`.
    RecoveryCheckpointing,
    /// The sync of the write-ahead log that a killed process left beside the
    /// file: the commit read there may not be durable yet.
    CommitSettling,
    /// Recovery, the image of its checkpoint at `R1` synced under its
    /// temporary name. An error: its rename fails and does not take effect.
    RecoveryImageWritten,
    /// Recovery, that image renamed over `<path>`, before the directory
    /// sync. An error: that sync fails.
    RecoveryCheckpointRenamed,
    /// Recovery with the checkpoint at `R1` found, before the directory
    /// sync that makes it durable. An error: that sync fails.
    RecoveryDirSync,
    /// Recovery, before it renames `.mlog.next` over `.mlog`.
    RecoveryPromoting,
    /// Recovery, after that rename and before its directory sync. An
    /// error: that sync fails.
    RecoveryPromoted,
    /// A fresh log (at creation, replacing a stale or missing log, or in a
    /// repair) was renamed to `.mlog`, before its directory sync. An error
    /// is ignored: the point exists for a change of the directory
    /// meanwhile.
    FreshLogRenamed,
    /// An open that writes a whole state, that of a new store or the one under
    /// other limits, has its image synced under a temporary name. An error:
    /// the open stops.
    StateWritten,
    /// That image was renamed over `<path>`, before the directory sync and the
    /// log that starts there. An error: the open stops.
    StateRenamed,
    /// The bytes of a frame are written and synced. An error: the sync is
    /// reported failed, and the bytes stay in the file.
    FrameSynced,
    /// Before the file is cut back to the end of the log after a frame that
    /// failed or wrote nothing. An error: the cut fails and is not done.
    FrameCut,
}

/// Called by the checkpoint worker, on its thread, before it writes the
/// image, in instrumented builds: a test blocks it to hold the checkpoint
/// I/O while the writer keeps committing.
#[cfg(feature = "log-write-points")]
pub type ImageGate = Arc<dyn Fn() + Send + Sync>;

/// Called by the checkpoint worker, on its thread, at the points of the
/// changes, in instrumented builds.
#[cfg(feature = "log-write-points")]
pub type ChangesGate = Arc<dyn Fn(StorePoint) -> std::io::Result<()> + Send + Sync>;

/// The hook of the store points, in instrumented builds.
#[cfg(feature = "log-write-points")]
pub type StoreHook = Box<dyn FnMut(StorePoint) -> std::io::Result<()> + Send>;

/// Where the store points are reported: nowhere in a product build.
#[derive(Default)]
struct Points {
    #[cfg(feature = "log-write-points")]
    hook: Option<StoreHook>,
}

impl Points {
    #[inline]
    fn pass(&mut self, point: StorePoint) -> std::io::Result<()> {
        #[cfg(feature = "log-write-points")]
        if let Some(hook) = self.hook.as_mut() {
            return hook(point);
        }
        let _ = point;
        Ok(())
    }

    /// Performs `sync`, the sync `point` stands for: the point and its sync
    /// are one operation, and a hook's error at `point` takes the place of
    /// the sync's result.
    #[inline]
    fn sync(
        &mut self,
        point: StorePoint,
        sync: impl FnOnce() -> Result<(), OpenError>,
    ) -> Result<(), OpenError> {
        self.pass(point).map_err(OpenError::WriterLock)?;
        sync()
    }
}

/// A failed checkpoint is attempted again once the log grew by the
/// checkpoint threshold, or after this long, whichever comes first.
const CHECKPOINT_RETRY_AFTER: Duration = Duration::from_secs(1);

/// How long a frame at the cap of `.mlog.next` may wait for the worker of
/// the image to end before it is refused. Zero: a hung or slow image
/// write never holds the writer, whose every request would wait with it;
/// a refusal there leaves operations undecided, resolved later (record
/// 0075). The mechanism holds for a positive value.
pub const CAP_WORKER_WAIT: Duration = Duration::ZERO;

/// What the checkpoints of a log store cost its writer, since it was
/// opened. Durations are in microseconds, on the writer thread.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointStats {
    /// Rotations started: the seal, `.mlog.next` created and synced.
    pub rotations: u64,
    pub rotation_us_total: u64,
    pub rotation_us_max: u64,
    /// Steps of a rotation taken after a write without waiting: a finished
    /// image installed, `.mlog.next` promoted.
    pub harvests: u64,
    pub harvest_us_total: u64,
    pub harvest_us_max: u64,
    /// Checkpoints that wrote into the file what changed since the one before.
    pub changes: u64,
    /// Attempts of a checkpoint that failed (image, installation, worker).
    pub failures: u64,
    /// Frames that reached the cap and took the remaining steps of the
    /// rotation there (a finished image installed, `.mlog.next` promoted,
    /// or a failed attempt started again); never a wait for the worker.
    pub cap_waits: u64,
    pub cap_wait_us_total: u64,
    pub cap_wait_us_max: u64,
    /// Frames refused at the cap, for any reason.
    pub cap_refusals: u64,
    /// Of those, frames refused at once because the worker was still
    /// writing the image (`LogStore::take_checkpoint_stall_notice`).
    pub cap_stalls: u64,
}

fn elapsed_us(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn record(count: &mut u64, total: &mut u64, max: &mut u64, us: u64) {
    *count += 1;
    *total = total.saturating_add(us);
    *max = (*max).max(us);
}

/// Maximum commands committed in one `LogStore::apply_group` frame.
pub const LOG_MAX_GROUP: usize = 256;

/// Default `.mlog` size threshold before automatic SQLite checkpoint compaction.
pub const DEFAULT_CHECKPOINT_BYTES: u64 = 128 * 1024 * 1024;

const MIN_PREALLOC_CHUNK: u64 = 256 * 1024;
const MAX_PREALLOC_CHUNK: u64 = 4 * 1024 * 1024;
const ENCODE_BUF_SHRINK_THRESHOLD: usize = 256 * 1024;

const TAG_COMMAND: u8 = 1;
const TAG_OPEN_EPOCH: u8 = 2;
const TAG_RESOLVE_AND_FENCE: u8 = 3;
const TAG_COLLECT_RECEIPTS: u8 = 4;
const TAG_COLLECT_CLOSED_RECEIPTS: u8 = 5;
const TAG_CHECKPOINT_CLOCK: u8 = 6;
const TAG_EXPIRE_MESSAGES: u8 = 7;
const TAG_ADMIN: u8 = 8;
/// The deliveries one page of a policy purge ended; replayed exactly.
const TAG_END_DELIVERIES: u8 = 9;
/// A SUBSCRIBE or a page of a replay from which the access policy kept a
/// message: its command, then the publications served, in order.
const TAG_SERVED_REPLAY: u8 = 10;
/// A SUBSCRIBE whose retained messages come in pages: its command. Under any
/// other tag they were served with it, whatever the settings of the run that
/// reads the log would do.
const TAG_REPLAY_IN_PAGES: u8 = 11;

const ADMIN_CREATE_SESSION: u8 = 1;
const ADMIN_ADD_ROUTE: u8 = 2;
const ADMIN_DELETE_SESSION: u8 = 3;
const ADMIN_COLLECT_CLOSED_EPOCHS: u8 = 4;

static ROTATE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Moves the counter of the temporary names of this process to `seq` at
/// least, in instrumented builds: a test reproduces the names a restarted
/// process with the same process id would give.
#[cfg(feature = "log-write-points")]
pub fn advance_temporary_names_to(seq: u64) {
    ROTATE_SEQ.fetch_max(seq, Ordering::Relaxed);
}

/// Pure-Rust Slice-by-8 Castagnoli CRC-32C (`0x82F63B78` reflected polynomial).
const CRC32C_TABLES: [[u32; 256]; 8] = {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1usize;
    while t < 8 {
        let mut i = 0usize;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = tables[0][(prev & 0xff) as usize] ^ (prev >> 8);
            i += 1;
        }
        t += 1;
    }
    tables
};

#[must_use]
pub(crate) fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
        let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = CRC32C_TABLES[7][(lo & 0xff) as usize]
            ^ CRC32C_TABLES[6][((lo >> 8) & 0xff) as usize]
            ^ CRC32C_TABLES[5][((lo >> 16) & 0xff) as usize]
            ^ CRC32C_TABLES[4][(lo >> 24) as usize]
            ^ CRC32C_TABLES[3][(hi & 0xff) as usize]
            ^ CRC32C_TABLES[2][((hi >> 8) & 0xff) as usize]
            ^ CRC32C_TABLES[1][((hi >> 16) & 0xff) as usize]
            ^ CRC32C_TABLES[0][(hi >> 24) as usize];
    }
    for &b in chunks.remainder() {
        crc = CRC32C_TABLES[0][((crc ^ u32::from(b)) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".mlog");
    PathBuf::from(name)
}

fn next_path_for(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".mlog.next");
    PathBuf::from(name)
}

/// The identity of a file, its device and inode: two names refer to the
/// same file exactly when their identities are equal.
type FileId = (u64, u64);

#[cfg(unix)]
fn file_id(meta: &std::fs::Metadata) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

/// Without an identity no reconciliation can prove anything: an ambiguous
/// rename is then an unexplained state, and every rotation finds the
/// identity of the log unproven and takes the repair (the whole state
/// checkpointed inline on the writer, the pause the rotation removes on
/// Unix); promotion is never reached.
#[cfg(not(unix))]
fn file_id(_meta: &std::fs::Metadata) -> Option<FileId> {
    None
}

/// The identity of the file of a descriptor. `Ok(None)` only on a platform
/// without identities; a failed read is an error, never taken for that.
fn descriptor_id(file: &File) -> std::io::Result<Option<FileId>> {
    file.metadata().map(|meta| file_id(&meta))
}

fn segment_replaced() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("log_segment_replaced"))
}

/// What a name of the store refers to, read without following a link.
enum Named {
    Missing,
    File(Option<FileId>),
    Other,
}

fn named(path: &Path) -> std::io::Result<Named> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(Named::File(file_id(&meta))),
        Ok(_) => Ok(Named::Other),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Named::Missing),
        Err(error) => Err(error),
    }
}

/// Whether `path` names the file whose identity is `id`, known.
fn names(path: &Path, id: Option<FileId>) -> bool {
    id.is_some() && matches!(named(path), Ok(Named::File(found)) if found == id)
}

/// Whether `path` is known to name nothing.
fn names_nothing(path: &Path) -> bool {
    matches!(named(path), Ok(Named::Missing))
}

/// Whether `path` names the file whose identity is `id`, or no identity is
/// available to check (no device and inode on this platform: `id` is
/// `None` only there, see `descriptor_id`).
fn still_names(path: &Path, id: Option<FileId>) -> bool {
    id.is_none() || names(path, id)
}

/// The identity of a prepared image: that of the descriptor it was written
/// and synced through, whatever its name holds since. A failed read is an
/// error: the checks around the rename cannot be made, so the image is not
/// installed.
fn image_id(points: &mut Points, image: &PreparedImage) -> std::io::Result<Option<FileId>> {
    points
        .pass(StorePoint::ImageIdentifying)
        .and_then(|()| descriptor_id(&image.file))
}

fn image_replaced() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("checkpoint_image_replaced"))
}

/// Renames the prepared image over `path`, and only that image: its
/// temporary name must name the file of its descriptor just before the
/// rename, and `path` that file just after. Linux renames names, not
/// descriptors: `linkat` from the descriptor (through `/proc/self/fd`) cannot
/// replace an existing name, so it cannot install a checkpoint atomically.
/// The check around the rename meets a change only from the effective user
/// itself, since no one else may change a name in the private temporary
/// directory (`own_temp_dir`). Either check failing, or the identity of the
/// image unreadable, is an error; the image is removed only when it was not
/// renamed.
/// Gives the identity of the image.
fn rename_pinned(
    points: &mut Points,
    image: &PreparedImage,
    path: &Path,
) -> Result<Option<FileId>, OpenError> {
    let id = match image_id(points, image) {
        Ok(id) => id,
        Err(error) => {
            let _ = remove_file(&image.path);
            return Err(OpenError::WriterLock(error));
        }
    };
    if !still_names(&image.path, id) {
        return Err(image_replaced());
    }
    if let Err(error) = std::fs::rename(&image.path, path) {
        let _ = remove_file(&image.path);
        return Err(OpenError::WriterLock(error));
    }
    if !still_names(path, id) {
        return Err(image_replaced());
    }
    Ok(id)
}

/// A new segment's temporary name, in the temporary directory of the store.
fn wal_temp_path(temp_dir: &Path) -> PathBuf {
    let seq = ROTATE_SEQ.fetch_add(1, Ordering::Relaxed);
    temp_dir.join(format!("mlog.rotate.{}.{seq}.tmp", std::process::id()))
}

/// The directory of the temporary files of the store at `db_path`:
/// `<path>.mqttiumd-tmp`, beside it, on its file system.
fn temp_dir_for(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".mqttiumd-tmp");
    PathBuf::from(name)
}

/// The file that records that the store owns its temporary directory, and
/// its exact content.
const TEMP_OWNER: &str = "owner";
const TEMP_MARKER: &[u8] = b"mqttiumd log store temporary directory\n";
fn temp_dir_not_owned() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("log_temporary_directory_not_owned"))
}

fn temp_dir_unmarked() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("log_temporary_directory_unmarked"))
}

/// Renames `from` to `to` only if `to` does not exist, atomically where
/// the platform can (`renameat2` with `RENAME_NOREPLACE` on Linux); an
/// existing `to` is `AlreadyExists` and is not touched.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn rename_no_replace(from: &Path, to: &Path) -> std::io::Result<()> {
    use nix::fcntl::{AT_FDCWD, RenameFlags, renameat2};
    renameat2(AT_FDCWD, from, AT_FDCWD, to, RenameFlags::RENAME_NOREPLACE)
        .map_err(std::io::Error::from)
}

/// Elsewhere (musl and other C libraries, other systems: the `nix` crate
/// exposes `renameat2` with the GNU C library only) the absence is checked
/// just before the rename. In the window between the two, a directory
/// another process created at `to` (empty) would be replaced: the
/// stable-directory assumption of record 0075 excludes it.
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn rename_no_replace(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(to) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => std::fs::rename(from, to),
        Err(error) => Err(error),
        Ok(_) => Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists)),
    }
}

/// Publishes the temporary directory `dir`, marked, in one step: a new
/// directory is built under a fresh name beside it
/// (`<dir>.<pid>.<seq>.new`, mode `0o700`), its ownership record created
/// there as a new file (never an existing one), written and synced, the
/// directory synced, then renamed to `dir` only if `dir` does not exist,
/// and the parent directory synced. `dir` is therefore absent or a whole
/// marked directory. A failure before the rename removes what this call
/// built; an interrupted open leaves the built directory under its fresh
/// name, which no open adopts or removes (the operator removes it). A
/// `dir` created meanwhile by anyone is refused, untouched.
fn publish_temp_dir(points: &mut Points, dir: &Path) -> Result<(), OpenError> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    // A name an interrupted open left (a restarted process can have the
    // same process id and counter, as process 1 of a container) is never
    // adopted nor removed: the next name is taken.
    let mut tries = 0;
    let built = loop {
        let seq = ROTATE_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut name = dir.as_os_str().to_os_string();
        name.push(format!(".{}.{seq}.new", std::process::id()));
        let built = PathBuf::from(name);
        match builder.create(&built) {
            Ok(()) => break built,
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && tries < BUILT_NAME_TRIES =>
            {
                tries += 1;
            }
            Err(error) => return Err(naming(&built, error)),
        }
    };
    let record = built.join(TEMP_OWNER);
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let marked = opts
        .open(&record)
        .and_then(|mut file| {
            file.write_all(TEMP_MARKER)
                .and_then(|()| points.pass(StorePoint::OwnerWritten))
                .and_then(|()| file.sync_all())
        })
        .and_then(|()| File::open(&built).and_then(|handle| handle.sync_all()))
        .and_then(|()| rename_no_replace(&built, dir));
    if let Err(error) = marked {
        let _ = remove_file(&record);
        let _ = std::fs::remove_dir(&built);
        return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
            temp_dir_not_owned()
        } else {
            // A file system without the rename that replaces nothing
            // (`EINVAL`), among others: the path and the cause are named.
            naming(&built, error)
        });
    }
    points.sync(StorePoint::OwnerRenamed, || sync_parent_dir(dir))
}

/// How many names already taken a publication of the temporary directory
/// skips before it gives up.
const BUILT_NAME_TRIES: u32 = 64;

/// `error`, of the operation on `path`, with the path in its message: the
/// operator sees which name to look at.
fn naming(path: &Path, error: std::io::Error) -> OpenError {
    let message = format!("{}: {error}", path.display());
    OpenError::WriterLock(std::io::Error::new(error.kind(), message))
}

/// Whether `record` is a regular file, read without following a link,
/// that holds exactly the ownership record: at most its length and one
/// byte are read.
fn holds_marker(record: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(record) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
        Ok(meta) if !meta.file_type().is_file() => return Ok(false),
        Ok(_) => {}
    }
    let mut bytes = Vec::with_capacity(TEMP_MARKER.len() + 1);
    File::open(record)?
        .take(TEMP_MARKER.len() as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(bytes == TEMP_MARKER)
}

/// Whether the directory `meta` describes is the effective user's own and
/// no one else may write to it: owned by the effective user of the process
/// and writable neither by its group nor by others. In such a directory no
/// other user can create, rename or remove a name, so the files the store
/// puts there keep the identity they were written with, and the identity
/// checks of the store only meet its own renames.
#[cfg(unix)]
fn private_to_this_user(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    meta.uid() == nix::unistd::geteuid().as_raw() && meta.mode() & 0o022 == 0
}

#[cfg(not(unix))]
fn private_to_this_user(_meta: &std::fs::Metadata) -> bool {
    true
}

/// Takes, under the writer lease, the temporary directory of the store at
/// `path`: published whole and marked when missing (`publish_temp_dir`);
/// adopted when it is a directory private to the effective user
/// (`private_to_this_user`) holding the whole ownership record, once it
/// and its name are synced (a directory seen after an interrupted open may
/// not be durable yet). Anything else at that name is refused and left
/// untouched: someone else's (`log_temporary_directory_not_owned`), or a
/// private directory without the whole record
/// (`log_temporary_directory_unmarked`), which the store never writes
/// into: a file there may be a link to someone's file. A file is never
/// deleted for its name alone: only files of a directory the store owns.
fn own_temp_dir(points: &mut Points, path: &Path) -> Result<PathBuf, OpenError> {
    let dir = temp_dir_for(path);
    match std::fs::symlink_metadata(&dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            publish_temp_dir(points, &dir)?;
            return Ok(dir);
        }
        Err(error) => return Err(OpenError::WriterLock(error)),
        Ok(meta) if !meta.file_type().is_dir() || !private_to_this_user(&meta) => {
            return Err(temp_dir_not_owned());
        }
        Ok(_) => {}
    }
    points.sync(StorePoint::TempDirSync, || {
        sync_parent_dir(&dir)?;
        File::open(&dir)
            .and_then(|handle| handle.sync_all())
            .map_err(OpenError::WriterLock)
    })?;
    if holds_marker(&dir.join(TEMP_OWNER)).map_err(OpenError::WriterLock)? {
        Ok(dir)
    } else {
        Err(temp_dir_unmarked())
    }
}

/// Whether `name` is a temporary name the store gives in its directory:
/// `snapshot.<pid>.<seq>.tmp` (a checkpoint image), the `-journal` of
/// such an image (SQLite's, left by a crash while it is written), or
/// `mlog.rotate.<pid>.<seq>.tmp` (a new segment before its rename), with
/// `pid` and `seq` decimal.
fn is_store_temp(name: &str) -> bool {
    let ids = if let Some(rest) = name.strip_prefix("snapshot.") {
        rest.strip_suffix(".tmp")
            .or_else(|| rest.strip_suffix(".tmp-journal"))
    } else if let Some(rest) = name.strip_prefix("mlog.rotate.") {
        rest.strip_suffix(".tmp")
    } else {
        None
    };
    ids.is_some_and(is_pid_seq)
}

/// Whether `ids` is `<pid>.<seq>`, both decimal.
fn is_pid_seq(ids: &str) -> bool {
    let decimal = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    ids.split_once('.')
        .is_some_and(|(pid, seq)| decimal(pid) && decimal(seq))
}

/// The names of a store derived from a database name: a file that has one
/// of them beside it was opened as a store, by this binary or another.
const STORE_SUFFIXES: [&str; 6] = [
    ".writer-lock",
    ".mlog",
    ".mlog.next",
    "-wal",
    "-shm",
    ".mqttiumd-tmp",
];

/// Whether `path` is a regular file of the effective user, read without
/// following a link.
fn own_regular_file(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|meta| {
        #[cfg(unix)]
        let own = {
            use std::os::unix::fs::MetadataExt;
            meta.uid() == nix::unistd::geteuid().as_raw()
        };
        #[cfg(not(unix))]
        let own = true;
        meta.file_type().is_file() && own
    })
}

/// Whether the file at `path` is a checkpoint image an earlier binary of
/// this store wrote beside its database and a crash left: a regular file
/// of the effective user whose first bytes are a SQLite database header,
/// with no name of a store derived from it (see `STORE_SUFFIXES`).
fn is_image_left_beside(path: &Path) -> bool {
    if !own_regular_file(path) {
        return false;
    }
    for suffix in STORE_SUFFIXES {
        let mut derived = path.as_os_str().to_os_string();
        derived.push(suffix);
        if !names_nothing(Path::new(&derived)) {
            return false;
        }
    }
    let id = named(path).ok().and_then(|named| match named {
        Named::File(id) => id,
        _ => None,
    });
    let mut header = [0u8; 16];
    File::open(path)
        .and_then(|mut file| {
            let same = file.metadata().ok().as_ref().and_then(file_id) == id;
            file.read_exact(&mut header).map(|()| same)
        })
        .is_ok_and(|same| same && &header == b"SQLite format 3\0")
}

/// The files beside the database at `path` that look like checkpoint
/// images the binaries before the temporary directory of the store wrote
/// there and a crash left: `<name>.snapshot.<pid>.<seq>.tmp` (`<name>` the
/// file name of the database, `pid` and `seq` decimal) for which
/// `is_image_left_beside` holds. Nothing is removed: an operator's own
/// standalone SQLite backup can have that name, that header and no name
/// of a store beside it, so the predicate cannot tell the two apart. They
/// are reported (`LogStore::take_leftover_notice`), for the operator to
/// remove. Read under the writer lease; a directory that cannot be listed
/// gives none.
fn images_left_beside(path: &Path) -> Vec<PathBuf> {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return Vec::new();
    };
    let dir = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let prefix = format!("{name}.snapshot.");
    let mut found: Vec<PathBuf> = entries
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix(&prefix))
                .and_then(|rest| rest.strip_suffix(".tmp"))
                .is_some_and(is_pid_seq)
        })
        .map(|entry| entry.path())
        .filter(|image| is_image_left_beside(image))
        .collect();
    found.sort();
    found
}

/// Removes the temporary files that a crash or a panicked worker left in
/// the temporary directory of the store, which it owns (`own_temp_dir`).
/// Called under the writer lease, when no image or segment of this store
/// is being written: at open before anything creates one, and after a
/// panicked worker was joined. None of them is needed: an image is
/// installed only by the writer that had it written, in the same process,
/// and a new segment is renamed by the call that wrote it or abandoned.
/// Only regular files with a temporary name are removed, on a best-effort
/// basis: a removal a power loss undoes is made again at the next open.
fn remove_leftover_temps(temp_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(temp_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name.to_str().is_some_and(is_store_temp) && entry.file_type().is_ok_and(|t| t.is_file())
        {
            let _ = remove_file(entry.path());
        }
    }
}

/// The file of a store, which its checkpoints are written into.
#[derive(Clone)]
struct StateAt {
    path: PathBuf,
    /// The file that `path` names.
    id: Option<FileId>,
    temp_dir: PathBuf,
    policy: Option<Arc<StoragePolicy>>,
    /// Shared with the checkpoint worker, which holds it until it exits.
    lease: Arc<WriterLease>,
    /// Those it has written stay in memory, or are read from it.
    contents: Contents,
}

impl StateAt {
    /// The writer reads the file while the worker writes it, if the contents
    /// are there alone.
    const fn journal(&self) -> Journal {
        match self.contents {
            Contents::InMemory => Journal::Rollback,
            Contents::OnFile => Journal::WriteAhead,
        }
    }

    /// The image of `state`, written in the temporary directory of the store.
    /// A state that no opening would accept is not written.
    fn image(&self, state: &StateView) -> Result<PreparedImage, OpenError> {
        state.check().map_err(OpenError::Read)?;
        // An attempt to change the file it replaces may have ended in the middle.
        if names(&self.path, self.id) {
            undo_left_changes(&self.path, &self.lease)?;
        }
        let policy = self.policy.as_deref();
        prepare_state_image_in(
            &self.temp_dir,
            &self.path,
            &state.all(),
            policy,
            &self.lease,
        )
    }

    /// Commits into the file what it lacks of `state`, durably: the messages
    /// that may leave the memory then. After an error the file holds the state
    /// it had or this one, and an image of this one may replace it.
    fn take_changes(
        &self,
        state: &StateView,
        mut at: impl FnMut(StorePoint) -> std::io::Result<()>,
    ) -> Result<Vec<PublicationId>, OpenError> {
        state.check().map_err(OpenError::Read)?;
        let changed = state.lacking().ok_or(OpenError::Corrupt)?;
        debug_assert!(state.walks_every_change(), "a change in no part that did");
        let policy = self.policy.as_deref();
        let mut file = StateFile::open(&self.path, policy, &self.lease, self.journal())?;
        if !names(&self.path, self.id) {
            return Err(state_replaced());
        }
        at(StorePoint::ChangesOpened).map_err(OpenError::WriterLock)?;
        // An attempt reported failed may have committed them.
        let held = file.revision()?;
        if held == changed.since() || held != changed.meta().revision {
            let written = file.write(&changed)?;
            #[cfg(feature = "log-write-points")]
            written.flush()?;
            at(StorePoint::ChangesWritten).map_err(OpenError::WriterLock)?;
            written.commit()?;
        }
        at(StorePoint::ChangesCommitted).map_err(OpenError::WriterLock)?;
        file.settle()?;
        // What it holds is durable: the log may be emptied the next time.
        let _ = file.empty_log();
        Ok(match self.contents {
            Contents::InMemory => Vec::new(),
            Contents::OnFile => state.brought(),
        })
    }
}

fn state_replaced() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("checkpoint_replaced"))
}

/// The points of an open that writes a whole state by itself.
const OWN_STEPS: [StorePoint; 2] = [StorePoint::StateWritten, StorePoint::StateRenamed];

/// Saves `state` at `path` as `save_state_atomic` does, its image written
/// in the temporary directory of the store: one that cannot be written (no
/// space, a read-only medium) names the file that failed. The two points are
/// passed before the rename and after it.
fn save_state_in(
    points: &mut Points,
    at: &mut StateAt,
    state: &StateView,
    [written, renamed]: [StorePoint; 2],
) -> Result<(), OpenError> {
    let image = at.image(state)?;
    let ready = points
        .pass(written)
        .map_err(OpenError::WriterLock)
        .and_then(|()| remove_state_sidecars(&at.path, &at.lease));
    if let Err(error) = ready {
        let _ = remove_file(&image.path);
        return Err(error);
    }
    at.id = rename_pinned(points, &image, &at.path)?;
    points.pass(renamed).map_err(OpenError::WriterLock)?;
    sync_parent_dir(&at.path)
}

/// The keyed check of the footers of one log: HMAC-SHA-256 (RFC 2104)
/// under the per-file secret, its two padded key blocks absorbed once when
/// the log is opened or created. A tag costs two SHA-256 compressions; it
/// is computed once per frame written and once per footer read at
/// recovery, never on a read of the state.
#[derive(Clone)]
struct FooterKey {
    inner: Sha256,
    outer: Sha256,
}

impl FooterKey {
    /// `key` is at most one block (64 bytes): the log uses 16.
    fn new(key: &[u8]) -> Self {
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for (i, byte) in key.iter().enumerate() {
            ipad[i] ^= byte;
            opad[i] ^= byte;
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        let mut outer = Sha256::new();
        outer.update(opad);
        Self { inner, outer }
    }

    fn mac(&self, message: &[u8]) -> [u8; 32] {
        let mut inner = self.inner.clone();
        inner.update(message);
        let mut outer = self.outer.clone();
        outer.update(inner.finalize());
        outer.finalize().into()
    }

    /// Authenticates a footer against the exact file offset of its frame
    /// and its declared `body_len`. Without the secret of the file, bytes a
    /// client placed in a payload match a tag with probability 2^-96.
    fn footer_tag(&self, frame_start: u64, body_len: u32) -> [u8; FOOTER_TAG_LEN] {
        let mut message = [0u8; 16];
        message[0..8].copy_from_slice(&frame_start.to_be_bytes());
        message[8..12].copy_from_slice(&body_len.to_be_bytes());
        message[12..16].copy_from_slice(FRAME_FOOTER_MAGIC);
        let mut tag = [0u8; FOOTER_TAG_LEN];
        tag.copy_from_slice(&self.mac(&message)[..FOOTER_TAG_LEN]);
        tag
    }
}

/// Draws the secret of a new log from the operating system.
fn fresh_footer_key() -> Result<[u8; FOOTER_KEY_LEN], OpenError> {
    let mut key = [0u8; FOOTER_KEY_LEN];
    getrandom::fill(&mut key)
        .map_err(|_| OpenError::WriterLock(std::io::Error::other("random_unavailable")))?;
    Ok(key)
}

fn encode_wal_header(
    incarnation: StoreIncarnation,
    base_revision: u64,
    key: &[u8; FOOTER_KEY_LEN],
) -> [u8; WAL_HEADER_LEN as usize] {
    encode_wal_header_with(incarnation, base_revision, key, crc32c)
}

/// What the header of a segment says.
struct SegmentHeader {
    sealed: bool,
    incarnation: StoreIncarnation,
    base_revision: u64,
    key: FooterKey,
}

fn decode_wal_header(header: &[u8]) -> Result<SegmentHeader, OpenError> {
    let raw = decode_wal_header_with(header, crc32c).map_err(|err| match err {
        HeaderError::Corrupt => OpenError::Corrupt,
        HeaderError::UnsupportedVersion(v) => OpenError::UnsupportedLogFormat(v),
    })?;
    Ok(SegmentHeader {
        sealed: raw.sealed,
        incarnation: raw.incarnation,
        base_revision: raw.base_revision,
        key: FooterKey::new(&raw.key),
    })
}

/// Reads and checks the header of the segment `file`, and leaves it
/// positioned at its first frame.
fn read_wal_header(mut file: &File) -> Result<SegmentHeader, OpenError> {
    let mut header = Vec::with_capacity(WAL_HEADER_LEN as usize);
    file.seek(SeekFrom::Start(0))
        .and_then(|_| file.take(WAL_HEADER_LEN).read_to_end(&mut header))
        .map_err(OpenError::WriterLock)?;
    decode_wal_header(&header)
}

/// Sets the sealed flag in the header of the segment `file`, in place, and
/// syncs it. It writes one byte, the low byte of the flags (`0x01` to
/// `0x07`), and leaves the check as it was, computed with the flags before
/// the seal: a write no medium can tear, so after a power loss the header
/// is either the one before or the sealed one, and the reader accepts both
/// (`decode_wal_header`). Nothing else of the segment changes.
fn seal_segment(mut file: &File) -> std::io::Result<()> {
    // Only a header this binary reads is sealed: the byte written must
    // leave a valid header whichever of the two it is.
    if read_wal_header(file).is_err() {
        return Err(std::io::Error::other("log_header_unreadable"));
    }
    let [_, low] = (WAL_FLAG_KEYED_FOOTERS | WAL_FLAG_SEALED).to_be_bytes();
    file.seek(SeekFrom::Start(7))?;
    file.write_all(&[low])?;
    file.sync_data()
}

fn write_fresh_wal_atomic(
    points: &mut Points,
    temp_dir: &Path,
    wal_path: &Path,
    incarnation: StoreIncarnation,
    base_revision: u64,
) -> Result<(File, FooterKey), OpenError> {
    let key = fresh_footer_key()?;
    let tmp = wal_temp_path(temp_dir);
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    // The log holds the secret of its footers: owner-only whatever the
    // umask, secured or not (review 2, B1). A reader of the secret could
    // forge a footer through a client payload.
    #[cfg(unix)]
    opts.mode(0o600);
    let mut file = opts.open(&tmp).map_err(OpenError::WriterLock)?;
    #[cfg(unix)]
    if let Err(err) = file.set_permissions(Permissions::from_mode(0o600)) {
        drop(file);
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(err));
    }
    let header = encode_wal_header(incarnation, base_revision, &key);
    let id = match file
        .write_all(&header)
        .and_then(|()| file.sync_all())
        .and_then(|()| descriptor_id(&file))
    {
        Ok(id) => id,
        Err(err) => {
            drop(file);
            let _ = remove_file(&tmp);
            return Err(OpenError::WriterLock(err));
        }
    };
    // The synced descriptor is the log: never reopened by name. Its
    // temporary name must name its file just before the rename, and
    // `.mlog` just after, or frames could go to a file `.mlog` does not
    // name (see `rename_pinned`).
    if !still_names(&tmp, id) {
        return Err(segment_replaced());
    }
    if let Err(err) = std::fs::rename(&tmp, wal_path) {
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(err));
    }
    let _ = points.pass(StorePoint::FreshLogRenamed);
    if !still_names(wal_path, id) {
        return Err(segment_replaced());
    }
    sync_parent_dir(wal_path)?;
    file.seek(SeekFrom::End(0)).map_err(OpenError::WriterLock)?;
    Ok((file, FooterKey::new(&key)))
}

/// A rotation in progress: `.mlog` is sealed at its base `R0` and ends at
/// `R1`, every new frame goes to `.mlog.next`, based at `R1`. It ends when
/// `.mlog.next` is renamed over `.mlog`, once `<path>` holds the
/// checkpoint at `R1` and its directory entry is durable.
struct Rotation {
    /// The length of the sealed `.mlog`.
    sealed_len: u64,
    /// The identity of `.mlog.next`, the file now appended to.
    next_id: Option<FileId>,
    checkpoint: Checkpoint,
}

enum Checkpoint {
    /// The state at `R1`, not yet installed at `<path>`: attempted once
    /// the log reaches `retry_at` bytes in all (at once the first time).
    Pending {
        state: Arc<StateView>,
        retry_at: u64,
    },
    /// The worker writes the state at `R1`: what changed into `<path>`, or
    /// an image of the whole under a temporary name.
    Writing {
        state: Arc<StateView>,
        worker: JoinHandle<()>,
        /// The worker's result, sent before its thread ends; disconnected
        /// without a result if it panicked. The writer reads the result
        /// here and never joins the thread on the request path.
        done: ImageDone,
    },
    /// `<path>` names the checkpoint at `R1`.
    Installed,
}

/// The end of the worker's image, and what the image completed so far.
struct ImageDone {
    result: mpsc::Receiver<ImageResult>,
    steps: Progress,
}

impl ImageDone {
    /// The worker's result, however long its image takes. Whoever watches
    /// this thread (the end of the broker) sees the image advance.
    fn wait(&self) -> Result<ImageResult, mpsc::RecvError> {
        use mpsc::{RecvError, RecvTimeoutError};
        let mut steps = self.steps.steps();
        loop {
            match self.result.recv_timeout(Duration::from_millis(100)) {
                Ok(result) => return Ok(result),
                Err(RecvTimeoutError::Disconnected) => return Err(RecvError),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if self.steps.steps() != steps {
                steps = self.steps.steps();
                let _ = mqttiumd_store_api::progress::advance();
            }
        }
    }
}

/// The repair of a log whose name no longer refers to the file appended to:
/// the whole state checkpointed at the current revision, then a fresh log
/// rooted there. No frame is written meanwhile, so the revision stays put.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Repair {
    Checkpoint,
    Log,
}

/// A started image worker, and what its end is known by.
type ImageWorker = (JoinHandle<()>, ImageDone);

/// What a worker wrote.
enum Written {
    /// The changes, into `<path>` itself, with these contents.
    Changes(Vec<PublicationId>),
    /// The synced image of the whole state, to install.
    Image(PreparedImage),
}

/// What the worker publishes once its image is written, or failed.
type ImageResult = Result<Written, OpenError>;

/// How far a rotation may be advanced, and whether it may wait.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Advance {
    /// After a committed write: a failed attempt is made again only once it
    /// is due; a worker still writing is left to it.
    Background,
    /// A frame at the cap of `.mlog.next`: a failed attempt is made again
    /// now (its pacing was checked by the caller), a finished image is
    /// installed and `.mlog.next` promoted; a worker still writing is left
    /// to it. Nothing waits on the worker: this is the request path.
    AtCap,
    /// The explicit checkpoint: every step now, the worker joined.
    Join,
}

/// How the installation of a checkpoint image ended.
enum Install {
    /// `<path>` names the image; `synced` when its directory entry was
    /// made durable.
    Installed { synced: bool },
    /// `<path>` was not replaced and the image was removed.
    NotInstalled(OpenError),
    /// Neither name is what this store left: nothing is touched again.
    Unexplained,
}

/// A segment created under the name `.mlog.next`.
struct NextSegment {
    file: File,
    key: FooterKey,
    id: Option<FileId>,
    /// Whether the directory entry of the name was made durable.
    synced: bool,
}

enum NextFailure {
    /// `.mlog.next` was not created: the store appends to `.mlog` still.
    NotNamed(OpenError),
    /// `.mlog.next` names something else than the file written.
    Unexplained,
}

/// Durable log-first realisation of [`DurableStore`].
///
/// Every mutating call appends a CRC-32C-verified frame to `<path>.mlog` and
/// calls `fdatasync` before mutating the indexed in-memory [`VolatileStore`].
pub struct LogStore {
    store: VolatileStore,
    at: StateAt,
    wal_path: PathBuf,
    wal: File,
    /// The keyed check of the footers of the current `.mlog`.
    footer_key: FooterKey,
    wal_len: u64,
    wal_alloc_len: u64,
    /// The cut of the file back to `wal_len` failed: bytes of a frame that
    /// was not committed may lie past it. Cleared once the file is cut, or
    /// zero-filled from `wal_len` by `ensure_preallocated`.
    cut_pending: bool,
    checkpoint_bytes: u64,
    durability: Durability,
    /// Length of the segment appended to at which the next rotation starts.
    compact_at: u64,
    /// `<path>.mlog.next`.
    next_path: PathBuf,
    /// The base revision of the segment appended to: every frame in it
    /// follows the state at that revision.
    wal_base_rev: u64,
    rotation: Option<Rotation>,
    /// Set while the log must be repaired before anything is appended.
    repair: Option<Repair>,
    /// The last frame was refused at the cap of `.mlog.next`.
    cap_refused: bool,
    /// Workers whose result was read and whose threads may still be ending.
    ended_workers: Vec<JoinHandle<()>>,
    /// The state that a repair could not write yet, where the file keeps the
    /// contents.
    repair_state: Option<StateView>,
    /// A failed repair is not attempted again before a frame until then.
    repair_after: Option<Instant>,
    /// A rename in the directory of the store whose directory sync failed:
    /// it is synced again before any frame or step that relies on it.
    dir_sync_due: bool,
    /// The names of the store are not what this store left: nothing more
    /// is written until a reopen validates them.
    stalled: bool,
    /// Whether the stall was reported ([`LogStore::take_stall_notice`]).
    stall_reported: bool,
    /// A frame was refused at the cap while the worker was still writing
    /// the image: cleared when that worker's result is read.
    image_stall: bool,
    /// Episodes of `image_stall` not yet reported
    /// ([`LogStore::take_checkpoint_stall_notice`]): an episode that ended
    /// before the report was read is still reported.
    image_stalls_unreported: u32,
    /// A checkpoint attempt failed and none has completed since: the image
    /// is not merely late, and refusals at the cap are not temporary.
    image_failed: bool,
    /// A run of failures of the steps after the image (a directory sync
    /// still due, a promotion not made) is reported: until a sync or a
    /// promotion succeeds.
    sync_failure_reported: bool,
    /// The cause of the first failure of the current run of failures, not
    /// yet reported ([`LogStore::take_checkpoint_failure_notice`]).
    failure_notice: Option<&'static str>,
    /// The last frame refused at the cap was refused for a recoverable
    /// cause: an image write in progress, or a failed image whose retry
    /// is due (no directory sync owed, no promotion failed): temporary.
    cap_temporary: bool,
    /// Frames are refused at the cap during a run of failed images.
    refusing: bool,
    /// When the refusal during that run was first reported, on the
    /// writer's clock (`take_refusal_notice`).
    refusal_started: Option<Instant>,
    /// When it is reported again.
    refusal_report_at: Option<Instant>,
    /// A run of failures ended, not yet reported
    /// ([`LogStore::take_recovery_notice`]).
    recovery_unreported: bool,
    /// The cause of the first failure of the current run of failed images.
    failure_cause: Option<&'static str>,
    /// What looks like checkpoint images an earlier binary left beside the
    /// database, found at the open and kept (`images_left_beside`).
    left_beside: Vec<PathBuf>,
    /// Whether they were reported ([`LogStore::take_leftover_notice`]).
    left_beside_reported: bool,
    points: Points,
    /// A failed checkpoint is not attempted again before this instant,
    /// unless the log grew by the threshold.
    retry_after: Option<Instant>,
    stats: CheckpointStats,
    #[cfg(feature = "log-write-points")]
    retry_pause: Option<Duration>,
    #[cfg(feature = "log-write-points")]
    cap_wait_asked: Option<Duration>,
    #[cfg(feature = "log-write-points")]
    image_gate: Option<ImageGate>,
    #[cfg(feature = "log-write-points")]
    changes_gate: Option<ChangesGate>,
    #[cfg(feature = "log-write-points")]
    teardown_gate: Option<ImageGate>,
    #[cfg(feature = "log-write-points")]
    write_hook: Option<Box<dyn FnMut(LogWritePoint) + Send>>,
    encode_buf: Vec<u8>,
}

impl std::fmt::Debug for LogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogStore")
            .field("path", &self.at.path)
            .field("wal_len", &self.wal_len)
            .field("secured", &self.at.policy.is_some())
            .finish_non_exhaustive()
    }
}

impl LogStore {
    /// Opens an existing `<path>` (plus any `<path>.mlog` journal) under the
    /// exclusive writer lease, or creates a fresh SQLite checkpoint + `.mlog`
    /// journal if `<path>` does not yet exist.
    ///
    /// A rotation the store left (`<path>.mlog.next` present) is completed
    /// under the lease before anything else, or the open fails closed with
    /// every file kept: see [`recover_rotation`].
    pub fn open_or_create(
        path: &Path,
        incarnation: StoreIncarnation,
        run: impl Into<RunLimits>,
        policy: Option<StoragePolicy>,
        require_existing: bool,
    ) -> Result<Self, OpenError> {
        let contents = Contents::InMemory;
        Self::open_with_contents(path, incarnation, run, policy, require_existing, contents)
    }

    /// [`open_or_create`](Self::open_or_create), with the contents of the
    /// messages kept where `contents` says.
    pub fn open_with_contents(
        path: &Path,
        incarnation: StoreIncarnation,
        run: impl Into<RunLimits>,
        policy: Option<StoragePolicy>,
        require_existing: bool,
        contents: Contents,
    ) -> Result<Self, OpenError> {
        Self::open_for(
            path,
            incarnation,
            &run.into(),
            policy,
            require_existing,
            contents,
            Points::default(),
        )
    }

    /// Whether the log beside the image at `path` may hold what the image does
    /// not. A clean stop leaves a log without a frame, which holds nothing,
    /// whatever store it is of. Nothing is changed.
    ///
    /// Without the lock of the store, the answer is that of a moment: a run
    /// that lives may write more.
    pub fn holds_more(path: &Path) -> Result<bool, OpenError> {
        let wal_path = wal_path_for(path);
        if !names_nothing(&next_path_for(path)) {
            return Ok(true);
        }
        match named(&wal_path).map_err(OpenError::WriterLock)? {
            Named::Missing => return Ok(false),
            Named::File(_) => {}
            Named::Other => return Ok(true),
        }
        let mut file = File::open(&wal_path).map_err(OpenError::WriterLock)?;
        let len = file.metadata().map_err(OpenError::WriterLock)?.len();
        Ok(read_wal_header(&file).is_err()
            || !path.try_exists().map_err(OpenError::WriterLock)?
            || !remaining_is_all_zero(&mut file, WAL_HEADER_LEN, len)?)
    }

    /// The state that a start would find at `path`, its log included. The store
    /// may be open: copies of its files are read, and none is changed.
    pub fn inspect(path: &Path) -> Result<DurableState, OpenError> {
        Self::inspect_with(path, Self::snapshot)
    }

    /// What `read` says of the store that a start would find at `path`
    /// ([`Self::inspect`]): the whole state is checked only if `read` does.
    pub fn inspect_with<T>(
        path: &Path,
        read: impl Fn(&Self) -> Result<T, ReadError>,
    ) -> Result<T, OpenError> {
        static COPIES: AtomicU64 = AtomicU64::new(0);
        let number = COPIES.fetch_add(1, Ordering::Relaxed);
        let name = format!("mqttiumd-inspect-{}-{number}", std::process::id());
        let directory = std::env::temp_dir().join(name);
        std::fs::create_dir(&directory).map_err(OpenError::WriterLock)?;
        let copy = directory.join("copy.sqlite");
        let mut attempts = 0;
        let found = loop {
            let found = Self::opened_copy(path, &copy)
                .and_then(|store| read(&store).map_err(OpenError::Read));
            attempts += 1;
            // The log may have changed its file between two copies.
            if found.is_ok() || attempts == 5 {
                break found;
            }
            for file in [&copy, &wal_path_for(&copy), &next_path_for(&copy)] {
                let _ = remove_file(file);
            }
        };
        let _ = std::fs::remove_dir_all(&directory);
        found
    }

    fn opened_copy(path: &Path, copy: &Path) -> Result<Self, OpenError> {
        let names = [
            (wal_path_for(path), wal_path_for(copy)),
            (next_path_for(path), next_path_for(copy)),
        ];
        // Held open, a file keeps its identity to itself.
        let mut held = Vec::new();
        for (from, to) in names {
            let file = match File::open(&from) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                file => Some(file.map_err(OpenError::WriterLock)?),
            };
            held.push((from, to, file));
        }
        copy_state(path, copy)?;
        for (_, to, file) in &mut held {
            if let Some(file) = file {
                let copied = File::create(to).and_then(|mut to| std::io::copy(file, &mut to));
                copied.map_err(OpenError::WriterLock)?;
            }
        }
        // The copies are of one moment if the log is still in these files: what
        // left one of them would be in none.
        for (from, _, file) in &held {
            let same = match file {
                Some(file) => {
                    still_names(from, descriptor_id(file).map_err(OpenError::WriterLock)?)
                }
                None => names_nothing(from),
            };
            if !same {
                return Err(segment_replaced());
            }
        }
        let limits = inspect(copy).map_err(OpenError::Read)?.limits;
        Self::open_or_create(copy, StoreIncarnation::new(1), limits, None, true)
    }

    /// Refuses a store whose log [`holds_more`](Self::holds_more) than its
    /// image, to one that opens the image alone and has the lock. The name of
    /// the log is made durable: if a power loss gave it back to the log before
    /// it, the images written since would follow neither.
    pub fn holds_no_more(path: &Path) -> Result<(), OpenError> {
        if Self::holds_more(path)? {
            return Err(OpenError::LogHoldsMore);
        }
        if names_nothing(&wal_path_for(path)) {
            return Ok(());
        }
        sync_parent_dir(path)
    }

    /// Writes what the log beside the image at `path` holds into the image,
    /// as a start and a clean stop of this store do: the other stores read
    /// the image alone. `false`: it held nothing. One that holds something and
    /// that the open refuses is refused here too, as is a store that `run`
    /// does not hold, and no file is changed.
    pub fn take_in(
        path: &Path,
        run: &RunLimits,
        policy: Option<&StoragePolicy>,
    ) -> Result<bool, OpenError> {
        Self::take_in_with_points(path, run, policy, Points::default())
    }

    /// [`take_in`](Self::take_in) with a hook at the store points.
    #[cfg(feature = "log-write-points")]
    pub fn take_in_with_store_hook(
        path: &Path,
        run: &RunLimits,
        policy: Option<&StoragePolicy>,
        hook: StoreHook,
    ) -> Result<bool, OpenError> {
        Self::take_in_with_points(path, run, policy, Points { hook: Some(hook) })
    }

    fn take_in_with_points(
        path: &Path,
        run: &RunLimits,
        policy: Option<&StoragePolicy>,
        points: Points,
    ) -> Result<bool, OpenError> {
        if !Self::holds_more(path)? {
            return Ok(false);
        }
        if !path.try_exists().map_err(OpenError::WriterLock)? {
            return Err(OpenError::Corrupt);
        }
        // Never used: the store exists.
        let incarnation = StoreIncarnation::new(1);
        // Under the limits it has: the store that opens next takes its own.
        let (policy, contents) = (policy.cloned(), Contents::InMemory);
        Self::open_with_points(path, incarnation, run, policy, true, contents, points)?
            .compact()?;
        Ok(true)
    }

    /// [`open_or_create`](Self::open_or_create) with a hook at the store
    /// points, the open's included.
    #[cfg(feature = "log-write-points")]
    pub fn open_or_create_with_store_hook(
        path: &Path,
        incarnation: StoreIncarnation,
        run: impl Into<RunLimits>,
        policy: Option<StoragePolicy>,
        require_existing: bool,
        hook: StoreHook,
    ) -> Result<Self, OpenError> {
        let (run, contents) = (run.into(), Contents::InMemory);
        let points = Points { hook: Some(hook) };
        Self::open_for(
            path,
            incarnation,
            &run,
            policy,
            require_existing,
            contents,
            points,
        )
    }

    /// [`open_with_contents`](Self::open_with_contents) of an existing store,
    /// or of a new one, with a hook at the store points.
    #[cfg(feature = "log-write-points")]
    pub fn open_with_contents_and_store_hook(
        path: &Path,
        incarnation: StoreIncarnation,
        run: impl Into<RunLimits>,
        contents: Contents,
        hook: StoreHook,
    ) -> Result<Self, OpenError> {
        let points = Points { hook: Some(hook) };
        let run = run.into();
        Self::open_for(path, incarnation, &run, None, false, contents, points)
    }

    /// The contents of messages in memory, those that are in the file alone, and
    /// the messages whose topic and properties are in memory.
    #[cfg(feature = "log-write-points")]
    #[must_use]
    pub fn held_and_filed(&self) -> (usize, usize, usize) {
        self.store.held_and_filed()
    }

    /// Observes the store points while the hook is installed.
    #[cfg(feature = "log-write-points")]
    pub fn set_store_hook(&mut self, hook: Option<StoreHook>) {
        self.points.hook = hook;
    }

    fn open_for(
        path: &Path,
        incarnation: StoreIncarnation,
        run: &RunLimits,
        policy: Option<StoragePolicy>,
        require_existing: bool,
        contents: Contents,
        points: Points,
    ) -> Result<Self, OpenError> {
        let mut opened = Self::open_with_points(
            path,
            incarnation,
            run,
            policy,
            require_existing,
            contents,
            points,
        )?;
        opened.adopt(run)?;
        if contents == Contents::OnFile {
            let file = StoredContents::open(path, &opened.at.lease)?;
            opened.store.read_contents_from(Some(file));
            opened.store.let_go(usize::MAX);
        }
        Ok(opened)
    }

    /// Opens a store that `run` holds. One that exists keeps its own limits.
    fn open_with_points(
        path: &Path,
        incarnation: StoreIncarnation,
        run: &RunLimits,
        policy: Option<StoragePolicy>,
        require_existing: bool,
        contents: Contents,
        mut points: Points,
    ) -> Result<Self, OpenError> {
        let wal_path = wal_path_for(path);
        let next_path = next_path_for(path);
        let policy = policy.map(Arc::new);
        let exists = path.try_exists().map_err(OpenError::WriterLock)?;
        if !exists {
            if require_existing {
                return Err(OpenError::Read(ReadError::Unavailable));
            }
            let _ = points.pass(StorePoint::Creating);
            if let Some(policy) = &policy {
                policy.validate()?;
            }
            let lease = acquire_writer_lock(path)?;
            // Decided again under the lease: another process may have
            // created the store, written to it and released it since it was
            // found missing. Then it is opened as any existing store.
            if path.try_exists().map_err(OpenError::WriterLock)? {
                drop(lease);
            } else {
                // A segment without a checkpoint is no state this store
                // leaves (an orphan holding acknowledged frames, or a file
                // the store did not make): it is kept, and nothing is
                // created over it.
                // Looked at under the lease only: before it, another process
                // may have created the store and left a rotation that this
                // open must recover, not report.
                if !names_nothing(&wal_path) || !names_nothing(&next_path) {
                    return Err(OpenError::Corrupt);
                }
                let temp_dir = own_temp_dir(&mut points, path)?;
                remove_leftover_temps(&temp_dir);
                let left_beside = images_left_beside(path);
                let mut store = VolatileStore::create(incarnation, run.limits);
                store.owners = Owners(policy.clone());
                store.follow_file()?;
                let mut at = StateAt {
                    path: path.to_path_buf(),
                    id: None,
                    temp_dir,
                    policy,
                    lease: Arc::new(lease),
                    contents,
                };
                save_state_in(&mut points, &mut at, &store.share_for_file(), OWN_STEPS)?;
                let (wal, footer_key) =
                    write_fresh_wal_atomic(&mut points, &at.temp_dir, &wal_path, incarnation, 0)?;
                return Ok(Self {
                    store,
                    at,
                    wal_path,
                    wal,
                    footer_key,
                    wal_len: WAL_HEADER_LEN,
                    wal_alloc_len: WAL_HEADER_LEN,
                    cut_pending: false,
                    checkpoint_bytes: DEFAULT_CHECKPOINT_BYTES,
                    durability: Durability::Available,
                    compact_at: DEFAULT_CHECKPOINT_BYTES,
                    next_path,
                    wal_base_rev: 0,
                    rotation: None,
                    repair: None,
                    cap_refused: false,
                    ended_workers: Vec::new(),
                    repair_state: None,
                    repair_after: None,
                    dir_sync_due: false,
                    stalled: false,
                    stall_reported: false,
                    image_stall: false,
                    image_stalls_unreported: 0,
                    image_failed: false,
                    sync_failure_reported: false,
                    failure_notice: None,
                    cap_temporary: false,
                    refusing: false,
                    refusal_started: None,
                    refusal_report_at: None,
                    recovery_unreported: false,
                    failure_cause: None,
                    left_beside,
                    left_beside_reported: false,
                    points,
                    retry_after: None,
                    stats: CheckpointStats::default(),
                    #[cfg(feature = "log-write-points")]
                    retry_pause: None,
                    #[cfg(feature = "log-write-points")]
                    cap_wait_asked: None,
                    #[cfg(feature = "log-write-points")]
                    image_gate: None,
                    #[cfg(feature = "log-write-points")]
                    changes_gate: None,
                    #[cfg(feature = "log-write-points")]
                    teardown_gate: None,
                    #[cfg(feature = "log-write-points")]
                    write_hook: None,
                    encode_buf: Vec::new(),
                });
            }
        }

        // Everything is read, and held against the limits of this run,
        // before anything is written: a refusal changes nothing of the store.
        let (mut store, checkpoint) = match contents {
            Contents::InMemory => {
                StoredState::read(path, policy.as_deref(), |rows| VolatileStore::of_rows(rows))?
            }
            Contents::OnFile => {
                let (mut store, checkpoint) = StoredState::read_sizes(
                    path,
                    policy.as_deref(),
                    VolatileStore::of_rows_on_file,
                )?;
                // The log may bring a message again, to compare with its first.
                store.read_contents_from(Some(checkpoint.contents()?));
                (store, checkpoint)
            }
        };
        store.owners = Owners(policy.clone());
        store.follow_file()?;
        let checkpoint_rev = store.revision;
        let incarnation = store.ledger.incarnation();
        let paths = LogPaths {
            path,
            wal_path: &wal_path,
            next_path: &next_path,
        };
        let read = read_log(&paths, &mut store, checkpoint_rev, incarnation)?;
        store.check(run)?;
        // The first write: what a killed `durable` run left in the write-ahead
        // log of its file goes into the file, before that name is removed.
        store.read_contents_from(None);
        let lease = match contents {
            Contents::InMemory => checkpoint.into_lease()?,
            Contents::OnFile => {
                points
                    .pass(StorePoint::CommitSettling)
                    .map_err(OpenError::WriterLock)?;
                checkpoint.into_lease_with_log()?
            }
        };
        // Under the lease, before recovery or a rotation writes any.
        let temp_dir = own_temp_dir(&mut points, path)?;
        remove_leftover_temps(&temp_dir);
        let left_beside = images_left_beside(path);
        let Named::File(id) = named(path).map_err(OpenError::WriterLock)? else {
            return Err(OpenError::Corrupt);
        };
        let mut at = StateAt {
            path: path.to_path_buf(),
            id,
            temp_dir,
            policy,
            lease: Arc::new(lease),
            contents,
        };
        let (segment, wal_base_rev) = match read {
            // A rotation in progress is completed first.
            LogRead::Rotation(rotation) => {
                let base = rotation.next.base_revision;
                let (segment, brought) = complete_rotation(&paths, rotation, &mut at, &mut points)?;
                store.file_holds(brought);
                (segment, base)
            }
            LogRead::Log(log) => {
                let segment = log.kept(&mut points)?;
                // The names of the log and of the checkpoint may be ones
                // whose directory sync failed before a restart: a writer
                // that did not sync the log's name at open could have
                // written and confirmed frames there, and a log with no
                // frame based at the checkpoint does not prove the
                // checkpoint's name durable (a writer can stop between the
                // checkpoint's rename and its directory sync, an opener
                // between replacing the stale log and its own). A power loss
                // could restore the stale log, or the older checkpoint beside
                // this log. Every kept log is opened only once the directory
                // is synced, frames or none.
                points.sync(StorePoint::DirectorySync, || sync_parent_dir(&wal_path))?;
                (segment, checkpoint_rev)
            }
            LogRead::Replaced { stale } => {
                if stale {
                    // The checkpoint's name may be one whose directory sync
                    // failed: until it is durable, this log is the only
                    // durable copy of the writes since the checkpoint before,
                    // and a power loss after its replacement could restore
                    // that one.
                    points.sync(StorePoint::DirectorySync, || sync_parent_dir(path))?;
                }
                let (file, key) = write_fresh_wal_atomic(
                    &mut points,
                    &at.temp_dir,
                    &wal_path,
                    incarnation,
                    checkpoint_rev,
                )?;
                let segment = Segment {
                    file,
                    key,
                    len: WAL_HEADER_LEN,
                    alloc_len: WAL_HEADER_LEN,
                };
                (segment, checkpoint_rev)
            }
        };
        let Segment {
            file: wal,
            key: footer_key,
            len: wal_len,
            alloc_len: wal_alloc_len,
        } = segment;

        Ok(Self {
            store,
            at,
            wal_path,
            wal,
            footer_key,
            wal_len,
            wal_alloc_len,
            cut_pending: false,
            checkpoint_bytes: DEFAULT_CHECKPOINT_BYTES,
            durability: Durability::Available,
            compact_at: DEFAULT_CHECKPOINT_BYTES,
            next_path,
            wal_base_rev,
            rotation: None,
            repair: None,
            cap_refused: false,
            ended_workers: Vec::new(),
            repair_state: None,
            repair_after: None,
            dir_sync_due: false,
            stalled: false,
            stall_reported: false,
            image_stall: false,
            image_stalls_unreported: 0,
            image_failed: false,
            sync_failure_reported: false,
            failure_notice: None,
            cap_temporary: false,
            refusing: false,
            refusal_started: None,
            refusal_report_at: None,
            recovery_unreported: false,
            failure_cause: None,
            left_beside,
            left_beside_reported: false,
            points,
            retry_after: None,
            stats: CheckpointStats::default(),
            #[cfg(feature = "log-write-points")]
            retry_pause: None,
            #[cfg(feature = "log-write-points")]
            cap_wait_asked: None,
            #[cfg(feature = "log-write-points")]
            image_gate: None,
            #[cfg(feature = "log-write-points")]
            changes_gate: None,
            #[cfg(feature = "log-write-points")]
            teardown_gate: None,
            #[cfg(feature = "log-write-points")]
            write_hook: None,
            encode_buf: Vec::new(),
        })
    }

    /// Puts the store under the limits of this run. A replay decides the
    /// commands of a log again, under the limits of the checkpoint the log
    /// follows: other limits start from a checkpoint of their own, at the next
    /// revision, which makes the log before it a stale one.
    fn adopt(&mut self, run: &RunLimits) -> Result<(), OpenError> {
        if !self.store.adopt(run)? {
            return Ok(());
        }
        let state = self.store.share_for_file();
        match self.at.contents {
            Contents::InMemory => {
                save_state_in(&mut self.points, &mut self.at, &state, OWN_STEPS)?;
            }
            Contents::OnFile => {
                let points = &mut self.points;
                let brought = self.at.take_changes(&state, |point| points.pass(point))?;
                self.store.file_holds(brought);
            }
        }
        (self.wal, self.footer_key) = write_fresh_wal_atomic(
            &mut self.points,
            &self.at.temp_dir,
            &self.wal_path,
            self.store.ledger.incarnation(),
            self.store.revision,
        )?;
        self.wal_len = WAL_HEADER_LEN;
        self.wal_alloc_len = WAL_HEADER_LEN;
        self.wal_base_rev = self.store.revision;
        Ok(())
    }

    /// Observes the write stages of frames appended while the hook is installed.
    #[cfg(feature = "log-write-points")]
    pub fn set_write_hook(&mut self, hook: Option<Box<dyn FnMut(LogWritePoint) + Send>>) {
        self.write_hook = hook;
    }

    /// Whether the store has stalled: a rename of a checkpoint or of a log
    /// segment could not be told to have taken effect or not, or a name of
    /// the store is not what it left, and nothing more is written (every
    /// command submission answers `PendingOrUnknown` with
    /// [`UnknownCause::Stalled`], an administrative write
    /// `AdminRefused::WriteFailed`)
    /// until the store is reopened, which reads which checkpoint holds.
    #[must_use]
    pub fn is_stalled(&self) -> bool {
        self.stalled
    }

    /// True once, the first time it is asked after the store stalled: the
    /// transition to report to the operator, with a reopen as the recovery.
    /// A stall happens in a checkpoint the store starts by itself as well
    /// as in [`compact`](Self::compact), whose error a threshold checkpoint
    /// does not return.
    pub fn take_stall_notice(&mut self) -> bool {
        let notice = self.stalled && !self.stall_reported;
        self.stall_reported |= notice;
        notice
    }

    /// The files beside the database that the open found looking like
    /// checkpoint images an earlier binary left there after a crash
    /// (`<name>.snapshot.<pid>.<seq>.tmp`, a regular file of the effective
    /// user with a SQLite header and no name of a store derived from it).
    /// They are kept, as any `-journal` beside them: such a file may be an
    /// operator's own backup. Removing them is the operator's decision.
    #[must_use]
    pub fn images_left_beside(&self) -> &[PathBuf] {
        &self.left_beside
    }

    /// Their count, once, the first time it is asked after an open that
    /// found any: the notice to report to the operator. `None` afterwards
    /// and when there are none.
    pub fn take_leftover_notice(&mut self) -> Option<usize> {
        if self.left_beside_reported || self.left_beside.is_empty() {
            return None;
        }
        self.left_beside_reported = true;
        Some(self.left_beside.len())
    }

    /// Whether the last frame was refused at the cap of `.mlog.next` (the
    /// image still being written, or a failed checkpoint attempted again
    /// too recently): nothing was written, and the same write can succeed
    /// later with nothing else done. A failing medium, a stall or a repair
    /// is not this. Read after a write answered as failed.
    #[must_use]
    pub fn refused_at_cap(&self) -> bool {
        self.cap_refused
    }

    /// How often a refusal at the cap during a run of failed images is
    /// reported again.
    pub const REFUSAL_REPORT_EVERY: Duration = Duration::from_secs(30);

    /// The refusal at the cap during a run of failed images, on the
    /// writer's clock `now`: `Some(0)` the first time it is asked once
    /// frames are refused there, then the milliseconds since that first
    /// report every `REFUSAL_REPORT_EVERY`, each with the cause of the
    /// run's first failure; `None` between, and when no such refusal is in
    /// progress.
    pub fn take_refusal_notice(&mut self, now: Instant) -> Option<(u64, &'static str)> {
        // A stall has its own report: the recoverable refusal is over.
        if !self.refusing || self.stalled {
            return None;
        }
        let cause = self.failure_cause.unwrap_or("Io");
        let Some(started) = self.refusal_started else {
            self.refusal_started = Some(now);
            self.refusal_report_at = Some(now + Self::REFUSAL_REPORT_EVERY);
            return Some((0, cause));
        };
        let due = self.refusal_report_at?;
        if now < due {
            return None;
        }
        self.refusal_report_at = Some(now + Self::REFUSAL_REPORT_EVERY);
        let elapsed = now.saturating_duration_since(started).as_millis();
        Some((u64::try_from(elapsed).unwrap_or(u64::MAX), cause))
    }

    /// When the refusal at the cap is next reported (`take_refusal_notice`),
    /// for the writer's wait: `None` when no run of failed images refuses
    /// frames, so that the writer is not woken for it. Reported at once
    /// (the writer's next pass) when the refusal has not been reported yet.
    #[must_use]
    pub fn report_due(&self) -> Option<Instant> {
        if !self.refusing || self.stalled {
            return None;
        }
        self.refusal_report_at
    }

    /// True once when a run of failures ended (the store writes again):
    /// the recovery to report.
    pub fn take_recovery_notice(&mut self) -> bool {
        std::mem::take(&mut self.recovery_unreported)
    }

    /// The cause of a run of failed checkpoint attempts (the image, its
    /// installation or its worker failed), once, the first time it is
    /// asked after the run started: an operator is needed (no space, an
    /// error of the medium). Attempts go on once a second meanwhile.
    pub fn take_checkpoint_failure_notice(&mut self) -> Option<&'static str> {
        self.failure_notice.take()
    }

    /// Whether the worker of the checkpoint image is running and has not
    /// finished. A look, never a wait.
    #[must_use]
    pub fn image_in_progress(&self) -> bool {
        matches!(
            self.rotation.as_ref().map(|r| &r.checkpoint),
            Some(Checkpoint::Writing { worker, .. }) if !worker.is_finished()
        )
    }

    /// Whether frames past the cap of `.mlog.next` are being refused because
    /// the worker is still writing the image: the episode starts at the
    /// first frame refused for that and ends when the worker is joined,
    /// which the first write after it finished does, at once.
    #[must_use]
    pub fn is_checkpoint_stalled(&self) -> bool {
        self.image_stall
    }

    /// True once per episode of [`is_checkpoint_stalled`](Self::is_checkpoint_stalled),
    /// the first time it is asked: the transition to report. Nothing is to
    /// be done by the operator: writes resume once the image is written. A
    /// worker that never finishes holds the episode, and the store's lease.
    pub fn take_checkpoint_stall_notice(&mut self) -> bool {
        let notice = self.image_stalls_unreported > 0;
        self.image_stalls_unreported = self.image_stalls_unreported.saturating_sub(1);
        notice
    }

    /// The worker of the image was joined: an episode of refusals at the
    /// cap, if any, is over.
    fn image_joined(&mut self) {
        self.image_stall = false;
    }

    /// The cause of a write answered unknown before its frame was written.
    fn unwritten_cause(&self) -> UnknownCause {
        if self.stalled {
            UnknownCause::Stalled
        } else {
            UnknownCause::Commit
        }
    }

    /// How long a failed checkpoint waits before its next attempt.
    fn retry_pause(&self) -> Duration {
        #[cfg(feature = "log-write-points")]
        if let Some(pause) = self.retry_pause {
            return pause;
        }
        CHECKPOINT_RETRY_AFTER
    }

    /// Replaces `CHECKPOINT_RETRY_AFTER` for the checkpoints that fail from
    /// now on, in instrumented builds: under a long pause only the growth
    /// of the log starts the next attempt, whatever the speed of the medium.
    #[cfg(feature = "log-write-points")]
    pub fn set_retry_pause(&mut self, pause: Duration) {
        self.retry_pause = Some(pause);
    }

    /// How long the last frame at the cap asked to wait for the worker of
    /// the image, in instrumented builds; taken, so that a second call says
    /// whether another frame asked since.
    #[cfg(feature = "log-write-points")]
    pub fn take_cap_wait_asked(&mut self) -> Option<Duration> {
        self.cap_wait_asked.take()
    }

    /// Installs the function the checkpoint worker calls at the points of the
    /// changes.
    #[cfg(feature = "log-write-points")]
    pub fn set_changes_gate(&mut self, gate: Option<ChangesGate>) {
        self.changes_gate = gate;
    }

    /// Installs the gate the checkpoint worker passes before writing.
    #[cfg(feature = "log-write-points")]
    pub fn set_image_gate(&mut self, gate: Option<ImageGate>) {
        self.image_gate = gate;
    }

    /// The worker threads whose result was read and that the store still
    /// holds to join, in instrumented builds.
    #[cfg(feature = "log-write-points")]
    #[must_use]
    pub fn held_worker_threads(&self) -> usize {
        self.ended_workers.len()
    }

    /// Installs the gate the checkpoint worker passes once its image is
    /// written and its end announced, before its thread ends: a test holds
    /// the thread's teardown there.
    #[cfg(feature = "log-write-points")]
    pub fn set_image_teardown_gate(&mut self, gate: Option<ImageGate>) {
        self.teardown_gate = gate;
    }

    /// The automatic checkpoint compaction threshold in bytes.
    #[must_use]
    pub fn checkpoint_bytes(&self) -> u64 {
        self.checkpoint_bytes
    }

    /// Configures the automatic checkpoint compaction threshold in bytes.
    pub fn set_checkpoint_bytes(&mut self, bytes: u64) {
        self.checkpoint_bytes = bytes.max(WAL_HEADER_LEN);
        self.compact_at = self.checkpoint_bytes;
    }

    /// What the checkpoints cost the writer so far.
    #[must_use]
    pub fn checkpoint_stats(&self) -> CheckpointStats {
        self.stats
    }

    /// Byte length of the log not yet superseded by a checkpoint: `.mlog`,
    /// and `.mlog.next` while a rotation is in progress.
    #[must_use]
    pub fn wal_len(&self) -> u64 {
        self.wal_len
            .saturating_add(self.rotation.as_ref().map_or(0, |r| r.sealed_len))
    }

    /// Sets whether the medium accepts durable writes (used by conformance and
    /// fault-injection tests).
    pub fn set_durability(&mut self, durability: Durability) {
        self.durability = durability;
    }

    /// Bounded attachment barrier, O(log N) via `VolatileStore::has_will_for_client`.
    pub fn has_will_for_client(&self, client: &[u8]) -> Result<bool, ReadError> {
        self.store.has_will_for_client(client)
    }

    /// The state of the tables under the log ([`VolatileStore::rows`]).
    pub fn rows(&mut self) -> Result<impl StateRows, ReadError> {
        self.store.rows()
    }

    /// Borrow the underlying in-memory [`VolatileStore`].
    #[must_use]
    #[inline]
    pub fn store(&self) -> &VolatileStore {
        &self.store
    }

    /// Checkpoints the full state into the SQLite
    /// database at `<path>` and leaves `<path>.mlog` an empty log rooted at
    /// its revision: completes a rotation in progress, then rotates again if
    /// anything was committed since its base.
    pub fn compact(&mut self) -> Result<(), OpenError> {
        if self.stalled {
            return Err(OpenError::Corrupt);
        }
        if self.repair.is_some() {
            self.repair_now()?;
        }
        if self.rotation.is_some() {
            self.advance_rotation(Advance::Join)?;
        }
        if self.repair.is_some() {
            self.repair_now()?;
        }
        if self.store.revision > self.wal_base_rev {
            self.start_rotation()?;
            if self.rotation.is_some() {
                self.advance_rotation(Advance::Join)?;
            }
        }
        // The last promotion can leave a repair due (`.mlog` no longer
        // names the file appended to): a checkpoint whose repair failed is
        // not done.
        if self.repair.is_some() {
            self.repair_now()?;
        }
        // Frames that wrote nothing, which a crash left before their cut: they
        // moved no revision, and a clean stop leaves a log without a frame.
        if self.store.revision == self.wal_base_rev && self.wal_len > WAL_HEADER_LEN {
            self.rollback_wal_to(WAL_HEADER_LEN);
        }
        // A checkpoint is reported done only once the log holds nothing
        // past its end (a frame that was not committed and whose cut
        // failed: a reopen would replay it over the checkpoint), also when
        // no write moved the revision and no rotation was made, and once
        // every rename it made is durable: a promotion whose directory sync
        // failed is not.
        self.settle_cut()?;
        self.settle_directory()?;
        self.store.let_go(usize::MAX);
        Ok(())
    }

    /// Cuts the log appended to back to its end, durably, if a failed cut
    /// left a frame that was not committed past it.
    fn settle_cut(&mut self) -> Result<(), OpenError> {
        if !self.cut_pending {
            return Ok(());
        }
        self.points
            .pass(StorePoint::FrameCut)
            .and_then(|()| self.wal.set_len(self.wal_len))
            .and_then(|()| self.wal.sync_all())
            .map_err(OpenError::WriterLock)?;
        self.cut_pending = false;
        self.wal_alloc_len = self.wal_len;
        Ok(())
    }

    /// Syncs the directory of the store if a failed sync left it due.
    fn settle_directory(&mut self) -> Result<(), OpenError> {
        if !self.dir_sync_due {
            return Ok(());
        }
        let wal_path = &self.wal_path;
        if let Err(error) = self
            .points
            .sync(StorePoint::DirectorySync, || sync_parent_dir(wal_path))
        {
            self.note_step_failure(&error);
            return Err(error);
        }
        self.dir_sync_due = false;
        if self.sync_failure_reported {
            // A reported run of failures ends: its end is reported too.
            self.recovery_unreported = true;
        }
        self.sync_failure_reported = false;
        Ok(())
    }

    /// A step after the image failed (a directory sync, a promotion):
    /// reported once per run, with its cause, unless the store stalled,
    /// which has its own report.
    fn note_step_failure(&mut self, error: &OpenError) {
        if !self.sync_failure_reported && !self.stalled {
            self.sync_failure_reported = true;
            self.failure_notice.get_or_insert(error.read_error().code());
        }
    }

    /// Starts a rotation at the current revision `R1`: seals `.mlog`,
    /// creates `.mlog.next` based at `R1` and appends to it from now on.
    /// The state at `R1` is kept for its checkpoint. Does nothing when no
    /// write moved the revision past the base of the log (`R1 > R0` is
    /// what recovery requires).
    fn start_rotation(&mut self) -> Result<(), OpenError> {
        debug_assert!(self.rotation.is_none() && self.repair.is_none());
        if self.store.revision <= self.wal_base_rev {
            return Ok(());
        }
        self.settle_directory()?;
        let own = self
            .points
            .pass(StorePoint::Identifying)
            .ok()
            .and_then(|()| self.wal.metadata().ok())
            .as_ref()
            .and_then(file_id);
        if !names(&self.wal_path, own) {
            // The name of the log no longer refers to the file appended
            // to: what it holds is checkpointed whole, then a fresh log.
            self.repair = Some(Repair::Checkpoint);
            return self.repair_now();
        }
        match named(&self.next_path).map_err(OpenError::WriterLock)? {
            Named::Missing => {}
            Named::File(_) | Named::Other => {
                self.stalled = true;
                return Err(OpenError::Corrupt);
            }
        }
        // The sealed segment must end at `R1` for recovery: a frame that was
        // not committed and that a failed cut left past the end is cut
        // first, durably, or the rotation is refused.
        self.settle_cut()?;
        self.points
            .pass(StorePoint::Sealing)
            .map_err(OpenError::WriterLock)?;
        // A failed seal leaves either header, both valid: the log stays
        // the one appended to.
        seal_segment(&self.wal).map_err(OpenError::WriterLock)?;
        let next_base = self.store.revision;
        let next = match self.create_next_segment(self.store.ledger.incarnation(), next_base) {
            Ok(next) => next,
            Err(NextFailure::NotNamed(error)) => return Err(error),
            Err(NextFailure::Unexplained) => {
                self.stalled = true;
                return Err(OpenError::Corrupt);
            }
        };
        // From here every frame goes to `.mlog.next`: `.mlog` must reach
        // `R1` exactly for recovery, so nothing is appended to it again.
        self.dir_sync_due |= !next.synced;
        let sealed_len = self.wal_len;
        self.wal = next.file;
        self.footer_key = next.key;
        self.wal_len = WAL_HEADER_LEN;
        self.wal_alloc_len = WAL_HEADER_LEN;
        self.wal_base_rev = next_base;
        self.rotation = Some(Rotation {
            sealed_len,
            next_id: next.id,
            checkpoint: Checkpoint::Pending {
                state: Arc::new(self.store.share_for_file()),
                retry_at: 0,
            },
        });
        Ok(())
    }

    /// Creates `.mlog.next` based at `base_revision`: header synced under a
    /// temporary name, renamed into place, directory synced. The file is
    /// kept open: it is never reopened by name. An error of the rename is
    /// reconciled by identity: it is no proof that the rename did not
    /// happen.
    fn create_next_segment(
        &mut self,
        incarnation: StoreIncarnation,
        base_revision: u64,
    ) -> Result<NextSegment, NextFailure> {
        let key = fresh_footer_key().map_err(NextFailure::NotNamed)?;
        let tmp = wal_temp_path(&self.at.temp_dir);
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts
            .open(&tmp)
            .map_err(|e| NextFailure::NotNamed(OpenError::WriterLock(e)))?;
        let header = encode_wal_header(incarnation, base_revision, &key);
        let written = {
            #[cfg(unix)]
            let secured = file.set_permissions(Permissions::from_mode(0o600));
            #[cfg(not(unix))]
            let secured = Ok(());
            secured
                .and_then(|()| file.write_all(&header))
                .and_then(|()| file.sync_all())
        }
        .and_then(|()| self.points.pass(StorePoint::NextWritten));
        let (written, id) = match written.and_then(|()| descriptor_id(&file)) {
            Ok(id) => (Ok(()), id),
            Err(error) => (Err(error), None),
        };
        if let Err(error) = written {
            drop(file);
            let _ = remove_file(&tmp);
            return Err(NextFailure::NotNamed(OpenError::WriterLock(error)));
        }
        // The temporary name must name the file written, and `.mlog.next`
        // nothing: a file there is someone else's and is not replaced.
        if !still_names(&tmp, id) {
            return Err(NextFailure::Unexplained);
        }
        let renamed = rename_no_replace(&tmp, &self.next_path)
            .and_then(|()| self.points.pass(StorePoint::NextRenamed));
        // Reconciled by the identity of the descriptor kept, whatever the
        // rename reported: frames appended to a file `.mlog.next` does not
        // name would lie where no name leads, and a crash would lose them.
        match renamed {
            // The rename took effect.
            _ if names(&self.next_path, id) => {}
            Err(error) if names_nothing(&self.next_path) && names(&tmp, id) => {
                drop(file);
                let _ = remove_file(&tmp);
                return Err(NextFailure::NotNamed(OpenError::WriterLock(error)));
            }
            _ => return Err(NextFailure::Unexplained),
        }
        let synced = self.points.pass(StorePoint::NextDirSync).is_ok()
            && sync_parent_dir(&self.next_path).is_ok();
        Ok(NextSegment {
            file,
            key: FooterKey::new(&key),
            id,
            synced,
        })
    }

    /// Renames the synced image over `<path>` and syncs the directory.
    /// The image is the file of the descriptor it was synced through
    /// (`image_id`), never what its name holds: its name must name that
    /// file just before the rename and `<path>` must name it after, or
    /// nothing more is done (see `rename_pinned` for why the check is made
    /// around the rename). An error of the rename is reconciled by that
    /// identity.
    fn install_image(&mut self, image: &PreparedImage) -> Install {
        let tmp = image.path.as_path();
        // Without the identity nothing below can be checked: not installed,
        // a failed attempt, both segments kept.
        let id = match image_id(&mut self.points, image) {
            Ok(id) => id,
            Err(error) => {
                let _ = remove_file(tmp);
                return Install::NotInstalled(OpenError::WriterLock(error));
            }
        };
        if !still_names(tmp, id) {
            return Install::Unexplained;
        }
        let prepared = remove_state_sidecars(&self.at.path, &self.at.lease).and_then(|()| {
            self.points
                .pass(StorePoint::ImageWritten)
                .map_err(OpenError::WriterLock)
        });
        if let Err(error) = prepared {
            let _ = remove_file(tmp);
            return Install::NotInstalled(error);
        }
        let _ = self.points.pass(StorePoint::CheckpointRenaming);
        if !still_names(tmp, id) {
            // Replaced or removed since it was synced: not installed.
            return Install::Unexplained;
        }
        let renamed = std::fs::rename(tmp, &self.at.path)
            .and_then(|()| self.points.pass(StorePoint::CheckpointRenamed));
        match renamed {
            Ok(()) if still_names(&self.at.path, id) => {}
            // Reported failed, it took effect.
            Err(_) if names(&self.at.path, id) => {}
            Err(error) if names(tmp, id) => {
                let _ = remove_file(tmp);
                return Install::NotInstalled(OpenError::WriterLock(error));
            }
            _ => return Install::Unexplained,
        }
        self.at.id = id;
        let synced = self.points.pass(StorePoint::CheckpointDirSync).is_ok()
            && sync_parent_dir(&self.at.path).is_ok();
        Install::Installed { synced }
    }

    /// Writes and installs a checkpoint of the current state at `<path>`, on
    /// this thread.
    fn write_checkpoint(&mut self) -> Result<(), OpenError> {
        if self.at.contents == Contents::OnFile {
            self.settle_directory()?;
            // An attempt that failed left what it was to write: nothing is
            // committed until the repair is done.
            let state = (self.repair_state.take()).unwrap_or_else(|| self.store.share_for_file());
            let points = &mut self.points;
            match self.at.take_changes(&state, |point| points.pass(point)) {
                Ok(brought) => self.store.file_holds(brought),
                Err(error) => {
                    self.repair_state = Some(state);
                    return Err(error);
                }
            }
            return Ok(());
        }
        let state = self.store.share_for_file();
        let image = self.at.image(&state)?;
        self.install_prepared(&image)
    }

    /// Starts the worker that writes `state`: its changes into `<path>`, or an
    /// image where that file cannot take them, held by a reader for one, or
    /// where they are more to write, unless the contents are in that file alone.
    /// It holds a share of the lease until it ends; it renames nothing.
    fn spawn_image(&mut self, state: &Arc<StateView>) -> Result<ImageWorker, OpenError> {
        let on_file = self.at.contents == Contents::OnFile;
        let changes_due = on_file
            || state.changed().is_some()
                && names(&self.at.path, self.at.id)
                && self.points.pass(StorePoint::ChangesDue).is_ok();
        if changes_due {
            // The names the checkpoint relies on are durable before it is.
            self.settle_directory()?;
        }
        let at = self.at.clone();
        #[cfg(feature = "log-write-points")]
        let changes = self.changes_gate.clone();
        #[cfg(feature = "log-write-points")]
        let gate = self.image_gate.clone();
        #[cfg(feature = "log-write-points")]
        let teardown = self.teardown_gate.clone();
        let steps = Progress::default();
        let watched = steps.clone();
        let image = move |state: &StateView| {
            watched.watch(|| {
                #[cfg(feature = "log-write-points")]
                if let Some(gate) = gate {
                    gate();
                }
                let pass = |point| {
                    #[cfg(feature = "log-write-points")]
                    if let Some(changes) = &changes {
                        return changes(point);
                    }
                    let _ = point;
                    Ok(())
                };
                if changes_due {
                    let taken = at.take_changes(state, pass);
                    // The file has contents that an image would lack.
                    if taken.is_ok() || on_file {
                        return taken.map(Written::Changes);
                    }
                }
                at.image(state).map(Written::Image)
            })
        };
        let after = move |unsent: Option<ImageResult>| {
            if let Some(Ok(Written::Image(image))) = unsent {
                // The store is gone: its image is not installed.
                let _ = remove_file(&image.path);
            }
            #[cfg(feature = "log-write-points")]
            if let Some(teardown) = teardown {
                teardown();
            }
        };
        let (worker, result) =
            handover::start(state, image, after).map_err(OpenError::WriterLock)?;
        Ok((worker, ImageDone { result, steps }))
    }

    /// Installs the synced image `tmp` at `<path>`, or removes it.
    fn install_prepared(&mut self, image: &PreparedImage) -> Result<(), OpenError> {
        // The names the checkpoint relies on are durable before it is.
        if let Err(error) = self.settle_directory() {
            let _ = remove_file(&image.path);
            return Err(error);
        }
        match self.install_image(image) {
            Install::Installed { synced } => {
                self.dir_sync_due |= !synced;
                Ok(())
            }
            Install::NotInstalled(error) => Err(error),
            Install::Unexplained => {
                self.stalled = true;
                Err(OpenError::Corrupt)
            }
        }
    }

    /// Advances a rotation in progress: starts the worker of its image when
    /// due, installs the image once the worker finished, then promotes
    /// `.mlog.next`. Only `Advance::Join` (the explicit checkpoint) waits
    /// for the worker; otherwise nothing here waits.
    fn advance_rotation(&mut self, mode: Advance) -> Result<(), OpenError> {
        // Attempts made at the cap commit nothing: the threads of ended
        // workers are released here too, not only after a commit.
        self.reap_workers();
        let total = self.wal_len();
        let Some(mut rotation) = self.rotation.take() else {
            return Ok(());
        };
        // A panic in a step puts the rotation back before it unwinds, so
        // that `Drop` still joins a worker that is writing its image.
        let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.step_rotation(&mut rotation, total, mode)
        }));
        let step = match step {
            Ok(step) => step,
            Err(panic) => {
                self.rotation = Some(rotation);
                std::panic::resume_unwind(panic);
            }
        };
        if !matches!(step, Ok(true)) {
            self.rotation = Some(rotation);
        }
        step.map(|_| ())
    }

    /// `Ok(true)` once `.mlog.next` is the log.
    fn step_rotation(
        &mut self,
        rotation: &mut Rotation,
        total: u64,
        mode: Advance,
    ) -> Result<bool, OpenError> {
        loop {
            match &rotation.checkpoint {
                Checkpoint::Pending { state, retry_at } => {
                    if mode == Advance::Background
                        && total < *retry_at
                        && self.retry_after.is_some_and(|at| Instant::now() < at)
                    {
                        return Ok(false);
                    }
                    let state = Arc::clone(state);
                    match self.spawn_image(&state) {
                        Ok((worker, done)) => {
                            rotation.checkpoint = Checkpoint::Writing {
                                state,
                                worker,
                                done,
                            };
                            let _ = self.points.pass(StorePoint::WorkerStarted);
                        }
                        Err(error) => {
                            rotation.checkpoint = Checkpoint::Pending {
                                state,
                                retry_at: self.retry_at(rotation.sealed_len, total),
                            };
                            self.checkpoint_failed(&error);
                            return Err(error);
                        }
                    }
                }
                Checkpoint::Writing { done, .. } => {
                    // The worker's result, read where it is published: at
                    // once after a commit, at most `CAP_WORKER_WAIT` at the
                    // cap, as long as it takes for the explicit checkpoint.
                    // The thread itself is never joined here: it may still
                    // be tearing down after its result was sent.
                    use mpsc::{RecvTimeoutError, TryRecvError};
                    let published = match mode {
                        Advance::Background => match done.result.try_recv() {
                            Ok(result) => Some(Ok(result)),
                            Err(TryRecvError::Empty) => None,
                            Err(TryRecvError::Disconnected) => Some(Err(())),
                        },
                        Advance::AtCap => {
                            let wait = CAP_WORKER_WAIT;
                            #[cfg(feature = "log-write-points")]
                            {
                                self.cap_wait_asked = Some(wait);
                            }
                            match done.result.recv_timeout(wait) {
                                Ok(result) => Some(Ok(result)),
                                Err(RecvTimeoutError::Timeout) => None,
                                Err(RecvTimeoutError::Disconnected) => Some(Err(())),
                            }
                        }
                        Advance::Join => Some(done.wait().map_err(|_| ())),
                    };
                    let Some(published) = published else {
                        return Ok(false);
                    };
                    let Checkpoint::Writing { state, worker, .. } =
                        std::mem::replace(&mut rotation.checkpoint, Checkpoint::Installed)
                    else {
                        unreachable!("matched above");
                    };
                    // Joined later, off the request path (`reap_workers`).
                    self.ended_workers.push(worker);
                    self.image_joined();
                    let installed = match published {
                        Ok(Ok(Written::Image(image))) => self.install_prepared(&image),
                        Ok(Ok(Written::Changes(brought))) if names(&self.at.path, self.at.id) => {
                            self.stats.changes += 1;
                            self.store.file_holds(brought);
                            Ok(())
                        }
                        Ok(Ok(Written::Changes(_))) => Err(state_replaced()),
                        Ok(Err(error)) => Err(error),
                        Err(()) => {
                            // Its image, if it made one, is left behind.
                            remove_leftover_temps(&self.at.temp_dir);
                            Err(OpenError::WriterLock(std::io::Error::other(
                                "checkpoint_worker_panicked",
                            )))
                        }
                    };
                    match installed {
                        Ok(()) => self.ended_workers.extend(handover::free(state)),
                        Err(error) => {
                            // An attempt writes the whole state: the next
                            // one waits for as much log again.
                            rotation.checkpoint = Checkpoint::Pending {
                                state,
                                retry_at: self.retry_at(rotation.sealed_len, total),
                            };
                            self.checkpoint_failed(&error);
                            return Err(error);
                        }
                    }
                }
                Checkpoint::Installed => {
                    if let Err(error) = self.promote(rotation) {
                        self.note_step_failure(&error);
                        return Err(error);
                    }
                    // The rotation ends here, through its repair or not: a
                    // run of failures ends with it.
                    self.end_failure_run();
                    return Ok(true);
                }
            }
        }
    }

    /// Where the rotation stands, for the statistics.
    fn rotation_phase(&self) -> u8 {
        match self.rotation.as_ref().map(|r| &r.checkpoint) {
            None => 0,
            Some(Checkpoint::Pending { .. }) => 1,
            Some(Checkpoint::Writing { .. }) => 2,
            Some(Checkpoint::Installed) => 3,
        }
    }

    /// When a failed attempt is made again: once the log grew by the
    /// threshold, and at the latest when `.mlog.next` reaches its cap, so
    /// that only an attempt that fails again or is slower than the log
    /// makes a frame wait or be refused there.
    fn retry_at(&self, sealed_len: u64, total: u64) -> u64 {
        let cap = sealed_len.saturating_add(self.checkpoint_bytes.saturating_mul(2));
        total.saturating_add(self.checkpoint_bytes).min(cap)
    }

    fn checkpoint_failed(&mut self, error: &OpenError) {
        self.stats.failures += 1;
        self.retry_after = Some(Instant::now() + self.retry_pause());
        self.note_failure_run(error);
    }

    /// Reported once per run of failures, with the cause of its first.
    fn note_failure_run(&mut self, error: &OpenError) {
        if !self.image_failed {
            self.image_failed = true;
            let cause = error.read_error().code();
            self.failure_notice = Some(cause);
            self.failure_cause = Some(cause);
        }
    }

    /// A checkpoint could not be begun, or a repair not made: reported as a
    /// failed one. A stall and a directory sync still due have their own
    /// reports.
    fn note_not_begun(&mut self, error: &OpenError) {
        if !self.stalled && !self.sync_failure_reported {
            self.note_failure_run(error);
        }
    }

    /// Whether the frame that would end the segment appended to at
    /// `needed_end` may be written. Under a rotation, `.mlog.next` holds at
    /// most `2 × checkpoint_bytes` (one frame may cross the line): there the
    /// writer takes the remaining steps of the rotation first, without ever
    /// waiting for the worker. While the worker is still writing the image
    /// the frame is refused at once (the backpressure of a checkpoint
    /// slower than the log), the episode reported once
    /// (`take_checkpoint_stall_notice`); a finished image is installed and
    /// `.mlog.next` promoted, then the frame is written; a failed checkpoint
    /// is attempted at most once per `CHECKPOINT_RETRY_AFTER` and the frame
    /// refused meanwhile. A refused frame is answered as a failed write
    /// (`Commit` unknown for a command) although it was not written: the
    /// store contract has no other answer for "not written" than
    /// `FailingMedium`, which means a medium declared failing, and the
    /// runtime treats every unknown cause alike. Disk use stays below the
    /// sealed segment, the cap and one frame, a preallocation chunk, one
    /// image and the sort of one of its indexes.
    fn within_cap(&mut self, needed_end: u64) -> bool {
        // Temporary when refused below for a recoverable cause: an image
        // still being written, or a failed image whose retry is due, with
        // no directory sync owed. A failed promotion, a stall or a repair
        // is not.
        self.cap_temporary = false;
        let cap = self.checkpoint_bytes.saturating_mul(2);
        if self.wal_len < cap || needed_end <= cap {
            return true;
        }
        let Some(rotation) = self.rotation.as_ref() else {
            return true;
        };
        if matches!(rotation.checkpoint, Checkpoint::Pending { .. })
            && self.retry_after.is_some_and(|at| Instant::now() < at)
        {
            self.stats.cap_refusals += 1;
            self.cap_temporary = !self.dir_sync_due;
            self.note_refusing();
            return false;
        }
        let started = Instant::now();
        let advanced = self.advance_rotation(Advance::AtCap);
        if matches!(
            self.rotation.as_ref().map(|r| &r.checkpoint),
            Some(Checkpoint::Writing { .. })
        ) {
            // Still writing when it was looked at: not waited for. Behind
            // a failed attempt, its episode is not reported as recovering
            // by itself: the failure is (`take_checkpoint_failure_notice`,
            // `take_refusal_notice`).
            self.cap_temporary = true;
            self.note_refusing();
            if !self.image_stall {
                self.image_stall = true;
                if !self.image_failed {
                    self.image_stalls_unreported = self.image_stalls_unreported.saturating_add(1);
                }
            }
            self.stats.cap_stalls += 1;
            self.stats.cap_refusals += 1;
            return false;
        }
        let done = advanced.is_ok() && self.rotation.is_none();
        let s = &mut self.stats;
        record(
            &mut s.cap_waits,
            &mut s.cap_wait_us_total,
            &mut s.cap_wait_us_max,
            elapsed_us(started),
        );
        if !done {
            self.stats.cap_refusals += 1;
            // A failed image back to its retry is recoverable; a failed
            // promotion (the checkpoint installed) is not.
            self.cap_temporary = matches!(
                self.rotation.as_ref().map(|r| &r.checkpoint),
                Some(Checkpoint::Pending { .. })
            ) && !self.dir_sync_due;
            if self.cap_temporary {
                self.note_refusing();
            }
        }
        done
    }

    /// A frame was refused at the cap for a recoverable cause: during a
    /// run of failed images, the refusal is reported
    /// (`take_refusal_notice`).
    fn note_refusing(&mut self) {
        if self.image_failed {
            self.refusing = true;
        }
    }

    /// A run of failures ended (a rotation completed, a repair made): its
    /// end is reported once, and the reports of its refusal stop.
    fn end_failure_run(&mut self) {
        if self.image_failed {
            self.recovery_unreported = true;
        }
        self.image_failed = false;
        self.refusing = false;
        self.refusal_started = None;
        self.refusal_report_at = None;
        self.failure_cause = None;
    }

    /// Joins a worker still writing an image and removes the image: the
    /// store dropped leaves the pair a crash would leave, which recovery
    /// completes. The worker's share of the lease ends before the store's.
    fn join_worker(&mut self) {
        let Some(rotation) = self.rotation.as_mut() else {
            return;
        };
        if !matches!(rotation.checkpoint, Checkpoint::Writing { .. }) {
            return;
        }
        let Checkpoint::Writing {
            state,
            worker,
            done,
        } = std::mem::replace(&mut rotation.checkpoint, Checkpoint::Installed)
        else {
            unreachable!("matched above");
        };
        match done.wait() {
            Ok(Ok(Written::Image(image))) => {
                let _ = remove_file(&image.path);
            }
            Ok(Ok(Written::Changes(_)) | Err(_)) => {}
            Err(_) => remove_leftover_temps(&self.at.temp_dir),
        }
        rotation.checkpoint = Checkpoint::Pending { state, retry_at: 0 };
        self.image_joined();
        self.ended_workers.push(worker);
    }

    /// Forgets the threads of ended workers that have finished; never
    /// waits. `Drop` joins the others.
    fn reap_workers(&mut self) {
        self.ended_workers.retain(|worker| !worker.is_finished());
    }

    /// Renames `.mlog.next` over `.mlog`, once the checkpoint that
    /// supersedes `.mlog` is durable, and syncs the directory.
    fn promote(&mut self, rotation: &Rotation) -> Result<(), OpenError> {
        self.settle_directory()?;
        self.points
            .pass(StorePoint::Promoting)
            .map_err(OpenError::WriterLock)?;
        // Only the file appended to is promoted: another one at
        // `.mlog.next` is someone else's, and is neither moved nor
        // overwritten.
        if !names(&self.next_path, rotation.next_id) {
            self.stalled = true;
            return Err(OpenError::Corrupt);
        }
        let renamed = std::fs::rename(&self.next_path, &self.wal_path)
            .and_then(|()| self.points.pass(StorePoint::PromotedRenamed));
        // Reconciled by identity whatever the rename reported: a success is
        // no proof that `.mlog` names the file appended to.
        if names(&self.wal_path, rotation.next_id) && names_nothing(&self.next_path) {
            // The rename took effect.
        } else if names(&self.next_path, rotation.next_id) {
            // Not done: attempted again later.
            return Err(OpenError::WriterLock(renamed.err().unwrap_or_else(|| {
                std::io::Error::other("log_promotion_not_done")
            })));
        } else if renamed.is_ok() && names_nothing(&self.next_path) {
            // Reported done, but `.mlog` does not name the file appended
            // to (or its identity cannot be read): the frames since `R1`
            // may lie in a file no name leads to. The whole state is
            // checkpointed and a fresh log rooted there (`repair_now`),
            // before any other frame is written. A file left at
            // `.mlog.next` is no state the store leaves: a stall below.
            self.compact_at = self.checkpoint_bytes;
            self.repair = Some(Repair::Checkpoint);
            return Ok(());
        } else {
            self.stalled = true;
            return Err(OpenError::Corrupt);
        }
        self.compact_at = self.checkpoint_bytes;
        // A rotation completed: a run of failures is over.
        self.end_failure_run();
        if self.sync_failure_reported {
            // A reported run of failures ends: its end is reported too.
            self.recovery_unreported = true;
        }
        self.sync_failure_reported = false;
        // The checkpoint is durable. A failed sync here leaves the directory
        // sync due: no frame is written, so none acknowledged, until it
        // succeeds (`settle_directory`), since the frames appended from now
        // on must be reachable by the durable name `.mlog`.
        let promoted_sync = self.points.sync(StorePoint::PromotedDirSync, || {
            sync_parent_dir(&self.wal_path)
        });
        if let Err(error) = promoted_sync {
            self.dir_sync_due = true;
            self.note_step_failure(&error);
        }
        Ok(())
    }

    /// The repair due before a frame. An attempt of its checkpoint writes
    /// the whole state: once one failed, the next is made at the first
    /// frame after `CHECKPOINT_RETRY_AFTER`, and the frames before are
    /// refused. Once the checkpoint is made, the fresh log alone is
    /// attempted again at every frame: it costs one small file.
    fn repair_paced(&mut self) -> Result<(), OpenError> {
        if self.repair == Some(Repair::Checkpoint)
            && self.repair_after.is_some_and(|at| Instant::now() < at)
        {
            return Err(OpenError::WriterLock(std::io::Error::other(
                "log_repair_pending",
            )));
        }
        self.repair_now()
    }

    /// Repairs the log: checkpoints the whole state at the current revision,
    /// durably, then replaces `.mlog` with a fresh log rooted there.
    fn repair_now(&mut self) -> Result<(), OpenError> {
        let repaired = self.repair_steps();
        if let Err(error) = &repaired {
            self.stats.failures += 1;
            self.note_not_begun(error);
            if self.repair == Some(Repair::Checkpoint) {
                self.repair_after = Some(Instant::now() + CHECKPOINT_RETRY_AFTER);
            }
        } else {
            self.repair_after = None;
        }
        repaired
    }

    fn repair_steps(&mut self) -> Result<(), OpenError> {
        if self.repair == Some(Repair::Checkpoint) {
            self.write_checkpoint()?;
            // The fresh log claims that checkpoint: it is durable first.
            self.settle_directory()?;
            self.repair = Some(Repair::Log);
        }
        if self.repair == Some(Repair::Log) {
            let revision = self.store.revision;
            let incarnation = self.store.ledger.incarnation();
            let (wal, footer_key) = write_fresh_wal_atomic(
                &mut self.points,
                &self.at.temp_dir,
                &self.wal_path,
                incarnation,
                revision,
            )?;
            self.wal = wal;
            self.footer_key = footer_key;
            self.wal_len = WAL_HEADER_LEN;
            self.wal_alloc_len = WAL_HEADER_LEN;
            self.cut_pending = false;
            self.wal_base_rev = revision;
            self.compact_at = self.checkpoint_bytes;
            self.repair = None;
            // The whole state is checkpointed and a log rooted there: a
            // run of failures is over.
            self.end_failure_run();
        }
        Ok(())
    }

    fn ensure_preallocated(&mut self, needed_end: u64) -> std::io::Result<()> {
        let required = needed_end.saturating_add(4);
        if required <= self.wal_alloc_len {
            return Ok(());
        }
        let chunk = self
            .wal_alloc_len
            .clamp(MIN_PREALLOC_CHUNK, MAX_PREALLOC_CHUNK);
        let cap = self.checkpoint_bytes.max(required);
        // The file is longer than its allocated length only when a cut
        // failed: the bytes it left are zero-filled with the rest.
        let target = required
            .max(self.wal_alloc_len.saturating_add(chunk).min(cap))
            .max(self.wal.metadata()?.len());
        self.wal.seek(SeekFrom::Start(self.wal_alloc_len))?;
        let zeros = [0u8; 65_536];
        let mut written = self.wal_alloc_len;
        while written < target {
            let n = usize::try_from((target - written).min(zeros.len() as u64)).unwrap_or(65_536);
            self.wal.write_all(&zeros[..n])?;
            written += n as u64;
        }
        self.wal.sync_all()?;
        self.wal_alloc_len = target;
        self.cut_pending = false;
        Ok(())
    }

    /// After a committed frame: advances a rotation in progress, or starts
    /// one when the log reached its threshold. The commit that brought the
    /// log here is synchronised and stays valid whatever happens here.
    fn maybe_compact(&mut self) {
        self.store.let_some_go();
        self.reap_workers();
        if self.rotation.is_some() {
            let before = self.rotation_phase();
            let started = Instant::now();
            let _ = self.advance_rotation(Advance::Background);
            if self.repair.is_some() {
                let _ = self.repair_now();
            }
            if self.rotation_phase() != before {
                let s = &mut self.stats;
                record(
                    &mut s.harvests,
                    &mut s.harvest_us_total,
                    &mut s.harvest_us_max,
                    elapsed_us(started),
                );
            }
            return;
        }
        if self.wal_len < self.compact_at {
            return;
        }
        let started = Instant::now();
        let rotated = self.start_rotation();
        if self.rotation.is_some() {
            let s = &mut self.stats;
            record(
                &mut s.rotations,
                &mut s.rotation_us_total,
                &mut s.rotation_us_max,
                elapsed_us(started),
            );
        }
        if let Err(error) = &rotated
            && self.repair.is_none()
        {
            // The log goes on growing: the operator hears of it now, not at
            // the stop or the start that needs the checkpoint.
            self.stats.failures += 1;
            self.note_not_begun(error);
        }
        if rotated.is_err() || self.rotation.is_none() {
            // A rotation that could not start waits for as much log again.
            self.compact_at = self.wal_len.saturating_add(self.checkpoint_bytes);
            return;
        }
        // The worker writes the image; the writer goes on committing.
        let _ = self.advance_rotation(Advance::Background);
    }

    fn prepare_frame(&mut self, record_count: u16, write_body: impl FnOnce(&mut Vec<u8>)) {
        self.encode_buf.clear();
        self.encode_buf.extend_from_slice(&0u32.to_be_bytes());
        self.encode_buf
            .extend_from_slice(&record_count.to_be_bytes());
        write_body(&mut self.encode_buf);
        // Finalized in `flush_prepared_frame` once `self.wal_len` is settled
        // after any pending WAL rotation.
        finish_frame_with(&mut self.encode_buf, crc32c);
    }

    /// Whether recovery accepts the prepared frame: `replay_wal` reads no
    /// body longer than `MAX_FRAME_BYTES`.
    fn prepared_frame_is_readable(&self) -> bool {
        self.encode_buf.len() >= FRAME_OVERHEAD as usize
            && self.encode_buf.len() - FRAME_OVERHEAD as usize <= MAX_FRAME_BYTES
    }

    /// Appends the prepared frame to `.mlog` and calls `sync_data()`.
    /// On any I/O failure (or `Durability::Failing`), cuts `.mlog` back to
    /// `prev_len`. A frame recovery would refuse is never written, nothing is
    /// written to a log under repair, and no frame is acknowledged before
    /// every rename it relies on is durable.
    ///
    /// The error is the answer to a page of a purge or of an expiry sweep,
    /// or to a clock checkpoint: `Unavailable`, sent again later, when the
    /// frame was refused at the cap, or found no room and was cut off the
    /// log again; `Io` when the cut failed, the frame being then perhaps in
    /// the file, when the medium failed otherwise, and for a stall, a repair
    /// or a directory sync owed.
    fn flush_prepared_frame(&mut self) -> Result<u64, ReadError> {
        self.cap_refused = false;
        if self.durability == Durability::Failing
            || !self.prepared_frame_is_readable()
            || self.stalled
            || (self.repair.is_some() && self.repair_paced().is_err())
            || self.settle_directory().is_err()
        {
            return Err(ReadError::Io);
        }
        let prev_len = self.wal_len;
        stamp_frame_tag(&mut self.encode_buf, prev_len, |pos, body_len| {
            self.footer_key.footer_tag(pos, body_len)
        });
        let frame_len = self.encode_buf.len() as u64;
        let needed_end = prev_len.saturating_add(frame_len);
        // Completing the rotation at the cap can leave a repair due (the
        // frame, prepared for the file before it, is not written) or the
        // directory sync of the promotion due (settled first, as above).
        if self.rotation.is_some() {
            let within = self.within_cap(needed_end);
            if !within || self.repair.is_some() || self.settle_directory().is_err() {
                // Temporary only when the cap was the cause: a stall or a
                // repair met on the way is not.
                self.cap_refused =
                    !within && self.cap_temporary && !self.stalled && self.repair.is_none();
                if !within && !self.cap_refused {
                    // Refused at the cap for a cause that is not the
                    // recoverable refusal reported every 30 s (it has its
                    // own report): that report stops; a later recoverable
                    // refusal is reported from its entry again.
                    self.refusing = false;
                    self.refusal_started = None;
                    self.refusal_report_at = None;
                }
                self.encode_buf.clear();
                return Err(if self.cap_refused {
                    ReadError::Unavailable
                } else {
                    ReadError::Io
                });
            }
        }
        #[cfg(feature = "log-write-points")]
        if let Some(hook) = self.write_hook.as_mut() {
            hook(LogWritePoint::BeforeAppend);
        }
        let write_ok = self
            .ensure_preallocated(needed_end)
            .and_then(|()| self.wal.seek(SeekFrom::Start(prev_len)))
            .and_then(|_| self.wal.write_all(&self.encode_buf))
            .and_then(|()| {
                #[cfg(feature = "log-write-points")]
                if let Some(hook) = self.write_hook.as_mut() {
                    hook(LogWritePoint::BeforeSync);
                }
                self.wal.sync_data()
            })
            .and_then(|()| self.points.pass(StorePoint::FrameSynced));
        #[cfg(feature = "log-write-points")]
        if write_ok.is_ok()
            && let Some(hook) = self.write_hook.as_mut()
        {
            hook(LogWritePoint::AfterSync);
        }
        if self.encode_buf.capacity() > ENCODE_BUF_SHRINK_THRESHOLD {
            self.encode_buf = Vec::new();
        } else {
            self.encode_buf.clear();
        }
        match write_ok {
            Ok(()) => {
                self.wal_len = needed_end;
                Ok(prev_len)
            }
            Err(error) => {
                self.rollback_wal_to(prev_len);
                let no_room = error.kind() == std::io::ErrorKind::StorageFull;
                Err(if no_room && !self.cut_pending {
                    ReadError::Unavailable
                } else {
                    ReadError::Io
                })
            }
        }
    }

    /// Ends the log at `prev_len`. The cut of the file is an attempt: what
    /// it leaves is beyond the allocated length, and `ensure_preallocated`
    /// zero-fills it before another frame is written; a rotation cuts it
    /// again before the seal (`cut_pending`).
    fn rollback_wal_to(&mut self, prev_len: u64) {
        self.cut_pending = self
            .points
            .pass(StorePoint::FrameCut)
            .and_then(|()| self.wal.set_len(prev_len))
            .and_then(|()| self.wal.sync_all())
            .is_err();
        self.wal_len = prev_len;
        self.wal_alloc_len = prev_len;
    }

    /// What the store answers to `commands`, in turn, while the medium
    /// fails: the store applies them as on a failing medium, so a command
    /// that needs a write writes nothing and is answered `FailingMedium`,
    /// and one that needs none (no room for its receipt, a failed read) is
    /// answered for its own cause. No frame is written.
    fn on_failing_medium(&mut self, commands: &[&Command]) -> Vec<Applied> {
        self.store.durability = Durability::Failing;
        let replies = commands.iter().map(|c| self.store.apply(c)).collect();
        self.store.durability = Durability::Available;
        replies
    }

    /// Applies up to [`LOG_MAX_GROUP`] commands in one `fdatasync`ed WAL frame.
    ///
    /// Read-only groups execute without disk I/O (even under
    /// `Durability::Failing`); groups that need a write either commit durably
    /// as one atomic frame or leave state untouched and answer
    /// `PendingOrUnknown` for every member.
    ///
    /// Three exceptions: a group whose frame would exceed `MAX_FRAME_BYTES`
    /// is committed as two groups, the first half before the second; so is
    /// one with a retained replay after a member that may change what it
    /// serves, split before the replay; and while a
    /// purge is under way, the members of a group with a claim or a
    /// consumption its fence may refuse are committed one by one.
    pub fn apply_group(&mut self, commands: &[&Command]) -> Result<Vec<Applied>, GroupRefused> {
        if commands.len() > LOG_MAX_GROUP {
            return Err(GroupRefused::TooLarge {
                commands: commands.len(),
                max: LOG_MAX_GROUP,
            });
        }
        match commands {
            [] => return Ok(Vec::new()),
            [only] => return Ok(vec![self.apply(only)]),
            _ => {}
        }
        let mut to_log: Vec<&Command> = Vec::new();
        for &cmd in commands {
            if !self.store.command_needs_no_write(cmd) {
                to_log.push(cmd);
            }
        }
        if to_log.is_empty() {
            return Ok(commands.iter().map(|c| self.store.apply(c)).collect());
        }
        if self.durability == Durability::Failing {
            let replies = self.on_failing_medium(commands);
            return Ok(crate::collapse_on_failing_medium(replies));
        }
        if to_log
            .iter()
            .any(|command| self.store.may_be_fenced(command.recipe.get()))
        {
            // Whether the fence refuses a member, which decides its record,
            // depends on the state the members before it leave.
            return Ok(commands.iter().map(|command| self.apply(command)).collect());
        }
        // What a replay serves is read on the state before the group: it
        // holds as long as no member before it changes that.
        if let Some(at) = self.first_replay_after_a_change(commands) {
            return self.apply_in_two(commands, at);
        }
        let ruled: Result<Vec<(&Command, Ruling)>, UnknownCause> = to_log
            .iter()
            .filter(|command| replaying_session(command.recipe.get()).is_some())
            .map(|command| Ok((*command, self.store.ruling(command.recipe.get())?)))
            .collect();
        let Ok(ruled) = ruled else {
            // One of them cannot be read: the others do not depend on it.
            return Ok(commands.iter().map(|command| self.apply(command)).collect());
        };
        if let Some(at) = first_conflicting_member(commands, &to_log) {
            // Both members are valid against the state before the group,
            // but the first one written settles the operation and the
            // second is then refused as a violation, which recovery reads
            // as damage. The group is committed as two, split before the
            // second: what the caller would have seen had it presented
            // them apart.
            return self.apply_in_two(commands, at);
        }
        let count = u16::try_from(to_log.len()).expect("LOG_MAX_GROUP fits in u16");
        self.prepare_frame(count, |buf| {
            let mut ruled = ruled.iter().peekable();
            for cmd in &to_log {
                match ruled.next_if(|(of, _)| std::ptr::eq(*of, *cmd)) {
                    Some((_, ruling)) => encode_ruled_record(buf, cmd, ruling),
                    None => encode_command_record(buf, cmd),
                }
            }
        });
        if !self.prepared_frame_is_readable() {
            // The group is committed as two, in order, each half a frame
            // of its own: what the caller would have seen had it presented
            // two groups. A half reduced to one command that still does
            // not fit is answered unknown by `apply`.
            self.encode_buf.clear();
            return self.apply_in_two(commands, commands.len() / 2);
        }
        let Ok(prev_len) = self.flush_prepared_frame() else {
            let probe = self.on_failing_medium(commands);
            let failing = Applied::unknown(UnknownCause::FailingMedium);
            return Ok(if probe.contains(&failing) {
                vec![Applied::unknown(self.unwritten_cause()); commands.len()]
            } else {
                probe
            });
        };
        let mut any_wrote = false;
        let mut logged = to_log.iter().peekable();
        let mut ruled = ruled.into_iter().peekable();
        let replies: Vec<Applied> = commands
            .iter()
            .map(|c| {
                let in_frame = logged.next_if(|l| std::ptr::eq(**l, *c)).is_some();
                let res = if in_frame {
                    let ruling = ruled.next_if(|(of, _)| std::ptr::eq(*of, *c));
                    let ruling = ruling.map_or(Ruling::AsIs, |(_, ruling)| ruling);
                    self.store.apply_ruled(c, ruling)
                } else {
                    self.store.apply(c)
                };
                // Which members need the frame was decided on the state
                // before the group: no member may turn a settled one into
                // a write.
                debug_assert!(in_frame || !res.wrote(), "a write outside its frame");
                any_wrote |= res.wrote();
                res
            })
            .collect();
        if !any_wrote {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        Ok(replies)
    }

    /// `commands` as two groups, the second from `at`.
    fn apply_in_two(
        &mut self,
        commands: &[&Command],
        at: usize,
    ) -> Result<Vec<Applied>, GroupRefused> {
        let (first, second) = commands.split_at(at);
        let mut replies = self.apply_group(first)?;
        replies.extend(self.apply_group(second)?);
        Ok(replies)
    }

    /// The position in `commands` of the first retained replay after a
    /// member that may change what it serves, if there is one.
    fn first_replay_after_a_change(&self, commands: &[&Command]) -> Option<usize> {
        commands.iter().enumerate().find_map(|(at, command)| {
            let session = replaying_session(command.recipe.get())?;
            commands[..at]
                .iter()
                .any(|earlier| self.store.may_change_replay(earlier.recipe.get(), session))
                .then_some(at)
        })
    }

    /// The fence of a purge (`begin_policy_purge`) stays up until a page
    /// answers that none follow; a refused page leaves it as it is.
    fn fenced_until_last(
        &mut self,
        page: Result<mqttiumd_store_api::PolicyPurgePage, ReadError>,
    ) -> Result<mqttiumd_store_api::PolicyPurgePage, ReadError> {
        if let Ok(page) = &page {
            self.store.purging = page.more;
        }
        page
    }
}

impl Drop for LogStore {
    fn drop(&mut self) {
        self.join_worker();
        for worker in self.ended_workers.drain(..) {
            let _ = worker.join();
        }
    }
}

impl LogStore {
    /// `VolatileStore::set_inline_replays`: the log says how each SUBSCRIBE
    /// was served, and is read whatever the bounds then are.
    pub fn set_inline_replays(&mut self, bounds: InlineBounds) {
        self.store.set_inline_replays(bounds);
    }
}

impl DurableStore for LogStore {
    /// The in-memory store under the log holds the policy.
    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.store.set_access_policy(policy);
    }

    fn begin_policy_purge(&mut self) {
        self.store.begin_policy_purge();
    }

    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        self.store.read_wills(after, limit, budget)
    }

    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        self.store.read_will_of(client)
    }

    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        // Dry-run with Failing durability executes all validation and returns
        // Ok immediately if nothing needs expiration.
        self.store.durability = Durability::Failing;
        let probe = self.store.expire_messages(now, after, limit);
        self.store.durability = Durability::Available;
        match probe {
            Ok(sweep) => return Ok(sweep),
            Err(ReadError::Unavailable) => {}
            Err(err) => return Err(err),
        }
        if self.durability == Durability::Failing {
            return Err(ReadError::Unavailable);
        }
        self.prepare_frame(1, |buf| {
            encode_expire_messages_record(buf, now, after, limit);
        });
        let prev_len = self.flush_prepared_frame()?;
        let rev_before = self.store.revision;
        let res = self.store.expire_messages(now, after, limit);
        if self.store.revision == rev_before {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn checkpoint_session_clock(
        &mut self,
        expected: Option<SessionClockAnchor>,
        reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        if self.store.session_clock != expected {
            return self.store.session_clock.ok_or(ReadError::InvalidData);
        }
        let _ = SessionClockAnchor::advance(self.store.session_clock, reading)?;
        if self.durability == Durability::Failing {
            return Err(ReadError::Unavailable);
        }
        self.prepare_frame(1, |buf| {
            encode_checkpoint_clock_record(buf, expected, reading);
        });
        let prev_len = self.flush_prepared_frame()?;
        let res = self.store.checkpoint_session_clock(expected, reading);
        if res.is_err() {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn collect_receipts(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        self.store.durability = Durability::Failing;
        let probe = self.store.collect_receipts(collection);
        self.store.durability = Durability::Available;
        match probe {
            Ok(ReceiptCollectionReply::PendingOrUnknown) => {}
            other => return other,
        }
        if self.durability == Durability::Failing {
            return Ok(ReceiptCollectionReply::PendingOrUnknown);
        }
        self.prepare_frame(1, |buf| {
            encode_collect_receipts_record(buf, collection);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Ok(ReceiptCollectionReply::PendingOrUnknown);
        };
        let rev_before = self.store.revision;
        let res = self.store.collect_receipts(collection);
        if self.store.revision == rev_before {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn receipt_frontier(&self, origin: ReceiptOrigin) -> Result<Option<ReceiptClosure>, ReadError> {
        self.store.receipt_frontier(origin)
    }

    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        self.store.durability = Durability::Failing;
        let probe = self.store.collect_closed_receipts(collection);
        self.store.durability = Durability::Available;
        match probe {
            Ok(ClosedReceiptReply::PendingOrUnknown) => {}
            other => return other,
        }
        if self.durability == Durability::Failing {
            return Ok(ClosedReceiptReply::PendingOrUnknown);
        }
        self.prepare_frame(1, |buf| {
            encode_collect_closed_receipts_record(buf, collection);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Ok(ClosedReceiptReply::PendingOrUnknown);
        };
        let rev_before = self.store.revision;
        let res = self.store.collect_closed_receipts(collection);
        if self.store.revision == rev_before {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn ledger(&self) -> Result<EpochLedger, ReadError> {
        self.store.ledger()
    }

    fn limits(&self) -> Result<Limits, ReadError> {
        self.store.limits()
    }

    fn open_epoch(&mut self, command: &OpenEpoch) -> Result<OpeningOutcome, ReadError> {
        if !matches!(self.store.ledger.open(command), LedgerOpening::Opens { .. }) {
            return self.store.open_epoch(command);
        }
        self.store.durability = Durability::Failing;
        let probe = self.store.open_epoch(command);
        self.store.durability = Durability::Available;
        let probe_outcome = probe?;
        if self.durability == Durability::Failing {
            return Ok(probe_outcome);
        }
        self.prepare_frame(1, |buf| {
            encode_open_epoch_record(buf, command);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Ok(OpeningOutcome::read(&self.store.ledger, command));
        };
        let rev_before = self.store.revision;
        let res = self.store.open_epoch(command);
        if self.store.revision == rev_before {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn apply(&mut self, command: &Command) -> Applied {
        if self.store.command_needs_no_write(command) {
            return self.store.apply(command);
        }
        if self.durability == Durability::Failing {
            return self.on_failing_medium(std::slice::from_ref(&command))[0];
        }
        let recipe = command.recipe.get();
        let ruling = match self.store.ruling(recipe) {
            Ok(ruling) => ruling,
            Err(cause) => return Applied::unknown(cause),
        };
        self.prepare_frame(1, |buf| {
            encode_ruled_record(buf, command, &ruling);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            let probe = self.on_failing_medium(std::slice::from_ref(&command))[0];
            return if probe == Applied::unknown(UnknownCause::FailingMedium) {
                Applied::unknown(self.unwritten_cause())
            } else {
                probe
            };
        };
        let res = self.store.apply_ruled(command, ruling);
        if !res.wrote() {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn established(&self, operation: OperationId) -> Result<Option<StoreOutcome>, ReadError> {
        self.store.established(operation)
    }

    fn resolve_and_fence(&mut self, operation: OperationId) -> Resolved {
        self.store.durability = Durability::Failing;
        let probe = self.store.resolve_and_fence(operation);
        self.store.durability = Durability::Available;
        if !matches!(probe.outcome, StoreOutcome::PendingOrUnknown) {
            return probe;
        }
        // Distinguish "already lacking receipt capacity/budget" from Failing durability.
        if !self.store.can_fence(operation) {
            return probe;
        }
        if self.durability == Durability::Failing {
            return probe;
        }
        self.prepare_frame(1, |buf| {
            encode_resolve_and_fence_record(buf, operation);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Resolved {
                outcome: StoreOutcome::PendingOrUnknown,
                fenced_now: false,
            };
        };
        let res = self.store.resolve_and_fence(operation);
        if !res.fenced_now {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused> {
        self.store.durability = Durability::Failing;
        let probe = self.store.admin(command.clone());
        self.store.durability = Durability::Available;
        match probe {
            Err(AdminRefused::WriteFailed) => {}
            other => return other,
        }
        if self.durability == Durability::Failing {
            return Err(AdminRefused::WriteFailed);
        }
        self.prepare_frame(1, |buf| {
            encode_admin_record(buf, &command);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Err(AdminRefused::WriteFailed);
        };
        let res = self.store.admin(command);
        if res.is_err() {
            self.rollback_wal_to(prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        self.store.recover_with_budget(cursor, limit, budget)
    }

    fn read_work_within(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        until: Option<DeliveryId>,
        limit: usize,
        bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        self.store
            .read_work_within(session, after, until, limit, bytes)
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        self.store.snapshot_with_budget(budget)
    }

    /// The retained replay of the store it wraps serves under the policy.
    /// The policy is not logged: the page is selected first, then the
    /// identities it ends are, and the replay ends exactly them.
    fn purge_unreadable(
        &mut self,
        policy: &dyn mqttiumd_contract::access::AccessCheck,
        scope: &mqttiumd_store_api::PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<mqttiumd_store_api::PolicyPurgePage, ReadError> {
        let selection = self.store.purge_selection(policy, scope, after, limit)?;
        if selection.removed.is_empty() {
            return self.fenced_until_last(crate::policy_purge::page(selection));
        }
        if self.durability == Durability::Failing {
            return Err(ReadError::Unavailable);
        }
        self.prepare_frame(1, |buf| {
            encode_end_deliveries_record(buf, &selection.removed);
        });
        let prev_len = self.flush_prepared_frame()?;
        match self.store.end_unclaimed(&selection.removed) {
            Ok(()) => {
                self.maybe_compact();
                self.fenced_until_last(crate::policy_purge::page(selection))
            }
            Err(error) => {
                self.rollback_wal_to(prev_len);
                Err(error)
            }
        }
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        self.store.queued_counts()
    }
}

fn encode_end_deliveries_record(
    buf: &mut Vec<u8>,
    removed: &[mqttiumd_contract::message_expiry::ExpiredDelivery],
) {
    buf.push(TAG_END_DELIVERIES);
    let count = u16::try_from(removed.len()).expect("a purge page fits in u16");
    buf.extend_from_slice(&count.to_be_bytes());
    for item in removed {
        buf.extend_from_slice(&item.delivery.publication.to_be_bytes());
        buf.extend_from_slice(&item.delivery.index.to_be_bytes());
        buf.extend_from_slice(&item.target.get().to_be_bytes());
        buf.extend_from_slice(&item.payload_len.to_be_bytes());
        buf.push(item.qos as u8);
    }
}

/// The position in `commands` of the first member to be framed that shares
/// its operation with an earlier framed member and differs from it in its
/// recipe, if there is one. `to_log` is the subsequence of `commands` that
/// needs the frame. A repeated operation with the same recipe is answered
/// from the receipt the first one writes, and replays the same way.
fn first_conflicting_member(commands: &[&Command], to_log: &[&Command]) -> Option<usize> {
    if to_log.len() < 2 {
        return None;
    }
    let mut logged = to_log.iter().peekable();
    let mut operations: Vec<(OperationId, usize)> = Vec::with_capacity(to_log.len());
    for (at, command) in commands.iter().enumerate() {
        if logged.next_if(|l| std::ptr::eq(**l, *command)).is_some() {
            operations.push((command.recipe.operation(), at));
        }
    }
    operations.sort_unstable();
    let mut split: Option<usize> = None;
    let mut run = 0;
    for next in 1..operations.len() {
        if operations[next].0 != operations[run].0 {
            run = next;
            continue;
        }
        let (first, later) = (operations[run].1, operations[next].1);
        if commands[first].recipe != commands[later].recipe {
            split = Some(split.map_or(later, |s| s.min(later)));
        }
    }
    split
}

/// The session that `recipe` serves retained messages to, if it serves any.
fn replaying_session(recipe: &Recipe) -> Option<SessionId> {
    match recipe {
        Recipe::ReplayPage(page) => Some(page.session),
        _ => recipe
            .replay_subscriptions()
            .map(|replay| replay.update.session),
    }
}

/// The record of `cmd` as it was ruled on: one that recovery, which knows
/// neither the policy nor the settings of this run, executes as it was.
fn encode_ruled_record(buf: &mut Vec<u8>, cmd: &Command, ruling: &Ruling) {
    match ruling {
        Ruling::Fenced => encode_resolve_and_fence_record(buf, cmd.recipe.operation()),
        Ruling::Subscribe(Ok(Replay::InPages)) => {
            buf.push(TAG_REPLAY_IN_PAGES);
            encode_recipe(buf, cmd);
        }
        Ruling::Subscribe(Ok(Replay::AtOnce {
            served,
            withheld: true,
        }))
        | Ruling::Page(Ok(Page {
            served,
            withheld: true,
            ..
        })) => {
            buf.push(TAG_SERVED_REPLAY);
            encode_recipe(buf, cmd);
            let count = u32::try_from(served.len()).expect("a replay fits in u32");
            buf.extend_from_slice(&count.to_be_bytes());
            for (publication, _) in served {
                buf.extend_from_slice(&publication.to_be_bytes());
            }
        }
        // One refused is refused again when it is run as served at once: the
        // reasons are in the state, and in the command.
        Ruling::AsIs | Ruling::Subscribe(_) | Ruling::Page(_) => encode_command_record(buf, cmd),
    }
}

fn encode_recipe(buf: &mut Vec<u8>, cmd: &Command) {
    let len_pos = buf.len();
    buf.extend_from_slice(&0u32.to_be_bytes());
    let recipe_start = buf.len();
    cmd.recipe.encode_canonical_into(buf);
    let rlen = u32::try_from(buf.len() - recipe_start).expect("recipe fits in u32");
    buf[len_pos..len_pos + 4].copy_from_slice(&rlen.to_be_bytes());
}

fn encode_command_record(buf: &mut Vec<u8>, cmd: &Command) {
    buf.push(TAG_COMMAND);
    encode_recipe(buf, cmd);
    match &cmd.payload {
        None => buf.push(0),
        Some(payload) => {
            buf.push(1);
            let plen = u32::try_from(payload.len()).expect("payload fits in u32");
            buf.extend_from_slice(&plen.to_be_bytes());
            buf.extend_from_slice(payload.as_slice());
        }
    }
}

fn encode_open_epoch_record(buf: &mut Vec<u8>, cmd: &OpenEpoch) {
    buf.push(TAG_OPEN_EPOCH);
    buf.extend_from_slice(&cmd.attempt.to_be_bytes());
    buf.extend_from_slice(&cmd.incarnation.get().to_be_bytes());
    buf.extend_from_slice(&cmd.after.get().to_be_bytes());
}

fn encode_resolve_and_fence_record(buf: &mut Vec<u8>, op: OperationId) {
    buf.push(TAG_RESOLVE_AND_FENCE);
    buf.extend_from_slice(&op.to_be_bytes());
}

fn encode_collect_receipts_record(buf: &mut Vec<u8>, collection: ReceiptCollection) {
    buf.push(TAG_COLLECT_RECEIPTS);
    let c = collection.closure;
    buf.extend_from_slice(&c.origin.incarnation.get().to_be_bytes());
    buf.extend_from_slice(&c.origin.epoch.get().to_be_bytes());
    buf.extend_from_slice(&c.origin.owner.get().to_be_bytes());
    buf.extend_from_slice(&c.through.get().to_be_bytes());
    buf.extend_from_slice(&c.publication_through.get().to_be_bytes());
    buf.extend_from_slice(&c.payload_through.get().to_be_bytes());
    buf.extend_from_slice(&collection.limit.to_be_bytes());
}

fn encode_collect_closed_receipts_record(buf: &mut Vec<u8>, collection: ClosedReceiptCollection) {
    buf.push(TAG_COLLECT_CLOSED_RECEIPTS);
    buf.extend_from_slice(&collection.through.get().to_be_bytes());
    buf.extend_from_slice(&collection.limit.to_be_bytes());
}

fn encode_checkpoint_clock_record(
    buf: &mut Vec<u8>,
    expected: Option<SessionClockAnchor>,
    reading: SessionClockReading,
) {
    buf.push(TAG_CHECKPOINT_CLOCK);
    match expected {
        None => buf.push(0),
        Some(anchor) => {
            buf.push(1);
            encode_clock_reading(buf, anchor.reading);
            buf.extend_from_slice(&anchor.logical.to_be_bytes());
        }
    }
    encode_clock_reading(buf, reading);
}

fn encode_clock_reading(buf: &mut Vec<u8>, reading: SessionClockReading) {
    buf.extend_from_slice(&reading.domain);
    buf.extend_from_slice(&reading.tick.to_be_bytes());
    buf.extend_from_slice(&reading.civil.to_be_bytes());
}

fn encode_expire_messages_record(
    buf: &mut Vec<u8>,
    now: MessageTime,
    after: Option<ExpiryCursor>,
    limit: u32,
) {
    buf.push(TAG_EXPIRE_MESSAGES);
    buf.extend_from_slice(&now.logical.to_be_bytes());
    match after {
        None => buf.push(0),
        Some(ExpiryCursor::AfterPublication(publication)) => {
            buf.push(1);
            buf.extend_from_slice(&publication.to_be_bytes());
        }
        Some(ExpiryCursor::WithinPublication(delivery)) => {
            buf.push(2);
            buf.extend_from_slice(&delivery.publication.to_be_bytes());
            buf.extend_from_slice(&delivery.index.to_be_bytes());
        }
    }
    buf.extend_from_slice(&limit.to_be_bytes());
}

fn encode_admin_record(buf: &mut Vec<u8>, command: &AdminCommand) {
    buf.push(TAG_ADMIN);
    match command {
        AdminCommand::CreateSession { client_id } => {
            buf.push(ADMIN_CREATE_SESSION);
            let len = u32::try_from(client_id.len()).expect("client_id fits in u32");
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(client_id);
        }
        AdminCommand::AddRoute {
            topic,
            session,
            qos,
        } => {
            buf.push(ADMIN_ADD_ROUTE);
            let len = u32::try_from(topic.len()).expect("topic fits in u32");
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(topic);
            buf.extend_from_slice(&session.get().to_be_bytes());
            buf.push(qos.to_wire());
        }
        AdminCommand::DeleteSession { session } => {
            buf.push(ADMIN_DELETE_SESSION);
            buf.extend_from_slice(&session.get().to_be_bytes());
        }
        AdminCommand::CollectClosedEpochs { through } => {
            buf.push(ADMIN_COLLECT_CLOSED_EPOCHS);
            buf.extend_from_slice(&through.get().to_be_bytes());
        }
    }
}

/// The names of a store.
struct LogPaths<'a> {
    path: &'a Path,
    wal_path: &'a Path,
    next_path: &'a Path,
}

/// A segment open for writing: the log of the store.
struct Segment {
    file: File,
    key: FooterKey,
    len: u64,
    alloc_len: u64,
}

/// A segment replayed, and nothing of it written yet.
struct ReadSegment {
    file: File,
    key: FooterKey,
    base_revision: u64,
    valid_len: u64,
    file_len: u64,
    /// A torn frame follows the last whole one.
    torn: bool,
}

impl ReadSegment {
    /// Cuts the torn frame and syncs the rest. A replayed frame may be in the
    /// page cache only (its writer stopped before its sync): the log is
    /// synced before any recovered outcome is exposed, or a power loss could
    /// erase an outcome the store confirmed.
    fn kept(self, points: &mut Points) -> Result<Segment, OpenError> {
        if self.torn {
            self.file
                .set_len(self.valid_len)
                .map_err(OpenError::WriterLock)?;
        }
        points.sync(StorePoint::LogSync, || {
            if self.torn {
                self.file.sync_all()
            } else {
                self.file.sync_data()
            }
            .map_err(OpenError::WriterLock)
        })?;
        Ok(Segment {
            file: self.file,
            key: self.key,
            len: self.valid_len,
            alloc_len: if self.torn {
                self.valid_len
            } else {
                self.file_len
            },
        })
    }
}

/// A rotation the store left, read: `.mlog.next`, and the state it starts
/// from when the checkpoint is not there yet.
struct ReadRotation {
    next: ReadSegment,
    /// The segment handed over is the descriptor replayed: `.mlog.next` must
    /// name this file before the promotion's rename, and `.mlog` after it.
    next_id: Option<FileId>,
    state_at_next: Option<Box<StateView>>,
}

/// What the logs of a store say after its checkpoint.
enum LogRead {
    Rotation(ReadRotation),
    Log(ReadSegment),
    /// No log, or one behind the checkpoint (`stale`): a fresh one takes its
    /// place.
    Replaced {
        stale: bool,
    },
}

/// Replays, under the writer lease, what follows the checkpoint whose state
/// `store` holds. The whole file set is checked, and nothing is written.
fn read_log(
    paths: &LogPaths<'_>,
    store: &mut VolatileStore,
    checkpoint_rev: u64,
    incarnation: StoreIncarnation,
) -> Result<LogRead, OpenError> {
    if let Some(rotation) = read_rotation(paths, store, checkpoint_rev, incarnation)? {
        return Ok(LogRead::Rotation(rotation));
    }
    match std::fs::symlink_metadata(paths.wal_path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.file_type().is_file() => {
            return Err(OpenError::Corrupt);
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LogRead::Replaced { stale: false });
        }
        Err(err) => return Err(OpenError::WriterLock(err)),
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(paths.wal_path)
        .map_err(OpenError::WriterLock)?;
    let file_len = file.metadata().map_err(OpenError::WriterLock)?.len();
    // Checked whole before anything else is read or cut: a damaged secret
    // would make every genuine footer fail. A sealed segment alone: a rotation
    // stopped before its successor was named. It is the log, as any other.
    let SegmentHeader {
        sealed: _,
        incarnation: wal_incarnation,
        base_revision,
        key,
    } = read_wal_header(&file)?;
    if wal_incarnation != incarnation || base_revision > checkpoint_rev {
        return Err(OpenError::Corrupt);
    }
    if base_revision < checkpoint_rev {
        // The crash came after the rename of the checkpoint and before that of
        // the log that follows it.
        return Ok(LogRead::Replaced { stale: true });
    }
    let (valid_len, clean_tail) = replay_wal(&mut file, file_len, store, &key)?;
    Ok(LogRead::Log(ReadSegment {
        file,
        key,
        base_revision,
        valid_len,
        file_len,
        torn: !clean_tail && valid_len < file_len,
    }))
}

/// Reads, under the writer lease, a rotation the store left: `.mlog`
/// sealed at `R0`, `.mlog.next` based at `R1 > R0`, the checkpoint `C` at
/// `<path>`. `store` holds the state of the checkpoint.
///
/// - `C == R0`: `.mlog` is replayed and must reach `R1` exactly (a torn
///   tail is cut only if the complete prefix gets there).
/// - `C == R1`: the body of `.mlog` is superseded.
///
/// `.mlog.next` is replayed too, with the rules of any log: interior damage
/// in either segment fails closed with both kept. Any other set (no or an
/// unsealed `.mlog`, a sealed `.mlog.next`, another incarnation, `R1 <= R0`,
/// `C` outside `{R0, R1}`, a name that is not a regular file) is refused as
/// `Corrupt`. `None` when there is no `.mlog.next`.
fn read_rotation(
    paths: &LogPaths<'_>,
    store: &mut VolatileStore,
    checkpoint_rev: u64,
    incarnation: StoreIncarnation,
) -> Result<Option<ReadRotation>, OpenError> {
    match named(paths.next_path).map_err(OpenError::WriterLock)? {
        Named::Missing => return Ok(None),
        Named::File(_) => {}
        Named::Other => return Err(OpenError::Corrupt),
    }
    if !matches!(
        named(paths.wal_path).map_err(OpenError::WriterLock)?,
        Named::File(_)
    ) {
        return Err(OpenError::Corrupt);
    }
    let mut sealed = File::open(paths.wal_path).map_err(OpenError::WriterLock)?;
    let sealed_len = sealed.metadata().map_err(OpenError::WriterLock)?.len();
    let old = read_wal_header(&sealed)?;
    let mut next = OpenOptions::new()
        .read(true)
        .write(true)
        .open(paths.next_path)
        .map_err(OpenError::WriterLock)?;
    let next_meta = next.metadata().map_err(OpenError::WriterLock)?;
    let next_len = next_meta.len();
    let new = read_wal_header(&next)?;
    if !old.sealed
        || new.sealed
        || old.incarnation != incarnation
        || new.incarnation != incarnation
        || new.base_revision <= old.base_revision
    {
        return Err(OpenError::Corrupt);
    }
    let state_at_next = if checkpoint_rev == old.base_revision {
        sealed
            .seek(SeekFrom::Start(WAL_HEADER_LEN))
            .map_err(OpenError::WriterLock)?;
        replay_wal(&mut sealed, sealed_len, store, &old.key)?;
        if store.revision != new.base_revision {
            return Err(OpenError::Corrupt);
        }
        Some(Box::new(store.share_for_file()))
    } else if checkpoint_rev == new.base_revision {
        None
    } else {
        return Err(OpenError::Corrupt);
    };
    next.seek(SeekFrom::Start(WAL_HEADER_LEN))
        .map_err(OpenError::WriterLock)?;
    let (valid_len, clean_tail) = replay_wal(&mut next, next_len, store, &new.key)?;
    Ok(Some(ReadRotation {
        next: ReadSegment {
            file: next,
            key: new.key,
            base_revision: new.base_revision,
            valid_len,
            file_len: next_len,
            torn: !clean_tail && valid_len < next_len,
        },
        next_id: file_id(&next_meta),
        state_at_next,
    }))
}

/// Completes a rotation [`read_rotation`] read. The state at `R1` is
/// checkpointed if it was not; the directory is synced (reading `R1` does not
/// prove its rename durable), `.mlog.next` is renamed over `.mlog`, and the
/// directory synced again. A crash at any step leaves a set `read_rotation`
/// accepts again.
fn complete_rotation(
    paths: &LogPaths<'_>,
    rotation: ReadRotation,
    at: &mut StateAt,
    points: &mut Points,
) -> Result<(Segment, Vec<PublicationId>), OpenError> {
    let next_id = rotation.next_id;
    // Cut to its valid end and synced before any name changes.
    let segment = rotation.next.kept(points)?;
    let mut brought = Vec::new();
    match rotation.state_at_next {
        Some(state) => {
            points
                .pass(StorePoint::RecoveryCheckpointing)
                .map_err(OpenError::WriterLock)?;
            let on_file = at.contents == Contents::OnFile;
            let mut written = None;
            if on_file || state.changed().is_some() && points.pass(StorePoint::ChangesDue).is_ok() {
                // The name of the segment that follows is durable first.
                points.sync(StorePoint::DirectorySync, || sync_parent_dir(paths.path))?;
                written = Some(at.take_changes(&state, |point| points.pass(point)));
            }
            match written {
                Some(Ok(contents)) => brought = contents,
                Some(Err(error)) if on_file => return Err(error),
                // A file that cannot take them, held by another program for
                // one, is replaced.
                _ => {
                    let steps = [
                        StorePoint::RecoveryImageWritten,
                        StorePoint::RecoveryCheckpointRenamed,
                    ];
                    save_state_in(points, at, &state, steps)?;
                }
            }
        }
        None => {
            points
                .pass(StorePoint::RecoveryDirSync)
                .map_err(OpenError::WriterLock)?;
            sync_parent_dir(paths.path)?;
        }
    }
    points
        .pass(StorePoint::RecoveryPromoting)
        .map_err(OpenError::WriterLock)?;
    if !still_names(paths.next_path, next_id) {
        return Err(segment_replaced());
    }
    std::fs::rename(paths.next_path, paths.wal_path).map_err(OpenError::WriterLock)?;
    points
        .pass(StorePoint::RecoveryPromoted)
        .map_err(OpenError::WriterLock)?;
    // A file put at `.mlog` meanwhile would be the log by name while the
    // writes went to this descriptor: the open is refused, and the next
    // one reads what the names hold.
    if !still_names(paths.wal_path, next_id) || !names_nothing(paths.next_path) {
        return Err(segment_replaced());
    }
    sync_parent_dir(paths.wal_path)?;
    Ok((segment, brought))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], OpenError> {
        let end = self.pos.checked_add(n).ok_or(OpenError::Corrupt)?;
        if end > self.bytes.len() {
            return Err(OpenError::Corrupt);
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn take_u8(&mut self) -> Result<u8, OpenError> {
        Ok(self.take(1)?[0])
    }

    fn take_u16(&mut self) -> Result<u16, OpenError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn take_u32(&mut self) -> Result<u32, OpenError> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn take_u64(&mut self) -> Result<u64, OpenError> {
        let b = self.take(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn take_clock_reading(&mut self) -> Result<SessionClockReading, OpenError> {
        let mut domain = [0u8; 32];
        domain.copy_from_slice(self.take(32)?);
        Ok(SessionClockReading {
            domain,
            tick: self.take_u64()?,
            civil: self.take_u64()?,
        })
    }
}

/// Whether the file holds only zeros from `from` to `file_len`.
fn remaining_is_all_zero(file: &mut File, from: u64, file_len: u64) -> Result<bool, OpenError> {
    if from >= file_len {
        return Ok(true);
    }
    file.seek(SeekFrom::Start(from))
        .map_err(OpenError::WriterLock)?;
    let mut buf = [0u8; 16_384];
    let mut left = file_len - from;
    while left > 0 {
        let want = usize::try_from(left.min(buf.len() as u64)).unwrap_or(16_384);
        file.read_exact(&mut buf[..want])
            .map_err(OpenError::WriterLock)?;
        if buf[..want].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        left -= want as u64;
    }
    Ok(true)
}

/// Returns the byte offset strictly after the last non-zero byte in
/// `[start, end)`, or `start` if the range is all zeros.
fn last_nonzero_end(file: &mut File, start: u64, end: u64) -> Result<u64, OpenError> {
    if start >= end {
        return Ok(start);
    }
    let mut buf = [0u8; 16_384];
    let mut cursor = end;
    while cursor > start {
        let want = usize::try_from((cursor - start).min(buf.len() as u64)).unwrap_or(16_384);
        let chunk_start = cursor - want as u64;
        file.seek(SeekFrom::Start(chunk_start))
            .map_err(OpenError::WriterLock)?;
        file.read_exact(&mut buf[..want])
            .map_err(OpenError::WriterLock)?;
        if let Some(rel) = buf[..want].iter().rposition(|&b| b != 0) {
            return Ok(chunk_start + rel as u64 + 1);
        }
        cursor = chunk_start;
    }
    Ok(start)
}

/// Scans `[scan_start, scan_end)` for any self-authenticating frame footer
/// proving committed frame damage at or after `pos`:
/// - any valid footer with `computed_start > pos` proves a subsequent frame was
///   written past `pos`;
/// - a valid footer with `computed_start == pos` is that of the frame itself:
///   its `body_len` must be the `length` read there, but for the bits of a
///   `lost` sector, and nothing follows it.
fn has_conflicting_frame_footer(
    file: &mut File,
    key: &FooterKey,
    pos: u64,
    (length, lost): (u32, u32),
    scan_end: u64,
) -> Result<bool, OpenError> {
    let scan_start = pos + FRAME_HEADER_LEN;
    let last_nz = last_nonzero_end(file, scan_start, scan_end)?;
    if last_nz < scan_start.saturating_add(4) {
        return Ok(false);
    }
    let read_start = scan_start.saturating_sub(BEFORE_MAGIC as u64).max(pos);
    const CHUNK: usize = 65_536;
    const OVERLAP: usize = BEFORE_MAGIC + 4;
    let mut buf = vec![0u8; CHUNK + OVERLAP];
    let mut offset = read_start;
    while offset < last_nz {
        let want = usize::try_from((last_nz - offset).min(CHUNK as u64)).unwrap_or(CHUNK);
        let prefix = if offset > read_start { OVERLAP } else { 0 };
        let read_from = offset - prefix as u64;
        let total = prefix + want;
        file.seek(SeekFrom::Start(read_from))
            .map_err(OpenError::WriterLock)?;
        file.read_exact(&mut buf[..total])
            .map_err(OpenError::WriterLock)?;
        if window_has_conflicting_footer(
            &buf[..total],
            read_from,
            pos,
            scan_start,
            last_nz,
            (length, lost),
            &|start, body_len| key.footer_tag(start, body_len),
        ) {
            return Ok(true);
        }
        offset += want as u64;
    }
    Ok(false)
}

/// Whether the frame at `pos`, which is not whole, can be the last write, cut
/// by a power loss before its sync: nobody had an answer for it. Anything else
/// is damage, which may hide frames that were answered. A cut write has:
/// - in each sector what was written, or the zeros that were there before. The
///   length may lie on two sectors: the bits of one that is all zeros are not
///   known;
/// - only zeros past the farthest end that its length allows;
/// - no footer that proves another frame behind it, or another length.
///
/// What the sectors of the body held is not known, so some damage is taken for
/// a cut write: most of what can reach the last frame, any that leaves its
/// length and some that changes it where the footer is damaged too. And, where
/// the length lies on two sectors, one bad sector that holds the footers of the
/// last two frames. A file that ends inside a frame passes too: no cut write
/// leaves one, since the space is allocated first, but a copy that stopped
/// half-way does. One that stopped between two frames cannot be seen either.
fn is_cut_write(
    file: &mut File,
    key: &FooterKey,
    pos: u64,
    length: u32,
    file_len: u64,
) -> Result<bool, OpenError> {
    let sector_end = (pos / SECTOR_BYTES + 1) * SECTOR_BYTES;
    let next_sector_end = sector_end + SECTOR_BYTES;
    let first_zero = remaining_is_all_zero(file, pos, sector_end.min(file_len))?;
    let next_zero = sector_end - pos < FRAME_HEADER_LEN
        && remaining_is_all_zero(file, sector_end, next_sector_end.min(file_len))?;
    let Some((lost, end)) = cut_write_span(pos, length, first_zero, next_zero) else {
        return Ok(false);
    };
    Ok(remaining_is_all_zero(file, end, file_len)?
        && !has_conflicting_frame_footer(file, key, pos, (length, lost), end.min(file_len))?)
}

fn replay_wal(
    file: &mut File,
    file_len: u64,
    store: &mut VolatileStore,
    key: &FooterKey,
) -> Result<(u64, bool), OpenError> {
    let mut pos = WAL_HEADER_LEN;
    let mut frame_buf = Vec::new();
    while pos < file_len {
        if !mqttiumd_store_api::progress::advance() {
            return Err(OpenError::Read(ReadError::Unavailable));
        }
        match read_frame_step(
            file,
            pos..file_len,
            &mut frame_buf,
            |f, buf| f.read_exact(buf).map_err(OpenError::WriterLock),
            |f, from| remaining_is_all_zero(f, from, file_len),
            &crc32c,
            &|start, body_len| key.footer_tag(start, body_len),
        ) {
            Ok(FrameStep::Tail { clean }) => return Ok((pos, clean)),
            Ok(FrameStep::NotWhole { length }) => {
                if is_cut_write(file, key, pos, length, file_len)? {
                    return Ok((pos, false));
                }
                return Err(OpenError::Corrupt);
            }
            Ok(FrameStep::Whole { total_frame }) => {
                replay_frame_body(&frame_buf[4..], store)?;
                pos += total_frame;
            }
            Err(FrameStepError::Io(err)) => return Err(err),
            Err(FrameStepError::AllocationFailed) => {
                return Err(OpenError::Read(ReadError::AllocationFailed));
            }
        }
    }
    Ok((pos, true))
}

/// The recipe of a record.
fn take_recipe(cur: &mut Cursor<'_>) -> Result<FrozenRecipe, OpenError> {
    let len = cur.take_u32()? as usize;
    let recipe = Recipe::decode_up_to(
        LAST_KIND,
        cur.take(len)?,
        STORED_TARGETS,
        STORED_TOPIC_BYTES,
    )
    .map_err(|_| OpenError::Corrupt)?;
    FrozenRecipe::freeze(recipe).map_err(|_| OpenError::Corrupt)
}

/// Runs a command again as its record says that it ran.
fn replay_command(
    store: &mut VolatileStore,
    command: &Command,
    framed: Framed<'_>,
) -> Result<(), OpenError> {
    match store
        .apply_framed(command, framed)
        .map_err(OpenError::Read)?
    {
        Some(applied) if !matches!(applied.reply(), StoreReply::Violation(_)) => Ok(()),
        _ => Err(OpenError::Corrupt),
    }
}

/// Applies the records of one frame again. A frame whose call wrote nothing
/// is cut from the log, but a crash before the cut leaves it: its replay is
/// refused by the state as the call was, which is why a refusal here is not
/// an error. A violation is: the state never accepted that record.
fn replay_frame_body(body: &[u8], store: &mut VolatileStore) -> Result<(), OpenError> {
    let mut cur = Cursor::new(body);
    let count = cur.take_u16()?;
    for _ in 0..count {
        let tag = cur.take_u8()?;
        match tag {
            TAG_COMMAND => {
                let recipe = take_recipe(&mut cur)?;
                let has_payload = cur.take_u8()?;
                let payload = match has_payload {
                    0 => None,
                    1 => {
                        let plen = cur.take_u32()? as usize;
                        let pbytes = cur.take(plen)?;
                        Some(
                            SharedBytes::copy_from(pbytes, STORED_PAYLOAD_BYTES)
                                .map_err(|_| OpenError::Corrupt)?,
                        )
                    }
                    _ => return Err(OpenError::Corrupt),
                };
                replay_command(
                    store,
                    &Command {
                        recipe,
                        payload,
                        digest: None,
                    },
                    Framed::AsIs,
                )?;
            }
            TAG_REPLAY_IN_PAGES => {
                let cmd = Command {
                    recipe: take_recipe(&mut cur)?,
                    payload: None,
                    digest: None,
                };
                replay_command(store, &cmd, Framed::InPages)?;
            }
            TAG_SERVED_REPLAY => {
                let cmd = Command {
                    recipe: take_recipe(&mut cur)?,
                    payload: None,
                    digest: None,
                };
                let count = cur.take_u32()? as usize;
                if count > MAX_REPLAYS || cur.remaining() < count.saturating_mul(32) {
                    return Err(OpenError::Corrupt);
                }
                let mut served = Vec::new();
                served
                    .try_reserve_exact(count)
                    .map_err(|_| OpenError::Read(ReadError::AllocationFailed))?;
                for _ in 0..count {
                    served.push(
                        PublicationId::from_be_slice(cur.take(32)?)
                            .map_err(|_| OpenError::Corrupt)?,
                    );
                }
                replay_command(store, &cmd, Framed::Served(&served))?;
            }
            TAG_OPEN_EPOCH => {
                let attempt =
                    OpeningAttempt::from_be_slice(cur.take(24)?).map_err(|_| OpenError::Corrupt)?;
                let incarnation = StoreIncarnation::new(cur.take_u64()?);
                let after = RunEpoch::new(cur.take_u64()?);
                let cmd = OpenEpoch {
                    attempt,
                    incarnation,
                    after,
                };
                store.open_epoch(&cmd).map_err(OpenError::Read)?;
            }
            TAG_RESOLVE_AND_FENCE => {
                let op =
                    OperationId::from_be_slice(cur.take(32)?).map_err(|_| OpenError::Corrupt)?;
                let _ = store.resolve_and_fence(op);
            }
            TAG_COLLECT_RECEIPTS => {
                let origin = ReceiptOrigin {
                    incarnation: StoreIncarnation::new(cur.take_u64()?),
                    epoch: RunEpoch::new(cur.take_u64()?),
                    owner: LogicalOwnerId::new(cur.take_u64()?),
                };
                let closure = ReceiptClosure {
                    origin,
                    through: OperationSeq::new(cur.take_u64()?),
                    publication_through: PublicationSeq::new(cur.take_u64()?),
                    payload_through: PayloadSeq::new(cur.take_u64()?),
                };
                let limit = cur.take_u16()?;
                store
                    .collect_receipts(ReceiptCollection { closure, limit })
                    .map_err(OpenError::Read)?;
            }
            TAG_COLLECT_CLOSED_RECEIPTS => {
                let through = RunEpoch::new(cur.take_u64()?);
                let limit = cur.take_u16()?;
                store
                    .collect_closed_receipts(ClosedReceiptCollection { through, limit })
                    .map_err(OpenError::Read)?;
            }
            TAG_CHECKPOINT_CLOCK => {
                let expected = match cur.take_u8()? {
                    0 => None,
                    1 => Some(SessionClockAnchor {
                        reading: cur.take_clock_reading()?,
                        logical: cur.take_u64()?,
                    }),
                    _ => return Err(OpenError::Corrupt),
                };
                let reading = cur.take_clock_reading()?;
                store
                    .checkpoint_session_clock(expected, reading)
                    .map_err(OpenError::Read)?;
            }
            TAG_EXPIRE_MESSAGES => {
                let now = MessageTime {
                    logical: cur.take_u64()?,
                };
                let publication = |cur: &mut Cursor<'_>| {
                    PublicationId::from_be_slice(cur.take(32)?).map_err(|_| OpenError::Corrupt)
                };
                let after = match cur.take_u8()? {
                    0 => None,
                    1 => Some(ExpiryCursor::AfterPublication(publication(&mut cur)?)),
                    2 => Some(ExpiryCursor::WithinPublication(DeliveryId {
                        publication: publication(&mut cur)?,
                        index: cur.take_u32()?,
                    })),
                    _ => return Err(OpenError::Corrupt),
                };
                let limit = cur.take_u32()?;
                if limit == 0 || limit > MESSAGE_EXPIRY_SWEEP_PUBLICATIONS {
                    return Err(OpenError::Corrupt);
                }
                store
                    .expire_messages(now, after, limit)
                    .map_err(OpenError::Read)?;
            }
            TAG_END_DELIVERIES => {
                let count = usize::from(cur.take_u16()?);
                if count == 0
                    || count > mqttiumd_store_api::POLICY_PURGE_PAGE_ROWS
                    || cur.remaining() < count.saturating_mul(53)
                {
                    return Err(OpenError::Corrupt);
                }
                let mut removed = Vec::new();
                removed
                    .try_reserve_exact(count)
                    .map_err(|_| OpenError::Read(ReadError::AllocationFailed))?;
                for _ in 0..count {
                    let publication = PublicationId::from_be_slice(cur.take(32)?)
                        .map_err(|_| OpenError::Corrupt)?;
                    let index = cur.take_u32()?;
                    removed.push(mqttiumd_contract::message_expiry::ExpiredDelivery {
                        delivery: DeliveryId { publication, index },
                        target: SessionId::new(cur.take_u64()?),
                        payload_len: cur.take_u64()?,
                        qos: match cur.take_u8()? {
                            0 => Qos::AtMostOnce,
                            1 => Qos::AtLeastOnce,
                            2 => Qos::ExactlyOnce,
                            _ => return Err(OpenError::Corrupt),
                        },
                    });
                }
                store.end_unclaimed(&removed).map_err(OpenError::Read)?;
            }
            TAG_ADMIN => {
                let subtag = cur.take_u8()?;
                let cmd = match subtag {
                    ADMIN_CREATE_SESSION => {
                        let len = cur.take_u32()? as usize;
                        let client_id = cur.take(len)?.to_vec();
                        AdminCommand::CreateSession { client_id }
                    }
                    ADMIN_ADD_ROUTE => {
                        let len = cur.take_u32()? as usize;
                        let topic = cur.take(len)?.to_vec();
                        let session = SessionId::new(cur.take_u64()?);
                        let qos = match cur.take_u8()? {
                            0 => Qos::AtMostOnce,
                            1 => Qos::AtLeastOnce,
                            2 => Qos::ExactlyOnce,
                            _ => return Err(OpenError::Corrupt),
                        };
                        AdminCommand::AddRoute {
                            topic,
                            session,
                            qos,
                        }
                    }
                    ADMIN_DELETE_SESSION => {
                        let session = SessionId::new(cur.take_u64()?);
                        AdminCommand::DeleteSession { session }
                    }
                    ADMIN_COLLECT_CLOSED_EPOCHS => {
                        let through = RunEpoch::new(cur.take_u64()?);
                        AdminCommand::CollectClosedEpochs { through }
                    }
                    _ => return Err(OpenError::Corrupt),
                };
                let _ = store.admin(cmd);
            }
            _ => return Err(OpenError::Corrupt),
        }
    }
    if cur.pos != body.len() {
        return Err(OpenError::Corrupt);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use crate::Contents;
    use mqttiumd_contract::access::AllowAll;
    use mqttiumd_contract::capacity::{BoundedVec, ExchangeSlots, PayloadBytes, References};
    use mqttiumd_contract::command::UpdateSubscriptions;
    use mqttiumd_contract::ids::{Revision, StoreIncarnation};
    use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
    use mqttiumd_contract::retained::{ReplaySubscriptions, RetainMask, RetainedPublication};
    use mqttiumd_lab::store::conformance::{
        TOPIC, World, altered_recipe, fixture_limits, operation_id, power_cuts, publication_id,
        wide,
    };
    use mqttiumd_lab::store::replay_conformance;
    use mqttiumd_lab::store::retained_conformance::expiry::at;
    use mqttiumd_lab::store::retained_conformance::{hiding_policy, limits, narrowed_replays};
    use mqttiumd_lab::store::wide_conformance;
    use mqttiumd_store_api::{Budget, DurableState, ReceiptLimit, Shares};
    use mqttiumd_store_sqlite::{Journal, OpenError, StateFile, inspect};

    use super::{
        AdminCommand, AdminDone, Applied, Arc, AtomicU64, CHECKPOINT_RETRY_AFTER, Command,
        DurableStore, Duration, ExpiryCursor, FRAME_FOOTER_LEN, FRAME_FOOTER_MAGIC,
        FRAME_HEADER_LEN, FooterKey, FrozenRecipe, Limits, LogPaths, LogRead, LogStore,
        MessageTime, Ordering, Points, Qos, ReadError, Recipe, SharedBytes, StateAt, StoredState,
        TAG_COMMAND, TAG_SERVED_REPLAY, UnknownCause, VolatileStore, complete_rotation, crc32c,
        decode_wal_header, encode_command_record, encode_expire_messages_record, encode_wal_header,
        file_id, is_cut_write, own_temp_dir, read_log, replay_frame_body, seal_segment, tags_equal,
    };
    use super::{InlineBounds, Path, TAG_REPLAY_IN_PAGES};
    use super::{next_path_for, wal_path_for};

    /// A frame that wrote nothing is cut from the log. A crash between the two
    /// leaves it: the checkpoint cuts it, though no revision moved.
    #[test]
    fn a_checkpoint_leaves_no_frame_that_wrote_nothing() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-idle-frame-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let incarnation = StoreIncarnation::new(1);
        let open = || LogStore::open_or_create(&path, incarnation, limits(), None, false).unwrap();
        let mut store = open();
        let expected = store.snapshot().unwrap();
        assert!(!LogStore::holds_more(&path).unwrap());
        store.prepare_frame(1, |buf| {
            encode_expire_messages_record(buf, at(1), None, 1);
        });
        store.flush_prepared_frame().unwrap();
        drop(store);
        assert!(LogStore::holds_more(&path).unwrap());
        assert!(LogStore::take_in(&path, &limits().into(), None).unwrap());
        assert!(!LogStore::holds_more(&path).unwrap());
        assert_eq!(open().snapshot().unwrap(), expected);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The same, when the cut fails: the checkpoint is not done, and a frame
    /// written after it is not followed by those.
    #[cfg(feature = "log-write-points")]
    #[test]
    fn a_frame_written_after_a_failed_cut_is_the_last_of_its_log() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-failed-cut-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let incarnation = StoreIncarnation::new(1);
        let open = || LogStore::open_or_create(&path, incarnation, limits(), None, false);
        let mut store = open().unwrap();
        for _ in 0..4 {
            store.prepare_frame(1, |buf| {
                encode_expire_messages_record(buf, at(1), None, 1);
            });
            store.flush_prepared_frame().unwrap();
        }
        store.set_store_hook(Some(Box::new(|point| match point {
            super::StorePoint::FrameCut => Err(std::io::ErrorKind::Other.into()),
            _ => Ok(()),
        })));
        assert!(store.compact().is_err());
        store.set_store_hook(None);
        let client_id = b"after".to_vec();
        store
            .admin(AdminCommand::CreateSession { client_id })
            .unwrap();
        let expected = store.snapshot().unwrap();
        drop(store);
        assert_eq!(open().unwrap().snapshot().unwrap(), expected);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A replay needs the topic and the properties of what it serves. Where the
    /// file does not give them nothing is written of it, alone or in a group:
    /// a recovery, which reads them, would run it.
    #[test]
    fn a_replay_that_cannot_be_read_is_not_in_the_log() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-unread-replay-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let open = |incarnation, limits| {
            LogStore::open_with_contents(&path, incarnation, limits, None, false, Contents::OnFile)
                .unwrap()
        };
        let mut world = World::with_limits(&open, limits());
        let value = altered_recipe(&world.admission(1, 1, b"value", &[]), |recipe| {
            let Recipe::AdmitPublication(mut admission) = recipe else {
                panic!("not an admission");
            };
            admission.retain = true;
            admission.costs.references = References::new(1);
            Recipe::RetainedPublication(RetainedPublication {
                admission,
                retain_targets: RetainMask::EMPTY,
            })
        });
        assert!(world.store.apply(&value).committed_now());
        world.store.compact().unwrap();
        let mut kept = world.store.store.messages.iter();
        assert!(kept.all(|(_, message)| message.rest().is_none()));
        drop(kept);
        let change = GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(TOPIC, TOPIC.len()).unwrap(),
            granted: Some(Qos::AtLeastOnce),
            options: SubscriptionOptions::DEFAULT,
        };
        let replay = Command {
            recipe: FrozenRecipe::freeze(Recipe::ReplaySubscriptions(ReplaySubscriptions {
                update: UpdateSubscriptions {
                    operation: operation_id(world.epoch, 2),
                    session: world.b,
                    session_revision: Revision::new(1),
                    route_revision: world.route_revision,
                    changes: BoundedVec::from_slice(&[change], 1).unwrap(),
                },
                first_publication: publication_id(world.epoch, 100),
            }))
            .unwrap(),
            payload: None,
            digest: None,
        };
        let [before, after] = [(3, 3), (4, 4)]
            .map(|(sequence, packet)| world.admission(sequence, packet, b"other", &[world.c]));
        let file = world.store.store.filed.take();
        let unread = Applied::unknown(UnknownCause::Read(ReadError::Unavailable));
        assert_eq!(world.store.apply(&replay), unread);
        let replies = world.store.apply_group(&[&before, &replay, &after]);
        let replies = replies.unwrap();
        assert_eq!(replies[1], unread);
        assert!(replies[0].committed_now() && replies[2].committed_now());
        world.store.store.filed = file;
        let expected = world.store.snapshot().unwrap();
        drop(world.store);
        let mut again = open(StoreIncarnation::new(1), limits());
        assert_eq!(again.snapshot().unwrap(), expected);
        // Nor does a recovery go on without it.
        let mut frame = 1u16.to_be_bytes().to_vec();
        encode_command_record(&mut frame, &replay);
        let file = again.store.filed.take();
        let unread = replay_frame_body(&frame, &mut again.store);
        assert!(matches!(
            unread,
            Err(OpenError::Read(ReadError::Unavailable))
        ));
        again.store.filed = file;
        assert_eq!(again.snapshot().unwrap(), expected);
        // Read once, it is served to all who ask for it.
        let of_c = altered_recipe(&replay, |recipe| {
            let Recipe::ReplaySubscriptions(mut replay) = recipe else {
                panic!("not a replay");
            };
            replay.update.operation = operation_id(world.epoch, 5);
            replay.update.session = world.c;
            replay.first_publication = publication_id(world.epoch, 100_000);
            Recipe::ReplaySubscriptions(replay)
        });
        assert!(again.apply(&replay).committed_now());
        again.store.filed = None;
        let reply = again.apply(&of_c);
        assert!(reply.committed_now(), "{reply:?}");
        let topics = [1, 100, 100_000].map(|sequence| {
            let message = again
                .store
                .messages
                .get(&publication_id(world.epoch, sequence));
            message.unwrap().rest().unwrap().topic.as_slice().as_ptr()
        });
        assert!(topics.iter().all(|topic| *topic == topics[0]));
        drop(again);
        let mut again = open(StoreIncarnation::new(1), limits());
        for _ in 0..2 {
            for session in [world.b, world.c] {
                let page = again.read_work(session, None, 8).unwrap();
                let copy = page.items.as_slice().last().unwrap();
                assert_eq!(
                    (copy.topic.as_slice(), copy.payload.as_slice()),
                    (TOPIC, &b"value"[..])
                );
            }
            again.compact().unwrap();
            let mut kept = again.store.messages.iter();
            assert!(kept.all(|(_, message)| message.rest().is_none()));
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Changes left in the middle, by an attempt that could not undo them, are
    /// undone before an image takes the place of the file: their journal would
    /// be read into it.
    #[test]
    fn an_image_replaces_no_file_beside_its_journal() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-left-journal-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let journal = directory.join("store.db-journal");
        let mut store =
            LogStore::open_or_create(&path, StoreIncarnation::new(1), limits(), None, false)
                .unwrap();
        let before = std::fs::read(&path).unwrap();
        let client_id = b"new".to_vec();
        store
            .admin(AdminCommand::CreateSession { client_id })
            .unwrap();
        let state = store.store.share_for_file();
        let left = {
            let mut file =
                StateFile::open(&path, None, &store.at.lease, Journal::Rollback).unwrap();
            let written = file.write(&state.changed().unwrap()).unwrap();
            written.flush().unwrap();
            [&path, &journal].map(|file| std::fs::read(file).unwrap())
        };
        assert_ne!(left[0], before);
        assert!(!journal.exists(), "undone where nothing fails");
        std::fs::write(&path, &left[0]).unwrap();
        std::fs::write(&journal, &left[1]).unwrap();
        let image = store.at.image(&state).unwrap();
        assert!(!journal.exists());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        store.install_prepared(&image).unwrap();
        let expected = store.snapshot().unwrap();
        assert_eq!(inspect(&path).unwrap(), expected);
        drop(store);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A frame of `body` at `pos`.
    fn frame_at(key: &FooterKey, pos: u64, body: &[u8]) -> Vec<u8> {
        let length = u32::try_from(body.len()).unwrap();
        let mut frame = [&length.to_be_bytes(), body].concat();
        let check = crc32c(&frame);
        frame.extend(check.to_be_bytes());
        frame.extend(length.to_be_bytes());
        frame.extend(key.footer_tag(pos, length));
        frame.extend(FRAME_FOOTER_MAGIC);
        frame
    }

    /// The end of a log may be the last write, cut by a power loss, or damage,
    /// which hides what was answered. With every length on both sides of a
    /// sector's end, every image of a cut write is known as one, and none is
    /// once a frame follows. A length that changed is damage, unless the image
    /// is that of a cut.
    #[test]
    fn a_cut_write_is_told_from_damage_wherever_the_length_lies() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-cut-write-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(directory.join("log"))
            .unwrap();
        let key = FooterKey::new(&[7; 16]);
        let mut is_cut = |pos: u64, bytes: &[u8]| {
            use std::os::unix::fs::FileExt;
            let file_len = pos + bytes.len() as u64 + 4096;
            file.set_len(0).unwrap();
            file.set_len(file_len).unwrap();
            file.write_all_at(bytes, pos).unwrap();
            let length = u32::from_be_bytes(bytes[..4].try_into().unwrap());
            is_cut_write(&mut file, &key, pos, length, file_len).unwrap()
        };
        let short = [2, 40, 255, 256, 300, 511, 512, 700, 1_100];
        let near = (500..524).flat_map(|at| short.map(|length| (at, length)));
        let long = (508..513).flat_map(|at| [65_535, 65_536, 65_900].map(|length| (at, length)));
        // The longest puts one byte of its length in a sector. It takes long:
        // of its cuts, those of the two sectors of its length alone.
        let longest = 1 << 24;
        for (at, length) in near.chain(long).chain([(511, longest)]) {
            let pos = 1024 + at;
            let frame = frame_at(&key, pos, &vec![0xa5; length]);
            let after = frame_at(&key, pos + frame.len() as u64, &[0x5a; 40]);
            let taken = if length == longest { 4 } else { 32 };
            let images: Vec<_> = power_cuts(pos, &frame).take(taken).collect();
            for (lost, image) in images.iter().enumerate() {
                let what = format!("{length} bytes at {at}, lost {lost:b}");
                assert!(is_cut(pos, image), "{what}");
                assert!(
                    !is_cut(pos, &[image, &after[..]].concat()),
                    "{what}, and a frame"
                );
            }
            for byte in (0..4).filter(|_| length < longest) {
                for flip in [1, 0x80, 0xff] {
                    let mut image = frame.clone();
                    image[byte] ^= flip;
                    let what = format!("{length} bytes at {at}, {flip:x} in byte {byte}");
                    assert_eq!(is_cut(pos, &image), images.contains(&image), "{what}");
                    image.extend(&after);
                    assert!(!is_cut(pos, &image), "{what}, and a frame");
                }
            }
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The frame of each of `commands` in a log whose store has `policy`.
    fn frames(
        commands: &[Command],
        policy: Option<mqttiumd_contract::access::SharedAccess>,
    ) -> Vec<Vec<u8>> {
        static LOGS: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-frames-{}-{}",
            std::process::id(),
            LOGS.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let mut world = World::with_limits(
            &|incarnation, limits| {
                LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
            },
            limits(),
        );
        if let Some(policy) = policy {
            world.store.set_access_policy(policy);
        }
        let frames = commands
            .iter()
            .map(|command| {
                let start = (world.store.wal_len + FRAME_HEADER_LEN) as usize;
                assert!(world.store.apply(command).wrote());
                let end = (world.store.wal_len - FRAME_FOOTER_LEN) as usize;
                std::fs::read(&world.store.wal_path).unwrap()[start..end].to_vec()
            })
            .collect();
        drop(world);
        std::fs::remove_dir_all(&directory).unwrap();
        frames
    }

    /// A policy that keeps nothing from a replay changes no byte of the log.
    #[test]
    fn a_replay_the_policy_leaves_whole_is_logged_as_without_one() {
        let mut world = World::with_limits(&VolatileStore::create, limits());
        let commands = narrowed_replays(&mut world);
        let whole = frames(&commands, Some(Arc::new(AllowAll)));
        assert_eq!(whole, frames(&commands, None));
        assert!(whole.iter().all(|body| body[2] == TAG_COMMAND));
    }

    /// Clients that come back together and subscribe share one frame, hence one
    /// sync, even with a policy that rules on what each is served: only a
    /// command of the same session, or one that changes a retained message,
    /// comes between two replays.
    #[test]
    fn the_replays_of_a_mass_of_sessions_share_one_frame() {
        let mut world = World::with_limits(&VolatileStore::create, limits());
        let retained = narrowed_replays(&mut world);
        let limits = Limits {
            max_targets_per_admission: 64,
            max_route_targets: 64,
            ..limits()
        };
        let directory = std::env::temp_dir().join(format!("mqttiumd-mass-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.db");
        let mut world = World::with_limits(
            &|incarnation, limits| {
                LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
            },
            limits,
        );
        world.store.set_access_policy(hiding_policy());
        for command in &retained[..3] {
            assert!(world.store.apply(command).committed_now());
        }
        let commands: Vec<_> = (0..64)
            .map(|rank| subscription_of_a_new_session(&mut world, 1_000 + rank, rank))
            .collect();
        let start = world.store.wal_len;
        let replies = world
            .store
            .apply_group(&commands.iter().collect::<Vec<_>>())
            .unwrap();
        assert!(replies.iter().all(|reply| reply.committed_now()));
        let log = std::fs::read(&world.store.wal_path).unwrap();
        let frame = &log[start as usize..world.store.wal_len as usize];
        let length = u32::from_be_bytes(frame[..4].try_into().unwrap());
        assert_eq!(
            u64::from(length) + FRAME_HEADER_LEN + FRAME_FOOTER_LEN,
            frame.len() as u64,
            "one frame"
        );
        assert_eq!(frame[4..6], 64u16.to_be_bytes(), "of every command");
        let state = world.store.snapshot().unwrap();
        assert_eq!(state.obligations.len(), 64, "`r/1` for each");
        drop(world);
        let again =
            LogStore::open_or_create(&path, StoreIncarnation::new(9), limits, None, true).unwrap();
        assert_eq!(again.snapshot().unwrap(), state);
        drop(again);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The SUBSCRIBE of a client that has just connected, the one after `rank`
    /// others, to the messages `hiding_policy` hides and to one it does not.
    fn subscription_of_a_new_session(world: &mut World<LogStore>, seq: u64, rank: u64) -> Command {
        let created = world.store.admin(AdminCommand::CreateSession {
            client_id: format!("mass-{rank}").into_bytes(),
        });
        let Ok(AdminDone::SessionCreated { session, revision }) = created else {
            panic!("not created: {created:?}");
        };
        let change = |topic: &[u8]| GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(topic, 16).unwrap(),
            granted: Some(Qos::AtLeastOnce),
            options: SubscriptionOptions::DEFAULT,
        };
        let recipe = Recipe::ReplaySubscriptions(ReplaySubscriptions {
            update: UpdateSubscriptions {
                operation: operation_id(world.epoch, seq),
                session,
                session_revision: revision,
                route_revision: Revision::new(world.route_revision.get() + rank),
                changes: BoundedVec::from_slice(&[change(b"a/#"), change(b"r/1")], 2).unwrap(),
            },
            first_publication: publication_id(world.epoch, seq * 1_000_000),
        });
        Command {
            recipe: FrozenRecipe::freeze(recipe).unwrap(),
            payload: None,
            digest: None,
        }
    }

    /// Recovery serves the publications the record names, in their order,
    /// and refuses a record that names another.
    #[test]
    fn a_served_replay_names_retained_values_its_filters_match() {
        let mut world = World::with_limits(&VolatileStore::create, limits());
        let commands = narrowed_replays(&mut world);
        let body = frames(&commands[..4], Some(hiding_policy())).remove(3);
        assert_eq!(body[2], TAG_SERVED_REPLAY);
        let recovered = |body: &[u8]| {
            let mut world = World::with_limits(&VolatileStore::create, limits());
            for command in &commands[..3] {
                assert!(world.store.apply(command).committed_now());
            }
            replay_frame_body(body, &mut world.store)
                .map(|()| world.store.snapshot().unwrap().obligations.len())
        };
        assert_eq!(recovered(&body).unwrap(), 4, "r/1 and r/2 for each filter");
        let last = body.len() - 32;
        let mut unknown = body.clone();
        unknown[last..].fill(0xff);
        assert!(matches!(recovered(&unknown), Err(OpenError::Corrupt)));
        let mut swapped = body.clone();
        swapped[last - 96..last - 32].rotate_left(32);
        assert!(matches!(recovered(&swapped), Err(OpenError::Corrupt)));
        assert!(matches!(recovered(&body[..last]), Err(OpenError::Corrupt)));
    }

    /// What the store at `path` holds for a program whose SUBSCRIBEs serve
    /// themselves what `bounds` allow.
    fn read_under(path: &Path, bounds: InlineBounds) -> DurableState {
        let (mut store, _) =
            StoredState::read(path, None, |rows| VolatileStore::of_rows(rows)).unwrap();
        let (revision, incarnation) = (store.revision, store.ledger.incarnation());
        store.set_inline_replays(bounds);
        let paths = LogPaths {
            path,
            wal_path: &wal_path_for(path),
            next_path: &next_path_for(path),
        };
        read_log(&paths, &mut store, revision, incarnation).unwrap();
        store.snapshot().unwrap()
    }

    /// No replay with a message is served at once.
    const ALWAYS_IN_PAGES: InlineBounds = InlineBounds {
        nodes: 0,
        messages: 0,
    };
    const READERS: [InlineBounds; 3] = [InlineBounds::WHOLE, InlineBounds::FORMAT, ALWAYS_IN_PAGES];

    /// Each replay under way holds the text of the row of its filter.
    fn replays_share_the_text_of_their_filters(store: &VolatileStore) {
        for ((_, filter), _) in store.streams.rows().iter() {
            let (held, _) = store.routes.get_key_value(filter.as_slice()).unwrap();
            assert!(filter.shares_storage_with(held));
        }
    }

    /// The log says how each SUBSCRIBE was served: a program that would serve
    /// it otherwise comes to the same state.
    #[test]
    fn a_log_gives_the_state_it_was_written_from_whatever_serves_a_replay_now() {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-bounds-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let last = std::cell::RefCell::new(directory.clone());
        let create = |written, incarnation, limits| {
            static LOGS: AtomicU64 = AtomicU64::new(0);
            let name = format!("{}.db", LOGS.fetch_add(1, Ordering::Relaxed));
            *last.borrow_mut() = directory.join(name);
            let mut store =
                LogStore::open_or_create(&last.borrow(), incarnation, limits, None, false).unwrap();
            store.set_inline_replays(written);
            store
        };
        let read_by_all = |state: &DurableState| {
            for bounds in READERS {
                assert_eq!(read_under(&last.borrow(), bounds), *state, "{bounds:?}");
            }
        };

        // In one group: three messages, a SUBSCRIBE, two messages, and two
        // SUBSCRIBEs, the last of which adds to the replays of the first. The
        // policy keeps a message from each.
        let mut world = World::with_limits(&VolatileStore::create, limits());
        let commands = narrowed_replays(&mut world);
        for written in READERS {
            let mut world = World::with_limits(&|i, l| create(written, i, l), limits());
            world.store.set_access_policy(hiding_policy());
            let mut one_by_one = World::with_limits(&VolatileStore::create, limits());
            one_by_one.store.set_inline_replays(written);
            one_by_one.store.set_access_policy(hiding_policy());
            let group: Vec<_> = commands[..8].iter().collect();
            let replies = world.store.apply_group(&group).unwrap();
            let alone: Vec<_> = (group.iter())
                .map(|command| one_by_one.store.apply(command))
                .collect();
            assert_eq!(replies, alone);
            let state = world.store.snapshot().unwrap();
            assert_eq!(state, one_by_one.store.snapshot().unwrap());
            let in_pages = written == ALWAYS_IN_PAGES;
            assert_eq!(!state.replay_streams.is_empty(), in_pages);
            assert_eq!(state.obligations.is_empty(), in_pages);
            replays_share_the_text_of_their_filters(&world.store.store);
            replays_share_the_text_of_their_filters(&VolatileStore::reopen(state.clone()));
            drop(world);
            read_by_all(&state);
        }

        // Every history of the replays in pages, at each of its restarts.
        replay_conformance::a_store_replays_as_the_reference_does(
            &|i, l| create(InlineBounds::FORMAT, i, l),
            &|store| {
                let (state, limits) = (store.snapshot().unwrap(), store.limits().unwrap());
                drop(store);
                read_by_all(&state);
                let incarnation = state.ledger.incarnation();
                let mut store =
                    LogStore::open_or_create(&last.borrow(), incarnation, limits, None, true)
                        .unwrap();
                store.set_inline_replays(InlineBounds::FORMAT);
                store
            },
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A SUBSCRIBE served in pages has a record of its own, and no other
    /// command has it.
    #[test]
    fn only_a_subscribe_is_served_in_pages() {
        let mut world = World::with_limits(&VolatileStore::create, limits());
        let commands = narrowed_replays(&mut world);
        let bodies = frames(&commands[..4], None);
        let recovered = |body: &[u8]| {
            let mut world = World::with_limits(&VolatileStore::create, limits());
            for body in &bodies[..3] {
                replay_frame_body(body, &mut world.store).unwrap();
            }
            replay_frame_body(body, &mut world.store).map(|()| world.store.snapshot().unwrap())
        };
        let in_pages = |body: &[u8]| {
            assert_eq!((body[2], body.last()), (TAG_COMMAND, Some(&0)));
            let mut body = body[..body.len() - 1].to_vec();
            body[2] = TAG_REPLAY_IN_PAGES;
            body
        };
        let state = recovered(&in_pages(&bodies[3])).unwrap();
        assert_eq!(
            (state.replay_streams.len(), state.obligations.len()),
            (2, 0)
        );
        let claim = world.admission(1, 7, b"payload", &[]);
        let mut body = 1u16.to_be_bytes().to_vec();
        encode_command_record(
            &mut body,
            &Command {
                payload: None,
                ..claim
            },
        );
        assert!(matches!(
            recovered(&in_pages(&body)),
            Err(OpenError::Corrupt)
        ));
    }

    /// A wide publication comes back from its record as it was, its targets
    /// included; a refused one is refused again.
    #[test]
    fn a_wide_publication_comes_back_from_its_record() {
        let world = wide_conformance::world();
        let state = world.store.snapshot().unwrap();
        // With one target less at most, each is refused.
        let mut narrow = state.clone();
        narrow.limits.max_targets_per_admission -= 1;
        for command in wide(&world, wide_conformance::SEQUENCE) {
            let mut body = 1u16.to_be_bytes().to_vec();
            encode_command_record(&mut body, &command);
            for (state, admitted) in [(&state, true), (&narrow, false)] {
                let mut store = VolatileStore::reopen(state.clone());
                let applied = store.apply(&command);
                assert_eq!((applied.wrote(), applied.committed_now()), (true, admitted));
                let mut recovered = VolatileStore::reopen(state.clone());
                replay_frame_body(&body, &mut recovered).unwrap();
                assert_eq!(recovered.snapshot(), store.snapshot());
            }
        }
    }

    /// The pages of a sweep that stops within a message come back from their
    /// records.
    #[test]
    fn the_slices_of_a_wide_message_come_back_from_their_records() {
        let world = wide_conformance::world_with_a_wide_message_that_expires();
        let state = world.store.snapshot().unwrap();
        let mut store = VolatileStore::reopen(state.clone());
        let mut recovered = VolatileStore::reopen(state);
        let (mut after, mut within) = (None, 0);
        loop {
            let mut body = 1u16.to_be_bytes().to_vec();
            encode_expire_messages_record(&mut body, at(2), after, 4);
            replay_frame_body(&body, &mut recovered).unwrap();
            after = store.expire_messages(at(2), after, 4).unwrap().next;
            assert_eq!(recovered.snapshot(), store.snapshot());
            match after {
                None => break,
                Some(ExpiryCursor::WithinPublication(_)) => within += 1,
                Some(ExpiryCursor::AfterPublication(_)) => {}
            }
        }
        assert_eq!(within, 2);
    }

    /// A sweep whose cursor is of no kind, or whose limit no caller may give,
    /// is damage.
    #[test]
    fn a_sweep_out_of_its_bounds_is_damage() {
        let now = MessageTime { logical: 1 };
        let sweep = |limit| {
            let mut body = 1u16.to_be_bytes().to_vec();
            encode_expire_messages_record(&mut body, now, None, limit);
            body
        };
        let mut of_no_kind = sweep(1);
        let kind = of_no_kind.len() - 5;
        of_no_kind[kind] = 3;
        for body in [of_no_kind, sweep(0), sweep(5)] {
            let mut store = VolatileStore::create(StoreIncarnation::new(9), limits());
            let read = replay_frame_body(&body, &mut store);
            assert!(matches!(read, Err(OpenError::Corrupt)));
        }
    }

    /// A state that a defect of the store damaged, so that no opening would
    /// accept it, never replaces the checkpoint before it. Every attempt is
    /// refused as the first, whatever the store does since; writes are
    /// refused once `.mlog.next` is at its cap; an opening that finds the
    /// same state is refused and keeps every file. Nothing acknowledged is
    /// lost: an opening without the defect finds it all.
    #[test]
    fn a_state_that_fails_its_check_is_never_installed() {
        const DAMAGE: u64 = 1;
        let damage = |store: &mut VolatileStore| {
            let held = store.accounts.payload_bytes.get();
            store.accounts.payload_bytes = PayloadBytes::new(held + DAMAGE);
        };
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-failed-check-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("store.sqlite");
        let limits = Limits {
            budget: Budget::of(1024 * 1024),
            references: Shares::of(256),
            exchange_slots: ExchangeSlots::new(128),
            receipt_slots: ReceiptLimit::of(256),
            ..fixture_limits()
        };
        let mut world = World::with_limits(
            &|incarnation, limits| {
                LogStore::open_or_create(&path, incarnation, limits, None, false).unwrap()
            },
            limits,
        );
        let start = world.store.wal_len();
        world.store.set_checkpoint_bytes(start + 2048);
        let mut sequence = 0;
        // Each write finds the image of the one before ended.
        let mut writes = |world: &mut World<LogStore>| {
            while world.store.image_in_progress() {
                std::thread::sleep(Duration::from_millis(1));
            }
            sequence += 1;
            let packet = u16::try_from(sequence).unwrap();
            let command = world.admission(sequence, packet, &[0x5a; 200], &[world.b]);
            world.store.apply(&command).committed_now()
        };

        damage(&mut world.store.store);
        let written = (0..64).take_while(|_| writes(&mut world)).count();
        assert!(written < 64, "refused at the cap");
        let failures = world.store.checkpoint_stats().failures;
        assert!(failures >= 1);
        assert_eq!(
            world.store.take_checkpoint_failure_notice(),
            Some(ReadError::InvalidData.code())
        );
        // The store is whole again, and the state of the rotation the same.
        let held = world.store.store.accounts.payload_bytes.get();
        world.store.store.accounts.payload_bytes = PayloadBytes::new(held - DAMAGE);
        std::thread::sleep(CHECKPOINT_RETRY_AFTER);
        // The first starts the attempt, the next finds it failed.
        assert!(!writes(&mut world) && !writes(&mut world));
        assert_eq!(world.store.checkpoint_stats().failures, failures + 1);

        let acknowledged = world.store.snapshot().unwrap();
        let (wal_path, next_path) = (world.store.wal_path.clone(), world.store.next_path.clone());
        drop(world);
        let files = || {
            // A segment is read up to the end of what was written to it.
            [&path, &wal_path, &next_path].map(|path| {
                let mut bytes = std::fs::read(path).unwrap();
                bytes.truncate(bytes.iter().rposition(|byte| *byte != 0).unwrap() + 1);
                bytes
            })
        };
        let kept = files();
        {
            let (mut store, stored) =
                StoredState::read(&path, None, |rows| VolatileStore::of_rows(rows)).unwrap();
            let (revision, incarnation) = (store.revision, store.ledger.incarnation());
            store.follow_file().unwrap();
            damage(&mut store);
            let paths = LogPaths {
                path: &path,
                wal_path: &wal_path,
                next_path: &next_path,
            };
            let read = read_log(&paths, &mut store, revision, incarnation).unwrap();
            let LogRead::Rotation(rotation) = read else {
                panic!("a rotation in progress");
            };
            let lease = stored.into_lease().unwrap();
            let points = &mut Points::default();
            let mut at = StateAt {
                path: path.clone(),
                id: file_id(&std::fs::metadata(&path).unwrap()),
                temp_dir: own_temp_dir(points, &path).unwrap(),
                policy: None,
                lease: Arc::new(lease),
                contents: Contents::InMemory,
            };
            let opened = complete_rotation(&paths, rotation, &mut at, points);
            assert!(matches!(
                opened.err(),
                Some(OpenError::Read(ReadError::InvalidData))
            ));
        }
        assert!(files() == kept, "every file is kept");

        let incarnation = acknowledged.ledger.incarnation();
        let store = LogStore::open_or_create(&path, incarnation, limits, None, true).unwrap();
        assert_eq!(store.snapshot().unwrap(), acknowledged);
        drop(store);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The comparison of two tags: equal only when every byte is, whichever
    /// byte differs, and never for tags of different lengths.
    #[test]
    fn tags_are_equal_only_when_every_byte_is() {
        let tag = FooterKey::new(&[7; 16]).footer_tag(44, 100);
        assert!(tags_equal(&tag, &tag));
        for at in 0..tag.len() {
            let mut other = tag;
            other[at] ^= 0x80;
            assert!(!tags_equal(&tag, &other), "byte {at}");
        }
        assert!(!tags_equal(&tag, &tag[..11]));
        assert!(tags_equal(&[], &[]));
    }

    /// RFC 4231, test cases 1 and 2: the HMAC-SHA-256 built on `sha2`.
    #[test]
    fn footer_mac_is_hmac_sha256() {
        let mac = FooterKey::new(&[0x0b; 20]).mac(b"Hi There");
        assert_eq!(
            mac[..],
            [
                0xb0, 0x34, 0x4c, 0x61, 0xd8, 0xdb, 0x38, 0x53, 0x5c, 0xa8, 0xaf, 0xce, 0xaf, 0x0b,
                0xf1, 0x2b, 0x88, 0x1d, 0xc2, 0x00, 0xc9, 0x83, 0x3d, 0xa7, 0x26, 0xe9, 0x37, 0x6c,
                0x2e, 0x32, 0xcf, 0xf7,
            ]
        );
        let mac = FooterKey::new(b"Jefe").mac(b"what do ya want for nothing?");
        assert_eq!(
            mac[..],
            [
                0x5b, 0xdc, 0xc1, 0x46, 0xbf, 0x60, 0x75, 0x4e, 0x6a, 0x04, 0x24, 0x26, 0x08, 0x95,
                0x75, 0xc7, 0x5a, 0x00, 0x3f, 0x08, 0x9d, 0x27, 0x39, 0x83, 0x9d, 0xec, 0x58, 0xb9,
                0x64, 0xec, 0x38, 0x43,
            ]
        );
    }

    /// The tag binds the offset and the length of its frame.
    #[test]
    fn a_footer_tag_binds_offset_length_and_key() {
        let key = FooterKey::new(&[7; 16]);
        let tag = key.footer_tag(44, 100);
        assert_ne!(tag, key.footer_tag(45, 100));
        assert_ne!(tag, key.footer_tag(44, 101));
        assert_ne!(tag, FooterKey::new(&[8; 16]).footer_tag(44, 100));
        assert_eq!(tag, key.footer_tag(44, 100));
    }

    /// What is read in a header: whether it is sealed.
    fn reads(header: &[u8; 44]) -> Result<bool, OpenError> {
        decode_wal_header(header).map(|header| header.sealed)
    }

    /// Every header a torn write of the seal can leave: the seal changes
    /// the low byte of the flags and, written whole, the four bytes of the
    /// check; a power loss keeps any subset of the bytes written. A mix is
    /// read exactly when its check is the check of the header with either
    /// legal flags value, and then as the flags byte says; anything else is
    /// refused. No other damage is masked: a single bit flipped anywhere in
    /// either header, the flags included, is refused.
    #[test]
    fn every_torn_mix_of_the_seal_reads_as_a_header_or_is_refused() {
        let unsealed = encode_wal_header(StoreIncarnation::new(7), 41, &[0x5c; 16]);
        let mut whole = unsealed;
        whole[7] = 0x07;
        let check = crc32c(&whole[..40]);
        whole[40..44].copy_from_slice(&check.to_be_bytes());
        let differing: Vec<usize> = (0..44).filter(|&i| unsealed[i] != whole[i]).collect();
        assert!(differing.contains(&7) && differing.iter().all(|&i| i == 7 || i >= 40));
        let mut accepted = 0;
        for mask in 0..(1u32 << differing.len()) {
            let mut mix = unsealed;
            for (bit, &at) in differing.iter().enumerate() {
                if mask & (1 << bit) != 0 {
                    mix[at] = whole[at];
                }
            }
            let check_of_either = mix[40..44] == unsealed[40..44] || mix[40..44] == whole[40..44];
            let sealed_flag = mix[7] == 0x07;
            match reads(&mix) {
                Ok(sealed) => {
                    assert!(check_of_either, "{mix:02x?}");
                    assert_eq!(sealed, sealed_flag, "{mix:02x?}");
                    accepted += 1;
                }
                Err(error) => {
                    assert!(!check_of_either, "{mix:02x?}");
                    assert!(matches!(error, OpenError::Corrupt), "{error:?}");
                }
            }
        }
        assert_eq!(
            accepted, 4,
            "both headers, and both flags with either check"
        );

        let mut one_byte = unsealed;
        one_byte[7] = 0x07;
        for base in [unsealed, whole, one_byte] {
            for at in 0..44 {
                for bit in 0..8 {
                    let mut damaged = base;
                    damaged[at] ^= 1 << bit;
                    assert!(
                        reads(&damaged).is_err(),
                        "byte {at} bit {bit} of {base:02x?}"
                    );
                }
            }
        }
    }

    /// The seal writes one byte of the segment, the low byte of the
    /// flags, and nothing else: a write that a medium cannot tear. The
    /// segment then reads as sealed.
    #[test]
    fn the_seal_changes_one_byte_of_the_segment() {
        let dir = std::env::temp_dir().join(format!("mqttiumd-log-seal-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("segment");
        let unsealed = encode_wal_header(StoreIncarnation::new(7), 41, &[0x5c; 16]);
        let mut bytes = unsealed.to_vec();
        bytes.extend_from_slice(&[0xa5; 600]);
        std::fs::write(&path, &bytes).expect("segment");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("segment");
        seal_segment(&file).expect("seal");
        let sealed = std::fs::read(&path).expect("segment");
        let changed: Vec<usize> = (0..bytes.len())
            .filter(|&i| bytes[i] != sealed[i])
            .collect();
        assert_eq!(changed, vec![7]);
        assert_eq!(sealed.len(), bytes.len());
        let header: [u8; 44] = sealed[..44].try_into().expect("header");
        assert!(reads(&header).expect("sealed header"));
        // Sealing again changes nothing.
        seal_segment(&file).expect("seal again");
        assert_eq!(std::fs::read(&path).expect("segment"), sealed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn crc32c_matches_iscsi_standard_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0x0000_0000);
    }

    /// On an injected WAL frame failure (a read-only WAL handle), a command
    /// or group that needs no write — such as a committed retry paired with a
    /// fresh admission at revision `u64::MAX` — is detected before flushing
    /// and keeps its real answers instead of being masked by `Commit`.
    /// When a member actually needs a write on the same broken WAL, both
    /// `apply` and `apply_group` still report `Commit`.
    #[test]
    fn frame_failure_does_not_mask_no_write_answers_at_max_revision() {
        use std::fs::File;
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicU64, Ordering};

        use mqttiumd_lab::store::conformance::{World, fixture_limits};
        use mqttiumd_lab::store::durable::MemoryStore;
        use mqttiumd_store_api::{Applied, DurableStore, UnknownCause};

        use super::LogStore;

        static NEXT: AtomicU64 = AtomicU64::new(0);
        struct TempDir(PathBuf);
        impl TempDir {
            fn new(name: &str) -> Self {
                let dir = std::env::temp_dir().join(format!(
                    "mqttiumd-log-frame-fail-{name}-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
                std::fs::create_dir_all(&dir).expect("temp dir");
                Self(dir)
            }
        }
        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let log_dir = TempDir::new("log");
        let log_path = log_dir.0.join("store.sqlite");
        let limits = fixture_limits();
        let mut world = World::with_limits(
            &|incarnation, lim| {
                LogStore::open_or_create(&log_path, incarnation, lim, None, false)
                    .expect("open log store")
            },
            limits,
        );

        let committed = world.admission(1, 7, b"payload", &[world.b]);
        let first = world.store.apply(&committed);
        assert!(first.committed_now(), "{first:?}");

        // Compare against the reference store, which holds the same at u64::MAX.
        let mut state = world.store.snapshot().expect("snapshot");
        let saved_revision = state.revision;
        state.revision = u64::MAX;
        let mut reference = MemoryStore::reopen(state);

        let fresh = world.admission(2, 8, b"payload", &[world.c]);
        let expected_group = [&committed, &fresh].map(|command| reference.apply(command));
        let expected_single = reference.apply(&fresh);
        assert!(!expected_group[0].wrote() && !expected_group[0].committed_now());
        assert_eq!(
            expected_group[1],
            Applied::unknown(UnknownCause::RevisionExhausted)
        );
        assert_eq!(expected_single, expected_group[1]);

        // Inject a deterministic WAL frame write failure (read-only fd) at u64::MAX.
        world.store.store.revision = u64::MAX;
        world.store.wal = File::open(&world.store.wal_path).expect("read-only wal");
        let wal_len_before = world.store.wal_len;

        let got_group = world
            .store
            .apply_group(&[&committed, &fresh])
            .expect("log group");
        assert_eq!(got_group, expected_group);
        assert_eq!(world.store.wal_len, wal_len_before);

        let got_single = world.store.apply(&fresh);
        assert_eq!(got_single, expected_single);
        assert_eq!(world.store.wal_len, wal_len_before);

        // With revision room restored, the same broken WAL fails writes with Commit.
        world.store.store.revision = saved_revision;
        assert_eq!(
            world.store.apply(&fresh),
            Applied::unknown(UnknownCause::Commit)
        );
        assert_eq!(
            world
                .store
                .apply_group(&[&committed, &fresh])
                .expect("log group"),
            vec![Applied::unknown(UnknownCause::Commit); 2]
        );
    }

    #[test]
    fn replay_frame_body_refuses_truncated_served_and_purge_counts() {
        let mut store = VolatileStore::create(StoreIncarnation::new(1), limits());

        // TAG_END_DELIVERIES declaring max rows with zero entry bytes left.
        let mut purge_body = Vec::new();
        purge_body.extend_from_slice(&1u16.to_be_bytes());
        purge_body.push(super::TAG_END_DELIVERIES);
        purge_body
            .extend_from_slice(&(mqttiumd_store_api::POLICY_PURGE_PAGE_ROWS as u16).to_be_bytes());
        assert!(matches!(
            replay_frame_body(&purge_body, &mut store),
            Err(OpenError::Corrupt)
        ));

        // TAG_SERVED_REPLAY declaring MAX_REPLAYS with zero publication bytes left.
        let epoch = mqttiumd_contract::ids::RunEpoch::new(1);
        let op = operation_id(epoch, 1);
        let recipe = Recipe::ReplaySubscriptions(ReplaySubscriptions {
            update: UpdateSubscriptions {
                operation: op,
                session: mqttiumd_contract::ids::SessionId::new(1),
                session_revision: Revision::new(1),
                route_revision: Revision::new(1),
                changes: BoundedVec::from_slice(
                    &[GrantedSubscriptionChange {
                        topic: SharedBytes::copy_from(b"t", 16).unwrap(),
                        granted: Some(Qos::AtLeastOnce),
                        options: SubscriptionOptions::DEFAULT,
                    }],
                    1,
                )
                .unwrap(),
            },
            first_publication: publication_id(epoch, 1),
        });
        let frozen = FrozenRecipe::freeze(recipe).unwrap();
        let bytes = frozen.to_canonical_bytes();
        let mut served_body = Vec::new();
        served_body.extend_from_slice(&1u16.to_be_bytes());
        served_body.push(TAG_SERVED_REPLAY);
        served_body.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        served_body.extend_from_slice(&bytes);
        served_body
            .extend_from_slice(&(mqttiumd_contract::retained::MAX_REPLAYS as u32).to_be_bytes());
        assert!(matches!(
            replay_frame_body(&served_body, &mut store),
            Err(OpenError::Corrupt)
        ));
    }
}
