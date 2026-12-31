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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
use mqttiumd_contract::replay_page::PAGE_SIZE;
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
    SessionClockReading, UnknownCause, WillPage, WorkPage, crc32c,
};
use mqttiumd_store_sqlite::{
    ChangedRows, Journal, OpenError, PreparedImage, StateFile, StateRows, StoragePolicy,
    StoredContents, StoredState, WriterLease, acquire_writer_lock, copy_state, inspect,
    prepare_state_image_in, remove_state_sidecars, sync_parent_dir, undo_left_changes,
};

use sha2::{Digest, Sha256};

use crate::content::Contents;
use crate::image::StateView;
use crate::replay::Page;
use crate::{GroupRefused, Owners, Ruling, VolatileStore};

mod handover;
mod health;
mod names;
mod records;
mod recovery;
mod rotation;
mod segment;
mod state_file;
use health::{Health, Refused};
pub use health::{REFUSAL_REPORT_EVERY, Report};
#[cfg(feature = "log-write-points")]
pub use names::advance_temporary_names_to;
use names::*;
use records::*;
use recovery::*;
use rotation::*;
use segment::*;
use state_file::*;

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
    /// `<path>`. An error, here as at the three points that follow: an image of
    /// the whole state replaces that file.
    ChangesDue,
    /// `<path>` is open to take the changes. The worker of a rotation passes
    /// this point and the two that follow at a hook of its own.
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
    /// The sync of the write-ahead log that a killed process left beside the
    /// file: the commit read there may not be durable yet.
    CommitSettling,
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
    /// Before zeros are written ahead of the frames, beyond the next one. An
    /// error: they are not written.
    ZerosAhead,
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
    /// writing the image ([`Report::Late`]).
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

/// The threshold of a run that asked for `bytes`: no log is smaller than its
/// header.
fn threshold(bytes: Option<u64>) -> u64 {
    bytes
        .unwrap_or(DEFAULT_CHECKPOINT_BYTES)
        .max(WAL_HEADER_LEN)
}

const ENCODE_BUF_SHRINK_THRESHOLD: usize = 256 * 1024;

/// Durable log-first realisation of [`DurableStore`].
///
/// Every mutating call appends a CRC-32C-verified frame to `<path>.mlog` and
/// calls `fdatasync` before mutating the indexed in-memory [`VolatileStore`].
pub struct LogStore {
    store: VolatileStore,
    at: StateAt,
    wal_path: PathBuf,
    /// The segment appended to.
    log: Segment,
    checkpoint_bytes: u64,
    durability: Durability,
    /// `<path>.mlog.next`.
    next_path: PathBuf,
    stage: Stage,
    /// Workers whose result was read and whose threads may still be ending.
    ended_workers: Vec<JoinHandle<()>>,
    /// A rename in the directory of the store whose directory sync failed:
    /// it is synced again before any frame or step that relies on it.
    dir_sync_due: bool,
    health: Health,
    points: Points,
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
            .field("wal_len", &self.log.len())
            .field("secured", &self.at.policy.is_some())
            .finish_non_exhaustive()
    }
}

impl LogStore {
    /// Opens an existing `<path>` (plus any `<path>.mlog` journal) under the
    /// exclusive writer lease, or creates a fresh SQLite checkpoint + `.mlog`
    /// journal if `<path>` does not yet exist.
    ///
    /// A rotation the store left (`<path>.mlog.next` present) is taken up where
    /// it stands, and completed by the writes that follow, or the open fails
    /// closed with every file kept: see [`take_up`](recovery::take_up).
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
        opened.make_room()?;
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
        let checkpoint_bytes = threshold(run.log_checkpoint_bytes);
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
                save_state_in(&mut points, &mut at, &store.share_for_file())?;
                let log =
                    write_fresh_wal_atomic(&mut points, &at.temp_dir, &wal_path, incarnation, 0)?;
                return Ok(Self::on(store, at, log, None, checkpoint_bytes, points));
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
        let Named::File(id) = named(path).map_err(OpenError::WriterLock)? else {
            return Err(OpenError::Corrupt);
        };
        let at = StateAt {
            path: path.to_path_buf(),
            id,
            temp_dir,
            policy,
            lease: Arc::new(lease),
            contents,
        };
        let mut rotation = None;
        let log = match read {
            LogRead::Rotation(read) => {
                let (segment, left) = take_up(&paths, read, &mut points)?;
                rotation = Some(left);
                segment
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
                segment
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
                write_fresh_wal_atomic(
                    &mut points,
                    &at.temp_dir,
                    &wal_path,
                    incarnation,
                    checkpoint_rev,
                )?
            }
        };
        Ok(Self::on(store, at, log, rotation, checkpoint_bytes, points))
    }

    fn on(
        store: VolatileStore,
        at: StateAt,
        log: Segment,
        rotation: Option<Rotation>,
        checkpoint_bytes: u64,
        points: Points,
    ) -> Self {
        let mut health = Health::default();
        health.left_beside(images_left_beside(&at.path));
        Self {
            store,
            wal_path: wal_path_for(&at.path),
            next_path: next_path_for(&at.path),
            at,
            log,
            checkpoint_bytes,
            durability: Durability::Available,
            stage: rotation.map_or(
                Stage::Appending {
                    until: checkpoint_bytes,
                },
                Stage::Rotating,
            ),
            ended_workers: Vec::new(),
            dir_sync_due: false,
            health,
            points,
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
        }
    }

    /// Puts the store under the limits of this run. A replay decides the
    /// commands of a log again, under the limits of the checkpoint the log
    /// follows: other limits start from a checkpoint of their own, at the next
    /// revision, which makes the log before it a stale one.
    fn adopt(&mut self, run: &RunLimits) -> Result<(), OpenError> {
        self.store.check(run)?;
        if self.store.limits == run.limits {
            return Ok(());
        }
        // The rotation that the last run left ends under the limits it was
        // made with: no name of it is beside the checkpoint of the new ones.
        self.settle_log()?;
        self.store.adopt(run)?;
        self.stage = Stage::Repairing(Repair::WHOLE);
        self.repair_now()
    }

    /// Completes the rotation that the last run left where only its promotion is
    /// due, which takes no room and frees that of a log, or where the log after
    /// it is itself due for a checkpoint: near its cap, where a write waits for no
    /// worker. If that fails the log is as it was: the store opens if it takes a
    /// frame, that of the clock, since the one that opens the epoch passes the cap.
    fn make_room(&mut self) -> Result<(), OpenError> {
        match self.stage.checkpoint() {
            None => return Ok(()),
            Some(Checkpoint::Installed) => {}
            Some(_) if self.log.len() < self.checkpoint_bytes => return Ok(()),
            Some(_) => {}
        }
        match self.advance_rotation(Advance::Join) {
            // Kept for the report of a failed checkpoint.
            Err(_) if !self.is_stalled() && self.log.len() < self.cap() => Ok(()),
            done => done,
        }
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
        self.health.is_stalled()
    }

    /// The next of what the store has to tell the operator, in the order it
    /// happened, `now` being the clock of the writer.
    pub fn take_report(&mut self, now: Instant) -> Option<Report> {
        self.health.take_report(self.stage.refused(), now)
    }

    /// When [`take_report`](Self::take_report) has one that no write brings,
    /// for the writer's wait: `None` unless checkpoints that fail have frames
    /// refused at the cap.
    #[must_use]
    pub fn report_due(&self) -> Option<Instant> {
        match self.stage.checkpoint()? {
            Checkpoint::Pending { unsaved, .. } | Checkpoint::Writing { unsaved, .. } => {
                self.health.report_due(&unsaved.refused)
            }
            Checkpoint::Installed => None,
        }
    }

    /// Nothing is written any more: what the names of the store lead to is not
    /// known.
    fn stall(&mut self) -> OpenError {
        self.health.stall();
        OpenError::Corrupt
    }

    /// Whether the worker of the checkpoint image is running and has not
    /// finished. A look, never a wait.
    #[must_use]
    pub fn image_in_progress(&self) -> bool {
        matches!(
            self.stage.checkpoint(),
            Some(Checkpoint::Writing { worker, .. }) if !worker.is_finished()
        )
    }

    /// Whether frames are refused at the cap of `.mlog.next` while the worker
    /// writes the image: until its result is read, which the first write after it
    /// finished does, at once. A worker that never finishes holds the store's
    /// lease.
    #[must_use]
    pub fn is_checkpoint_stalled(&self) -> bool {
        matches!(
            self.stage.checkpoint(),
            Some(Checkpoint::Writing { unsaved, .. }) if unsaved.refused != Refused::None
        )
    }

    /// The cause of a write answered unknown before its frame was written.
    fn unwritten_cause(&self) -> UnknownCause {
        if self.is_stalled() {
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
        self.checkpoint_bytes = threshold(Some(bytes));
        if let Stage::Appending { until } = &mut self.stage {
            *until = self.checkpoint_bytes;
        }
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
        self.log
            .len()
            .saturating_add(self.stage.rotation().map_or(0, |r| r.sealed_len))
    }

    /// Sets whether the medium accepts durable writes (used by conformance and
    /// fault-injection tests).
    pub fn set_durability(&mut self, durability: Durability) {
        self.durability = durability;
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
    /// its revision: completes a rotation in progress, then saves what was
    /// committed since. The log is replaced once the state is saved: without
    /// room for it, the log is as it was, and an open reads it without a
    /// checkpoint.
    pub fn compact(&mut self) -> Result<(), OpenError> {
        self.settle_log()?;
        if self.store.revision > self.log.base_revision() {
            self.next_name_is_free()?;
            self.stage = Stage::Repairing(Repair::WHOLE);
            self.repair_now()?;
        }
        // Frames that wrote nothing, which a crash left before their cut: they
        // moved no revision, and a clean stop leaves a log without a frame.
        if self.store.revision == self.log.base_revision() && self.log.has_frames() {
            self.log.end_at(&mut self.points, WAL_HEADER_LEN);
        }
        // A checkpoint is reported done only once the log holds nothing
        // past its end (a frame that was not committed and whose cut
        // failed: a reopen would replay it over the checkpoint), also when
        // no write moved the revision and no rotation was made, and once
        // every rename it made is durable: a promotion whose directory sync
        // failed is not.
        self.clean_log()?;
        self.settle_names()?;
        self.store.let_go(usize::MAX);
        Ok(())
    }

    fn prepare_frame(&mut self, record_count: u16, write_body: impl FnOnce(&mut Vec<u8>)) {
        self.encode_buf.clear();
        self.encode_buf.extend_from_slice(&0u32.to_be_bytes());
        self.encode_buf
            .extend_from_slice(&record_count.to_be_bytes());
        write_body(&mut self.encode_buf);
        // Finalized in `flush_frame`, where its place is known.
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
        self.flush_frame(true)
    }

    /// The same, `capped` or not: the cap of `.mlog.next` bounds what a run
    /// writes, not the one frame without which none starts.
    fn flush_frame(&mut self, capped: bool) -> Result<u64, ReadError> {
        if self.durability == Durability::Failing
            || !self.prepared_frame_is_readable()
            || self.is_stalled()
            || self.repair_paced().is_err()
            || self.settle_names().is_err()
        {
            return Err(ReadError::Io);
        }
        let prev_len = self.log.len();
        stamp_frame_tag(&mut self.encode_buf, prev_len, |pos, body_len| {
            self.log.key.footer_tag(pos, body_len)
        });
        let frame_len = self.encode_buf.len() as u64;
        let needed_end = prev_len.saturating_add(frame_len);
        // Completing the rotation at the cap can leave a repair due (the
        // frame, prepared for the file before it, is not written) or the
        // directory sync of the promotion due (settled first, as above).
        if self.stage.rotation().is_some() {
            let within = if capped {
                self.within_cap(needed_end)
            } else {
                Ok(())
            };
            let ready = within.and_then(|()| {
                let owed = self.stage.is_repair() || self.settle_names().is_err();
                if owed { Err(ReadError::Io) } else { Ok(()) }
            });
            if let Err(error) = ready {
                self.encode_buf.clear();
                return Err(error);
            }
        }
        #[cfg(feature = "log-write-points")]
        if let Some(hook) = self.write_hook.as_mut() {
            hook(LogWritePoint::BeforeAppend);
        }
        let write_ok = self
            .log
            .reserve(&mut self.points, needed_end, self.checkpoint_bytes)
            .and_then(|()| self.log.write(&self.encode_buf))
            .and_then(|()| {
                #[cfg(feature = "log-write-points")]
                if let Some(hook) = self.write_hook.as_mut() {
                    hook(LogWritePoint::BeforeSync);
                }
                self.log.file.sync_data()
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
                self.log.committed(needed_end);
                Ok(prev_len)
            }
            Err(error) => {
                self.log.end_at(&mut self.points, prev_len);
                let no_room = error.kind() == std::io::ErrorKind::StorageFull;
                Err(if no_room && self.log.is_clean() {
                    ReadError::Unavailable
                } else {
                    ReadError::Io
                })
            }
        }
    }

    /// What the store answers to `commands`, in turn, while the medium
    /// fails: the store applies them as on a failing medium, so a command
    /// that needs a write writes nothing and is answered `FailingMedium`,
    /// and one that needs none (no room for its receipt, a failed read) is
    /// answered for its own cause. No frame is written.
    fn on_failing_medium(&mut self, commands: &[&Command]) -> Vec<Applied> {
        self.store.durability = Durability::Failing;
        let replies = commands.iter().map(|c| self.store.run(c)).collect();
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
    /// Four exceptions: a group whose frame would exceed `MAX_FRAME_BYTES`
    /// is committed as two groups, the first half before the second; so is
    /// one with a page of a replay after a member that may change what it
    /// serves, split before the page; so is one that presents an operation
    /// twice, split before the second; and while a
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
            _ => self.store.trim_kept(),
        }
        let mut to_log: Vec<&Command> = Vec::new();
        for &cmd in commands {
            if !self.store.command_needs_no_write(cmd) {
                to_log.push(cmd);
            }
        }
        if to_log.is_empty() {
            return Ok(commands.iter().map(|c| self.store.run(c)).collect());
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
        // What a page serves is read on the state before the group: it holds
        // as long as no member before it changes that.
        if let Some(at) = self.first_page_after_a_change(commands) {
            return self.apply_in_two(commands, at);
        }
        let ruled: Result<Vec<(&Command, Ruling)>, UnknownCause> = to_log
            .iter()
            .filter(|command| matches!(command.recipe.get(), Recipe::ReplayPage(_)))
            .map(|command| Ok((*command, self.store.ruling(command.recipe.get())?)))
            .collect();
        let Ok(ruled) = ruled else {
            // One of them cannot be read: the others do not depend on it.
            return Ok(commands.iter().map(|command| self.apply(command)).collect());
        };
        if let Some(at) = first_repeated_member(commands, &to_log) {
            // The first one written settles the operation: whether the second
            // is a frame's, and what it is answered, is judged after it.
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
                    self.store.run(c)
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
            self.log.end_at(&mut self.points, prev_len);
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

    /// The position in `commands` of the first page of a replay after a member
    /// that may change what it serves, if there is one.
    fn first_page_after_a_change(&self, commands: &[&Command]) -> Option<usize> {
        commands.iter().enumerate().find_map(|(at, command)| {
            let Recipe::ReplayPage(page) = command.recipe.get() else {
                return None;
            };
            let mut before = commands[..at].iter().map(|earlier| earlier.recipe.get());
            before
                .any(|earlier| self.store.may_change_replay(earlier, page.session))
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

impl DurableStore for LogStore {
    /// The in-memory store under the log holds the policy.
    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.store.set_access_policy(policy);
    }

    fn begin_policy_purge(&mut self) {
        self.store.begin_policy_purge();
    }

    fn read_wills(
        &mut self,
        after: Option<OperationId>,
        now: u64,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        self.store.read_wills(after, now, limit, budget)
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
            self.log.end_at(&mut self.points, prev_len);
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
            self.log.end_at(&mut self.points, prev_len);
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
            self.log.end_at(&mut self.points, prev_len);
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
            self.log.end_at(&mut self.points, prev_len);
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
        let Ok(prev_len) = self.flush_frame(false) else {
            return Ok(OpeningOutcome::read(&self.store.ledger, command));
        };
        let rev_before = self.store.revision;
        let res = self.store.open_epoch(command);
        if self.store.revision == rev_before {
            self.log.end_at(&mut self.points, prev_len);
        } else {
            self.maybe_compact();
        }
        res
    }

    fn apply(&mut self, command: &Command) -> Applied {
        self.store.trim_kept();
        if self.store.command_needs_no_write(command) {
            return self.store.run(command);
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
            self.log.end_at(&mut self.points, prev_len);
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
            self.log.end_at(&mut self.points, prev_len);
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
            self.log.end_at(&mut self.points, prev_len);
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
                self.log.end_at(&mut self.points, prev_len);
                Err(error)
            }
        }
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        self.store.queued_counts()
    }
}

/// The position in `commands` of the first member to be framed whose operation
/// an earlier framed member has, if there is one. `to_log` is the subsequence of
/// `commands` that needs the frame.
fn first_repeated_member(commands: &[&Command], to_log: &[&Command]) -> Option<usize> {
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
    let repeated = operations.windows(2).filter(|two| two[0].0 == two[1].0);
    repeated.map(|two| two[1].1).min()
}

#[cfg(test)]
mod tests;
