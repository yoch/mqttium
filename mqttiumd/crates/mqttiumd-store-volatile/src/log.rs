//! Log-first durable store (`LogStore`): CRC-32C-framed append-only decision
//! journal (`.mlog`) paired with an indexed in-memory [`VolatileStore`] and
//! atomic Schema-14 / Schema-15 SQLite checkpoints.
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
//! 4. Periodically compacts `.mlog` into an atomic Schema-14 / Schema-15 SQLite
//!    checkpoint at `<path>`, rotating `<path>.mlog` with `base_revision = R`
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

use mqttiumd_contract::command::{
    Command, EpochLedger, FrozenRecipe, LedgerOpening, OpenEpoch, OpeningAttempt, Recipe,
};
use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, OperationId, OperationSeq, PayloadSeq, PublicationId,
    PublicationSeq, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{OpeningOutcome, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_store_api::{
    AdminCommand, AdminDone, AdminRefused, Applied, Durability, DurableState, DurableStore, Limits,
    MessageExpirySweep, ReadBudget, ReadError, RecoveryCursor, RecoveryPage, RecoveryRefused,
    Resolved, SessionClockAnchor, SessionClockReading, UnknownCause, WillPage, WorkPage,
};
use mqttiumd_store_sqlite::{
    GroupRefused, OpenError, Settings, SqliteStore, StoragePolicy, WriterLease,
    acquire_writer_lock, prepare_state_image, remove_state_sidecars, save_state_atomic,
    sync_parent_dir,
};

use sha2::{Digest, Sha256};

use crate::VolatileStore;

/// Exact I/O boundaries of one prepared journal frame in instrumented builds.
#[cfg(feature = "log-write-points")]
#[derive(Clone, Copy, Debug)]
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
    /// before it takes the lease. An error is ignored: the point exists for
    /// another process acting meanwhile.
    Creating,
    /// The checkpoint image is prepared under its temporary name, before it
    /// is renamed over `<path>`. An error is ignored: the point exists for a
    /// change of the directory meanwhile.
    CheckpointRenaming,
    /// The checkpoint image was renamed over `<path>`, before the
    /// directory sync. An error: that sync fails.
    CheckpointRenamed,
    /// An open replayed the log it keeps, before it syncs that log and
    /// before any recovered outcome is exposed. An error: that sync fails.
    LogSync,
    /// Before a directory sync the store owes before it writes a frame
    /// (after an open, or after a failed one), before an open replaces a
    /// log a checkpoint made stale, or before an open exposes the frames it
    /// replayed from the log it keeps. An error: that sync fails.
    DirectorySync,
}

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

/// Maximum commands committed in one `LogStore::apply_group` frame.
pub const LOG_MAX_GROUP: usize = 256;

/// Default `.mlog` size threshold before automatic SQLite checkpoint compaction.
pub const DEFAULT_CHECKPOINT_BYTES: u64 = 128 * 1024 * 1024;

const WAL_MAGIC: &[u8; 4] = b"MQLG";
const WAL_VERSION_V1: u16 = 1;
const WAL_VERSION: u16 = 2;
/// The header of a v1 log, and the common prefix of every header:
/// `[b"MQLG"][version: u16 BE][flags: u16 BE = 0][incarnation: u64 BE][base_revision: u64 BE]`.
const WAL_HEADER_V1_LEN: u64 = 24;
/// The header of a v2 log: the common prefix, then the per-file secret of
/// the footers (`footer_key: [u8; 16]`, random, drawn when the file is
/// created) and `header_crc: u32 BE`, the CRC-32C of the 40 bytes before
/// it. A header that fails its check is refused before anything is cut.
const WAL_HEADER_LEN: u64 = 44;
/// The flag only the keyed layout sets (review 2, B2): a v2 log written
/// before its footers were keyed has flags 0 and no other marker, and its
/// first frame could satisfy the header check by coincidence. A v2 header
/// with any other flags is refused (`OpenError::UnsupportedLogFormat`);
/// a v1 header keeps flags 0.
const WAL_FLAG_KEYED_FOOTERS: u16 = 0x0001;
const FOOTER_KEY_LEN: usize = 16;
const FRAME_HEADER_LEN: u64 = 4;
const FRAME_FOOTER_MAGIC: &[u8; 4] = b"MLGE";
/// The tag of a footer: HMAC-SHA-256 truncated to 96 bits.
const FOOTER_TAG_LEN: usize = 12;
/// Frame footer: `[body_crc: u32 BE][body_len: u32 BE][footer_tag: [u8; 12]][b"MLGE"]`.
const FRAME_FOOTER_LEN: u64 = 8 + FOOTER_TAG_LEN as u64 + 4;
const FRAME_OVERHEAD: u64 = FRAME_HEADER_LEN + FRAME_FOOTER_LEN;
const MIN_PREALLOC_CHUNK: u64 = 256 * 1024;
const MAX_PREALLOC_CHUNK: u64 = 4 * 1024 * 1024;
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// The smallest unit a medium writes whole. A frame is written over
/// several of them and a power loss keeps any subset.
const SECTOR_BYTES: u64 = 512;
const ENCODE_BUF_SHRINK_THRESHOLD: usize = 256 * 1024;

const TAG_COMMAND: u8 = 1;
const TAG_OPEN_EPOCH: u8 = 2;
const TAG_RESOLVE_AND_FENCE: u8 = 3;
const TAG_COLLECT_RECEIPTS: u8 = 4;
const TAG_COLLECT_CLOSED_RECEIPTS: u8 = 5;
const TAG_CHECKPOINT_CLOCK: u8 = 6;
const TAG_EXPIRE_MESSAGES: u8 = 7;
const TAG_ADMIN: u8 = 8;

const ADMIN_CREATE_SESSION: u8 = 1;
const ADMIN_ADD_ROUTE: u8 = 2;
const ADMIN_DELETE_SESSION: u8 = 3;
const ADMIN_COLLECT_CLOSED_EPOCHS: u8 = 4;

static ROTATE_SEQ: AtomicU64 = AtomicU64::new(0);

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

fn wal_temp_path(wal_path: &Path) -> PathBuf {
    let seq = ROTATE_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut name = wal_path.as_os_str().to_os_string();
    name.push(format!(".rotate.{}.{seq}.tmp", std::process::id()));
    PathBuf::from(name)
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

    /// Authenticates a v2 footer against the exact file offset of its frame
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

/// Whether two footer tags are equal, in a time that does not depend on
/// where they differ (an OR of XORs, review 2, B3). Timing matters little
/// here, an attacker cannot observe a recovery, but it costs nothing.
fn tags_equal(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len()
        && std::hint::black_box(a.iter().zip(b).fold(0u8, |diff, (x, y)| diff | (x ^ y))) == 0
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
    let mut header = [0u8; WAL_HEADER_LEN as usize];
    header[0..4].copy_from_slice(WAL_MAGIC);
    header[4..6].copy_from_slice(&WAL_VERSION.to_be_bytes());
    header[6..8].copy_from_slice(&WAL_FLAG_KEYED_FOOTERS.to_be_bytes());
    header[8..16].copy_from_slice(&incarnation.get().to_be_bytes());
    header[16..24].copy_from_slice(&base_revision.to_be_bytes());
    header[24..40].copy_from_slice(key);
    let crc = crc32c(&header[..40]);
    header[40..44].copy_from_slice(&crc.to_be_bytes());
    header
}

/// Checks the rest of a v2 header, after its common prefix: its CRC-32C,
/// then the secret of its footers.
fn decode_wal_header_v2(
    prefix: &[u8; WAL_HEADER_V1_LEN as usize],
    rest: &[u8; (WAL_HEADER_LEN - WAL_HEADER_V1_LEN) as usize],
) -> Result<FooterKey, OpenError> {
    let mut covered = [0u8; 40];
    covered[..24].copy_from_slice(prefix);
    covered[24..40].copy_from_slice(&rest[..16]);
    let stored = u32::from_be_bytes([rest[16], rest[17], rest[18], rest[19]]);
    if crc32c(&covered) != stored {
        return Err(OpenError::Corrupt);
    }
    Ok(FooterKey::new(&rest[..16]))
}

fn decode_wal_header(header: &[u8; 24]) -> Result<(u16, StoreIncarnation, u64), OpenError> {
    if &header[0..4] != WAL_MAGIC {
        return Err(OpenError::Corrupt);
    }
    let version = u16::from_be_bytes([header[4], header[5]]);
    let flags = u16::from_be_bytes([header[6], header[7]]);
    if version == WAL_VERSION {
        if flags != WAL_FLAG_KEYED_FOOTERS {
            return Err(OpenError::UnsupportedLogFormat);
        }
    } else if version != WAL_VERSION_V1 || flags != 0 {
        return Err(OpenError::Corrupt);
    }
    let incarnation = StoreIncarnation::new(u64::from_be_bytes([
        header[8], header[9], header[10], header[11], header[12], header[13], header[14],
        header[15],
    ]));
    let base_revision = u64::from_be_bytes([
        header[16], header[17], header[18], header[19], header[20], header[21], header[22],
        header[23],
    ]);
    Ok((version, incarnation, base_revision))
}

fn write_fresh_wal_atomic(
    wal_path: &Path,
    incarnation: StoreIncarnation,
    base_revision: u64,
) -> Result<(File, FooterKey), OpenError> {
    let key = fresh_footer_key()?;
    let tmp = wal_temp_path(wal_path);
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
    if let Err(err) = file.write_all(&header).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(err));
    }
    drop(file);
    if let Err(err) = std::fs::rename(&tmp, wal_path) {
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(err));
    }
    sync_parent_dir(wal_path)?;
    let mut reopened = OpenOptions::new()
        .read(true)
        .write(true)
        .open(wal_path)
        .map_err(OpenError::WriterLock)?;
    reopened
        .seek(SeekFrom::End(0))
        .map_err(OpenError::WriterLock)?;
    Ok((reopened, FooterKey::new(&key)))
}

/// Durable log-first realisation of [`DurableStore`].
///
/// Every mutating call appends a CRC-32C-verified frame to `<path>.mlog` and
/// calls `fdatasync` before mutating the indexed in-memory [`VolatileStore`].
pub struct LogStore {
    store: VolatileStore,
    path: PathBuf,
    wal_path: PathBuf,
    wal: File,
    /// The keyed check of the footers of the current `.mlog`.
    footer_key: FooterKey,
    wal_len: u64,
    wal_alloc_len: u64,
    checkpoint_bytes: u64,
    policy: Option<StoragePolicy>,
    sqlite_settings: Option<Settings>,
    lease: WriterLease,
    durability: Durability,
    /// Log length at which the next checkpoint is attempted.
    compact_at: u64,
    /// The incarnation and revision of a checkpoint that replaced `<path>`
    /// while its `.mlog` is still the log of the checkpoint before. Nothing
    /// is appended to that log: the next write replaces it first.
    rotation_due: Option<(StoreIncarnation, u64)>,
    /// A rename in the directory of the store whose directory sync failed,
    /// or a log found by an open whose name may not be durable: the
    /// directory is synced before any frame is written.
    dir_sync_due: bool,
    /// Whether the checkpoint's rename took effect could not be told:
    /// nothing more is written until a reopen reads which checkpoint holds.
    stalled: bool,
    /// Whether the stall was reported ([`LogStore::take_stall_notice`]).
    stall_reported: bool,
    points: Points,
    #[cfg(feature = "log-write-points")]
    write_hook: Option<Box<dyn FnMut(LogWritePoint) + Send>>,
    encode_buf: Vec<u8>,
}

impl std::fmt::Debug for LogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogStore")
            .field("path", &self.path)
            .field("wal_len", &self.wal_len)
            .field("secured", &self.policy.is_some())
            .finish_non_exhaustive()
    }
}

impl LogStore {
    /// Opens an existing `<path>` (plus any `<path>.mlog` journal) under the
    /// exclusive writer lease, or creates a fresh SQLite checkpoint + `.mlog`
    /// journal if `<path>` does not yet exist.
    pub fn open_or_create(
        path: &Path,
        incarnation: StoreIncarnation,
        limits: Limits,
        policy: Option<StoragePolicy>,
        require_existing: bool,
    ) -> Result<Self, OpenError> {
        Self::open_with_points(
            path,
            incarnation,
            limits,
            policy,
            require_existing,
            Points::default(),
        )
    }

    /// [`open_or_create`](Self::open_or_create) with a hook at the store
    /// points, the open's included.
    #[cfg(feature = "log-write-points")]
    pub fn open_or_create_with_store_hook(
        path: &Path,
        incarnation: StoreIncarnation,
        limits: Limits,
        policy: Option<StoragePolicy>,
        require_existing: bool,
        hook: StoreHook,
    ) -> Result<Self, OpenError> {
        Self::open_with_points(
            path,
            incarnation,
            limits,
            policy,
            require_existing,
            Points { hook: Some(hook) },
        )
    }

    /// Observes the store points while the hook is installed.
    #[cfg(feature = "log-write-points")]
    pub fn set_store_hook(&mut self, hook: Option<StoreHook>) {
        self.points.hook = hook;
    }

    fn open_with_points(
        path: &Path,
        incarnation: StoreIncarnation,
        limits: Limits,
        policy: Option<StoragePolicy>,
        require_existing: bool,
        mut points: Points,
    ) -> Result<Self, OpenError> {
        let wal_path = wal_path_for(path);
        let exists = path.try_exists().map_err(OpenError::WriterLock)?;
        if !exists {
            if require_existing {
                return Err(OpenError::Read(ReadError::Unavailable));
            }
            if let Some(p) = policy.as_ref()
                && (p.owners.is_empty() || p.owners.len() > 4_096)
            {
                return Err(OpenError::SecurityPolicyMismatch);
            }
            let _ = points.pass(StorePoint::Creating);
            let lease = acquire_writer_lock(path)?;
            // Decided again under the lease: another process may have
            // created the store, written to it and released it since it was
            // found missing. Then it is opened as any existing store.
            if path.try_exists().map_err(OpenError::WriterLock)? {
                drop(lease);
            } else {
                let store = VolatileStore::create(incarnation, limits);
                let initial_state = store.snapshot().map_err(OpenError::Read)?;
                save_state_atomic(path, &initial_state, policy.as_ref(), &lease)?;
                let (wal, footer_key) = write_fresh_wal_atomic(&wal_path, incarnation, 0)?;
                return Ok(Self {
                    store,
                    path: path.to_path_buf(),
                    wal_path,
                    wal,
                    footer_key,
                    wal_len: WAL_HEADER_LEN,
                    wal_alloc_len: WAL_HEADER_LEN,
                    checkpoint_bytes: DEFAULT_CHECKPOINT_BYTES,
                    policy,
                    sqlite_settings: None,
                    lease,
                    durability: Durability::Available,
                    compact_at: DEFAULT_CHECKPOINT_BYTES,
                    rotation_due: None,
                    dir_sync_due: false,
                    stalled: false,
                    stall_reported: false,
                    points,
                    #[cfg(feature = "log-write-points")]
                    write_hook: None,
                    encode_buf: Vec::new(),
                });
            }
        }

        let sqlite = match policy.as_ref() {
            Some(p) => SqliteStore::open_secured(path, p)?,
            None => SqliteStore::open(path)?,
        };
        let (state, settings, lease) = sqlite.into_state_and_lease()?;
        let checkpoint_rev = state.revision;
        let checkpoint_incarnation = state.ledger.incarnation();
        let mut store = VolatileStore::reopen(state);

        let wal_exists = match std::fs::symlink_metadata(&wal_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(OpenError::Corrupt);
                }
                true
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => return Err(OpenError::WriterLock(err)),
        };

        // `dir_sync_due`: whether the log's name is still to be made
        // durable before a frame relies on it.
        let (wal, footer_key, wal_len, wal_alloc_len, dir_sync_due) = if !wal_exists {
            let (wal, key) =
                write_fresh_wal_atomic(&wal_path, checkpoint_incarnation, checkpoint_rev)?;
            (wal, key, WAL_HEADER_LEN, WAL_HEADER_LEN, false)
        } else {
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&wal_path)
                .map_err(OpenError::WriterLock)?;
            let file_len = file.metadata().map_err(OpenError::WriterLock)?.len();
            if file_len < WAL_HEADER_V1_LEN {
                return Err(OpenError::Corrupt);
            }
            let mut raw_header = [0u8; WAL_HEADER_V1_LEN as usize];
            file.read_exact(&mut raw_header)
                .map_err(OpenError::WriterLock)?;
            let (wal_version, wal_incarnation, base_rev) = decode_wal_header(&raw_header)?;
            // A v2 header is checked whole before anything else is read or
            // cut: a damaged secret would make every genuine footer fail.
            let key = if wal_version == WAL_VERSION {
                if file_len < WAL_HEADER_LEN {
                    return Err(OpenError::Corrupt);
                }
                let mut rest = [0u8; (WAL_HEADER_LEN - WAL_HEADER_V1_LEN) as usize];
                file.read_exact(&mut rest).map_err(OpenError::WriterLock)?;
                Some(decode_wal_header_v2(&raw_header, &rest)?)
            } else {
                None
            };
            if wal_incarnation != checkpoint_incarnation {
                return Err(OpenError::Corrupt);
            }
            if base_rev > checkpoint_rev {
                return Err(OpenError::Corrupt);
            }
            if base_rev < checkpoint_rev {
                // Crash occurred after atomic checkpoint rename and before WAL rotation
                // (including upgrading past a stale v1 WAL behind the checkpoint).
                // The checkpoint's name may be one whose directory sync
                // failed: until it is durable, this log is the only durable
                // copy of the writes since the checkpoint before, and a
                // power loss after its replacement could restore that one.
                drop(file);
                points.sync(StorePoint::DirectorySync, || sync_parent_dir(path))?;
                let (wal, key) =
                    write_fresh_wal_atomic(&wal_path, checkpoint_incarnation, checkpoint_rev)?;
                (wal, key, WAL_HEADER_LEN, WAL_HEADER_LEN, false)
            } else if wal_version == WAL_VERSION_V1 {
                // ADR 0068: a cleanly compacted header-only v1 WAL (no frames
                // past the 24-byte header) upgrades cleanly to a fresh v2 WAL;
                // an uncompacted v1 WAL still holding frames fails closed.
                if !remaining_is_all_zero(&mut file, WAL_HEADER_V1_LEN, file_len)? {
                    return Err(OpenError::Corrupt);
                }
                drop(file);
                let (wal, key) =
                    write_fresh_wal_atomic(&wal_path, checkpoint_incarnation, checkpoint_rev)?;
                (wal, key, WAL_HEADER_LEN, WAL_HEADER_LEN, false)
            } else {
                let key = key.ok_or(OpenError::Corrupt)?;
                let (valid_len, clean_tail) = replay_wal(&mut file, file_len, &mut store, &key)?;
                let cut = !clean_tail && valid_len < file_len;
                if cut {
                    file.set_len(valid_len).map_err(OpenError::WriterLock)?;
                }
                // A replayed frame may be in the page cache only (its writer
                // stopped before its sync): the log is synced before any
                // recovered outcome is exposed, or a power loss could erase
                // an outcome the store confirmed.
                points.sync(StorePoint::LogSync, || {
                    if cut {
                        file.sync_all()
                    } else {
                        file.sync_data()
                    }
                    .map_err(OpenError::WriterLock)
                })?;
                // The log's name may be one whose directory sync failed
                // before a restart (a writer that did not sync it at open
                // could have written and confirmed frames there): a power
                // loss could restore the stale log it replaced. A replayed
                // frame is exposed only once that name is durable. A log
                // with no frame exposes nothing of its own: its sync waits
                // for the first frame (`dir_sync_due`).
                let replayed = valid_len > WAL_HEADER_LEN;
                if replayed {
                    points.sync(StorePoint::DirectorySync, || sync_parent_dir(&wal_path))?;
                }
                let alloc_len = if cut { valid_len } else { file_len };
                (file, key, valid_len, alloc_len, !replayed)
            }
        };

        Ok(Self {
            store,
            path: path.to_path_buf(),
            wal_path,
            wal,
            footer_key,
            wal_len,
            wal_alloc_len,
            checkpoint_bytes: DEFAULT_CHECKPOINT_BYTES,
            policy,
            sqlite_settings: Some(settings),
            lease,
            durability: Durability::Available,
            compact_at: DEFAULT_CHECKPOINT_BYTES,
            rotation_due: None,
            // The name of a log the open kept with no frame may be one
            // whose directory sync failed before a restart: it is made
            // durable before a frame relies on it. A kept log with frames
            // had its directory synced above; a log the open wrote was
            // renamed and its directory synced (the checkpoint's name with
            // it).
            dir_sync_due,
            stalled: false,
            stall_reported: false,
            points,
            #[cfg(feature = "log-write-points")]
            write_hook: None,
            encode_buf: Vec::new(),
        })
    }

    /// Observes the write stages of frames appended while the hook is installed.
    #[cfg(feature = "log-write-points")]
    pub fn set_write_hook(&mut self, hook: Option<Box<dyn FnMut(LogWritePoint) + Send>>) {
        self.write_hook = hook;
    }

    /// Whether the store has stalled: a checkpoint's rename could not be
    /// told to have taken effect or not, and nothing more is written (every
    /// write answers `PendingOrUnknown` with [`UnknownCause::Stalled`])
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

    /// The cause of a write answered unknown before its frame was written.
    fn unwritten_cause(&self) -> UnknownCause {
        if self.stalled {
            UnknownCause::Stalled
        } else {
            UnknownCause::Commit
        }
    }

    /// Configures the automatic checkpoint compaction threshold in bytes.
    pub fn set_checkpoint_bytes(&mut self, bytes: u64) {
        self.checkpoint_bytes = bytes.max(WAL_HEADER_LEN);
        self.compact_at = self.checkpoint_bytes;
    }

    /// Current `.mlog` byte length on disk.
    #[must_use]
    pub fn wal_len(&self) -> u64 {
        self.wal_len
    }

    /// SQLite settings from initial checkpoint load, if loaded from an existing file.
    #[must_use]
    pub fn sqlite_settings(&self) -> Option<&Settings> {
        self.sqlite_settings.as_ref()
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

    /// Borrow the underlying in-memory [`VolatileStore`].
    #[must_use]
    #[inline]
    pub fn store(&self) -> &VolatileStore {
        &self.store
    }

    /// Atomically checkpoints the full state into the Schema-14 / Schema-15
    /// SQLite database at `<path>` and rotates `<path>.mlog` to an empty log
    /// rooted at the new revision.
    ///
    /// An error once the image was renamed over `<path>` (its directory
    /// sync failed) leaves the checkpoint at the current revision in place:
    /// no frame is written until that sync succeeds and the log is replaced
    /// by one rooted there, since a frame appended to the log based before
    /// it would be discarded by the next open. A rename whose effect cannot
    /// be told stops every write until a reopen.
    pub fn compact(&mut self) -> Result<(), OpenError> {
        if self.stalled {
            return Err(OpenError::Corrupt);
        }
        self.settle_directory()?;
        self.rotate()?;
        let state = self.store.snapshot().map_err(OpenError::Read)?;
        let tmp = prepare_state_image(&self.path, &state, self.policy.as_ref(), &self.lease)?;
        if let Err(error) = remove_state_sidecars(&self.path, &self.lease) {
            let _ = remove_file(&tmp);
            return Err(error);
        }
        let _ = self.points.pass(StorePoint::CheckpointRenaming);
        if let Err(error) = std::fs::rename(&tmp, &self.path) {
            // An error of the rename is no proof it did not happen: the
            // image still under its temporary name says it did not. Any
            // other answer (the name gone, or no answer) does not say it
            // did: the old log is kept and nothing more is written until a
            // reopen reads which checkpoint holds.
            if matches!(tmp.try_exists(), Ok(true)) {
                let _ = remove_file(&tmp);
            } else {
                self.stalled = true;
            }
            return Err(OpenError::WriterLock(error));
        }
        self.rotation_due = Some((state.ledger.incarnation(), state.revision));
        if let Err(error) = self.points.sync(StorePoint::CheckpointRenamed, || {
            sync_parent_dir(&self.path)
        }) {
            self.dir_sync_due = true;
            return Err(error);
        }
        self.rotate()
    }

    /// Syncs the directory of the store if a sync is owed.
    fn settle_directory(&mut self) -> Result<(), OpenError> {
        if !self.dir_sync_due {
            return Ok(());
        }
        let wal_path = &self.wal_path;
        self.points
            .sync(StorePoint::DirectorySync, || sync_parent_dir(wal_path))?;
        self.dir_sync_due = false;
        Ok(())
    }

    /// Replaces the log by an empty one rooted at the checkpoint that made
    /// it stale, if there is one. The state has not moved since that
    /// checkpoint: no write is applied before its frame is in the log.
    fn rotate(&mut self) -> Result<(), OpenError> {
        let Some((incarnation, revision)) = self.rotation_due else {
            return Ok(());
        };
        debug_assert_eq!(self.store.revision, revision);
        let (wal, footer_key) = write_fresh_wal_atomic(&self.wal_path, incarnation, revision)?;
        self.wal = wal;
        self.footer_key = footer_key;
        self.wal_len = WAL_HEADER_LEN;
        self.wal_alloc_len = WAL_HEADER_LEN;
        self.compact_at = self.checkpoint_bytes;
        self.rotation_due = None;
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
        Ok(())
    }

    fn maybe_compact(&mut self) {
        if self.wal_len >= self.compact_at && self.compact().is_err() {
            // The commit that brought the log here is synchronised and stays
            // valid. An attempt writes the whole state: the next one waits
            // for as much log again.
            self.compact_at = self.wal_len.saturating_add(self.checkpoint_bytes);
        }
    }

    fn prepare_frame(&mut self, record_count: u16, write_body: impl FnOnce(&mut Vec<u8>)) {
        self.encode_buf.clear();
        self.encode_buf.extend_from_slice(&0u32.to_be_bytes());
        self.encode_buf
            .extend_from_slice(&record_count.to_be_bytes());
        write_body(&mut self.encode_buf);
        let body_len = self.encode_buf.len() - FRAME_HEADER_LEN as usize;
        let len_u32 = u32::try_from(body_len).expect("frame fits in u32");
        self.encode_buf[0..4].copy_from_slice(&len_u32.to_be_bytes());
        let crc = crc32c(&self.encode_buf);
        self.encode_buf.extend_from_slice(&crc.to_be_bytes());
        self.encode_buf.extend_from_slice(&len_u32.to_be_bytes());
        // Finalized in `flush_prepared_frame` once `self.wal_len` is settled
        // after any pending WAL rotation.
        self.encode_buf.extend_from_slice(&[0u8; FOOTER_TAG_LEN]);
        self.encode_buf.extend_from_slice(FRAME_FOOTER_MAGIC);
    }

    /// Whether recovery accepts the prepared frame: `replay_wal` reads no
    /// body longer than `MAX_FRAME_BYTES`.
    fn prepared_frame_is_readable(&self) -> bool {
        self.encode_buf.len() >= FRAME_OVERHEAD as usize
            && self.encode_buf.len() - FRAME_OVERHEAD as usize <= MAX_FRAME_BYTES
    }

    /// Appends the prepared frame to `.mlog` and calls `sync_data()`.
    /// On any I/O failure (or `Durability::Failing`), cuts `.mlog` back to
    /// `prev_len` and returns `Err(())`. A frame recovery would refuse is
    /// never written, and nothing is written to a log a checkpoint made
    /// stale until that log is replaced.
    fn flush_prepared_frame(&mut self) -> Result<u64, ()> {
        if self.durability == Durability::Failing
            || !self.prepared_frame_is_readable()
            || self.stalled
            || self.settle_directory().is_err()
            || self.rotate().is_err()
        {
            return Err(());
        }
        let prev_len = self.wal_len;
        let body_len = u32::try_from(self.encode_buf.len() - FRAME_OVERHEAD as usize)
            .expect("frame fits in u32");
        let tag = self.footer_key.footer_tag(prev_len, body_len);
        let tag_pos = self.encode_buf.len() - 4 - FOOTER_TAG_LEN;
        self.encode_buf[tag_pos..tag_pos + FOOTER_TAG_LEN].copy_from_slice(&tag);
        let frame_len = self.encode_buf.len() as u64;
        let needed_end = prev_len.saturating_add(frame_len);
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
            });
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
            Err(_) => {
                self.rollback_wal_to(prev_len);
                Err(())
            }
        }
    }

    /// Ends the log at `prev_len`. The cut of the file is an attempt: what
    /// it leaves is beyond the allocated length, and `ensure_preallocated`
    /// zero-fills it before another frame is written.
    fn rollback_wal_to(&mut self, prev_len: u64) {
        let _ = self
            .wal
            .set_len(prev_len)
            .and_then(|()| self.wal.sync_all());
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
    /// Exact parity with `SqliteStore::apply_group`: read-only groups execute
    /// without disk I/O (even under `Durability::Failing`); groups that need a
    /// write either commit durably as one atomic frame or leave state untouched
    /// and answer `PendingOrUnknown` for every member.
    ///
    /// One exception: a group whose frame would exceed `MAX_FRAME_BYTES` is
    /// committed as two groups, the first half before the second.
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
        if let Some(at) = first_conflicting_member(commands, &to_log) {
            // Both members are valid against the state before the group,
            // but the first one written settles the operation and the
            // second is then refused as a violation, which recovery reads
            // as damage. The group is committed as two, split before the
            // second: what the caller would have seen had it presented
            // them apart.
            drop(to_log);
            let (first, second) = commands.split_at(at);
            let mut replies = self.apply_group(first)?;
            replies.extend(self.apply_group(second)?);
            return Ok(replies);
        }
        let count = u16::try_from(to_log.len()).expect("LOG_MAX_GROUP fits in u16");
        self.prepare_frame(count, |buf| {
            for cmd in &to_log {
                encode_command_record(buf, cmd);
            }
        });
        if !self.prepared_frame_is_readable() {
            // The group is committed as two, in order, each half a frame
            // of its own: what the caller would have seen had it presented
            // two groups. A half reduced to one command that still does
            // not fit is answered unknown by `apply`.
            self.encode_buf.clear();
            drop(to_log);
            let (first, second) = commands.split_at(commands.len() / 2);
            let mut replies = self.apply_group(first)?;
            replies.extend(self.apply_group(second)?);
            return Ok(replies);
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
        let replies: Vec<Applied> = commands
            .iter()
            .map(|c| {
                let in_frame = logged.next_if(|l| std::ptr::eq(**l, *c)).is_some();
                let res = self.store.apply(c);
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
}

impl DurableStore for LogStore {
    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        self.store.read_wills(after, limit, budget)
    }

    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<PublicationId>,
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
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Err(ReadError::Io);
        };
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
        let Ok(prev_len) = self.flush_prepared_frame() else {
            return Err(ReadError::Io);
        };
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
        self.prepare_frame(1, |buf| {
            encode_command_record(buf, command);
        });
        let Ok(prev_len) = self.flush_prepared_frame() else {
            let probe = self.on_failing_medium(std::slice::from_ref(&command))[0];
            return if probe == Applied::unknown(UnknownCause::FailingMedium) {
                Applied::unknown(self.unwritten_cause())
            } else {
                probe
            };
        };
        let res = self.store.apply(command);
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

    fn read_work_with_budget(
        &self,
        session: SessionId,
        after: Option<DeliveryId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WorkPage, ReadError> {
        self.store
            .read_work_with_budget(session, after, limit, budget)
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        self.store.snapshot_with_budget(budget)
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

fn encode_command_record(buf: &mut Vec<u8>, cmd: &Command) {
    buf.push(TAG_COMMAND);
    let len_pos = buf.len();
    buf.extend_from_slice(&0u32.to_be_bytes());
    let recipe_start = buf.len();
    cmd.recipe.encode_canonical_into(buf);
    let rlen = u32::try_from(buf.len() - recipe_start).expect("recipe fits in u32");
    buf[len_pos..len_pos + 4].copy_from_slice(&rlen.to_be_bytes());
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
            buf.extend_from_slice(&anchor.reading.domain);
            buf.extend_from_slice(&anchor.reading.tick.to_be_bytes());
            buf.extend_from_slice(&anchor.logical.to_be_bytes());
        }
    }
    buf.extend_from_slice(&reading.domain);
    buf.extend_from_slice(&reading.tick.to_be_bytes());
}

fn encode_expire_messages_record(
    buf: &mut Vec<u8>,
    now: MessageTime,
    after: Option<PublicationId>,
    limit: u32,
) {
    buf.push(TAG_EXPIRE_MESSAGES);
    buf.extend_from_slice(&now.domain);
    buf.extend_from_slice(&now.tick.to_be_bytes());
    match after {
        None => buf.push(0),
        Some(pub_id) => {
            buf.push(1);
            buf.extend_from_slice(&pub_id.to_be_bytes());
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

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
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

    fn take_32(&mut self) -> Result<[u8; 32], OpenError> {
        let mut out = [0u8; 32];
        out.copy_from_slice(self.take(32)?);
        Ok(out)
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

/// Scans `[scan_start, scan_end)` for any self-authenticating v2 frame footer
/// proving committed frame damage at or after `pos`:
/// - any valid footer with `computed_start > pos` proves a subsequent frame was
///   written past `pos`;
/// - when `declared_len` is `Some(l)` (non-zero damaged header at `pos`), a
///   valid footer with `computed_start == pos` and `body_len != l` proves the
///   frame's own header length was corrupted (a torn tail cannot leave a
///   nonzero header disagreeing with its own authenticated footer).
fn has_conflicting_frame_footer(
    file: &mut File,
    key: &FooterKey,
    pos: u64,
    declared_len: Option<u32>,
    scan_start: u64,
    scan_end: u64,
) -> Result<bool, OpenError> {
    let last_nz = last_nonzero_end(file, scan_start, scan_end)?;
    if last_nz < scan_start.saturating_add(4) {
        return Ok(false);
    }
    // The fields a footer holds before its magic.
    const BEFORE_MAGIC: usize = 4 + FOOTER_TAG_LEN;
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
        let mut i = BEFORE_MAGIC;
        while i + 4 <= total {
            if &buf[i..i + 4] == FRAME_FOOTER_MAGIC {
                let magic_off = read_from + i as u64;
                if magic_off >= scan_start {
                    let len_at = i - BEFORE_MAGIC;
                    let body_len = u32::from_be_bytes([
                        buf[len_at],
                        buf[len_at + 1],
                        buf[len_at + 2],
                        buf[len_at + 3],
                    ]);
                    let tag = &buf[i - FOOTER_TAG_LEN..i];
                    if (2..=MAX_FRAME_BYTES as u32).contains(&body_len) {
                        let frame_end_off = magic_off + 4;
                        let total_frame = FRAME_OVERHEAD + u64::from(body_len);
                        if let Some(computed_start) = frame_end_off.checked_sub(total_frame)
                            && (computed_start > pos
                                || (computed_start == pos
                                    && declared_len.is_some_and(|declared| body_len != declared)))
                            && tags_equal(tag, &key.footer_tag(computed_start, body_len))
                        {
                            return Ok(true);
                        }
                    }
                }
            }
            i += 1;
        }
        offset += want as u64;
    }
    Ok(false)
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
        let remaining = file_len - pos;
        if remaining < FRAME_HEADER_LEN {
            let clean = remaining_is_all_zero(file, pos, file_len)?;
            return Ok((pos, clean));
        }
        let mut len_bytes = [0u8; 4];
        file.read_exact(&mut len_bytes)
            .map_err(OpenError::WriterLock)?;
        let body_len = u32::from_be_bytes(len_bytes) as usize;
        if body_len == 0 {
            // The zero-filled tail of the allocation.
            if remaining_is_all_zero(file, pos + 4, file_len)? {
                return Ok((pos, true));
            }
            // Or a single uncommitted frame cut by a power loss that kept
            // later sectors and lost its first. That sector holds zeros from
            // `pos` to its end, nothing lies past the reach of one frame, and
            // no self-authenticating v2 footer proves a subsequent frame
            // started strictly past `pos`. Anything else is damage.
            let sector_end = (pos / SECTOR_BYTES + 1) * SECTOR_BYTES;
            let frame_end = pos
                .saturating_add(FRAME_OVERHEAD)
                .saturating_add(MAX_FRAME_BYTES as u64);
            if remaining_is_all_zero(file, pos + 4, sector_end.min(file_len))?
                && remaining_is_all_zero(file, frame_end, file_len)?
                && !has_conflicting_frame_footer(
                    file,
                    key,
                    pos,
                    None,
                    sector_end,
                    frame_end.min(file_len),
                )?
            {
                return Ok((pos, false));
            }
            return Err(OpenError::Corrupt);
        }
        let declared_len = Some(u32::from_be_bytes(len_bytes));
        if remaining < FRAME_OVERHEAD + 2 {
            return Ok((pos, false));
        }
        if !(2..=MAX_FRAME_BYTES).contains(&body_len) {
            if remaining <= 4096
                && !has_conflicting_frame_footer(
                    file,
                    key,
                    pos,
                    declared_len,
                    pos + FRAME_HEADER_LEN,
                    file_len,
                )?
            {
                return Ok((pos, false));
            }
            return Err(OpenError::Corrupt);
        }
        let total_frame = FRAME_OVERHEAD
            .checked_add(body_len as u64)
            .ok_or(OpenError::Corrupt)?;
        if total_frame > remaining {
            // Torn tail frame at EOF before fdatasync completed: truncate here
            // unless a subsequent or contradicting v2 footer proves length damage.
            if has_conflicting_frame_footer(
                file,
                key,
                pos,
                declared_len,
                pos + FRAME_HEADER_LEN,
                file_len,
            )? {
                return Err(OpenError::Corrupt);
            }
            return Ok((pos, false));
        }
        frame_buf.clear();
        frame_buf
            .try_reserve_exact(4 + body_len)
            .map_err(|_| OpenError::Read(ReadError::AllocationFailed))?;
        frame_buf.extend_from_slice(&len_bytes);
        frame_buf.resize(4 + body_len, 0);
        file.read_exact(&mut frame_buf[4..])
            .map_err(OpenError::WriterLock)?;
        let mut footer = [0u8; FRAME_FOOTER_LEN as usize];
        file.read_exact(&mut footer)
            .map_err(OpenError::WriterLock)?;
        let expected_crc = u32::from_be_bytes([footer[0], footer[1], footer[2], footer[3]]);
        let trailer_len = u32::from_be_bytes([footer[4], footer[5], footer[6], footer[7]]);
        let footer_tag = &footer[8..8 + FOOTER_TAG_LEN];
        let footer_magic = &footer[8 + FOOTER_TAG_LEN..];
        let actual_crc = crc32c(&frame_buf);
        if actual_crc != expected_crc
            || trailer_len as usize != body_len
            || footer_magic != FRAME_FOOTER_MAGIC
            || !tags_equal(footer_tag, &key.footer_tag(pos, body_len as u32))
        {
            if (pos + total_frame == file_len
                || remaining_is_all_zero(file, pos + total_frame, file_len)?)
                && !has_conflicting_frame_footer(
                    file,
                    key,
                    pos,
                    declared_len,
                    pos + FRAME_HEADER_LEN,
                    file_len,
                )?
            {
                // Corrupt final frame at EOF / pre-allocated tail (torn write before fdatasync).
                return Ok((pos, false));
            }
            // Corruption before non-zero frames means an earlier committed frame was damaged.
            return Err(OpenError::Corrupt);
        }
        replay_frame_body(&frame_buf[4..], store)?;
        pos += total_frame;
    }
    Ok((pos, true))
}

/// Applies the records of one frame again. A frame whose call wrote nothing
/// is cut from the log, but a crash before the cut leaves it: its replay is
/// refused by the state as the call was, which is why a refusal here is not
/// an error. A violation is: the state never accepted that record.
fn replay_frame_body(body: &[u8], store: &mut VolatileStore) -> Result<(), OpenError> {
    let mut cur = Cursor::new(body);
    let count = cur.take_u16()?;
    let limits = store.limits;
    for _ in 0..count {
        let tag = cur.take_u8()?;
        match tag {
            TAG_COMMAND => {
                let rlen = cur.take_u32()? as usize;
                let rbytes = cur.take(rlen)?;
                let recipe = Recipe::decode_canonical(
                    rbytes,
                    limits.max_targets_per_admission,
                    limits.max_topic_bytes,
                )
                .map_err(|_| OpenError::Corrupt)?;
                let frozen = FrozenRecipe::freeze(recipe).map_err(|_| OpenError::Corrupt)?;
                let has_payload = cur.take_u8()?;
                let payload = match has_payload {
                    0 => None,
                    1 => {
                        let plen = cur.take_u32()? as usize;
                        let pbytes = cur.take(plen)?;
                        Some(
                            SharedBytes::copy_from(pbytes, limits.max_payload_bytes)
                                .map_err(|_| OpenError::Corrupt)?,
                        )
                    }
                    _ => return Err(OpenError::Corrupt),
                };
                let cmd = Command {
                    recipe: frozen,
                    payload,
                };
                let applied = store.apply(&cmd);
                if matches!(applied.reply(), StoreReply::Violation(_)) {
                    return Err(OpenError::Corrupt);
                }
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
                let has_expected = cur.take_u8()?;
                let expected = match has_expected {
                    0 => None,
                    1 => {
                        let domain = cur.take_32()?;
                        let tick = cur.take_u64()?;
                        let logical = cur.take_u64()?;
                        Some(SessionClockAnchor {
                            reading: SessionClockReading { domain, tick },
                            logical,
                        })
                    }
                    _ => return Err(OpenError::Corrupt),
                };
                let domain = cur.take_32()?;
                let tick = cur.take_u64()?;
                store
                    .checkpoint_session_clock(expected, SessionClockReading { domain, tick })
                    .map_err(OpenError::Read)?;
            }
            TAG_EXPIRE_MESSAGES => {
                let domain = cur.take_32()?;
                let tick = cur.take_u64()?;
                let has_after = cur.take_u8()?;
                let after = match has_after {
                    0 => None,
                    1 => Some(
                        PublicationId::from_be_slice(cur.take(32)?)
                            .map_err(|_| OpenError::Corrupt)?,
                    ),
                    _ => return Err(OpenError::Corrupt),
                };
                let limit = cur.take_u32()?;
                store
                    .expire_messages(MessageTime { domain, tick }, after, limit)
                    .map_err(OpenError::Read)?;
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
    use super::{FooterKey, crc32c, tags_equal};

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
        use mqttiumd_store_api::{Applied, DurableStore, UnknownCause};
        use mqttiumd_store_sqlite::{SqliteStore, acquire_writer_lock, save_state_atomic};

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

        // Snapshot at u64::MAX and compare against SQLite on the same state.
        let mut state = world.store.snapshot().expect("snapshot");
        let saved_revision = state.revision;
        state.revision = u64::MAX;
        let sql_dir = TempDir::new("sqlite");
        let sql_path = sql_dir.0.join("store.sqlite");
        let lease = acquire_writer_lock(&sql_path).expect("lease");
        save_state_atomic(&sql_path, &state, None, &lease).expect("save");
        drop(lease);
        let mut sql = SqliteStore::open(&sql_path).expect("open sqlite");

        let fresh = world.admission(2, 8, b"payload", &[world.c]);
        let expected_group = sql
            .apply_group(&[&committed, &fresh])
            .expect("sqlite group");
        let expected_single = sql.apply(&fresh);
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
}
