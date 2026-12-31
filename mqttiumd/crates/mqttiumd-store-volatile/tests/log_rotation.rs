//! The rotation of the `log` store (`<path>.mlog` sealed, `<path>.mlog.next`
//! appended to, the checkpoint installed, then the promotion): a crash at
//! every boundary, a second crash during the recovery, the states a power
//! loss leaves when a directory entry was not yet durable, injected
//! failures of every rename and directory sync, damage in each segment,
//! and the file sets recovery must refuse without touching them.
//!
//! A crash is a panic raised by the rotation hook at its point and caught
//! around the call: the store is then dropped, which closes its files and
//! releases its lease and does nothing else, as a killed process.

#![cfg(feature = "log-write-points")]

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqttiumd_contract::capacity::ExchangeSlots;
use mqttiumd_contract::command::{
    ClaimedPublication, Command, FinishDelivery, FrozenRecipe, InlineClaim, Recipe,
};
use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision, StoreIncarnation};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_lab::store::child_spawns::{settle, spawning};
use mqttiumd_lab::store::conformance::{
    World, fixture_limits, open as open_epoch, operation_id, publication_id,
};
use mqttiumd_lab::store::limits_conformance::every_file;
use mqttiumd_store_api::progress::{Progress, advance};
use mqttiumd_store_api::{
    AdminCommand, Budget, DurableState, DurableStore, Limits, ReadError, ReceiptLimit, RunLimits,
    Shares,
};
use mqttiumd_store_sqlite::{OpenError, StoragePolicy, apply_policy, inspect, inspect_policy};
use mqttiumd_store_volatile::log::{CAP_WORKER_WAIT, ImageGate, Report, StoreHook, StorePoint};
use mqttiumd_store_volatile::{Contents, LogStore, VolatileHandle};

static NEXT: AtomicU64 = AtomicU64::new(0);

const HEADER: u64 = 44;
const FLAGS_KEYED: u16 = 0x0001;
const FLAGS_SEALED: u16 = 0x0007;
/// The log grows by this much before a rotation and between attempts.
const THRESHOLD: u64 = 2048;

/// A pause no run reaches: a failed checkpoint is then attempted again for
/// the growth of the log only (`LogStore::set_retry_pause`).
const NO_RETRY_IN_TIME: std::time::Duration = std::time::Duration::from_secs(3600);

/// A directory of a scenario, removed with it; kept when the scenario
/// fails, for its files.
struct TempDir(PathBuf);

impl std::ops::Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

fn temp_dir(name: &str) -> TempDir {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-rotation-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("isolated directory");
    TempDir(dir)
}

/// Every open of this file: one that follows the close of the same store
/// must not find it held by a child of a test beside it (`child_spawns`).
fn open_log(
    path: &Path,
    incarnation: StoreIncarnation,
    limits: Limits,
    policy: Option<StoragePolicy>,
    require_existing: bool,
) -> Result<LogStore, OpenError> {
    settle();
    LogStore::open_or_create(path, incarnation, limits, policy, require_existing)
}

/// `open_log`, with a hook at the store points.
fn open_log_hooked(
    path: &Path,
    incarnation: StoreIncarnation,
    limits: Limits,
    policy: Option<StoragePolicy>,
    require_existing: bool,
    hook: StoreHook,
) -> Result<LogStore, OpenError> {
    settle();
    LogStore::open_or_create_with_store_hook(
        path,
        incarnation,
        limits,
        policy,
        require_existing,
        hook,
    )
}

fn limits() -> Limits {
    Limits {
        budget: Budget::of(1024 * 1024),
        references: Shares::of(256),
        exchange_slots: ExchangeSlots::new(128),
        receipt_slots: ReceiptLimit::of(256),
        // Every seventh step creates a session: room for the longest run.
        max_sessions: 1024,
        ..fixture_limits()
    }
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// The flags and base revision of the header of a segment.
fn header_of(path: &Path) -> (u16, u64) {
    let raw = std::fs::read(path).expect("segment");
    (
        u16::from_be_bytes([raw[6], raw[7]]),
        u64::from_be_bytes(raw[16..24].try_into().unwrap()),
    )
}

/// Rewrites fields of the header of a segment, with a valid check.
fn rewrite_header(path: &Path, edit: impl FnOnce(&mut [u8])) {
    let mut raw = std::fs::read(path).expect("segment");
    edit(&mut raw[..40]);
    let check = crc32c(&raw[..40]);
    raw[40..44].copy_from_slice(&check.to_be_bytes());
    std::fs::write(path, &raw).expect("rewrite");
}

fn flip_byte(path: &Path, at: u64) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut byte = [0u8; 1];
    file.seek(SeekFrom::Start(at)).unwrap();
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0xff;
    file.seek(SeekFrom::Start(at)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

/// The logical end of a segment: its length less the zeros of its tail.
fn logical_len(path: &Path) -> u64 {
    let raw = std::fs::read(path).unwrap();
    raw.iter()
        .rposition(|&b| b != 0)
        .map_or(0, |p| p as u64 + 1)
}

/// What the hook of a scenario does: fails points, crashes at one, and
/// copies files at some.
#[derive(Default)]
struct Script {
    /// Points that fail, each once per entry.
    fail: Vec<StorePoint>,
    /// Whether they fail for want of room.
    full: bool,
    /// Points that fail as long as `broken` holds.
    fail_while_broken: Vec<StorePoint>,
    broken: bool,
    /// Sets `broken` when this point passes.
    break_at: Option<StorePoint>,
    /// The point to crash at, and how many passes to let through first.
    crash_at: Option<(StorePoint, u32)>,
    /// `(point, from, to)`: copies `from` to `to` when `point` passes.
    copy_at: Vec<(StorePoint, PathBuf, PathBuf)>,
    /// `(point, path)`: replaces the file named `path` by a copy of it, a
    /// file of its own, when `point` passes.
    replace_at: Vec<(StorePoint, PathBuf)>,
    /// `(point, path)`: replaces the segment named `path` by a file of its
    /// own whose header has another secret of its footers (a log someone
    /// else made), when `point` passes.
    forge_at: Vec<(StorePoint, PathBuf)>,
    /// `(point, path)`: puts someone else's file (`FOREIGN`) at `path`,
    /// replacing what is there, when `point` passes.
    foreign_at: Vec<(StorePoint, PathBuf)>,
    /// `(point, path)`: when `point` passes, replaces every checkpoint
    /// image in the temporary directory of the store at `path` by a file of
    /// someone else's, a copy of the checkpoint at `path` as it is then;
    /// the identity of each replacement is pushed to `swapped`.
    swap_images_at: Vec<(StorePoint, PathBuf)>,
    swapped: Vec<(u64, u64)>,
    /// `(point, path)`: a second process opens the store at `path` when
    /// `point` passes; what it gets is pushed to `probes`.
    probe_at: Vec<(StorePoint, PathBuf)>,
    probes: Vec<(StorePoint, String)>,
    /// Every point passed, in order.
    seen: Vec<StorePoint>,
    /// The file takes the changes since the last checkpoint. Otherwise an
    /// image of the whole state replaces it, as where it cannot take them.
    changes: bool,
}

const CRASH: &str = "crash at a rotation point";

/// The content of a file the store did not make.
const FOREIGN: &[u8] = b"someone else's file";

fn hook(script: &Arc<Mutex<Script>>) -> StoreHook {
    let script = Arc::clone(script);
    Box::new(move |point| {
        let mut s = script.lock().unwrap();
        if point == StorePoint::ChangesDue && !s.changes {
            return Err(std::io::Error::other("an image"));
        }
        s.seen.push(point);
        let copies: Vec<(PathBuf, PathBuf)> = s
            .copy_at
            .iter()
            .filter(|(p, _, _)| *p == point)
            .map(|(_, from, to)| (from.clone(), to.clone()))
            .collect();
        for (from, to) in copies {
            std::fs::copy(&from, &to).expect("copy at a point");
        }
        let probes: Vec<PathBuf> = s
            .probe_at
            .iter()
            .filter(|(p, _)| *p == point)
            .map(|(_, path)| path.clone())
            .collect();
        for path in probes {
            let answer = second_process_opens(&path);
            s.probes.push((point, answer));
        }
        for (_, path) in s.replace_at.iter().filter(|(p, _)| *p == point) {
            let copy = suffixed(path, ".replacement");
            std::fs::copy(path, &copy).expect("copy at a point");
            std::fs::rename(&copy, path).expect("replace at a point");
        }
        for (_, path) in s.foreign_at.iter().filter(|(p, _)| *p == point) {
            let foreign = suffixed(path, ".foreign");
            std::fs::write(&foreign, FOREIGN).expect("a foreign file");
            std::fs::rename(&foreign, path).expect("foreign at a point");
        }
        for (_, path) in s.forge_at.iter().filter(|(p, _)| *p == point) {
            let forged = suffixed(path, ".forged");
            std::fs::copy(path, &forged).expect("copy at a point");
            rewrite_header(&forged, |header| header[24] ^= 0xff);
            std::fs::rename(&forged, path).expect("forge at a point");
        }
        let swaps: Vec<PathBuf> = s
            .swap_images_at
            .iter()
            .filter(|(p, _)| *p == point)
            .map(|(_, path)| path.clone())
            .collect();
        for path in swaps {
            let temps = suffixed(&path, ".mqttiumd-tmp");
            for image in images_left(&path) {
                let forged = temps.join("forged");
                std::fs::copy(&path, &forged).expect("a forged image");
                std::fs::rename(&forged, temps.join(&image)).expect("swap at a point");
                s.swapped.push(identity(&temps.join(&image)));
            }
        }
        if let Some((at, skip)) = s.crash_at.as_mut()
            && *at == point
        {
            if *skip == 0 {
                drop(s);
                std::panic::panic_any(CRASH);
            }
            *skip -= 1;
        }
        if s.break_at == Some(point) {
            s.broken = true;
        }
        if s.broken && s.fail_while_broken.contains(&point) {
            return Err(std::io::Error::other("injected"));
        }
        if let Some(at) = s.fail.iter().position(|p| *p == point) {
            s.fail.remove(at);
            return Err(if s.full {
                std::io::ErrorKind::StorageFull.into()
            } else {
                std::io::Error::other("injected")
            });
        }
        Ok(())
    })
}

/// The device and inode of the file named `path`.
fn identity(path: &Path) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::symlink_metadata(path).expect("a file");
    (meta.dev(), meta.ino())
}

fn is_crash(payload: &(dyn std::any::Any + Send)) -> bool {
    payload.downcast_ref::<&str>() == Some(&CRASH)
}

/// A store under a hook, and the sequence of its operations.
struct Run {
    path: PathBuf,
    world: World<LogStore>,
    sequence: u64,
    /// The checkpoint threshold of the store; `.mlog.next` holds at most
    /// twice that before a frame waits for the checkpoint.
    checkpoint_bytes: u64,
    /// When set, every `step` first waits until the image worker is not
    /// writing any more (`await_image`, a look, never a join): the worker
    /// is then faster than the log whatever the medium, and each step of
    /// the rotation is taken after a committed write, never at the cap.
    /// For the scenarios about what follows a rotation's steps, not about
    /// the cap; off (the default) the log may outrun the worker, as on a
    /// medium whose syncs cost nothing.
    worker_first: bool,
    /// Last: removed once the store is dropped.
    dir: TempDir,
}

/// What `store` has to tell the operator now, in order.
fn reports(store: &mut LogStore) -> Vec<Report> {
    let now = Instant::now();
    std::iter::from_fn(|| store.take_report(now)).collect()
}

/// Presents to `store` a write that says why it is refused, that of a clock.
fn ask(store: &mut LogStore) -> Result<(), ReadError> {
    use mqttiumd_lab::store::retained_conformance::expiry::{at, reading};
    let clock = store.snapshot()?.session_clock;
    store
        .checkpoint_session_clock(clock, reading(at(1)))
        .map(drop)
}

impl Run {
    fn new(name: &str, script: &Arc<Mutex<Script>>) -> Self {
        let dir = temp_dir(name);
        let path = dir.join("store.sqlite");
        let mut world = World::with_limits(
            &|incarnation, lim| open_log(&path, incarnation, lim, None, false).expect("log"),
            limits(),
        );
        let start = world.store.wal_len();
        world.store.set_checkpoint_bytes(start + THRESHOLD);
        world.store.set_store_hook(Some(hook(script)));
        Self {
            dir,
            path,
            world,
            sequence: 0,
            checkpoint_bytes: start + THRESHOLD,
            worker_first: false,
        }
    }

    fn wal(&self) -> PathBuf {
        suffixed(&self.path, ".mlog")
    }

    fn next(&self) -> PathBuf {
        suffixed(&self.path, ".mlog.next")
    }

    /// One more operation: an admission, or every seventh a session created
    /// by the administration, which is not idempotent. `Err(())` when it
    /// crashed; its frame is then synced and applied.
    ///
    /// A frame refused at the cap of `.mlog.next` because the worker was
    /// still writing the image is submitted again once the worker ended
    /// (`await_image`): what a client does with an unknown answer, and what
    /// these scenarios assume of a worker slower than the log.
    fn step(&mut self) -> Result<bool, ()> {
        loop {
            if self.worker_first {
                await_image(&self.world.store);
            }
            let stalls = self.world.store.checkpoint_stats().cap_stalls;
            let committed = self.step_once();
            if committed != Ok(false) || self.world.store.checkpoint_stats().cap_stalls == stalls {
                return committed;
            }
            self.sequence -= 1;
            await_image(&self.world.store);
        }
    }

    /// One more operation, as `step`, answered by the store as it is.
    fn step_once(&mut self) -> Result<bool, ()> {
        self.sequence += 1;
        let sequence = self.sequence;
        let world = &mut self.world;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if sequence % 7 == 3 {
                world
                    .store
                    .admin(AdminCommand::CreateSession {
                        client_id: format!("admin-{sequence}").into_bytes(),
                    })
                    .is_ok()
            } else {
                let packet_id = u16::try_from(sequence).expect("small");
                let command = world.admission(sequence, packet_id, &[0x5a; 200], &[world.b]);
                world.store.apply(&command).committed_now()
            }
        }));
        match outcome {
            Ok(committed) => Ok(committed),
            Err(payload) if is_crash(payload.as_ref()) => Err(()),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    /// One step while this thread holds the image worker at a closed gate
    /// (`open` opens it), below the cap of `.mlog.next`: at the cap the
    /// frame would be refused while the worker is held, and `step` would
    /// wait for the gate. A step that could reach the cap opens the gate
    /// first and fails, naming how close it came. `frame` is the largest
    /// frame seen so far, updated.
    fn step_held(
        &mut self,
        open: &std::sync::mpsc::Sender<()>,
        frame: &mut u64,
    ) -> Result<bool, ()> {
        let before = logical_len(&self.next());
        let cap = 2 * self.checkpoint_bytes;
        if before + 2 * *frame > cap {
            let _ = open.send(());
            panic!(
                "step {}: `.mlog.next` at {before} with frames up to {frame} comes within a frame of its cap {cap}; `.mlog` {} {:?}",
                self.sequence + 1,
                logical_len(&self.wal()),
                self.world.store.checkpoint_stats()
            );
        }
        let committed = self.step();
        *frame = (*frame).max(logical_len(&self.next()).saturating_sub(before));
        committed
    }

    /// With the image worker held at a closed gate, steps below the cap of
    /// `.mlog.next`, every one committed, until the next frame is one at
    /// the cap.
    fn step_to_the_cap(&mut self) {
        let cap = 2 * self.checkpoint_bytes;
        let mut frame = 0;
        for _ in 0..64 {
            let before = logical_len(&self.next());
            if before >= cap {
                break;
            }
            assert_eq!(
                self.step_once(),
                Ok(true),
                "below the cap: {before} of {cap}"
            );
            frame = logical_len(&self.next()).saturating_sub(before);
        }
        assert!(
            logical_len(&self.next()) >= cap,
            "the cap {cap} is reached, frames of {frame}"
        );
    }

    /// Steps until `until` holds after a committed step; panics if more
    /// than 64 steps do not get there.
    fn step_until(&mut self, until: impl Fn(&Self) -> bool) {
        for _ in 0..64 {
            let committed = self.step();
            assert_eq!(
                committed,
                Ok(true),
                "step {}: `.mlog` {} `.mlog.next` {:?} total {} stalled {} {:?}",
                self.sequence,
                logical_len(&self.wal()),
                self.next().exists().then(|| logical_len(&self.next())),
                self.world.store.wal_len(),
                self.world.store.is_stalled(),
                self.world.store.checkpoint_stats()
            );
            if until(self) {
                return;
            }
        }
        panic!("not reached");
    }

    /// Steps until `until` holds after a step; every step before is
    /// committed, the one after which it holds may be refused: a step of
    /// the image's installation or promotion is taken after a committed
    /// write, or, when the worker is slower than the log, by the write that
    /// reaches the cap of `.mlog.next`, before its frame, and a failure
    /// there refuses that frame. A step refused for any other reason fails.
    fn step_until_reached(&mut self, until: impl Fn(&Self) -> bool) {
        for _ in 0..64 {
            let before = self.world.store.checkpoint_stats();
            let committed = self.step();
            if until(self) {
                assert!(committed.is_ok(), "step {}: no crash", self.sequence);
                let after = self.world.store.checkpoint_stats();
                assert!(
                    committed == Ok(true)
                        || after.cap_waits > before.cap_waits
                        || after.cap_refusals > before.cap_refusals,
                    "step {}: refused below the cap {after:?}",
                    self.sequence
                );
                return;
            }
            assert_eq!(
                committed,
                Ok(true),
                "step {}: {:?}",
                self.sequence,
                self.world.store.checkpoint_stats()
            );
        }
        panic!("not reached");
    }

    /// Steps until one crashes; returns the state it leaves.
    fn step_until_crash(&mut self) -> DurableState {
        for _ in 0..64 {
            match self.step() {
                Ok(committed) => assert!(
                    committed,
                    "step {}: log {} next {} {:?}",
                    self.sequence,
                    self.world.store.wal_len(),
                    logical_len(&self.next()),
                    self.world.store.checkpoint_stats()
                ),
                Err(()) => return self.world.store.snapshot().expect("state at the crash"),
            }
        }
        panic!("no crash");
    }
}

/// The points before `.mlog.next` exists, or while it is created.
const EARLY: [StorePoint; 4] = [
    StorePoint::Sealing,
    StorePoint::NextWritten,
    StorePoint::NextRenamed,
    StorePoint::NextDirSync,
];
/// The points of the checkpoint and the promotion.
const LATE: [StorePoint; 6] = [
    StorePoint::ImageWritten,
    StorePoint::CheckpointRenamed,
    StorePoint::CheckpointDirSync,
    StorePoint::Promoting,
    StorePoint::PromotedRenamed,
    StorePoint::PromotedDirSync,
];

/// The points of a start that takes a rotation up. Those of its end follow, as
/// in the run that began it.
const START: [StorePoint; 2] = [StorePoint::LogSync, StorePoint::DirectorySync];

/// Opens the store at `path` with `script`'s hook: a crash at a point is
/// `Err(None)`.
fn open_scripted(path: &Path, script: &Arc<Mutex<Script>>) -> Result<LogStore, Option<OpenError>> {
    let opened = catch_unwind(AssertUnwindSafe(|| {
        open_log_hooked(
            path,
            StoreIncarnation::new(9),
            limits(),
            None,
            true,
            hook(script),
        )
    }));
    match opened {
        Ok(result) => result.map_err(Some),
        Err(payload) if is_crash(payload.as_ref()) => Err(None),
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// The same, and the rotation it takes up is completed.
fn complete_scripted(
    path: &Path,
    script: &Arc<Mutex<Script>>,
) -> Result<LogStore, Option<OpenError>> {
    let mut store = open_scripted(path, script)?;
    match catch_unwind(AssertUnwindSafe(|| store.compact())) {
        Ok(done) => done.map(|()| store).map_err(Some),
        Err(payload) if is_crash(payload.as_ref()) => Err(None),
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// What the broker does before it opens the store at `path` in another mode.
fn take_in(path: &Path, limits: Limits) -> Result<bool, OpenError> {
    settle();
    LogStore::take_in(path, &limits.into(), None)
}

/// A directory a crash left, and the state it must recover.
struct Crashed {
    dir: TempDir,
    path: PathBuf,
    expected: DurableState,
}

impl Crashed {
    fn wal(&self) -> PathBuf {
        suffixed(&self.path, ".mlog")
    }

    fn next(&self) -> PathBuf {
        suffixed(&self.path, ".mlog.next")
    }

    /// A copy of the directory, to recover in more than one way.
    fn copy(&self, name: &str) -> Self {
        let dir = temp_dir(name);
        for entry in std::fs::read_dir(&*self.dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                std::fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
            }
        }
        Self {
            path: dir.join(self.path.file_name().unwrap()),
            dir,
            expected: self.expected.clone(),
        }
    }

    fn open(&self) -> Result<LogStore, OpenError> {
        open_log(&self.path, StoreIncarnation::new(9), limits(), None, true)
    }

    /// Opens, checks the state, writes once more and checks the reopen, then
    /// that of the rotation completed.
    fn recovers(&self, what: &str) {
        let mut store = self.open().unwrap_or_else(|e| panic!("{what}: {e:?}"));
        assert_eq!(store.snapshot().unwrap(), self.expected, "{what}");
        let more = AdminCommand::CreateSession {
            client_id: b"after-recovery".to_vec(),
        };
        store.admin(more).expect("a write after recovery");
        let after = store.snapshot().unwrap();
        drop(store);
        for again in ["again", "completed"] {
            let mut store = self
                .open()
                .unwrap_or_else(|e| panic!("{what}, {again}: {e:?}"));
            assert_eq!(store.snapshot().unwrap(), after, "{what}, {again}");
            store
                .compact()
                .unwrap_or_else(|e| panic!("{what}, {again}: {e:?}"));
            assert!(!self.next().exists(), "{what}, {again}");
        }
    }

    /// The broker started in another mode finds the state, once the log is
    /// taken in where the mode has none, and goes on; then the `log` mode finds what it wrote.
    fn opens_in_another_mode(&self, what: &str) {
        for durable in [true, false] {
            let copy = self.copy("another-mode");
            let incarnation = StoreIncarnation::new(9);
            let more = AdminCommand::CreateSession {
                client_id: b"in-another-mode".to_vec(),
            };
            let after = if durable {
                let contents = Contents::OnFile;
                let mut store = LogStore::open_with_contents(
                    &copy.path,
                    incarnation,
                    limits(),
                    None,
                    true,
                    contents,
                )
                .unwrap_or_else(|e| panic!("{what}: {e:?}"));
                assert_eq!(store.snapshot().unwrap(), self.expected, "{what}, durable");
                store.admin(more).unwrap();
                store.snapshot().unwrap()
            } else {
                take_in(&copy.path, limits()).unwrap_or_else(|e| panic!("{what}: {e:?}"));
                let mut store =
                    VolatileHandle::open_or_create(&copy.path, incarnation, limits(), None, true)
                        .unwrap();
                assert_eq!(store.snapshot().unwrap(), self.expected, "{what}, volatile");
                store.admin(more).unwrap();
                store.save_snapshot().unwrap();
                store.snapshot().unwrap()
            };
            let again = copy.open().unwrap_or_else(|e| panic!("{what}: {e:?}"));
            assert_eq!(again.snapshot().unwrap(), after, "{what}, {durable}");
        }
    }

    /// The open is refused as corrupt and changes no file.
    fn refused(&self, what: &str) {
        let before = self.files();
        let error = self.open().expect_err(what);
        assert!(matches!(error, OpenError::Corrupt), "{what}: {error:?}");
        assert_eq!(self.files(), before, "{what}: every file is kept");
        let error = take_in(&self.path, limits()).expect_err(what);
        assert!(matches!(error, OpenError::Corrupt), "{what}: {error:?}");
        assert_eq!(self.files(), before, "{what}: every file is kept");
    }

    /// The two segments, byte for byte. SQLite may write to the checkpoint on
    /// any open; it is not replaced.
    fn files(&self) -> Vec<(PathBuf, Option<Vec<u8>>)> {
        [self.wal(), self.next()]
            .into_iter()
            .map(|p| {
                let bytes = std::fs::read(&p).ok();
                (p, bytes)
            })
            .collect()
    }
}

/// Runs to a crash at `point`. An early point crashes in the first
/// rotation, with frames in `.mlog` only. A late one crashes in the second
/// attempt of a checkpoint whose first attempt failed, so that frames,
/// an administrative one among them, were acknowledged in `.mlog.next`.
/// `copies` are made by the hook when their point passes.
fn crash_at(
    point: StorePoint,
    copies: impl FnOnce(&Path) -> Vec<(StorePoint, PathBuf, PathBuf)>,
) -> Crashed {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("crash", &script);
    script.lock().unwrap().copy_at = copies(&run.path);
    let late = LATE.contains(&point);
    if late {
        // The second attempt starts for the bytes in `.mlog.next`, after the
        // steps below, however long they take.
        run.world.store.set_retry_pause(NO_RETRY_IN_TIME);
        let mut s = script.lock().unwrap();
        s.fail.push(StorePoint::ImageWritten);
        // The failed attempt passes `ImageWritten` once.
        s.crash_at = Some((point, u32::from(point == StorePoint::ImageWritten)));
    } else {
        script.lock().unwrap().crash_at = Some((point, 0));
    }
    if late {
        run.step_until(|r| r.next().exists());
        // The first attempt fails at its installation: collected now, by
        // the explicit checkpoint, which joins the worker. Left to a later
        // write, a worker slower than the log would have it collected at
        // the cap, which refuses that frame. A worker that ended before
        // the write that started it looked at it was collected by that
        // write already: the explicit checkpoint would then make the
        // second attempt, and crash outside any step.
        if run.world.store.checkpoint_stats().failures == 0 {
            assert!(
                run.world.store.compact().is_err(),
                "the first attempt fails"
            );
        }
        assert_eq!(
            run.world.store.checkpoint_stats().failures,
            1,
            "the first attempt failed, and only it"
        );
        let in_next = |r: &Run| logical_len(&r.next()) > HEADER + 3 * 200;
        run.step_until(in_next);
        assert_eq!(
            header_of(&run.wal()).0,
            FLAGS_SEALED,
            "the fence while two segments exist"
        );
    }
    let expected = run.step_until_crash();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
}

/// A crash at every boundary of a rotation, then a recovery; and a second
/// crash at every point of that recovery, then a recovery again. Each
/// recovers every acknowledged operation and the one the crash stopped
/// after its frame was synced, and nothing else.
#[test]
fn a_crash_at_every_rotation_boundary_and_again_during_recovery_recovers_the_acknowledged_state() {
    let recovery_points = [None]
        .into_iter()
        .chain(START.into_iter().chain(LATE).map(Some))
        .collect::<Vec<_>>();
    for point in EARLY.into_iter().chain(LATE) {
        let crashed = crash_at(point, |_| Vec::new());
        for second in recovery_points.iter().copied() {
            let copy = crashed.copy("second");
            let what = format!("{point:?} then {second:?}");
            if let Some(second) = second {
                let script = Arc::new(Mutex::new(Script {
                    crash_at: Some((second, 0)),
                    ..Script::default()
                }));
                if let Err(Some(e)) = complete_scripted(&copy.path, &script) {
                    panic!("{what}: {e:?}");
                }
            }
            copy.recovers(&what);
        }
    }
}

/// The other modes read the image alone: what a crash at any boundary left in
/// the log is taken into it first. A crash at any step of that leaves a store
/// that opens whole in the three modes.
#[test]
fn a_log_is_taken_into_the_image_whole_whatever_step_is_interrupted() {
    for point in EARLY.into_iter().chain(LATE) {
        let crashed = crash_at(point, |_| Vec::new());
        // At each of the steps, then with none interrupted.
        for step in 0.. {
            let copy = crashed.copy("taken");
            let script = Arc::new(Mutex::new(Script::default()));
            let mut note = hook(&script);
            let mut left = step;
            let taken = catch_unwind(AssertUnwindSafe(|| {
                settle();
                let crash = move |at| {
                    note(at)?;
                    if left == 0 {
                        std::panic::panic_any(CRASH);
                    }
                    left -= 1;
                    Ok(())
                };
                LogStore::take_in_with_store_hook(
                    &copy.path,
                    &limits().into(),
                    None,
                    Box::new(crash),
                )
            }));
            let at = script.lock().unwrap().seen.last().copied();
            let what = format!("{point:?}, taken in up to {at:?} ({step})");
            let done = match taken {
                Ok(taken) => {
                    assert!(taken.unwrap_or_else(|e| panic!("{what}: {e:?}")), "{what}");
                    assert!(!LogStore::holds_more(&copy.path).unwrap(), "{what}");
                    true
                }
                Err(payload) => {
                    assert!(is_crash(payload.as_ref()), "{what}");
                    false
                }
            };
            copy.opens_in_another_mode(&what);
            copy.recovers(&what);
            if done {
                break;
            }
        }
    }
}

/// A power loss can undo a rename whose directory sync had not returned.
/// Each such state recovers the same: `.mlog.next` lost before any frame
/// was acknowledged in it; the checkpoint at `R1` lost (the one at `R0`
/// back); the promotion lost (both segments back under their names).
#[test]
fn a_rename_undone_by_a_power_loss_recovers_the_acknowledged_state() {
    let crashed = crash_at(StorePoint::NextRenamed, |_| Vec::new());
    std::fs::remove_file(crashed.next()).expect("the name was not durable");
    crashed.recovers("the new segment lost");

    let crashed = crash_at(StorePoint::CheckpointRenamed, |path| {
        vec![(
            StorePoint::ImageWritten,
            path.to_path_buf(),
            suffixed(path, ".before"),
        )]
    });
    std::fs::rename(suffixed(&crashed.path, ".before"), &crashed.path).unwrap();
    assert!(crashed.next().exists());
    crashed.recovers("the checkpoint at R1 lost");

    let crashed = crash_at(StorePoint::PromotedRenamed, |path| {
        vec![(
            StorePoint::Promoting,
            suffixed(path, ".mlog"),
            suffixed(path, ".sealed"),
        )]
    });
    std::fs::rename(crashed.wal(), crashed.next()).unwrap();
    std::fs::rename(suffixed(&crashed.path, ".sealed"), crashed.wal()).unwrap();
    assert_eq!(header_of(&crashed.wal()).0, FLAGS_SEALED);
    crashed.recovers("the promotion lost");
}

/// A rotation stopped at its end leaves a log whose name may not be durable. A
/// start in another mode makes it so before it writes an image: a power loss
/// that undid the name and kept that image would leave files that no start
/// accepts.
#[test]
fn another_mode_makes_the_name_of_the_log_durable_before_it_writes() {
    use std::os::unix::fs::PermissionsExt;
    let crashed = crash_at(StorePoint::NextRenamed, |_| Vec::new());
    let sealed = suffixed(&crashed.path, ".sealed");
    let script = Arc::new(Mutex::new(Script {
        crash_at: Some((StorePoint::PromotedRenamed, 0)),
        copy_at: vec![(StorePoint::Promoting, crashed.wal(), sealed.clone())],
        ..Script::default()
    }));
    assert!(matches!(
        complete_scripted(&crashed.path, &script),
        Err(None)
    ));
    assert!(!crashed.next().exists());
    assert!(
        !take_in(&crashed.path, limits()).unwrap(),
        "nothing to take in"
    );
    let open = |path: &Path| {
        settle();
        VolatileHandle::open_or_create(path, StoreIncarnation::new(9), limits(), None, true)
    };

    // The directory cannot be synchronised: it cannot be read.
    let mode = |mode| std::fs::set_permissions(&*crashed.dir, PermissionsExt::from_mode(mode));
    mode(0o300).unwrap();
    let readable = std::fs::read_dir(&*crashed.dir).is_ok();
    let refused = open(&crashed.path).map(drop);
    mode(0o700).unwrap();
    if readable {
        eprintln!("SKIPPED: this user reads a directory without the permission to");
    } else {
        assert!(
            matches!(refused, Err(OpenError::WriterLock(_))),
            "{refused:?}"
        );
    }

    // What a power loss could leave without it.
    let mut store = open(&crashed.path).unwrap();
    assert_eq!(store.snapshot().unwrap(), crashed.expected);
    let client_id = b"in-another-mode".to_vec();
    store
        .admin(AdminCommand::CreateSession { client_id })
        .unwrap();
    store.save_snapshot().unwrap();
    drop(store);
    std::fs::rename(crashed.wal(), crashed.next()).unwrap();
    std::fs::rename(sealed, crashed.wal()).unwrap();
    crashed.refused("the name of the log undone, and the later image kept");
}

/// A change of the access policy writes the image in place, and leaves its
/// revision. A power loss that then gives the log and the one before it their
/// names back leaves a rotation to complete, like one that nothing followed.
#[test]
fn a_policy_changed_before_the_names_of_the_log_are_undone_is_kept() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("policy-names");
    let path = dir.join("store.sqlite");
    let (wal, sealed) = (suffixed(&path, ".mlog"), suffixed(&path, ".sealed"));
    let mut old = StoragePolicy {
        fingerprint: [0x5a; 32],
        owners: std::collections::BTreeMap::new(),
    };
    for (client, owner) in [("p1-producer", "alice"), ("p1-b", "bob"), ("p1-c", "carol")] {
        old.owners.insert(client.into(), owner.to_owned());
    }
    let mut new = old.clone();
    new.fingerprint = [0x5b; 32];
    new.owners.insert(b"p1-d".to_vec(), "dave".to_owned());

    let script = Arc::new(Mutex::new(Script {
        copy_at: vec![(StorePoint::Promoting, wal.clone(), sealed.clone())],
        ..Script::default()
    }));
    let mut world = World::with_limits(
        &|incarnation, limits| {
            let policy = Some(old.clone());
            open_log_hooked(&path, incarnation, limits, policy, false, hook(&script)).expect("log")
        },
        limits(),
    );
    let admission = world.admission(1, 7, b"payload", &[world.b]);
    assert!(world.store.apply(&admission).committed_now());
    world.store.rotate().expect("a whole rotation");
    let expected = world.store.snapshot().unwrap();
    drop(world);
    assert!(!LogStore::holds_more(&path).unwrap());

    settle();
    let backup = dir.join("backup");
    std::fs::create_dir(&backup).unwrap();
    std::fs::set_permissions(&backup, PermissionsExt::from_mode(0o700)).unwrap();
    let state = inspect_policy(&path, &old).unwrap();
    let copy = backup.join("before.sqlite");
    apply_policy(&path, &old, &new, &state, &copy, |_| {}).unwrap();

    std::fs::rename(&wal, suffixed(&path, ".mlog.next")).unwrap();
    std::fs::rename(&sealed, &wal).unwrap();
    assert_eq!(header_of(&wal).0, FLAGS_SEALED);
    let store = open_log(&path, StoreIncarnation::new(9), limits(), Some(new), true).unwrap();
    assert_eq!(store.snapshot().unwrap(), expected);
}

/// Damage in each segment. With the checkpoint at `R0`: a torn tail of
/// either segment is cut when the sealed one still reaches `R1`; a sealed
/// segment that falls short of `R1`, or interior damage in either, is
/// refused with every file kept. With the checkpoint at `R1` the body of
/// the sealed segment is superseded.
#[test]
fn damage_in_each_segment_is_cut_at_a_torn_tail_and_refused_inside() {
    let at_r0 = crash_at(StorePoint::ImageWritten, |_| Vec::new());
    assert_eq!(header_of(&at_r0.wal()).0, FLAGS_SEALED);

    let torn = at_r0.copy("torn-next");
    let end = logical_len(&torn.next());
    let mut file = OpenOptions::new().write(true).open(torn.next()).unwrap();
    file.set_len(end).unwrap();
    file.seek(SeekFrom::Start(end)).unwrap();
    file.write_all(&[0, 0, 0, 80, 0, 1, 1, 0, 0, 0, 5]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    torn.recovers("a torn tail in the new segment");

    let torn = at_r0.copy("torn-sealed");
    let end = logical_len(&torn.wal());
    let mut file = OpenOptions::new().write(true).open(torn.wal()).unwrap();
    file.set_len(end).unwrap();
    file.seek(SeekFrom::Start(end)).unwrap();
    file.write_all(&[0, 0, 0, 80, 0, 1, 1, 0, 0, 0, 5]).unwrap();
    file.sync_all().unwrap();
    drop(file);
    torn.recovers("a torn tail in the sealed segment");

    let short = at_r0.copy("short-sealed");
    let end = logical_len(&short.wal());
    OpenOptions::new()
        .write(true)
        .open(short.wal())
        .unwrap()
        .set_len(end - 30)
        .unwrap();
    short.refused("a sealed segment that falls short of R1");

    let damaged = at_r0.copy("damaged-sealed");
    flip_byte(&damaged.wal(), HEADER + 8);
    damaged.refused("interior damage in the sealed segment");

    let damaged = at_r0.copy("damaged-next");
    flip_byte(&damaged.next(), HEADER + 8);
    damaged.refused("interior damage in the new segment");

    let at_r1 = crash_at(StorePoint::Promoting, |_| Vec::new());
    let superseded = at_r1.copy("superseded");
    flip_byte(&superseded.wal(), HEADER + 8);
    superseded.recovers("the sealed body superseded by the checkpoint at R1");
    let damaged = at_r1.copy("damaged-next-r1");
    flip_byte(&damaged.next(), HEADER + 8);
    damaged.refused("interior damage in the new segment at R1");
}

/// The header of `.mlog` before its seal and the seal written whole (flags
/// and check together), each with a valid check.
fn headers_around_the_seal(path: &Path) -> ([u8; 44], [u8; 44]) {
    let raw = std::fs::read(path).expect("segment");
    let with_flags = |flags: u16| {
        let mut header: [u8; 44] = raw[..44].try_into().unwrap();
        header[6..8].copy_from_slice(&flags.to_be_bytes());
        let check = crc32c(&header[..40]);
        header[40..44].copy_from_slice(&check.to_be_bytes());
        header
    };
    (with_flags(FLAGS_KEYED), with_flags(FLAGS_SEALED))
}

/// Every header a torn write of the seal can leave over `before`: each byte
/// that differs in `after` (the low byte of the flags, the bytes of the
/// check) taken from either.
fn torn_mixes(before: &[u8; 44], after: &[u8; 44]) -> Vec<[u8; 44]> {
    let differing: Vec<usize> = (0..44).filter(|&i| before[i] != after[i]).collect();
    (0..1u32 << differing.len())
        .map(|mask| {
            let mut mix = *before;
            for (bit, &at) in differing.iter().enumerate() {
                if mask & (1 << bit) != 0 {
                    mix[at] = after[at];
                }
            }
            mix
        })
        .collect()
}

fn write_header(path: &Path, header: &[u8; 44]) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.write_all(header).unwrap();
    file.sync_all().unwrap();
}

/// A power loss during the seal of `.mlog` leaves any mix of its header
/// before and after. Alone (the crash before `.mlog.next` exists) and beside
/// `.mlog.next` (a medium that lost the order of the two writes): a mix is
/// read as a header when its check is that of either legal header, and the
/// store then recovers every acknowledged frame; any other mix, and an
/// unsealed `.mlog` beside `.mlog.next`, is refused with every file kept.
/// No mix hides the acknowledged frames of the segment behind a check
/// that fails.
#[test]
fn a_torn_seal_never_hides_the_acknowledged_frames_of_its_segment() {
    let paired = crash_at(StorePoint::ImageWritten, |_| Vec::new());
    let alone = crash_at(StorePoint::Sealing, |_| Vec::new());
    assert!(!alone.next().exists());
    for (crashed, with_next) in [(&paired, true), (&alone, false)] {
        let (before, after) = headers_around_the_seal(&crashed.wal());
        let mixes = torn_mixes(&before, &after);
        assert!(mixes.len() >= 16, "{}", mixes.len());
        let (mut recovered, mut refused) = (0, 0);
        for mix in mixes {
            let copy = crashed.copy("torn-seal");
            write_header(&copy.wal(), &mix);
            let what = format!(
                "with .mlog.next {with_next}: flags {:02x}, check {:02x?}",
                mix[7],
                &mix[40..44]
            );
            let check_of_either = mix[40..44] == before[40..44] || mix[40..44] == after[40..44];
            let sealed = u16::from_be_bytes([mix[6], mix[7]]) == FLAGS_SEALED;
            if check_of_either && (sealed || !with_next) {
                copy.recovers(&what);
                recovered += 1;
            } else {
                copy.refused(&what);
                refused += 1;
            }
        }
        assert_eq!(recovered, if with_next { 2 } else { 4 });
        assert!(refused > 0);
    }
}

/// A panic while the image is installed leaves its state to be saved: a store
/// that goes on afterwards saves it before it lets go of the segment that holds
/// it, whichever step the panic came from.
#[test]
fn a_panic_during_an_installation_leaves_the_state_to_save() {
    for point in [StorePoint::ImageWritten, StorePoint::CheckpointRenaming] {
        let script = Arc::new(Mutex::new(Script::default()));
        let mut run = Run::new("panic-installing", &script);
        for _ in 0..3 {
            assert_eq!(run.step(), Ok(true));
        }
        script.lock().unwrap().crash_at = Some((point, 0));
        let crashed = catch_unwind(AssertUnwindSafe(|| run.world.store.rotate()));
        assert!(matches!(crashed, Err(ref p) if is_crash(p.as_ref())));
        script.lock().unwrap().crash_at = None;
        assert!(run.next().exists(), "{point:?}");
        run.world.store.rotate().expect("saved, then promoted");
        assert!(!run.next().exists(), "{point:?}");
        let expected = run.world.store.snapshot().unwrap();
        let Run {
            dir, path, world, ..
        } = run;
        drop(world);
        Crashed {
            dir,
            path,
            expected,
        }
        .recovers(&format!("a panic at {point:?}, and a store that goes on"));
    }
}

/// A frame whose sync is reported failed although its bytes reached the
/// file, and whose cut fails too, lies past the end of the log. The next
/// writing step is the explicit checkpoint: the rotation must not seal the
/// segment with that frame in it, since recovery replays the sealed segment
/// to `R1` exactly. While the cut cannot be made the rotation is refused,
/// nothing sealed; once made, a crash before the checkpoint is installed
/// recovers the acknowledged state, without the frame.
#[test]
fn a_frame_whose_sync_and_cut_failed_is_cut_before_the_seal() {
    for refuse_first in [false, true] {
        let script = Arc::new(Mutex::new(Script::default()));
        let mut run = Run::new("double-fault", &script);
        for _ in 0..3 {
            assert_eq!(run.step(), Ok(true));
        }
        script.lock().unwrap().fail = vec![StorePoint::FrameSynced, StorePoint::FrameCut];
        assert_eq!(run.step(), Ok(false), "the sync and the cut fail");
        assert!(script.lock().unwrap().fail.is_empty());
        assert!(
            logical_len(&run.wal()) > run.world.store.wal_len(),
            "the frame lies past the end of the log"
        );

        if refuse_first {
            script.lock().unwrap().fail = vec![StorePoint::FrameCut];
            assert!(
                run.world.store.rotate().is_err(),
                "no rotation while the cut cannot be made"
            );
            assert!(!run.next().exists());
            assert_eq!(header_of(&run.wal()).0, FLAGS_KEYED, "nothing sealed");
            script.lock().unwrap().fail.clear();
        }

        script.lock().unwrap().crash_at = Some((StorePoint::ImageWritten, 0));
        let crashed = catch_unwind(AssertUnwindSafe(|| run.world.store.rotate()));
        assert!(matches!(crashed, Err(ref p) if is_crash(p.as_ref())));
        assert!(run.next().exists());
        assert_eq!(header_of(&run.wal()).0, FLAGS_SEALED);
        let expected = run.world.store.snapshot().unwrap();
        let Run {
            dir, path, world, ..
        } = run;
        drop(world);
        Crashed {
            dir,
            path,
            expected,
        }
        .recovers(&format!(
            "a frame whose sync and cut failed, then a rotation (refused first: {refuse_first})"
        ));
    }
}

/// The file names in `dir` that hold `infix`.
fn names_with(dir: &Path, infix: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(infix))
        .collect();
    names.sort();
    names
}

/// The checkpoint images in the temporary directory of the store at
/// `path`, where the store writes them (`snapshot.<pid>.<seq>.tmp`).
fn images_left(path: &Path) -> Vec<String> {
    names_with(&suffixed(path, ".mqttiumd-tmp"), ".tmp")
        .into_iter()
        .filter(|n| n.starts_with("snapshot."))
        .collect()
}

/// Temporary files a crash left (an image written and not installed, a
/// new segment not renamed, a journal of an image), its own or another
/// process's, are removed when the store is opened, under its lease: not
/// while another process holds it. They live in the temporary directory
/// the store owns; a name there that is not exactly one of its temporary
/// names, or that is not a regular file, is kept, and so is every file
/// outside it.
#[test]
fn temporary_files_left_by_a_crash_are_removed_at_open_under_the_lease() {
    let crashed = crash_at(StorePoint::ImageWritten, |_| Vec::new());
    let temps = suffixed(&crashed.path, ".mqttiumd-tmp");
    let left = names_with(&temps, ".tmp");
    assert!(
        left.iter().any(|n| n.starts_with("snapshot.")),
        "the crash left its image: {left:?}"
    );
    let removed = [
        "snapshot.1.2.tmp",
        "snapshot.1.3.tmp-journal",
        "mlog.rotate.77.0.tmp",
    ];
    let kept = [
        "snapshot.x.2.tmp",
        "snapshot.1.2.tmp.keep",
        "snapshot.1.2.3.tmp",
        "mlog.rotate.1.tmp",
        "mlog.next.rotate.1.2.tmp",
    ];
    for name in removed.iter().chain(&kept) {
        std::fs::write(temps.join(name), b"left").unwrap();
    }
    std::fs::create_dir(temps.join("snapshot.5.5.tmp")).unwrap();

    crashed.recovers("with temporary files left");
    let mut expected: Vec<String> = kept.iter().map(|n| (*n).to_owned()).collect();
    expected.push("snapshot.5.5.tmp".to_owned());
    expected.sort();
    assert_eq!(names_with(&temps, ".tmp"), expected);

    let store = crashed.open().unwrap();
    let late = temps.join("snapshot.9.9.tmp");
    std::fs::write(&late, b"left").unwrap();
    assert_eq!(second_process_opens(&crashed.path), "WriterAlive");
    assert!(late.exists(), "nothing is removed without the lease");
    drop(store);
    drop(crashed.open().unwrap());
    assert!(!late.exists());
}

/// The name of the temporary directory taken by something the store did
/// not make (a file, or a directory without its ownership record that
/// holds files): the open is refused and nothing there is touched.
#[test]
fn a_temporary_directory_the_store_does_not_own_is_refused_and_kept() {
    for case in ["a file", "a foreign directory"] {
        let dir = temp_dir("temp-not-owned");
        let path = dir.join("store.sqlite");
        let temps = suffixed(&path, ".mqttiumd-tmp");
        let kept = if case == "a file" {
            std::fs::write(&temps, b"someone else's").unwrap();
            temps.clone()
        } else {
            std::fs::create_dir(&temps).unwrap();
            let inside = temps.join("snapshot.1.2.tmp");
            std::fs::write(&inside, b"someone else's").unwrap();
            inside
        };
        let error =
            open_log(&path, StoreIncarnation::new(9), limits(), None, false).expect_err(case);
        assert!(
            matches!(error, OpenError::WriterLock(_)),
            "{case}: {error:?}"
        );
        assert_eq!(std::fs::read(&kept).unwrap(), b"someone else's", "{case}");
    }
}

/// An existing temporary directory is the store's only when the effective
/// user of the process owns it and no one else may write to it: another
/// local user who made it first, empty or with an ownership record, in a
/// shared directory, could later rename a file of theirs over an image
/// or a new segment of the store. Such a directory is refused and left as
/// it was. The one the store creates is private.
#[test]
fn a_temporary_directory_others_may_write_to_is_refused_and_kept() {
    use std::os::unix::fs::PermissionsExt;
    for (mode, marked) in [
        (0o777, false),
        (0o770, false),
        (0o703, false),
        (0o1777, true),
        (0o720, true),
    ] {
        let case = format!("{mode:o}, marked {marked}");
        let dir = temp_dir("temp-writable");
        let path = dir.join("store.sqlite");
        let temps = suffixed(&path, ".mqttiumd-tmp");
        std::fs::create_dir(&temps).unwrap();
        if marked {
            std::fs::write(
                temps.join("owner"),
                b"mqttiumd log store temporary directory\n",
            )
            .unwrap();
        }
        std::fs::set_permissions(&temps, std::fs::Permissions::from_mode(mode)).unwrap();
        let before = names_with(&temps, "");
        let error =
            open_log(&path, StoreIncarnation::new(9), limits(), None, false).expect_err(&case);
        assert!(
            matches!(&error, OpenError::WriterLock(e) if e.to_string() == "log_temporary_directory_not_owned"),
            "{case}: {error:?}"
        );
        let meta = std::fs::symlink_metadata(&temps).unwrap();
        assert_eq!(meta.permissions().mode() & 0o7777, mode, "{case}");
        assert_eq!(names_with(&temps, ""), before, "{case}: nothing touched");
    }
    let dir = temp_dir("temp-private");
    let path = dir.join("store.sqlite");
    drop(open_log(&path, StoreIncarnation::new(9), limits(), None, false).unwrap());
    let meta = std::fs::symlink_metadata(suffixed(&path, ".mqttiumd-tmp")).unwrap();
    assert_eq!(meta.permissions().mode() & 0o7777, 0o700);
    drop(open_log(&path, StoreIncarnation::new(9), limits(), None, true).unwrap());
}

/// The image of a checkpoint is installed through the identity of the
/// descriptor it was written and synced through, not through what its
/// temporary name holds at installation: a file renamed over that name
/// meanwhile (here a copy of the checkpoint before the rotation) is not
/// installed, nothing is promoted, and a reopen recovers every
/// acknowledged write from the two segments.
#[test]
fn a_checkpoint_image_replaced_before_its_installation_is_not_installed() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("image-swap", &script);
    script.lock().unwrap().swap_images_at =
        vec![(StorePoint::CheckpointRenaming, run.path.clone())];
    run.step_until_reached(|_| !script.lock().unwrap().swapped.is_empty());
    let forged = script.lock().unwrap().swapped.clone();
    assert!(
        !forged.contains(&identity(&run.path)),
        "the replaced image is installed"
    );
    assert!(run.next().exists(), "nothing is promoted");
    assert_eq!(header_of(&run.wal()).0, FLAGS_SEALED);
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after an image replaced before its installation");
}

/// A rename of the new segment reported done is verified by the identity
/// of the descriptor the store keeps: when `.mlog.next` names another file
/// at that moment, no frame may be appended to a file no name leads to,
/// where a crash would lose it. The store stops writing; a reopen
/// recovers every acknowledged write.
#[test]
fn a_new_segment_replaced_after_its_rename_takes_no_frame() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("next-swap", &script);
    script.lock().unwrap().replace_at = vec![(StorePoint::NextRenamed, run.next())];
    // The image is held: nothing completes the rotation meanwhile.
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until_reached(|_| {
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::NextRenamed)
    });
    assert!(
        run.world.store.is_stalled(),
        "a segment replaced after its rename is appended to"
    );
    for _ in 0..3 {
        let _ = run.step();
    }
    let expected = run.world.store.snapshot().unwrap();
    drop(open);
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a new segment replaced after its rename");
}

/// A promotion reported done is verified: when `.mlog` does not name the
/// file the store appends to after the rename (replaced from outside at
/// that moment), the frames acknowledged since the checkpoint, and every
/// later one, must not go to a file no name leads to. The store
/// checkpoints its whole state and roots a fresh log there; a reopen
/// gives back every acknowledged write.
///
/// The promotion is made by the write that reaches the cap of `.mlog.next`,
/// which refuses that frame: the repair it leaves due comes before any
/// frame. Or it is made after a committed write, and repaired by that
/// write. Both are played, each forced whatever the speed of the medium.
#[test]
fn a_promotion_reported_done_is_verified_by_the_identity_of_the_file() {
    for at_the_cap in [true, false] {
        promotion_whose_name_is_replaced(at_the_cap);
    }
}

fn promotion_whose_name_is_replaced(at_the_cap: bool) {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("promoted-elsewhere", &script);
    script.lock().unwrap().replace_at = vec![(StorePoint::PromotedRenamed, run.wal())];
    let position = |script: &Arc<Mutex<Script>>, from: usize, point: StorePoint| {
        script.lock().unwrap().seen[from..]
            .iter()
            .position(|p| *p == point)
            .map(|at| from + at)
    };
    if at_the_cap {
        // The image is held until the log is at the cap, and written before
        // the frame that finds it there.
        let (gate, open) = closed_gate();
        run.world.store.set_image_gate(Some(gate));
        run.step_until(|r| r.next().exists());
        run.step_to_the_cap();
        assert_eq!(position(&script, 0, StorePoint::PromotedRenamed), None);
        open.send(()).unwrap();
        await_image(&run.world.store);
        let refused = ask(&mut run.world.store);
        assert_eq!(refused, Err(ReadError::Io), "refused by its own promotion");
    } else {
        run.worker_first = true;
        run.step_until(|_| position(&script, 0, StorePoint::PromotedRenamed).is_some());
    }
    script.lock().unwrap().replace_at.clear();
    let promoted = position(&script, 0, StorePoint::PromotedRenamed).expect("promoted");
    let repaired = position(&script, promoted, StorePoint::FreshLogRenamed);
    if at_the_cap {
        assert_eq!(
            repaired, None,
            "a frame refused at the promotion is refused for the repair still due"
        );
        assert!(!run.world.store.is_stalled(), "a repair due is no stall");
    } else {
        assert!(repaired.is_some(), "the write that promoted repairs");
    }
    // One write, before any later rotation would check the name again:
    // the repair still due, if any, is made first, then its frame.
    let rotations = run.world.store.checkpoint_stats().rotations;
    let from = script.lock().unwrap().seen.len();
    assert_eq!(run.step(), Ok(true));
    assert_eq!(run.world.store.checkpoint_stats().rotations, rotations);
    if at_the_cap {
        let repair = position(&script, from, StorePoint::FreshLogRenamed);
        let frame = position(&script, from, StorePoint::FrameSynced);
        assert!(
            matches!((repair, frame), (Some(r), Some(f)) if r < f),
            "the repair before the frame: {:?}",
            &script.lock().unwrap().seen[from..]
        );
    }
    // The rename took effect and no sync of the directory followed it: the
    // state is saved once one has, or a power loss brings back the pair
    // beside a state later than both of its segments, which no open takes.
    let synced = position(&script, promoted, StorePoint::DirectorySync);
    let saved = [StorePoint::ChangesOpened, StorePoint::ImageIdentifying]
        .into_iter()
        .filter_map(|point| position(&script, promoted, point))
        .min();
    assert!(
        matches!((synced, saved), (Some(d), Some(s)) if d < s),
        "the names before the state: {:?}",
        &script.lock().unwrap().seen[promoted..]
    );
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("a promotion whose name was replaced");
}

/// A start hands over `.mlog.next` by its synced descriptor: a file put at
/// that name meanwhile is not what it replayed and synced, and the writes that
/// follow would be in a file without a name. The open is refused, and the next
/// one recovers.
#[test]
fn a_start_appends_only_to_the_segment_that_its_name_leads_to() {
    for point in START {
        let crashed = crash_at(StorePoint::Promoting, |_| Vec::new());
        let script = Arc::new(Mutex::new(Script {
            replace_at: vec![(point, crashed.next())],
            ..Script::default()
        }));
        let error = open_scripted(&crashed.path, &script).expect_err("another file");
        assert!(
            matches!(&error, Some(OpenError::WriterLock(e)) if e.to_string() == "log_segment_replaced"),
            "{point:?}: {error:?}"
        );
        crashed.recovers(&format!("refused at {point:?}"));
    }
}

/// A fresh log is handed over by its synced descriptor, never reopened by
/// name: a log someone else put at `.mlog` just after its rename (another
/// secret of its footers) does not receive the store's frames. The open
/// refuses, or every write it acknowledges is given back by a reopen.
#[test]
fn a_fresh_log_replaced_after_its_rename_takes_no_frame() {
    let dir = temp_dir("fresh-swap");
    let path = dir.join("store.sqlite");
    let script = Arc::new(Mutex::new(Script {
        forge_at: vec![(StorePoint::FreshLogRenamed, suffixed(&path, ".mlog"))],
        ..Script::default()
    }));
    let opened = catch_unwind(AssertUnwindSafe(|| {
        open_log_hooked(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            false,
            hook(&script),
        )
    }))
    .expect("no crash scripted");
    assert!(
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::FreshLogRenamed),
        "the replacement is made"
    );
    if let Err(error) = &opened {
        assert!(
            matches!(error, OpenError::WriterLock(e) if e.to_string() == "log_segment_replaced"),
            "{error:?}"
        );
    }
    if let Ok(mut store) = opened {
        script.lock().unwrap().forge_at.clear();
        store
            .admin(AdminCommand::CreateSession {
                client_id: b"first".to_vec(),
            })
            .expect("acknowledged");
        let after = store.snapshot().unwrap();
        drop(store);
        let again = open_log(&path, StoreIncarnation::new(9), limits(), None, true)
            .unwrap_or_else(|e| panic!("the reopen: {e:?}"));
        assert_eq!(
            again.snapshot().unwrap(),
            after,
            "an acknowledged write is lost"
        );
    }
}

/// The identity of a synced image is what the checks around its rename
/// compare: a failed read of it is not the absence of identities on a
/// platform without them, and proves nothing. The installation stops: the
/// checkpoint is not replaced, nothing is promoted, both segments are kept,
/// and a reopen recovers every acknowledged write.
#[test]
fn a_failed_identity_read_of_the_image_stops_its_installation() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::ImageIdentifying],
        broken: true,
        ..Script::default()
    }));
    let mut run = Run::new("image-identity", &script);
    let checkpoint = identity(&run.path);
    run.step_until_reached(|_| {
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::ImageIdentifying)
    });
    assert_eq!(identity(&run.path), checkpoint, "the image is installed");
    assert!(run.next().exists(), "`.mlog.next` is promoted");
    assert_eq!(header_of(&run.wal()).0, FLAGS_SEALED);
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a failed identity read of the image");
}

/// The log no longer named by `.mlog` when a rotation starts: the file
/// removed, replaced by another, or its identity unreadable. The store
/// repairs it instead of rotating: the whole state checkpointed at the
/// current revision, a fresh log rooted there, nothing sealed; writes go
/// on and a reopen gives back every acknowledged one.
#[test]
fn a_log_no_longer_named_is_repaired_when_a_rotation_starts() {
    for case in ["removed", "replaced", "identity unreadable"] {
        let script = Arc::new(Mutex::new(Script::default()));
        let mut run = Run::new("repair", &script);
        for _ in 0..2 {
            assert_eq!(run.step(), Ok(true));
        }
        match case {
            "removed" => std::fs::remove_file(run.wal()).unwrap(),
            "replaced" => {
                let other = suffixed(&run.wal(), ".other");
                std::fs::copy(run.wal(), &other).unwrap();
                std::fs::rename(&other, run.wal()).unwrap();
            }
            _ => script.lock().unwrap().fail = vec![StorePoint::Identifying],
        }
        run.step_until(|r| r.wal().exists() && header_of(&r.wal()).1 > 0);
        let seen = script.lock().unwrap().seen.clone();
        assert!(seen.contains(&StorePoint::Identifying), "{case}");
        assert!(!seen.contains(&StorePoint::Sealing), "{case}: no seal");
        assert!(!run.next().exists(), "{case}");
        for _ in 0..3 {
            assert_eq!(run.step(), Ok(true), "{case}: writes go on");
        }
        let expected = run.world.store.snapshot().unwrap();
        let Run {
            dir, path, world, ..
        } = run;
        drop(world);
        Crashed {
            dir,
            path,
            expected,
        }
        .recovers(case);
    }
}

/// A repair that fails writes the whole state each attempt: it is not
/// attempted again on every write, but once the last failure is a second
/// old. Writes are refused meanwhile, nothing acknowledged; then the
/// repair completes and the store writes again.
#[test]
fn a_failing_repair_is_attempted_again_after_a_time_not_on_every_write() {
    let script = Arc::new(Mutex::new(Script {
        fail: vec![StorePoint::Identifying],
        fail_while_broken: vec![StorePoint::ImageWritten],
        broken: true,
        ..Script::default()
    }));
    let mut run = Run::new("repair-backoff", &script);
    run.step_until(|_| script.lock().unwrap().fail.is_empty());
    let attempts = |s: &Arc<Mutex<Script>>| {
        s.lock()
            .unwrap()
            .seen
            .iter()
            .filter(|p| **p == StorePoint::ImageWritten)
            .count()
    };
    assert_eq!(attempts(&script), 1, "the repair failed once");
    let told = reports(&mut run.world.store);
    assert_eq!(told, [Report::Failed("Io")], "reported at the failure");
    let held = run.world.store.snapshot().unwrap();
    for _ in 0..5 {
        assert_eq!(run.step(), Ok(false), "refused while the repair is due");
    }
    assert_eq!(attempts(&script), 1, "not attempted again on every write");
    assert_eq!(run.world.store.snapshot().unwrap(), held);
    script.lock().unwrap().broken = false;
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert_eq!(
        run.step(),
        Ok(true),
        "attempted again in time, then written"
    );
    assert_eq!(attempts(&script), 2);
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a failing repair");
}

/// A rotation that cannot begin leaves the log growing past its threshold.
/// It is reported at the write that met the failure, once for the run of
/// failures, and its end when a later rotation completes; every write
/// acknowledged meanwhile is recovered.
#[test]
fn a_rotation_that_cannot_begin_is_reported_at_once() {
    for point in [StorePoint::Sealing, StorePoint::NextWritten] {
        let script = Arc::new(Mutex::new(Script {
            fail_while_broken: vec![point],
            broken: true,
            ..Script::default()
        }));
        let mut run = Run::new("not-begun", &script);
        run.worker_first = true;
        run.step_until(|r| r.world.store.checkpoint_stats().failures == 1);
        assert!(!run.next().exists(), "{point:?}: no rotation");
        let store = &mut run.world.store;
        assert_eq!(reports(store), [Report::Failed("Io")]);
        run.step_until(|r| r.world.store.checkpoint_stats().failures == 2);
        let store = &mut run.world.store;
        assert_eq!(reports(store), [], "{point:?}: not over");
        script.lock().unwrap().broken = false;
        run.step_until(|r| r.world.store.checkpoint_stats().rotations == 1 && !r.next().exists());
        let told = reports(&mut run.world.store);
        assert_eq!(told, [Report::Recovered], "{point:?}: over");
        let expected = run.world.store.snapshot().unwrap();
        let Run {
            dir, path, world, ..
        } = run;
        drop(world);
        Crashed {
            dir,
            path,
            expected,
        }
        .recovers("after rotations that could not begin");
    }
}

/// A step that fails refuses the open where nothing is served yet, and
/// afterwards only the checkpoint: every acknowledged frame is kept, and the
/// next open recovers. With the checkpoint at `R0` and at `R1`.
#[test]
fn a_failed_step_of_a_rotation_taken_up_loses_nothing() {
    for (crash, at) in [
        (StorePoint::ImageWritten, "R0"),
        (StorePoint::Promoting, "R1"),
    ] {
        let crashed = crash_at(crash, |_| Vec::new());
        for point in START.into_iter().chain(LATE) {
            let copy = crashed.copy("recovery-fails");
            let script = Arc::new(Mutex::new(Script {
                fail: vec![point],
                ..Script::default()
            }));
            let opened = open_scripted(&copy.path, &script);
            assert_eq!(opened.is_err(), START.contains(&point), "{at} {point:?}");
            if let Ok(mut store) = opened {
                let _ = store.compact();
                assert_eq!(store.snapshot().unwrap(), crashed.expected);
            }
            assert!(script.lock().unwrap().fail.is_empty(), "{at} {point:?}");
            copy.recovers(&format!("{at}, {point:?} failed"));
        }
    }
}

/// A second process that opens the store while a start takes a rotation up, or
/// while it is completed, finds the writer alive at every point.
#[test]
fn a_second_process_cannot_open_the_store_while_a_rotation_is_taken_up() {
    let crashed = crash_at(StorePoint::ImageWritten, |_| Vec::new());
    let points = || START.into_iter().chain(LATE);
    let script = Arc::new(Mutex::new(Script {
        probe_at: points().map(|p| (p, crashed.path.clone())).collect(),
        ..Script::default()
    }));
    let store = complete_scripted(&crashed.path, &script).expect("recovered");
    drop(store);
    let probes = std::mem::take(&mut script.lock().unwrap().probes);
    for point in points() {
        assert!(probes.iter().any(|(at, _)| *at == point), "{point:?}");
    }
    for (point, answer) in probes {
        assert_eq!(answer, "WriterAlive", "{point:?}");
    }
    crashed.recovers("after recovery probed by a second process");
}

/// A start under other limits writes a checkpoint of its own, later than both
/// segments of a rotation. No step of it begins before the promotion is
/// durable: a power loss that gave the pair its names back would leave files
/// that no start takes.
#[test]
fn a_change_of_limits_waits_for_the_names_of_the_rotation_it_takes_up() {
    let crashed = crash_at(StorePoint::Promoting, |_| Vec::new());
    let sealed = suffixed(&crashed.path, ".sealed");
    let script = Arc::new(Mutex::new(Script {
        break_at: Some(StorePoint::PromotedRenamed),
        fail_while_broken: vec![StorePoint::PromotedDirSync, StorePoint::DirectorySync],
        copy_at: vec![(StorePoint::Promoting, crashed.wal(), sealed.clone())],
        ..Script::default()
    }));
    let roomier = Limits {
        max_sessions: limits().max_sessions + 1,
        ..limits()
    };
    let open = |hook| {
        let incarnation = StoreIncarnation::new(9);
        open_log_hooked(&crashed.path, incarnation, roomier, None, true, hook)
    };
    let refused = open(hook(&script)).map(drop);
    assert!(
        matches!(refused, Err(OpenError::WriterLock(_))),
        "{refused:?}"
    );
    std::fs::rename(crashed.wal(), crashed.next()).expect("promoted");
    std::fs::rename(sealed, crashed.wal()).expect("the promotion undone");
    let store = open(Box::new(|_| Ok(()))).expect("the pair is as it was");
    let expected = DurableState {
        limits: roomier,
        revision: crashed.expected.revision + 1,
        ..crashed.expected.clone()
    };
    assert_eq!(store.snapshot().unwrap(), expected);
}

/// A rotation taken up is left to the writes that follow, unless the log after
/// it is itself due for a checkpoint: the first frames of a run could find it at
/// its cap. Without room for that checkpoint the store opens all the same, and
/// takes the two frames that a start writes, though the first reaches the cap.
#[test]
fn a_start_completes_a_rotation_only_where_its_first_frames_need_it() {
    use mqttiumd_lab::store::retained_conformance::expiry::{at, reading};
    let crashed = crash_at(StorePoint::ImageWritten, |_| Vec::new());
    let len = logical_len(&crashed.next());
    for (bytes, full, completed) in [
        // The last bytes of a frame may be zeros, which `len` leaves out.
        (len + 16, false, false),
        (len, false, true),
        (len, true, false),
        (len / 2 + 8, true, false),
    ] {
        let what = format!("{len} of {bytes}, full: {full}");
        let copy = crashed.copy("room");
        let run = RunLimits {
            log_checkpoint_bytes: Some(bytes),
            ..limits().into()
        };
        let script = Arc::new(Mutex::new(Script {
            fail_while_broken: vec![StorePoint::ImageWritten],
            broken: full,
            ..Script::default()
        }));
        settle();
        let incarnation = StoreIncarnation::new(9);
        let hook = hook(&script);
        let mut store = LogStore::open_or_create_with_store_hook(
            &copy.path,
            incarnation,
            run,
            None,
            true,
            hook,
        )
        .unwrap_or_else(|e| panic!("{what}: {e:?}"));
        assert_eq!(store.checkpoint_bytes(), bytes);
        assert_eq!(!copy.next().exists(), completed, "{what}");
        let told = reports(&mut store);
        let failed = matches!(told[..], [Report::Failed(_)]);
        assert_eq!((failed, told.is_empty()), (full, !full), "{what}: {told:?}");
        let clock = store.snapshot().unwrap().session_clock;
        store
            .checkpoint_session_clock(clock, reading(at(1)))
            .unwrap_or_else(|e| panic!("{what}, the clock: {e:?}"));
        open_epoch(&mut store);
        let expected = store.snapshot().unwrap();
        drop(store);
        assert_eq!(copy.open().unwrap().snapshot().unwrap(), expected, "{what}");
    }
}

/// A creator that found no store and is delayed before it takes the lease:
/// meanwhile another process creates the store, acknowledges writes and
/// closes it. The delayed creator must open that store, not create one
/// over it.
#[test]
fn a_delayed_creator_opens_the_store_created_meanwhile() {
    let dir = temp_dir("delayed-creator");
    let path = dir.join("store.sqlite");
    let created: Arc<Mutex<Option<DurableState>>> = Arc::new(Mutex::new(None));
    let first = Arc::clone(&created);
    let other = path.clone();
    let hook: StoreHook = Box::new(move |point| {
        if point == StorePoint::Creating && first.lock().unwrap().is_none() {
            let mut store = open_log(&other, StoreIncarnation::new(9), limits(), None, false)
                .expect("the other process creates the store");
            for n in 0..3 {
                store
                    .admin(AdminCommand::CreateSession {
                        client_id: format!("first-{n}").into_bytes(),
                    })
                    .expect("acknowledged");
            }
            *first.lock().unwrap() = Some(store.snapshot().unwrap());
        }
        Ok(())
    });
    let store = open_log_hooked(
        &path,
        StoreIncarnation::new(10),
        limits(),
        None,
        false,
        hook,
    )
    .expect("the delayed creator opens");
    let acknowledged = created.lock().unwrap().clone().expect("created meanwhile");
    assert_eq!(store.snapshot().unwrap(), acknowledged);
    drop(store);
    let again = open_log(&path, StoreIncarnation::new(9), limits(), None, true).expect("reopen");
    assert_eq!(again.snapshot().unwrap(), acknowledged);
    drop(again);
}

/// A directory sync after the promotion that keeps failing: the explicit
/// checkpoint (the clean stop) must not report success, and a frame whose
/// append completed the rotation at the cap must not be written while that
/// sync is due. Once it succeeds, both complete and nothing is lost.
#[test]
fn a_failing_sync_after_the_promotion_is_reported_by_the_checkpoint_and_holds_the_frame_at_the_cap()
{
    let broken = || {
        Arc::new(Mutex::new(Script {
            fail_while_broken: vec![StorePoint::PromotedDirSync, StorePoint::DirectorySync],
            ..Script::default()
        }))
    };

    let script = broken();
    let mut run = Run::new("promoted-sync-compact", &script);
    run.step_until(|r| r.next().exists());
    script.lock().unwrap().broken = true;
    assert!(
        run.world.store.compact().is_err(),
        "a checkpoint whose promotion is not durable is not reported saved"
    );
    assert!(!run.next().exists(), "promoted, its sync due");
    assert_eq!(run.step(), Ok(false), "no frame while the sync is due");
    script.lock().unwrap().broken = false;
    run.world.store.compact().expect("the sync succeeds");
    assert_eq!(run.step(), Ok(true));
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a failing sync of the promotion at a checkpoint");

    let script = broken();
    let mut run = Run::new("promoted-sync-cap", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    script.lock().unwrap().broken = true;
    run.step_to_the_cap();
    open.send(()).unwrap();
    await_image(&run.world.store);
    let at_cap = run.step_once();
    assert_eq!(run.world.store.checkpoint_stats().cap_waits, 1);
    assert_eq!(
        at_cap,
        Ok(false),
        "the frame that completed the rotation waits for its sync"
    );
    assert!(!run.next().exists());
    script.lock().unwrap().broken = false;
    assert_eq!(run.step(), Ok(true));
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a failing sync of the promotion at the cap");
}

/// A set of files no step of the store leaves is refused, and kept.
#[test]
fn an_unexplained_file_set_is_refused_and_kept() {
    let at_r0 = crash_at(StorePoint::ImageWritten, |_| Vec::new());

    let missing = at_r0.copy("sealed-missing");
    std::fs::remove_file(missing.wal()).unwrap();
    missing.refused("the new segment without the sealed one");

    let unsealed = at_r0.copy("unsealed");
    rewrite_header(&unsealed.wal(), |h| {
        h[6..8].copy_from_slice(&FLAGS_KEYED.to_be_bytes());
    });
    unsealed.refused("two segments, the first not sealed");

    let sealed_next = at_r0.copy("sealed-next");
    rewrite_header(&sealed_next.next(), |h| {
        h[6..8].copy_from_slice(&FLAGS_SEALED.to_be_bytes());
    });
    sealed_next.refused("a sealed new segment");

    let same_base = at_r0.copy("same-base");
    let (_, sealed_base) = header_of(&same_base.wal());
    rewrite_header(&same_base.next(), |h| {
        h[16..24].copy_from_slice(&sealed_base.to_be_bytes());
    });
    same_base.refused("a new segment that does not follow the sealed one");

    let other = at_r0.copy("other-incarnation");
    rewrite_header(&other.next(), |h| {
        h[8..16].copy_from_slice(&77u64.to_be_bytes());
    });
    other.refused("a new segment of another incarnation");

    let beyond = at_r0.copy("beyond");
    let (_, next_base) = header_of(&beyond.next());
    rewrite_header(&beyond.next(), |h| {
        h[16..24].copy_from_slice(&(next_base + 1).to_be_bytes());
    });
    beyond.refused("a sealed segment that cannot reach the new base");

    #[cfg(unix)]
    {
        let linked = at_r0.copy("linked");
        let target = linked.dir.join("elsewhere");
        std::fs::rename(linked.next(), &target).unwrap();
        std::os::unix::fs::symlink(&target, linked.next()).unwrap();
        let error = linked.open().expect_err("a link");
        assert!(matches!(error, OpenError::Corrupt), "{error:?}");
    }

    let no_checkpoint = at_r0.copy("no-checkpoint");
    std::fs::remove_file(&no_checkpoint.path).unwrap();
    let error = open_log(
        &no_checkpoint.path,
        StoreIncarnation::new(9),
        limits(),
        None,
        false,
    )
    .expect_err("segments without a checkpoint");
    assert!(matches!(error, OpenError::Corrupt), "{error:?}");
    assert!(no_checkpoint.next().exists() && no_checkpoint.wal().exists());
    assert!(!no_checkpoint.path.exists(), "nothing is created over them");
}

/// A directory sync that fails after each of the three renames: no frame
/// is acknowledged until it succeeds; then the store writes again, the
/// rotation completes, and a reopen gives back what was acknowledged.
#[test]
fn a_failed_directory_sync_after_each_rename_holds_acknowledgements_until_it_succeeds() {
    for point in [
        StorePoint::NextDirSync,
        StorePoint::CheckpointDirSync,
        StorePoint::PromotedDirSync,
    ] {
        let script = Arc::new(Mutex::new(Script {
            fail_while_broken: vec![point, StorePoint::DirectorySync],
            ..Script::default()
        }));
        let mut run = Run::new("dir-sync", &script);
        run.step_until(|r| !r.next().exists() && r.world.store.wal_len() > THRESHOLD / 2);
        script.lock().unwrap().broken = true;
        // The step after which the sync fails is committed before it,
        // unless the worker is slower than the log: then the step that
        // reaches the cap installs the image first, and is held itself.
        run.step_until_reached(|_| script.lock().unwrap().seen.contains(&point));
        let held = run.world.store.snapshot().unwrap();
        for _ in 0..3 {
            assert_eq!(run.step(), Ok(false), "{point:?}: held");
        }
        assert_eq!(run.world.store.snapshot().unwrap(), held, "{point:?}");
        script.lock().unwrap().broken = false;
        assert_eq!(run.step(), Ok(true), "{point:?}: released");
        run.world.store.compact().expect("the rotation completes");
        assert!(!run.next().exists(), "{point:?}");
        let expected = run.world.store.snapshot().unwrap();
        let Run {
            dir, path, world, ..
        } = run;
        drop(world);
        Crashed {
            dir,
            path,
            expected,
        }
        .recovers(&format!("{point:?}"));
    }
}

/// A rename reported failed is no proof it did not happen. Reported
/// failed although it took effect, it is reconciled by the identity of the
/// file and the rotation goes on; failed for real, the step is tried again
/// later and nothing acknowledged is lost.
#[test]
fn a_rename_reported_failed_is_reconciled_by_the_identity_of_the_file() {
    for point in [
        StorePoint::NextRenamed,
        StorePoint::CheckpointRenamed,
        StorePoint::PromotedRenamed,
        StorePoint::NextWritten,
        StorePoint::ImageWritten,
        StorePoint::Promoting,
        StorePoint::Sealing,
    ] {
        let script = Arc::new(Mutex::new(Script {
            fail: vec![point],
            ..Script::default()
        }));
        let mut run = Run::new("rename", &script);
        // Each failure and its reconciliation below the cap, where every
        // later write commits.
        run.worker_first = true;
        run.step_until_reached(|_| script.lock().unwrap().fail.is_empty());
        let after = run.world.store.snapshot().unwrap();
        // The steps that follow are committed and the rotation completes.
        run.step_until(|r| r.world.store.wal_len() > THRESHOLD / 4);
        run.world.store.compact().expect("the rotation completes");
        assert!(!run.next().exists(), "{point:?}");
        assert_eq!(header_of(&run.wal()).0, FLAGS_KEYED, "{point:?}");
        let expected = run.world.store.snapshot().unwrap();
        assert_ne!(expected, after);
        let Run {
            dir, path, world, ..
        } = run;
        drop(world);
        Crashed {
            dir,
            path,
            expected,
        }
        .recovers(&format!("{point:?}"));
    }
}

/// The explicit checkpoint leaves an empty log and no second segment; it
/// does nothing to a log that holds nothing past its checkpoint.
#[test]
fn an_explicit_checkpoint_completes_the_rotation() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("explicit", &script);
    for _ in 0..3 {
        assert_eq!(run.step(), Ok(true));
    }
    run.world.store.compact().expect("checkpoint");
    assert_eq!(run.world.store.wal_len(), HEADER);
    assert!(!run.next().exists());
    let seen = script.lock().unwrap().seen.len();
    run.world.store.compact().expect("nothing to do");
    assert_eq!(
        script.lock().unwrap().seen.len(),
        seen,
        "no second rotation"
    );
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after an explicit checkpoint");
}

/// Set in the environment of a child of this test binary: the store it
/// tries to open, as a second process.
const OPENER: &str = "MQTTIUMD_ROTATION_SECOND_OPENER";

/// The second process: opens the store named by `OPENER` and prints how
/// that went. Without `OPENER` (an ordinary run) it does nothing.
#[test]
fn second_process_opener() {
    let Ok(path) = std::env::var(OPENER) else {
        return;
    };
    let opened = open_log(
        Path::new(&path),
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
    );
    match opened {
        Ok(_) => println!("opener: opened"),
        Err(error) => println!("opener: {error:?}"),
    }
}

/// What a second process gets when it opens the store at `path` now.
fn second_process_opens(path: &Path) -> String {
    let spawning = spawning();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "second_process_opener",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(OPENER, path)
        .output()
        .expect("the second process runs");
    drop(spawning);
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(|l| l.split("opener: ").nth(1))
        .unwrap_or("no answer")
        .to_owned()
}

/// How long a closed gate holds the worker at most: no test can hang on
/// it, whatever the store does meanwhile.
const GATE_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

/// A gate that holds the checkpoint worker until it is opened, and lets
/// every later worker through: once the first rotation completes, the
/// promoted segment can already be past the threshold and the next write
/// starts another rotation at once. Dropping the sender opens it as well,
/// and so does `GATE_BOUND`.
fn closed_gate() -> (ImageGate, std::sync::mpsc::Sender<()>) {
    let (gate, open, _) = watched_gate();
    (gate, open)
}

/// Waits, at most `GATE_BOUND`, until the worker of the image is not
/// writing any more: a look at the store, never a join.
fn await_image(store: &LogStore) {
    let deadline = std::time::Instant::now() + GATE_BOUND;
    while store.image_in_progress() {
        assert!(std::time::Instant::now() < deadline, "the worker ends");
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

/// `closed_gate`, and whether `GATE_BOUND` opened it: a scenario about what
/// the writer does while the worker is held checks that it still was.
fn watched_gate() -> (ImageGate, std::sync::mpsc::Sender<()>, Arc<AtomicBool>) {
    let (open, wait) = std::sync::mpsc::channel::<()>();
    let wait = Mutex::new(wait);
    let opened = AtomicBool::new(false);
    let expired = Arc::new(AtomicBool::new(false));
    let watchdog = Arc::clone(&expired);
    (
        Arc::new(move || {
            let wait = wait.lock().unwrap();
            if !opened.load(Ordering::Acquire) {
                if wait.recv_timeout(GATE_BOUND) == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                {
                    watchdog.store(true, Ordering::Release);
                }
                opened.store(true, Ordering::Release);
            }
        }),
        open,
        expired,
    )
}

/// The pause is gone: with the checkpoint I/O held by a barrier, writes go
/// on committing into `.mlog.next`, a second process cannot open the store
/// at any moment, and once the barrier opens the rotation completes and a
/// reopen gives back every write.
#[test]
fn writes_commit_while_the_checkpoint_image_is_held() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("held", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    assert_eq!(second_process_opens(&run.path), "WriterAlive");
    let in_next = logical_len(&run.next());
    // Below the cap of `.mlog.next` (twice the threshold): past it the
    // writer would wait for the worker, which is held.
    let mut frame = 0;
    for _ in 0..8 {
        assert_eq!(
            run.step_held(&open, &mut frame),
            Ok(true),
            "a write while the image is held"
        );
    }
    assert!(run.next().exists(), "the checkpoint is still held");
    assert!(logical_len(&run.next()) > in_next + 8 * 200);
    assert_eq!(run.world.store.checkpoint_stats().cap_waits, 0);
    assert!(
        !script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::ImageWritten),
        "nothing installed while held"
    );
    assert_eq!(second_process_opens(&run.path), "WriterAlive");
    open.send(()).unwrap();
    // The rotation completes: `.mlog.next` promoted, seen gone after a
    // write, or promoted while a frame waited at the cap, which starts the
    // next rotation in the same write (the promoted segment is past the
    // threshold) so that `.mlog.next` is never seen gone.
    run.step_until(|r| !r.next().exists() || r.world.store.checkpoint_stats().rotations > 1);
    assert_eq!(second_process_opens(&run.path), "WriterAlive");
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    assert_eq!(second_process_opens(&path), "opened");
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a held checkpoint");
}

/// QoS 1 messages to a session that holds many: each turn stores one and
/// ends another.
struct Traffic {
    world: World<LogStore>,
    sequence: u64,
    held: Vec<u64>,
}

impl Traffic {
    fn commit(&mut self, recipe: Recipe, payload: Option<SharedBytes>) {
        let recipe = FrozenRecipe::freeze(recipe).expect("well formed");
        let applied = self.world.store.apply(&Command {
            recipe,
            payload,
            digest: None,
        });
        assert!(applied.committed_now(), "{applied:?}");
    }

    /// Every third message has a second copy, which nobody takes.
    fn store_one(&mut self) {
        self.sequence += 1;
        let (seq, world) = (self.sequence, &self.world);
        let targets = &[world.b, world.c][..if seq.is_multiple_of(3) { 2 } else { 1 }];
        let packet = u16::try_from(seq).expect("small");
        let command = world.admission(seq, packet, &[0x5a; 100], targets);
        let canonical = command.recipe.to_canonical_bytes();
        let Ok(Recipe::AdmitPublication(mut admission)) =
            Recipe::decode_canonical(&canonical, 16, 1024)
        else {
            panic!("not an admission");
        };
        admission.qos = Qos::AtLeastOnce;
        admission.costs.exchange_slots = ExchangeSlots::ZERO;
        let claimed = ClaimedPublication {
            admission,
            claim: InlineClaim {
                target_index: 0,
                packet_id: OutboundPacketId::new(packet).expect("not zero"),
            },
        };
        self.commit(Recipe::ClaimedPublication(claimed), command.payload);
        self.held.push(seq);
    }

    /// The acknowledgement of a message among those held.
    fn end_one(&mut self) {
        self.sequence += 1;
        let at = self.sequence as usize * 7 % self.held.len();
        let message = self.held.swap_remove(at);
        let finish = FinishDelivery {
            operation: operation_id(self.world.epoch, self.sequence),
            delivery: DeliveryId {
                publication: publication_id(self.world.epoch, message),
                index: 0,
            },
            target: self.world.b,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(message as u16).expect("not zero"),
            claim: operation_id(self.world.epoch, message),
        };
        self.commit(Recipe::FinishDelivery(finish), None);
    }

    fn turn(&mut self) {
        self.store_one();
        self.end_one();
    }
}

/// Messages come and go while an image is written, first with its worker
/// held before it reads anything, then beside it: the image is the state at
/// the instant the rotation shared it, and the store loses nothing.
#[test]
fn an_image_is_the_state_at_its_rotation_whatever_comes_and_goes_since() {
    let dir = temp_dir("in-and-out");
    let path = dir.join("store.sqlite");
    let limits = Limits {
        budget: Budget::of(64 * 1024 * 1024),
        references: Shares::of(16_384),
        exchange_slots: ExchangeSlots::new(1_024),
        receipt_slots: ReceiptLimit::of(65_536),
        ..limits()
    };
    let create = |incarnation, limits| {
        open_log(&path, incarnation, limits, None, false).expect("a new store")
    };
    let mut traffic = Traffic {
        world: World::with_limits(&create, limits),
        sequence: 0,
        held: Vec::new(),
    };
    let (gate, open) = closed_gate();
    traffic.world.store.set_image_gate(Some(gate));
    (0..600).for_each(|_| traffic.store_one());
    // The next message begins a rotation.
    let bytes = traffic.world.store.wal_len();
    traffic.world.store.set_checkpoint_bytes(bytes);
    let next = suffixed(&path, ".mlog.next");
    assert!(!next.exists());
    traffic.store_one();
    assert!(next.exists());
    // However late the image is, the log stays under its threshold and its
    // cap: no second rotation, no frame refused.
    traffic.world.store.set_checkpoint_bytes(u64::MAX);
    let then = traffic.world.store.snapshot().unwrap();

    (0..200).for_each(|_| traffic.turn());
    assert!(traffic.world.store.image_in_progress(), "it is still held");
    open.send(()).unwrap();
    while next.exists() {
        traffic.turn();
        // An image that takes seconds must not meet the limits of the store.
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(traffic.world.store.checkpoint_stats().rotations, 1);
    assert_eq!(inspect(&path).unwrap(), then);

    let now = traffic.world.store.snapshot().unwrap();
    assert_ne!(now, then);
    drop(traffic);
    let store = open_log(&path, StoreIncarnation::new(9), limits, None, true).unwrap();
    assert_eq!(store.snapshot().unwrap(), now);
}

/// The end of the broker waits for the image of a rotation in progress on
/// the thread that asked, while the worker writes it: each step of the
/// image is seen by whoever watches that thread, before the image is done.
#[test]
fn the_steps_of_an_image_reach_whoever_watches_the_thread_that_waits_for_it() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("image-steps", &script);
    let ending = Progress::default();
    let seen = Arc::new(AtomicU64::new(0));
    run.world.store.set_image_gate(Some({
        let (ending, seen) = (ending.clone(), Arc::clone(&seen));
        Arc::new(move || {
            for _ in 0..3 {
                let (before, asked) = (ending.steps(), Instant::now());
                // More than one: the wait tells of the steps since it began,
                // and the image may begin before it.
                while ending.steps() == before && asked.elapsed() < Duration::from_secs(20) {
                    assert!(advance());
                    std::thread::sleep(Duration::from_millis(5));
                }
                seen.fetch_add(u64::from(ending.steps() > before), Ordering::SeqCst);
            }
        })
    }));
    run.step_until(|r| r.next().exists());
    ending
        .watch(|| run.world.store.compact())
        .expect("the image is installed");
    assert!(seen.load(Ordering::SeqCst) >= 3, "{seen:?}");
}

/// A worker that panics is an attempt that failed: the writer keeps its
/// state at `R1`, the lease stays held, the next attempt completes.
#[test]
fn a_panicking_worker_is_a_failed_attempt_and_the_next_one_completes() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("panic", &script);
    // The worker has ended, its panic with it, before each write: the
    // writes below harvest the failed attempt.
    run.worker_first = true;
    // Those writes stay below the threshold of the next attempt, and no
    // time passed between them starts it.
    run.world.store.set_retry_pause(NO_RETRY_IN_TIME);
    let panics = Arc::new(AtomicU64::new(1));
    let left = Arc::clone(&panics);
    run.world.store.set_image_gate(Some(Arc::new(move || {
        if left.fetch_sub(1, Ordering::SeqCst) == 1 {
            panic!("worker panic");
        }
    })));
    run.step_until(|r| r.next().exists());
    // The panic is harvested by a later write; writes go on meanwhile.
    for _ in 0..5 {
        assert_eq!(run.step(), Ok(true));
    }
    assert!(run.next().exists(), "the failed attempt is retried later");
    assert_eq!(second_process_opens(&run.path), "WriterAlive");
    run.world
        .store
        .compact()
        .expect("the next attempt completes");
    assert!(!run.next().exists());
    // One panic, then the attempts that completed this rotation and the
    // one `compact` starts for the writes made since `R1`.
    assert!(panics.load(Ordering::SeqCst) > u64::MAX / 2);
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a worker panic");
}

/// Dropping the store joins the worker, removes its image, installs
/// nothing and leaves the pair recovery completes. The explicit checkpoint
/// instead joins the worker and completes the rotation.
#[test]
fn drop_joins_the_worker_and_leaves_a_recoverable_pair() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("drop", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    let mut frame = 0;
    for _ in 0..3 {
        assert_eq!(run.step_held(&open, &mut frame), Ok(true));
    }
    let expected = run.world.store.snapshot().unwrap();
    let opener = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(200));
        open.send(()).unwrap();
    });
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    opener.join().unwrap();
    let leftovers = images_left(&path);
    assert!(leftovers.is_empty(), "{leftovers:?}");
    let crashed = Crashed {
        dir,
        path,
        expected,
    };
    assert!(crashed.next().exists(), "nothing promoted on drop");
    assert_eq!(header_of(&crashed.wal()).0, FLAGS_SEALED);
    crashed.recovers("after a drop during the image");

    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("compact-joins", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    open.send(()).unwrap();
    run.world.store.compact().expect("joins and completes");
    assert!(!run.next().exists());
    assert_eq!(run.world.store.wal_len(), HEADER);
}

/// A start that completes a rotation waits for its worker, and may be told to
/// give up: the worker is told so too, and its checkpoint is not installed.
#[test]
fn a_worker_waited_for_gives_up_with_the_one_that_waits() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("gives-up", &script);
    assert_eq!(run.step(), Ok(true));
    let stop = Arc::new(AtomicBool::new(false));
    let asked = Arc::clone(&stop);
    let told = Arc::new(AtomicBool::new(false));
    let gives_up = Arc::clone(&told);
    run.world.store.set_image_gate(Some(Arc::new(move || {
        let deadline = Instant::now() + Duration::from_secs(20);
        while advance() {
            asked.store(true, Ordering::Relaxed);
            assert!(Instant::now() < deadline, "the worker is told to give up");
            std::thread::sleep(Duration::from_millis(1));
        }
        gives_up.store(true, Ordering::Relaxed);
    })));
    let start = Progress::until(stop);
    assert!(start.watch(|| run.world.store.rotate()).is_err());
    assert!(told.load(Ordering::Relaxed));
    assert!(run.next().exists(), "the rotation stays");
    run.world.store.set_image_gate(None);
    let expected = run.world.store.snapshot().unwrap();
    run.world.store.compact().expect("no one gives up");
    assert_eq!(run.world.store.snapshot().unwrap(), expected);
}

/// A rotation whose checkpoint is in the file ends at the start, whatever the
/// size of its logs: it takes no room, and gives back that of the log before.
#[test]
fn a_start_promotes_at_once_where_only_that_is_left() {
    let crashed = crash_at(StorePoint::Promoting, |_| Vec::new());
    let script = Arc::new(Mutex::new(Script::default()));
    let store = open_scripted(&crashed.path, &script).expect("opened");
    assert!(!crashed.next().exists(), "the log before is gone");
    let seen = &script.lock().unwrap().seen;
    assert!(!seen.contains(&StorePoint::WorkerStarted), "{seen:?}");
    assert_eq!(store.snapshot().unwrap(), crashed.expected);
}

/// A panic of the writer inside a rotation step while the worker writes
/// the image: the store dropped by the unwinding still joins the worker,
/// removes its image and releases the lease, as a crash would leave it.
#[test]
fn a_writer_panic_with_a_worker_running_still_joins_it() {
    let script = Arc::new(Mutex::new(Script {
        crash_at: Some((StorePoint::WorkerStarted, 0)),
        ..Script::default()
    }));
    let mut run = Run::new("writer-panic", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    let expected = run.step_until_crash();
    let opener = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(1500));
        open.send(()).unwrap();
    });
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    // Looked at before another open, which removes what a crash left.
    let leftovers = images_left(&path);
    let after_drop = second_process_opens(&path);
    opener.join().unwrap();
    assert_eq!(after_drop, "opened", "the lease is released on drop");
    assert!(leftovers.is_empty(), "{leftovers:?}");
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a writer panic with a worker running");
}

/// `.mlog.next` grows to `2 × checkpoint_bytes` at most while the image is
/// written, and the writer never waits for the worker there: with the
/// image held at a gate that does not open, a frame at the cap is refused
/// at once (nothing written, nothing applied), and so is every later one,
/// while the pair of segments is kept and the lease held. Once the worker
/// finished, the next write takes the remaining steps of the rotation and
/// is committed.
#[test]
fn a_frame_at_the_cap_is_refused_at_once_while_the_image_is_written() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("cap-stall", &script);
    let (gate, open, expired) = watched_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    run.step_to_the_cap();
    let held = run.world.store.snapshot().unwrap();
    let segments = (
        std::fs::read(run.wal()).unwrap(),
        std::fs::read(run.next()).unwrap(),
    );
    for attempt in 0..3 {
        let _ = run.world.store.take_cap_wait_asked();
        let answer = run.step_once();
        assert!(
            !expired.load(Ordering::Acquire),
            "attempt {attempt}: the watchdog released the worker after {GATE_BOUND:?}"
        );
        assert_eq!(answer, Ok(false), "attempt {attempt}: refused");
        // What the store asked for, not the time it took: a slow machine
        // answers late without having waited for the worker.
        assert_eq!(
            run.world.store.take_cap_wait_asked(),
            Some(std::time::Duration::ZERO),
            "attempt {attempt}: the frame at the cap waits for the worker"
        );
    }
    assert_eq!(run.world.store.snapshot().unwrap(), held, "nothing applied");
    assert_eq!(
        (
            std::fs::read(run.wal()).unwrap(),
            std::fs::read(run.next()).unwrap()
        ),
        segments,
        "nothing written, both segments kept"
    );
    let stats = run.world.store.checkpoint_stats();
    assert_eq!(
        (stats.cap_waits, stats.cap_refusals, stats.cap_stalls),
        (0, 3, 3),
        "{stats:?}"
    );
    assert!(run.world.store.is_checkpoint_stalled());
    assert_eq!(reports(&mut run.world.store), [Report::Late]);
    assert_eq!(run.step_once(), Ok(false));
    let told = reports(&mut run.world.store);
    assert_eq!(told, [], "once while the image is written");
    assert_eq!(second_process_opens(&run.path), "WriterAlive");
    assert!(
        !expired.load(Ordering::Acquire),
        "the watchdog released the worker after {GATE_BOUND:?}"
    );
    open.send(()).unwrap();
    await_image(&run.world.store);
    assert_eq!(
        run.step_once(),
        Ok(true),
        "the rotation completes, then the frame"
    );
    assert!(!run.world.store.is_checkpoint_stalled(), "the episode ends");
    let stats = run.world.store.checkpoint_stats();
    assert_eq!(stats.cap_waits, 1, "{stats:?}");
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a wait at the cap");
}

/// A worker slower than the log that ends within `CAP_WORKER_WAIT`: the
/// frame at the cap waits for it, takes the remaining steps of the
/// rotation and is committed; no refusal, nothing reported. With the bound
/// at zero no worker still writing ends within it: the frame is refused at
/// once (the test above), and what remains here is that a worker already
/// ended is harvested at the cap with no refusal and no report.
#[test]
fn a_worker_that_ends_within_the_wait_at_the_cap_holds_no_frame() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("cap-slow", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    run.step_to_the_cap();
    let opener = if CAP_WORKER_WAIT.is_zero() {
        open.send(()).unwrap();
        await_image(&run.world.store);
        None
    } else {
        let delay = CAP_WORKER_WAIT / 4;
        Some(std::thread::spawn(move || {
            std::thread::sleep(delay);
            open.send(()).unwrap();
        }))
    };
    assert_eq!(
        run.step_once(),
        Ok(true),
        "the frame at the cap is committed"
    );
    if let Some(opener) = opener {
        opener.join().unwrap();
    }
    let stats = run.world.store.checkpoint_stats();
    assert_eq!((stats.cap_waits, stats.cap_stalls), (1, 0), "{stats:?}");
    assert_eq!(reports(&mut run.world.store), [], "nothing reported");
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a worker that ended within the wait");
}

/// A worker whose image is written and whose end is announced, but whose
/// thread is still tearing down, does not hold the writer: a frame at the
/// cap is answered within `CAP_WORKER_WAIT` and a margin, whatever the
/// teardown does.
#[test]
fn a_worker_still_tearing_down_never_holds_a_write_at_the_cap() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("cap-teardown", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    let tearing = Arc::new(AtomicBool::new(false));
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = Mutex::new(held);
    let seen = Arc::clone(&tearing);
    run.world
        .store
        .set_image_teardown_gate(Some(Arc::new(move || {
            seen.store(true, Ordering::Release);
            let _ = held
                .lock()
                .unwrap()
                .recv_timeout(CAP_WORKER_WAIT * 4 + std::time::Duration::from_secs(10));
        })));
    run.step_until(|r| r.next().exists());
    run.step_to_the_cap();
    open.send(()).unwrap();
    let deadline = std::time::Instant::now() + GATE_BOUND;
    while !tearing.load(Ordering::Acquire) {
        assert!(
            std::time::Instant::now() < deadline,
            "the worker ends its image"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    // The step installs the image and promotes (syncs that a loaded disk
    // can make slow), but never waits for the teardown, held 10 s.
    let started = std::time::Instant::now();
    let _ = run.step_once();
    assert!(
        started.elapsed() < CAP_WORKER_WAIT + std::time::Duration::from_secs(5),
        "the frame at the cap waited {:?} for the worker's teardown",
        started.elapsed()
    );
    drop(release);
    run.step_until(|r| !r.next().exists() || r.world.store.checkpoint_stats().rotations > 1);
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a worker held in its teardown");
}

/// A checkpoint that keeps failing does not let `.mlog.next` grow without
/// bound: past the cap frames are refused, and the checkpoint is attempted
/// again after a time, with no need for the log to grow. Once it succeeds
/// the store writes again.
#[test]
fn a_failing_checkpoint_refuses_frames_past_the_cap_and_is_retried_in_time() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::ImageWritten],
        broken: true,
        ..Script::default()
    }));
    let mut run = Run::new("cap-refuse", &script);
    run.step_until(|r| r.next().exists());
    let mut refused = false;
    for _ in 0..64 {
        if run.step() == Ok(false) {
            refused = true;
            break;
        }
    }
    assert!(refused, "a frame past the cap is refused");
    let held = run.world.store.snapshot().unwrap();
    assert_eq!(run.step(), Ok(false));
    assert_eq!(run.world.store.snapshot().unwrap(), held);
    let stats = run.world.store.checkpoint_stats();
    assert!(stats.cap_refusals >= 2 && stats.failures >= 1, "{stats:?}");

    script.lock().unwrap().broken = false;
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert_eq!(run.step(), Ok(true), "retried in time, then committed");
    let stats = run.world.store.checkpoint_stats();
    assert_eq!(stats.rotations, 2, "completed, then the next: {stats:?}");
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after refusals at the cap");
}

/// A failed checkpoint below the cap is attempted again after a time even
/// when the log has not grown by the threshold.
#[test]
fn a_failed_checkpoint_is_retried_after_a_time_without_the_log_growing() {
    let script = Arc::new(Mutex::new(Script {
        fail: vec![StorePoint::ImageWritten],
        ..Script::default()
    }));
    let mut run = Run::new("retry-time", &script);
    run.step_until_reached(|_| script.lock().unwrap().fail.is_empty());
    assert!(run.next().exists());
    std::thread::sleep(std::time::Duration::from_millis(1100));
    // Each write after the image is written, however long that takes.
    run.worker_first = true;
    for _ in 0..4 {
        assert_eq!(run.step(), Ok(true));
        if !run.next().exists() {
            break;
        }
    }
    assert!(
        !run.next().exists(),
        "retried without {THRESHOLD} more bytes"
    );
}

/// A name of the form of a temporary file of the store is no proof that
/// the store made it: the broker's events journal, or the checkpoint of
/// another store open at that moment, may have it. Opening the store, new
/// or existing, removes neither.
#[test]
fn files_named_like_temporaries_of_the_store_are_not_removed() {
    let dir = temp_dir("not-ours");
    let path = dir.join("store.sqlite");
    let journal = suffixed(&path, ".snapshot.1.2.tmp");
    std::fs::write(&journal, b"events of the broker").unwrap();
    let segment_like = suffixed(&path, ".mlog.rotate.7.8.tmp");
    std::fs::write(&segment_like, b"someone else's").unwrap();
    let other_path = suffixed(&path, ".snapshot.3.4.tmp");
    let mut other = open_log(&other_path, StoreIncarnation::new(5), limits(), None, false)
        .expect("another store at that name");
    other
        .admin(AdminCommand::CreateSession {
            client_id: b"other".to_vec(),
        })
        .expect("acknowledged by the other store");
    let other_state = other.snapshot().unwrap();
    for require_existing in [false, true] {
        let store = open_log(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            require_existing,
        )
        .expect("the store opens");
        drop(store);
        assert_eq!(
            std::fs::read(&journal).ok().as_deref(),
            Some(&b"events of the broker"[..])
        );
        assert_eq!(
            std::fs::read(&segment_like).ok().as_deref(),
            Some(&b"someone else's"[..])
        );
        assert!(other_path.exists(), "the checkpoint of the other store");
    }
    drop(other);
    let reopened = open_log(&other_path, StoreIncarnation::new(5), limits(), None, true)
        .expect("the other store reopens");
    assert_eq!(reopened.snapshot().unwrap(), other_state);
    drop(reopened);
}

/// The binaries before the temporary directory wrote a checkpoint image
/// beside the database, `<name>.snapshot.<pid>.<seq>.tmp`, and SQLite its
/// `-journal`; a crash left them there. The open removes none of them: an
/// operator's backup can look the same. It counts, once, the files that
/// look like such images (a regular file of the effective user that holds
/// a SQLite database header, no name of a store derived from it), for the
/// operator, and nothing else: not the broker's events journal, another
/// store's checkpoint, a link, a journal alone.
#[test]
fn images_the_previous_binary_left_beside_the_database_are_kept_and_counted() {
    let dir = temp_dir("old-images");
    let path = dir.join("store.sqlite");
    let mut store = open_log(&path, StoreIncarnation::new(9), limits(), None, false).unwrap();
    store
        .admin(AdminCommand::CreateSession {
            client_id: b"before".to_vec(),
        })
        .unwrap();
    store.compact().unwrap();
    let expected = store.snapshot().unwrap();
    drop(store);
    let image = std::fs::read(&path).unwrap();
    assert!(image.starts_with(b"SQLite format 3\0"));
    let mut journal = vec![0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7];
    journal.resize(512, 0);
    let counted = [
        (suffixed(&path, ".snapshot.41.7.tmp"), image.clone()),
        (
            suffixed(&path, ".snapshot.41.7.tmp-journal"),
            journal.clone(),
        ),
        (suffixed(&path, ".snapshot.41.8.tmp"), image.clone()),
    ];
    let a_store = suffixed(&path, ".snapshot.41.12.tmp");
    let kept = [
        (
            suffixed(&path, ".snapshot.41.9.tmp"),
            b"events of the broker".to_vec(),
        ),
        (suffixed(&path, ".snapshot.x.9.tmp"), image.clone()),
        (suffixed(&path, ".snapshot.41.10.tmp.keep"), image.clone()),
        (
            suffixed(&path, ".snapshot.41.11.tmp-journal"),
            journal.clone(),
        ),
        (a_store.clone(), image.clone()),
        (suffixed(&a_store, ".writer-lock"), Vec::new()),
        (dir.join("other.sqlite.snapshot.41.13.tmp"), image.clone()),
    ];
    for (name, bytes) in counted.iter().chain(&kept) {
        std::fs::write(name, bytes).unwrap();
    }
    let linked = suffixed(&path, ".snapshot.41.14.tmp");
    let target = dir.join("target-of-a-link");
    std::fs::write(&target, &image).unwrap();
    std::os::unix::fs::symlink(&target, &linked).unwrap();

    let mut store = open_log(&path, StoreIncarnation::new(9), limits(), None, true).unwrap();
    assert_eq!(store.snapshot().unwrap(), expected);
    assert_eq!(reports(&mut store), [Report::LeftBeside(2)]);
    drop(store);
    for (name, bytes) in counted.iter().chain(&kept) {
        assert_eq!(
            std::fs::read(name).ok().as_ref(),
            Some(bytes),
            "{} is kept",
            name.display()
        );
    }
    assert!(
        std::fs::symlink_metadata(&linked)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(&target).unwrap(), image);
}

/// An operator's standalone SQLite backup may be named exactly as an image
/// the previous binary left beside the database: a regular file of the
/// same user, with the SQLite header, and no name of a store derived from
/// it. It is not the store's to remove, nor is a `-journal` beside it,
/// whatever that holds: opening the store keeps both, byte for byte.
#[test]
fn a_standalone_backup_named_like_an_earlier_image_and_its_journal_survive_an_open() {
    let dir = temp_dir("backup");
    let path = dir.join("store.sqlite");
    let mut store = open_log(&path, StoreIncarnation::new(9), limits(), None, false).unwrap();
    store
        .admin(AdminCommand::CreateSession {
            client_id: b"backed-up".to_vec(),
        })
        .unwrap();
    store.compact().unwrap();
    drop(store);
    let backup = std::fs::read(&path).unwrap();
    assert!(backup.starts_with(b"SQLite format 3\0"));
    let named = suffixed(&path, ".snapshot.41.7.tmp");
    let journal = suffixed(&named, "-journal");
    std::fs::write(&named, &backup).unwrap();
    std::fs::write(&journal, b"the operator's own bytes").unwrap();
    for require_existing in [true, false] {
        let store = open_log(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            require_existing,
        )
        .expect("the store opens");
        drop(store);
        assert_eq!(
            std::fs::read(&named).ok().as_ref(),
            Some(&backup),
            "the backup is kept"
        );
        assert_eq!(
            std::fs::read(&journal).ok().as_deref(),
            Some(&b"the operator's own bytes"[..]),
            "the journal beside it is kept"
        );
    }
}

/// The names in `dir`, sorted.
fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// The directories an interrupted publication of the temporary directory
/// left beside the database: `<db>.mqttiumd-tmp.<pid>.<seq>.new`.
fn built_left(path: &Path) -> Vec<String> {
    let name = path.file_name().unwrap().to_string_lossy().into_owned();
    listing(path.parent().unwrap())
        .into_iter()
        .filter(|n| n.starts_with(&format!("{name}.mqttiumd-tmp.")) && n.ends_with(".new"))
        .collect()
}

/// An open stopped while it writes the ownership record, before its sync,
/// and the power lost: what was written may read back as zeros. The record
/// was written in a directory built under a fresh name, so the store's
/// temporary name holds nothing; the next open publishes the directory
/// again and recovers, for a new store and for one opened before the
/// directory existed. The interrupted build is left for the operator.
#[test]
fn a_second_open_after_an_interrupted_ownership_record_recovers() {
    for existing in [false, true] {
        let dir = temp_dir("owner-torn");
        let path = dir.join("store.sqlite");
        let temps = suffixed(&path, ".mqttiumd-tmp");
        let expected = existing.then(|| {
            let mut store =
                open_log(&path, StoreIncarnation::new(9), limits(), None, false).unwrap();
            store
                .admin(AdminCommand::CreateSession {
                    client_id: b"before".to_vec(),
                })
                .unwrap();
            let state = store.snapshot().unwrap();
            drop(store);
            std::fs::remove_dir_all(&temps).unwrap();
            state
        });
        let script = Arc::new(Mutex::new(Script {
            crash_at: Some((StorePoint::OwnerWritten, 0)),
            ..Script::default()
        }));
        let crashed = catch_unwind(AssertUnwindSafe(|| {
            open_log_hooked(
                &path,
                StoreIncarnation::new(9),
                limits(),
                None,
                false,
                hook(&script),
            )
        }));
        assert!(
            matches!(&crashed, Err(payload) if is_crash(payload.as_ref())),
            "existing {existing}: the open stops in the record's write"
        );
        drop(crashed);
        assert!(!temps.exists(), "existing {existing}: nothing at the name");
        let left = built_left(&path);
        assert_eq!(left.len(), 1, "existing {existing}: {left:?}");
        // The power is lost before the sync: the bytes written read back as
        // zeros.
        let built = dir.join(&left[0]);
        for entry in std::fs::read_dir(&built).unwrap() {
            let entry = entry.unwrap();
            let len = entry.metadata().unwrap().len();
            std::fs::write(entry.path(), vec![0u8; usize::try_from(len).unwrap()]).unwrap();
        }
        let mut store = open_log(&path, StoreIncarnation::new(9), limits(), None, false)
            .unwrap_or_else(|e| panic!("existing {existing}: the second open: {e:?}"));
        if let Some(expected) = expected {
            assert_eq!(store.snapshot().unwrap(), expected);
        }
        store
            .admin(AdminCommand::CreateSession {
                client_id: b"after".to_vec(),
            })
            .expect("a write after the second open");
        drop(store);
        assert_eq!(
            std::fs::read(temps.join("owner")).unwrap(),
            b"mqttiumd log store temporary directory\n"
        );
        assert_eq!(
            built_left(&path),
            left,
            "the interrupted build is left as it is"
        );
    }
}

/// The directory is renamed into place whole. A power loss can undo that
/// rename (the built directory back under its fresh name): the next open
/// publishes another. A private directory at the name without the whole
/// record is refused and left exactly as it is: the store never writes
/// into it, never removes from it.
#[test]
fn the_temporary_directory_is_published_whole_and_an_unmarked_one_is_refused() {
    let dir = temp_dir("owner-rename");
    let path = dir.join("store.sqlite");
    let temps = suffixed(&path, ".mqttiumd-tmp");
    let script = Arc::new(Mutex::new(Script {
        crash_at: Some((StorePoint::OwnerRenamed, 0)),
        ..Script::default()
    }));
    let crashed = catch_unwind(AssertUnwindSafe(|| {
        open_log_hooked(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            false,
            hook(&script),
        )
    }));
    assert!(matches!(&crashed, Err(payload) if is_crash(payload.as_ref())));
    drop(crashed);
    assert_eq!(listing(&temps), ["owner"], "published whole");
    // The rename's directory entry is lost with the power.
    std::fs::rename(&temps, dir.join("store.sqlite.mqttiumd-tmp.1.1.new")).unwrap();
    let store =
        open_log(&path, StoreIncarnation::new(9), limits(), None, false).expect("published again");
    drop(store);
    assert_eq!(listing(&temps), ["owner"]);

    for (case, record) in [
        ("no record", None),
        ("a prefix of the record", Some(&b"mqttiumd log"[..])),
        ("zeros", Some(&[0u8; 39][..])),
        (
            "the record and more",
            Some(&b"mqttiumd log store temporary directory\nX"[..]),
        ),
    ] {
        std::fs::remove_dir_all(&temps).unwrap();
        std::fs::create_dir(&temps).unwrap();
        std::fs::set_permissions(&temps, std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .unwrap();
        if let Some(record) = record {
            std::fs::write(temps.join("owner"), record).unwrap();
        }
        std::fs::write(temps.join("snapshot.1.2.tmp"), b"kept").unwrap();
        let before = listing(&temps);
        let error =
            open_log(&path, StoreIncarnation::new(9), limits(), None, true).expect_err(case);
        assert!(
            matches!(&error, OpenError::WriterLock(e) if e.to_string() == "log_temporary_directory_unmarked"),
            "{case}: {error:?}"
        );
        assert_eq!(listing(&temps), before, "{case}: untouched");
        assert_eq!(
            std::fs::read(temps.join("owner")).ok().as_deref(),
            record,
            "{case}: the record is not written"
        );
    }
}

/// A directory at the store's temporary name, private to the user but
/// without a whole ownership record, is not the store's to write into: an
/// empty `owner.staging` there can be a hard link to an operator's file.
/// The open refuses it and writes nothing: both names keep their bytes.
#[test]
fn an_unmarked_temporary_directory_is_refused_and_no_linked_file_is_written() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("owner-linked");
    let path = dir.join("store.sqlite");
    let temps = suffixed(&path, ".mqttiumd-tmp");
    std::fs::create_dir(&temps).unwrap();
    std::fs::set_permissions(&temps, std::fs::Permissions::from_mode(0o700)).unwrap();
    let operators = dir.join("operators-file");
    std::fs::write(&operators, b"").unwrap();
    std::fs::hard_link(&operators, temps.join("owner.staging")).unwrap();
    let opened = open_log(&path, StoreIncarnation::new(9), limits(), None, false);
    assert_eq!(
        std::fs::read(&operators).unwrap(),
        b"",
        "the operator's file is written"
    );
    if let Ok(staged) = std::fs::read(temps.join("owner.staging")) {
        assert_eq!(staged, b"", "the linked name is written");
    }
    assert!(
        matches!(&opened, Err(OpenError::WriterLock(e)) if e.to_string().starts_with("log_temporary_directory")),
        "{opened:?}"
    );
    drop(opened);
}

/// An open that finds the temporary directory makes it, and its record,
/// durable before it trusts the record: a failed directory sync there
/// stops the open before it creates any temporary file (here the fresh log
/// a missing `.mlog` would need).
#[test]
fn an_open_syncs_the_temporary_directory_before_it_trusts_its_record() {
    let dir = temp_dir("temp-dir-sync");
    let path = dir.join("store.sqlite");
    let temps = suffixed(&path, ".mqttiumd-tmp");
    let store = open_log(&path, StoreIncarnation::new(9), limits(), None, false).unwrap();
    drop(store);
    std::fs::remove_file(suffixed(&path, ".mlog")).unwrap();
    let listing = |dir: &Path| {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    let before = listing(&temps);
    let script = Arc::new(Mutex::new(Script {
        fail: vec![StorePoint::TempDirSync],
        ..Script::default()
    }));
    let opened = open_scripted(&path, &script);
    assert!(
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::TempDirSync),
        "the point is reached"
    );
    assert!(
        opened.is_err(),
        "the open goes on after a failed directory sync"
    );
    drop(opened);
    assert_eq!(listing(&temps), before, "a temporary file is created");
    assert!(!suffixed(&path, ".mlog").exists(), "a fresh log is created");
}

/// A store is created only where none of its names exists: a `.mlog`
/// without a checkpoint (an orphan holding acknowledged frames, or a file
/// the store did not make) is refused as damage and kept, not overwritten
/// by an empty log.
#[test]
fn a_new_store_is_not_created_over_an_existing_log() {
    let dir = temp_dir("create-over-log");
    let path = dir.join("store.sqlite");
    std::fs::write(suffixed(&path, ".mlog"), FOREIGN).unwrap();
    let opened = open_log(&path, StoreIncarnation::new(9), limits(), None, false);
    assert_eq!(
        std::fs::read(suffixed(&path, ".mlog")).unwrap(),
        FOREIGN,
        "the existing log is overwritten"
    );
    assert!(matches!(opened, Err(OpenError::Corrupt)), "{opened:?}");
}

/// Attempts that fail at the cap, one a second, do not accumulate the
/// threads of their workers: an ended worker's thread is released once it
/// finished, refusals or not.
#[test]
fn failed_attempts_at_the_cap_hold_no_growing_set_of_threads() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::ImageWritten],
        broken: true,
        ..Script::default()
    }));
    let mut run = Run::new("cap-threads", &script);
    run.step_until(|r| r.next().exists());
    let mut refused = 0;
    for _ in 0..64 {
        if run.step_once() == Ok(false) {
            refused += 1;
            break;
        }
    }
    assert_eq!(refused, 1, "the cap is reached");
    for _ in 0..3 {
        std::thread::sleep(std::time::Duration::from_millis(1100));
        await_image(&run.world.store);
        assert_eq!(run.step_once(), Ok(false), "the attempt fails again");
        await_image(&run.world.store);
    }
    // One more refusal after the last worker ended: its thread is done.
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(run.step_once(), Ok(false));
    assert!(
        run.world.store.held_worker_threads() <= 1,
        "{} worker threads held",
        run.world.store.held_worker_threads()
    );
}

/// A file someone else put at `.mlog.next` before the promotion's rename
/// is not moved over `.mlog`, nor overwritten by a repair: the store stops
/// with the file kept. Likewise a file put at `.mlog.next` before a new
/// segment is renamed there is not replaced.
#[test]
fn a_foreign_file_at_the_new_segment_name_is_never_replaced() {
    for point in [StorePoint::Promoting, StorePoint::NextWritten] {
        let script = Arc::new(Mutex::new(Script::default()));
        let mut run = Run::new("foreign-next", &script);
        script.lock().unwrap().foreign_at = vec![(point, run.next())];
        run.step_until_reached(|_| script.lock().unwrap().seen.contains(&point));
        for _ in 0..3 {
            let _ = run.step();
        }
        let kept = [run.next(), run.wal()]
            .iter()
            .any(|name| std::fs::read(name).ok().as_deref() == Some(FOREIGN));
        assert!(kept, "{point:?}: the foreign file is replaced");
        assert!(run.world.store.is_stalled(), "{point:?}: the store goes on");
    }
}

/// A promotion whose rename reported success while `.mlog.next` still
/// names a file: that file is no state the store left. The store stops,
/// rather than repair the log and leave a pair the next open refuses.
#[test]
fn a_promotion_that_leaves_a_file_at_the_new_segment_name_stops_the_store() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("promoted-leftover", &script);
    script.lock().unwrap().foreign_at = vec![(StorePoint::PromotedRenamed, run.next())];
    run.step_until_reached(|_| {
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::PromotedRenamed)
    });
    let committed = run.step() == Ok(true);
    if committed {
        let expected = run.world.store.snapshot().unwrap();
        let Run {
            dir: _dir,
            path,
            world,
            ..
        } = run;
        drop(world);
        let reopened = open_log(&path, StoreIncarnation::new(9), limits(), None, true);
        assert!(
            matches!(&reopened, Ok(store) if store.snapshot().unwrap() == expected),
            "a write acknowledged after the promotion and a reopen that refuses: {:?}",
            reopened.as_ref().map(|_| ())
        );
        drop(reopened);
    } else {
        assert!(run.world.store.is_stalled(), "refused, and not stalled");
    }
}

/// A frame refused at the cap because the installation found an
/// unexplained state (the store stalls) is not a temporary refusal at the
/// cap, so that maintenance is not deferred on a store that will never write
/// again.
#[test]
fn a_stall_met_at_the_cap_is_not_reported_as_a_cap_refusal() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("cap-stall-cause", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    run.step_to_the_cap();
    script.lock().unwrap().swap_images_at =
        vec![(StorePoint::CheckpointRenaming, run.path.clone())];
    open.send(()).unwrap();
    await_image(&run.world.store);
    let refused = ask(&mut run.world.store);
    assert_eq!(refused, Err(ReadError::Io), "a stall is not temporary");
    assert!(
        run.world.store.is_stalled(),
        "the replaced image stalls the store"
    );
    let told = reports(&mut run.world.store);
    assert_eq!(told, [Report::Stalled], "told once, and as nothing else");
}

/// A restarted process can have the process id of the one an interrupted
/// first open left a built directory for (process 1 of a container), and
/// the same counter: its names collide with the leftovers. The open takes
/// the next free name, and leaves every leftover as it is.
#[test]
fn a_built_directory_left_under_the_next_name_does_not_stop_the_open() {
    let dir = temp_dir("built-collision");
    let path = dir.join("store.sqlite");
    let seq = (1u64 << 40) + u64::from(std::process::id());
    mqttiumd_store_volatile::log::advance_temporary_names_to(seq);
    let mut left = Vec::new();
    for n in seq..seq + 16 {
        let name = dir.join(format!(
            "store.sqlite.mqttiumd-tmp.{}.{n}.new",
            std::process::id()
        ));
        std::fs::create_dir(&name).unwrap();
        std::fs::write(name.join("owner"), b"left by an interrupted open").unwrap();
        left.push(name);
    }
    let opened = open_log(&path, StoreIncarnation::new(9), limits(), None, false);
    assert!(
        opened.is_ok(),
        "the open stops on a leftover's name: {opened:?}"
    );
    drop(opened);
    for name in &left {
        assert_eq!(
            std::fs::read(name.join("owner")).unwrap(),
            b"left by an interrupted open",
            "{} is kept",
            name.display()
        );
    }
}

/// A run of failures ends with the rotation that ends it, whichever way it
/// ends: here the first image fails, the next is installed, and the
/// promotion ends through its repair (`.mlog` replaced just after the
/// rename), which succeeds. In the next rotation, a write at the cap while
/// its worker is still writing is a temporary refusal again: maintenance
/// would be deferred, not failed.
#[test]
fn a_failure_run_ends_with_a_rotation_ended_by_its_repair() {
    let script = Arc::new(Mutex::new(Script {
        fail: vec![StorePoint::ImageWritten],
        ..Script::default()
    }));
    let mut run = Run::new("failure-run-repair", &script);
    // The run of failures and its repair below the cap, not behind a
    // refusal there.
    run.worker_first = true;
    script.lock().unwrap().replace_at = vec![(StorePoint::PromotedRenamed, run.wal())];
    run.step_until_reached(|_| {
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::PromotedRenamed)
    });
    assert!(
        script.lock().unwrap().fail.is_empty(),
        "the first image failed"
    );
    script.lock().unwrap().replace_at.clear();
    // The repair is made by the next writes.
    for _ in 0..3 {
        assert_eq!(run.step(), Ok(true));
    }
    assert!(!run.next().exists(), "the rotation ended");
    // The rotation, ended by its repair, ended the run of failures: its
    // end is reported, once.
    let told = reports(&mut run.world.store);
    assert_eq!(told, [Report::Failed("Io"), Report::Recovered]);
    run.worker_first = false;
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    run.step_to_the_cap();
    let refused = ask(&mut run.world.store);
    assert_eq!(refused, Err(ReadError::Unavailable), "refused at the cap");
    // No longer behind a failure: late, and nothing else.
    assert_eq!(reports(&mut run.world.store), [Report::Late]);
    drop(open);
}

/// A promotion that cannot be made durable (its directory sync keeps
/// failing) is a failure of the checkpoint like a failed image: reported
/// once, with its cause.
#[test]
fn a_promotion_whose_directory_sync_keeps_failing_is_reported_once() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::PromotedDirSync, StorePoint::DirectorySync],
        break_at: Some(StorePoint::Promoting),
        ..Script::default()
    }));
    let mut run = Run::new("promotion-sync-report", &script);
    run.worker_first = true;
    run.step_until_reached(|_| {
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::PromotedDirSync)
    });
    for _ in 0..4 {
        let _ = run.step_once();
    }
    assert_eq!(reports(&mut run.world.store), [Report::Failed("Io")]);
}

/// A store left with a second segment, its checkpoint not yet installed
/// (`C = R0`), reopened while no image can be written in the temporary
/// directory (here: the directory made read-only, as a full file system refuses
/// the file). It opens and takes writes, unless the segment is at its cap: no
/// frame fits, and the open is refused with the cause, both segments kept.
#[test]
fn a_reopen_while_no_image_can_be_written_is_refused_only_at_the_cap() {
    use std::os::unix::fs::PermissionsExt;
    let crashed = crash_at(StorePoint::ImageWritten, |_| Vec::new());
    let temps = suffixed(&crashed.path, ".mqttiumd-tmp");
    let before = crashed.files();
    let open = |log_checkpoint_bytes| {
        let run = RunLimits {
            log_checkpoint_bytes,
            ..limits().into()
        };
        let hook = hook(&Arc::new(Mutex::new(Script::default())));
        let incarnation = StoreIncarnation::new(9);
        settle();
        LogStore::open_or_create_with_store_hook(&crashed.path, incarnation, run, None, true, hook)
    };
    drop(open(None).expect("the directory is made"));
    let mode = |mode| std::fs::set_permissions(&temps, PermissionsExt::from_mode(mode)).unwrap();
    mode(0o500);
    let refused = open(Some(logical_len(&crashed.next()) / 2)).map(drop);
    let kept = crashed.files() == before;
    let written = open(None).map(|mut store| {
        let client_id = b"meanwhile".to_vec();
        let written = store.admin(AdminCommand::CreateSession { client_id });
        (written, store.snapshot().unwrap())
    });
    mode(0o700);
    let named = temps.display().to_string();
    assert!(
        matches!(&refused, Err(OpenError::WriterLock(e)) if e.to_string().contains(&named)),
        "the error names the temporary directory: {refused:?}"
    );
    assert!(kept, "both segments are kept");
    let (written, expected) = written.expect("there is a place for a frame");
    written.expect("acknowledged");
    Crashed {
        expected,
        ..crashed
    }
    .recovers("once an image can be written again");
}

/// A promotion that keeps failing at the cap (the checkpoint installed,
/// `.mlog.next` not renamed) is no recoverable refusal: a frame refused
/// there is not reported as temporary, and maintenance is not deferred.
#[test]
fn a_failing_promotion_at_the_cap_is_not_a_temporary_refusal() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::Promoting],
        broken: true,
        ..Script::default()
    }));
    let mut run = Run::new("cap-promotion", &script);
    run.step_until(|r| r.next().exists());
    let mut refused = false;
    for _ in 0..64 {
        // A frame refused while the worker still writes the image is
        // submitted again once it ended (`step`): the refusal looked for
        // is the one of the promotion that follows.
        if run.step() == Ok(false) {
            refused = true;
            break;
        }
    }
    assert!(refused, "a write at the cap is refused");
    assert!(
        script.lock().unwrap().seen.contains(&StorePoint::Promoting),
        "the promotion is attempted"
    );
    let refused = ask(&mut run.world.store);
    assert_eq!(
        refused,
        Err(ReadError::Io),
        "a failed promotion is not temporary"
    );
}

/// A policy that lets nobody read anything.
struct ReadsNothing;

impl mqttiumd_contract::access::AccessCheck for ReadsNothing {
    fn can_read(&self, _principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        false
    }
    fn can_write(&self, _principal: Option<&[u8]>, _client: &[u8], _topic: &[u8]) -> bool {
        true
    }
    fn covers(&self, _principal: Option<&[u8]>, _client: &[u8], _filter: &[u8]) -> bool {
        false
    }
}

/// A page of a policy purge refused at the cap while the image is written
/// is a deferral: nothing was written, and the same page removes the same
/// copies, each once, when the image is written. The store opened again
/// holds none of the copies.
#[test]
fn a_policy_purge_page_refused_at_the_cap_is_deferred_then_removes_its_copies_once() {
    use mqttiumd_store_api::PurgeScope;
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("cap-purge", &script);
    let (gate, open) = closed_gate();
    run.world.store.set_image_gate(Some(gate));
    run.step_until(|r| r.next().exists());
    run.step_to_the_cap();
    let Run {
        dir: _dir,
        path,
        world,
        ..
    } = run;
    let mut store = world.store;
    let queued = store.snapshot().unwrap();
    let copies = queued.obligations.len();
    assert!(copies > 4, "copies for more than one page: {copies}");
    let page = |store: &mut LogStore, after| {
        store.purge_unreadable(&ReadsNothing, &PurgeScope::All, after, 4)
    };
    store.begin_policy_purge();
    for _ in 0..3 {
        assert_eq!(
            page(&mut store, None).map(|page| page.removed.len()),
            Err(ReadError::Unavailable),
            "a page refused at the cap is not deferred"
        );
        assert_eq!(store.snapshot().unwrap(), queued, "nothing was removed");
    }
    open.send(()).unwrap();
    await_image(&store);
    let (mut after, mut removed) = (None, 0);
    loop {
        match page(&mut store, after) {
            Ok(page) => {
                removed += page.removed.len();
                after = page.next;
                if !page.more {
                    break;
                }
            }
            // At the cap again, an image being written.
            Err(error) => {
                assert_eq!(error, ReadError::Unavailable);
                await_image(&store);
            }
        }
    }
    assert_eq!(removed, copies, "each copy is removed once");
    let purged = store.snapshot().unwrap();
    assert!(purged.obligations.is_empty());
    drop(store);
    settle();
    let reopened = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
        .expect("reopens");
    assert_eq!(reopened.snapshot().unwrap(), purged, "the state reopened");
    drop(reopened);
}

/// A page of a policy purge or of an expiry sweep, or a clock checkpoint,
/// whose frame found no room is a deferral when the frame was cut off the
/// log again: nothing of it is left, and the same request is served once
/// there is room. When the cut failed too, the frame may still be in the
/// file, and a medium that fails otherwise may fail for good: neither is a
/// deferral.
#[test]
fn maintenance_whose_frame_found_no_room_is_deferred() {
    use mqttiumd_lab::store::retained_conformance::expiry::{at, reading, retained_value};
    use mqttiumd_store_api::PurgeScope;
    let script = Arc::new(Mutex::new(Script::default()));
    let Run {
        dir: _dir,
        path,
        mut world,
        ..
    } = Run::new("append-refused", &script);
    world.store.set_checkpoint_bytes(1 << 20);
    let checkpoint = |store: &mut LogStore, seconds| {
        let expected = store.snapshot()?.session_clock;
        let now = reading(at(seconds));
        store.checkpoint_session_clock(expected, now).map(drop)
    };
    checkpoint(&mut world.store, 0).unwrap();
    let queued = world.admission(1, 1, b"queued", &[world.b]);
    assert!(world.store.apply(&queued).committed_now());
    let value = retained_value(&world, 2, b"expires", 1);
    assert!(world.store.apply(&value).committed_now());
    let mut store = world.store;
    store.begin_policy_purge();
    type Ask<'a> = &'a dyn Fn(&mut LogStore) -> Result<(), ReadError>;
    let asks: [(&str, Ask<'_>); 3] = [
        ("the clock", &|store| checkpoint(store, 1)),
        ("the sweep", &|store| {
            store.expire_messages(at(1), None, 4).map(drop)
        }),
        ("the purge", &|store| {
            store
                .purge_unreadable(&ReadsNothing, &PurgeScope::All, None, 8)
                .map(drop)
        }),
    ];
    let (mut no_room, mut left, mut failed) = (Vec::new(), Vec::new(), Vec::new());
    for (what, ask) in asks {
        let before = store.snapshot().unwrap();
        for (full, cut, answers) in [
            (true, true, &mut no_room),
            (true, false, &mut left),
            (false, true, &mut failed),
        ] {
            {
                let mut script = script.lock().unwrap();
                script.full = full;
                script.fail = vec![StorePoint::FrameSynced];
                if !cut {
                    script.fail.push(StorePoint::FrameCut);
                }
            }
            answers.push((what, ask(&mut store)));
            assert!(script.lock().unwrap().fail.is_empty(), "{what}");
            assert_eq!(store.snapshot().unwrap(), before, "{what}");
            let length = std::fs::metadata(suffixed(&path, ".mlog")).unwrap().len();
            assert_eq!(length == store.wal_len(), cut, "{what}");
        }
        assert_eq!(ask(&mut store), Ok(()), "{what}");
        assert_ne!(store.snapshot().unwrap(), before, "{what}");
    }
    let all = |error| asks.map(|(what, _)| (what, Err(error)));
    assert_eq!(left, all(ReadError::Io));
    assert_eq!(no_room, all(ReadError::Unavailable));
    assert_eq!(failed, all(ReadError::Io));
    let served = store.snapshot().unwrap();
    assert!(served.retained.is_empty() && served.obligations.is_empty());
    drop(store);
    settle();
    let reopened = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
        .expect("reopens");
    assert_eq!(reopened.snapshot().unwrap(), served, "the state reopened");
    drop(reopened);
}

/// Every reported run of failures ends with one recovery report, a run
/// started by a promotion whose directory sync failed included: once the
/// sync succeeds, the end is reported once.
#[test]
fn a_promotion_failure_run_ends_with_one_recovery_report() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::PromotedDirSync, StorePoint::DirectorySync],
        break_at: Some(StorePoint::Promoting),
        ..Script::default()
    }));
    let mut run = Run::new("promotion-recovery-report", &script);
    run.worker_first = true;
    run.step_until_reached(|_| {
        script
            .lock()
            .unwrap()
            .seen
            .contains(&StorePoint::PromotedDirSync)
    });
    for _ in 0..3 {
        let _ = run.step_once();
    }
    let told = reports(&mut run.world.store);
    assert_eq!(told, [Report::Failed("Io")], "no recovery yet");
    script.lock().unwrap().broken = false;
    assert_eq!(
        run.step_once(),
        Ok(true),
        "the sync succeeds, then the frame"
    );
    assert_eq!(reports(&mut run.world.store), [Report::Recovered]);
}

/// The names in the directory are not durable, and once they are the checkpoint
/// finds no room. One failure is over, the other is not: the end is reported when
/// a checkpoint is made.
#[test]
fn the_end_of_the_failures_is_reported_when_none_is_left() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::NextDirSync, StorePoint::DirectorySync],
        break_at: Some(StorePoint::NextWritten),
        ..Script::default()
    }));
    let mut run = Run::new("two-failures", &script);
    run.world.store.set_retry_pause(Duration::ZERO);
    run.step_until(|run| run.next().exists());
    assert_eq!(run.step_once(), Ok(false), "no name is durable");
    let told = reports(&mut run.world.store);
    assert_eq!(told, [Report::Failed("Io")]);
    await_image(&run.world.store);
    script.lock().unwrap().fail_while_broken = vec![StorePoint::ImageWritten];
    for _ in 0..3 {
        assert_eq!(run.step_once(), Ok(true), "the names are durable");
        await_image(&run.world.store);
        assert_eq!(reports(&mut run.world.store), [], "no checkpoint is made");
    }
    assert!(run.world.store.checkpoint_stats().failures > 0);
    {
        let mut script = script.lock().unwrap();
        (script.broken, script.break_at) = (false, None);
    }
    run.worker_first = true;
    run.step_until(|run| !run.next().exists());
    assert_eq!(reports(&mut run.world.store), [Report::Recovered], "over");
}

/// A run whose frames are refused at the cap behind an image that fails.
fn refused_behind_a_failed_image(name: &str) -> (Run, Arc<Mutex<Script>>) {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::ImageWritten],
        broken: true,
        ..Script::default()
    }));
    let mut run = Run::new(name, &script);
    run.step_until(|r| r.next().exists());
    // A frame refused while the worker still writes the image is submitted
    // again once it ended (`step`): the refusal looked for is the one behind
    // the image that failed.
    let refused = (0..64).any(|_| run.step() == Ok(false));
    assert!(refused, "refused at the cap behind a failed image");
    (run, script)
}

/// Frames wait for an image no longer once it is installed: their refusal is
/// told no more, even while the names of the checkpoint are not durable. The
/// run of failures lasts until they are.
#[test]
fn the_refusal_report_stops_with_the_image_it_is_about() {
    let (mut run, script) = refused_behind_a_failed_image("refusal-installed");
    let t0 = std::time::Instant::now();
    let store = &mut run.world.store;
    let told = std::iter::from_fn(|| store.take_report(t0)).last();
    assert!(matches!(told, Some(Report::Refusing { since_ms: 0, .. })));
    script.lock().unwrap().fail_while_broken =
        vec![StorePoint::PromotedDirSync, StorePoint::DirectorySync];
    assert!(store.compact().is_err(), "no name is durable");
    assert!(!run.next().exists(), "the image is installed");
    assert_eq!(run.step_once(), Ok(false));
    let store = &mut run.world.store;
    assert_eq!(store.report_due(), None, "the writer still woken for it");
    assert_eq!(store.take_report(t0 + Duration::from_secs(31)), None);
    script.lock().unwrap().broken = false;
    assert_eq!(run.step_once(), Ok(true));
    assert_eq!(reports(&mut run.world.store), [Report::Recovered]);
}

/// The repeated report of a refusal at the cap during a run of failed
/// images stops when the store stalls: the stall has its own report, and
/// the refusal is no longer the recoverable one reported.
#[test]
fn the_refusal_report_stops_when_the_store_stalls() {
    let (mut run, script) = refused_behind_a_failed_image("refusal-stall");
    let t0 = std::time::Instant::now();
    let store = &mut run.world.store;
    let refusing = |since_ms| Report::Refusing {
        cause: "Io",
        since_ms,
    };
    let told: Vec<Report> = std::iter::from_fn(|| store.take_report(t0)).collect();
    assert!(told.contains(&Report::Failed("Io")), "{told:?}");
    assert_eq!(told.last(), Some(&refusing(0)));
    let again = t0 + Duration::from_secs(30);
    assert_eq!(store.report_due(), Some(again));
    assert_eq!(store.take_report(again - Duration::from_millis(1)), None);
    assert_eq!(store.take_report(again), Some(refusing(30_000)));
    assert_eq!(store.take_report(again), None);
    // The next attempt installs a replaced image: the store stalls.
    {
        let mut s = script.lock().unwrap();
        s.broken = false;
        s.swap_images_at = vec![(StorePoint::CheckpointRenaming, run.path.clone())];
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !run.world.store.is_stalled() {
        assert!(std::time::Instant::now() < deadline, "the store stalls");
        std::thread::sleep(std::time::Duration::from_millis(50));
        await_image(&run.world.store);
        let _ = run.step_once();
    }
    let store = &mut run.world.store;
    assert_eq!(store.report_due(), None, "the writer still woken for it");
    let later = again + Duration::from_secs(31);
    assert_eq!(store.take_report(later), Some(Report::Stalled));
    assert_eq!(store.take_report(later), None, "nothing beside the stall");
}

/// One flipped bit of the flags of a header this binary wrote is damage,
/// reported `Corrupt`: the header's check matches it with one of the two
/// legal flags values. A header written whole with other flags, its check
/// computed over them, is a format this binary does not know
/// (`UnsupportedLogFormat`). Neither file is changed.
#[test]
fn a_flipped_bit_of_the_flags_is_damage_and_unknown_flags_are_a_format() {
    for case in [
        "a flipped bit",
        "unknown flags",
        "a flipped bit beside .mlog.next",
    ] {
        let _dir;
        let path;
        let wal;
        if case.ends_with(".mlog.next") {
            let rotation = crash_at(StorePoint::Promoting, |_| Vec::new());
            path = rotation.path.clone();
            wal = rotation.wal();
            _dir = rotation.dir;
        } else {
            let dir = temp_dir("flags");
            path = dir.join("store.sqlite");
            wal = suffixed(&path, ".mlog");
            drop(open_log(&path, StoreIncarnation::new(9), limits(), None, false).unwrap());
            _dir = dir;
        }
        if case == "unknown flags" {
            rewrite_header(&wal, |h| h[6..8].copy_from_slice(&0x0009u16.to_be_bytes()));
        } else {
            flip_bit(&wal, 7, 1);
        }
        let before = std::fs::read(&wal).unwrap();
        let error =
            open_log(&path, StoreIncarnation::new(9), limits(), None, true).expect_err(case);
        if case == "unknown flags" {
            assert!(
                matches!(error, OpenError::UnsupportedLogFormat(4)),
                "{case}: {error:?}"
            );
        } else {
            assert!(matches!(error, OpenError::Corrupt), "{case}: {error:?}");
        }
        assert_eq!(std::fs::read(&wal).unwrap(), before, "{case}");
    }
}

/// The name of a single log found at open may not be durable: a fresh log
/// renamed over a stale one whose directory sync failed, then a restart.
/// No frame is acknowledged in it before the directory is synced under
/// the lease, or a power loss restoring the stale name would lose it. The
/// open syncs the directory itself: while that sync fails it opens
/// nothing, so no frame can be taken; once it succeeds, frames are.
#[test]
fn a_reopened_log_takes_no_frame_before_its_directory_is_synced() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("reopen-sync", &script);
    for _ in 0..3 {
        assert_eq!(run.step(), Ok(true));
    }
    let held = run.world.store.snapshot().unwrap();
    let Run {
        dir: _dir,
        path,
        world,
        ..
    } = run;
    drop(world);
    let broken = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::DirectorySync],
        broken: true,
        ..Script::default()
    }));
    let more = AdminCommand::CreateSession {
        client_id: b"after-reopen".to_vec(),
    };
    match open_scripted(&path, &broken) {
        Ok(mut store) => {
            assert!(
                store.admin(more.clone()).is_err(),
                "no frame before the directory is synced"
            );
            assert_eq!(store.snapshot().unwrap(), held);
        }
        Err(error) => assert!(error.is_some(), "no open while the directory sync fails"),
    }
    broken.lock().unwrap().broken = false;
    let mut store = open_scripted(&path, &broken).expect("reopens");
    assert_eq!(store.snapshot().unwrap(), held);
    store
        .admin(more)
        .expect("written once the directory is synced");
    drop(store);
}

/// Right after a checkpoint, a frame whose sync and cut both fail leaves
/// its bytes past the end of the log while the revision stays at the
/// base. A checkpoint reported clean must leave no such frame: the log
/// reopened and the checkpoint opened alone must give the same state.
#[test]
fn a_clean_checkpoint_leaves_no_uncommitted_frame_after_a_failed_cut() {
    let script = Arc::new(Mutex::new(Script::default()));
    let mut run = Run::new("cut-after-checkpoint", &script);
    for _ in 0..3 {
        assert_eq!(run.step(), Ok(true));
    }
    run.world.store.compact().expect("checkpoint");
    script.lock().unwrap().fail = vec![StorePoint::FrameSynced, StorePoint::FrameCut];
    assert_eq!(run.step(), Ok(false), "the sync and the cut fail");
    assert!(
        logical_len(&run.wal()) > run.world.store.wal_len(),
        "the frame lies past the end of the log"
    );
    let reported = run.world.store.compact();
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir: _dir,
        path,
        world,
        ..
    } = run;
    drop(world);
    assert!(reported.is_ok(), "the cut can be made now: {reported:?}");
    let log = open_log(&path, StoreIncarnation::new(9), limits(), None, true).expect("log reopen");
    let by_log = log.snapshot().unwrap();
    drop(log);
    let by_checkpoint = inspect(&path).expect("checkpoint alone");
    assert_eq!(by_log, expected, "the log adds nothing to the checkpoint");
    assert_eq!(by_checkpoint, expected, "the checkpoint holds the state");
}

/// The last promotion of an explicit checkpoint, verified: `.mlog`
/// replaced from outside at that moment leaves a repair due, and a
/// checkpoint whose repair failed is not reported done. Once the repair
/// can be made, the store writes again and loses nothing.
#[test]
fn a_checkpoint_whose_last_promotion_left_a_failing_repair_is_not_reported_done() {
    let script = Arc::new(Mutex::new(Script {
        fail_while_broken: vec![StorePoint::ImageWritten],
        ..Script::default()
    }));
    let mut run = Run::new("compact-repair", &script);
    run.step_until(|r| r.next().exists());
    {
        let mut s = script.lock().unwrap();
        s.break_at = Some(StorePoint::PromotedRenamed);
        s.replace_at = vec![(StorePoint::PromotedRenamed, run.wal())];
    }
    let reported = run.world.store.compact();
    assert!(
        script.lock().unwrap().broken,
        "the promotion of the checkpoint was reached"
    );
    assert!(
        reported.is_err(),
        "a repair that failed is not a checkpoint done"
    );
    {
        let mut s = script.lock().unwrap();
        s.replace_at.clear();
        s.break_at = None;
        s.broken = false;
    }
    run.world.store.compact().expect("the repair completes");
    assert_eq!(run.step(), Ok(true));
    let expected = run.world.store.snapshot().unwrap();
    let Run {
        dir, path, world, ..
    } = run;
    drop(world);
    Crashed {
        dir,
        path,
        expected,
    }
    .recovers("after a repair left by the last promotion of a checkpoint");
}

/// One bit changed in the flags byte of the sealed `.mlog`, beside a
/// `.mlog.next` holding acknowledged frames: the pair is refused, or every
/// acknowledged frame is recovered.
#[test]
fn a_single_bit_change_of_the_seal_never_hides_the_frames_after_it() {
    let crashed = crash_at(StorePoint::Promoting, |_| Vec::new());
    assert!(
        logical_len(&crashed.next()) > HEADER,
        "frames in the suffix"
    );
    for bit in 0..8 {
        let copy = crashed.copy("seal-bit");
        flip_bit(&copy.wal(), 7, bit);
        match copy.open() {
            Ok(store) => assert_eq!(store.snapshot().unwrap(), copy.expected, "bit {bit}"),
            Err(error) => assert!(
                matches!(
                    error,
                    OpenError::Corrupt | OpenError::UnsupportedLogFormat(4)
                ),
                "bit {bit}: {error:?}"
            ),
        }
    }
}

fn flip_bit(path: &Path, at: u64, bit: u8) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut byte = [0u8; 1];
    file.seek(SeekFrom::Start(at)).unwrap();
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 1 << bit;
    file.seek(SeekFrom::Start(at)).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

/// A creator that found no checkpoint and is delayed before it looks at
/// the other names: meanwhile another process creates the store, starts a
/// rotation and closes it with `.mlog.next` present. The delayed creator
/// must recover that store under the lease, not report it corrupt from
/// what it saw before the lease.
#[test]
fn a_delayed_creator_recovers_a_rotation_left_meanwhile() {
    let dir = temp_dir("delayed-rotation");
    let path = dir.join("store.sqlite");
    let created: Arc<Mutex<Option<DurableState>>> = Arc::new(Mutex::new(None));
    let first = Arc::clone(&created);
    let other = path.clone();
    let next = suffixed(&path, ".mlog.next");
    let hook: StoreHook = Box::new(move |point| {
        if point == StorePoint::Creating && first.lock().unwrap().is_none() {
            let mut store = open_log(&other, StoreIncarnation::new(9), limits(), None, false)
                .expect("the other process creates the store");
            store.set_checkpoint_bytes(store.wal_len() + THRESHOLD);
            for n in 0..512 {
                store
                    .admin(AdminCommand::CreateSession {
                        client_id: format!("first-{n}").into_bytes(),
                    })
                    .expect("acknowledged");
                if next.exists() {
                    break;
                }
            }
            *first.lock().unwrap() = Some(store.snapshot().unwrap());
            drop(store);
            assert!(next.exists(), "a rotation left in progress");
        }
        Ok(())
    });
    let store = open_log_hooked(
        &path,
        StoreIncarnation::new(10),
        limits(),
        None,
        false,
        hook,
    )
    .expect("the delayed creator opens");
    let acknowledged = created.lock().unwrap().clone().expect("created meanwhile");
    assert_eq!(store.snapshot().unwrap(), acknowledged);
    drop(store);
}

/// A run whose limits do not hold what a crash left is refused before
/// anything is cut, completed or removed: every file stays as it was, and
/// the store opens under the limits it had.
#[test]
fn a_store_over_the_limits_of_the_run_is_refused_and_untouched() {
    for point in EARLY.into_iter().chain(LATE) {
        let crashed = crash_at(point, |_| Vec::new());
        let sessions = crashed.expected.sessions.len();
        let low = Limits {
            max_sessions: sessions - 1,
            ..limits()
        };
        let before = every_file(&crashed.dir);
        let error = open_log(&crashed.path, StoreIncarnation::new(9), low, None, true)
            .expect_err("the store holds more");
        assert!(
            matches!(error, OpenError::OverLimit(over)
                if over.limit == "max_sessions" && over.held == sessions as u64),
            "{point:?}: {error:?}"
        );
        assert_eq!(every_file(&crashed.dir), before, "{point:?}");
        let error = take_in(&crashed.path, low).expect_err("the store holds more");
        assert!(matches!(error, OpenError::OverLimit(_)), "{error:?}");
        assert_eq!(every_file(&crashed.dir), before, "{point:?}");
        crashed.recovers(&format!("{point:?}"));
    }
}
