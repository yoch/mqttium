//! Faults of the `log` store around its checkpoint and its open: a rename
//! whose directory sync failed, a name a power loss could still undo, a
//! checkpoint image gone before its rename, a replayed frame never synced,
//! a creator delayed before the lease. A failed step is an error a hook
//! returns at a store point in place of the call or its result. The
//! checkpoint rotates the log (`.mlog` sealed, `.mlog.next` appended to,
//! the image installed, then `.mlog.next` promoted): each guarantee is
//! provoked at the point of the rotation that stands where the inline
//! checkpoint had its own.

#![cfg(feature = "log-write-points")]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqttiumd_contract::capacity::ExchangeSlots;
use mqttiumd_contract::command::Command;
use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
use mqttiumd_lab::store::conformance::{World, fixture_limits};
use mqttiumd_lab::store::limits_conformance::{
    a_refused_message, a_refused_message_counted_otherwise, a_refused_message_shared_otherwise,
    a_refused_session, a_refused_subscription,
};
use mqttiumd_store_api::{
    AdminCommand, AdminDone, Applied, Budget, Decision, DurableState, DurableStore, Limits,
    ReceiptLimit, RunLimits, Shares, UnknownCause,
};
use mqttiumd_store_sqlite::{acquire_writer_lock, save_state_atomic};
use mqttiumd_store_volatile::log::{ChangesGate, LogWritePoint, Report, StoreHook, StorePoint};
use mqttiumd_store_volatile::{Contents, LogStore, OpenError};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The length of a log header: the frames follow it.
const WAL_HEADER_LEN: usize = 44;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-log-faults-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("isolated directory");
    dir
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

fn limits() -> Limits {
    Limits {
        budget: Budget::of(1024 * 1024),
        references: Shares::of(256),
        exchange_slots: ExchangeSlots::new(128),
        receipt_slots: ReceiptLimit::of(256),
        ..fixture_limits()
    }
}

fn session(name: &str) -> AdminCommand {
    AdminCommand::CreateSession {
        client_id: name.as_bytes().to_vec(),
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
            let mut store =
                LogStore::open_or_create(&other, StoreIncarnation::new(9), limits(), None, false)
                    .expect("the other process creates the store");
            for n in 0..3 {
                store
                    .admin(session(&format!("first-{n}")))
                    .expect("acknowledged");
            }
            *first.lock().unwrap() = Some(store.snapshot().unwrap());
        }
        Ok(())
    });
    let store = LogStore::open_or_create_with_store_hook(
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
    let again = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
        .expect("reopen");
    assert_eq!(again.snapshot().unwrap(), acknowledged);
    drop(again);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The checkpoints replace the file by an image of the whole state, as where
/// it cannot take the changes since the last one.
fn whole_image(point: StorePoint) -> std::io::Result<()> {
    match point {
        StorePoint::ChangesDue => Err(std::io::Error::other("an image")),
        _ => Ok(()),
    }
}

/// A hook that fails `point` while `broken` holds.
fn failing(point: StorePoint, broken: &Arc<Mutex<bool>>) -> StoreHook {
    failing_any(&[point], broken)
}

/// A hook that fails every one of `points` while `broken` holds.
fn failing_any(points: &[StorePoint], broken: &Arc<Mutex<bool>>) -> StoreHook {
    let broken = Arc::clone(broken);
    let points = points.to_vec();
    Box::new(move |at| {
        if points.contains(&at) && *broken.lock().unwrap() {
            return Err(std::io::Error::other("injected"));
        }
        whole_image(at)
    })
}

/// The two ways that save a state: the rotation, which seals its log and goes
/// on in a second one, and the explicit checkpoint, which keeps its log as it
/// is until the state is saved.
const WAYS: [(&str, Save); 2] = [
    ("rotation", LogStore::rotate),
    ("checkpoint", LogStore::compact),
];
type Save = fn(&mut LogStore) -> Result<(), OpenError>;

/// A checkpoint whose save failed after its rename took effect (its
/// directory sync failed, and so does the sync owed before the
/// promotion): `<path>` already holds the state at its revision. A write
/// acknowledged after it must not go to a log based before that revision,
/// which the next open replaces as stale: the store restarted (no power
/// loss) gives back every acknowledged write.
#[test]
fn a_write_after_a_checkpoint_whose_directory_sync_failed_survives_a_restart() {
    for (way, save) in WAYS {
        let dir = temp_dir("checkpoint-sync");
        let path = dir.join("store.sqlite");
        let mut store =
            LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
                .expect("created");
        for n in 0..3 {
            store
                .admin(session(&format!("before-{n}")))
                .expect("acknowledged");
        }
        let broken = Arc::new(Mutex::new(true));
        store.set_store_hook(Some(failing_any(&CHECKPOINT_DIR_SYNCS, &broken)));
        assert!(
            save(&mut store).is_err(),
            "the checkpoint is reported failed"
        );
        *broken.lock().unwrap() = false;
        // An explicit checkpoint is tried again after a time.
        let asked = Instant::now();
        while store.admin(session("after")).is_err() {
            assert!(asked.elapsed().as_secs() < 20, "{way}: refused");
            std::thread::sleep(Duration::from_millis(20));
        }
        let expected = store.snapshot().unwrap();
        drop(store);
        let again = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
            .expect("reopen");
        assert_eq!(
            again.snapshot().unwrap(),
            expected,
            "every acknowledged write"
        );
        drop(again);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A checkpoint that finds no room, in the file or for another, leaves the logs
/// it had, one or two: the next start reads them without a checkpoint, and
/// serves while the room is still short.
#[test]
fn a_store_stopped_without_room_for_its_checkpoint_starts_without_one() {
    const TAKE_ROOM: [StorePoint; 2] = [StorePoint::ChangesOpened, StorePoint::ImageWritten];
    for ((way, save), contents) in WAYS
        .into_iter()
        .flat_map(|way| [Contents::InMemory, Contents::OnFile].map(|contents| (way, contents)))
    {
        let what = format!("{way}, {contents:?}");
        let dir = temp_dir("stop-without-room");
        let path = dir.join("store.sqlite");
        let full = Arc::new(Mutex::new(false));
        let open = || {
            let mut store = LogStore::open_with_contents_and_store_hook(
                &path,
                StoreIncarnation::new(9),
                limits(),
                contents,
                failing_any(&TAKE_ROOM, &full),
            )
            .unwrap_or_else(|e| panic!("{what}: refused: {e:?}"));
            let worker = Mutex::new(failing_any(&TAKE_ROOM, &full));
            store.set_changes_gate(Some(Arc::new(move |point| worker.lock().unwrap()(point))));
            store
        };
        let mut store = open();
        store.admin(session("saved")).expect("acknowledged");
        store.compact().expect("the room is there");
        store.admin(session("in-the-log")).expect("acknowledged");
        *full.lock().unwrap() = true;
        for _ in 0..2 {
            assert!(save(&mut store).is_err(), "{what}: no room");
        }
        // An explicit checkpoint is made before the next frame.
        let after = store.admin(session("after-it"));
        assert_eq!(after.is_ok(), way == "rotation", "{what}");
        let expected = store.snapshot().unwrap();
        drop(store);

        for start in ["while-short", "still-short"] {
            let mut store = open();
            store.admin(session(start)).expect("acknowledged");
            assert!(store.compact().is_err(), "{what}: no room");
            let sessions = expected.sessions.len();
            assert!(store.snapshot().unwrap().sessions.len() > sessions);
        }
        let mut store = open();
        let expected = store.snapshot().unwrap();
        *full.lock().unwrap() = false;
        store.compact().expect("the room is back");
        store.admin(session("after")).expect("acknowledged");
        assert_ne!(store.snapshot().unwrap(), expected, "{what}");
        let expected = store.snapshot().unwrap();
        drop(store);
        assert_eq!(open().snapshot().unwrap(), expected, "{what}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The zeros written ahead of the frames are for their speed. Where only they
/// find no room, the frames are written without them.
#[test]
fn a_frame_is_refused_for_want_of_its_own_room_only() {
    let dir = temp_dir("no-room-ahead");
    let path = dir.join("store.sqlite");
    let short = Arc::new(Mutex::new(true));
    let refused = Arc::clone(&short);
    let hook: StoreHook = Box::new(move |point| match point {
        StorePoint::ZerosAhead if *refused.lock().unwrap() => {
            Err(std::io::ErrorKind::StorageFull.into())
        }
        _ => Ok(()),
    });
    let mut store = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        false,
        hook,
    )
    .expect("created");
    let len = || std::fs::metadata(suffixed(&path, ".mlog")).unwrap().len();
    for n in 0..3 {
        store.admin(session(&format!("short-{n}"))).expect("room");
        assert!(len() < store.wal_len() + 8, "nothing else is taken");
    }
    *short.lock().unwrap() = false;
    store.admin(session("room-again")).expect("acknowledged");
    assert!(len() > store.wal_len() + 1024, "zeros are ahead again");
    let expected = store.snapshot().unwrap();
    drop(store);
    let again = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true);
    assert_eq!(again.expect("reopen").snapshot().unwrap(), expected);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A group whose sync and cut both fail leaves its bytes past the end of the
/// log, and a shorter one goes at the same place: the commands about sessions,
/// presented again alone. What a kill leaves then holds the shorter group and
/// nothing of the longer, whether or not its bytes could be cut meanwhile.
#[test]
fn a_shorter_group_replaces_the_whole_of_one_that_could_not_be_cut() {
    let dir = temp_dir("shorter-group");
    let path = dir.join("store.sqlite");
    let broken = Arc::new(Mutex::new(false));
    let faults = [StorePoint::FrameSynced, StorePoint::FrameCut];
    let mut world = World::with_limits(
        &|incarnation, limits| {
            let hook = failing_any(&faults, &broken);
            LogStore::open_or_create_with_store_hook(&path, incarnation, limits, None, false, hook)
                .expect("created")
        },
        fixture_limits(),
    );
    let killed = |store: &LogStore| {
        let copy = temp_dir("shorter-group-killed");
        let at = copy.join("store.sqlite");
        std::fs::copy(&path, &at).expect("the checkpoint");
        std::fs::copy(suffixed(&path, ".mlog"), suffixed(&at, ".mlog")).expect("the log");
        let found =
            LogStore::open_or_create(&at, StoreIncarnation::new(9), fixture_limits(), None, true)
                .expect("what a kill leaves opens");
        assert_eq!(found.snapshot().unwrap(), store.snapshot().unwrap());
        drop(found);
        let _ = std::fs::remove_dir_all(&copy);
    };
    let short = world.admission(1, 7, b"short", &[world.b]);
    let long = world.admission(2, 8, &[0x5a; 1000], &[world.b, world.c]);
    let end = world.store.wal_len();
    *broken.lock().unwrap() = true;
    let both = world.store.apply_group(&[&short, &long]).expect("a group");
    assert_eq!(both, [Applied::unknown(UnknownCause::Commit); 2]);
    *broken.lock().unwrap() = false;
    assert_eq!(world.store.wal_len(), end);
    let log = std::fs::read(suffixed(&path, ".mlog")).unwrap();
    let left = log[end as usize..].iter().any(|byte| *byte != 0);
    assert!(left, "the group lies past the end of the log");

    let alone = world.store.apply_group(&[&short]).expect("a group");
    assert!(alone[0].committed_now(), "{alone:?}");
    killed(&world.store);
    let other = world.store.apply_group(&[&long]).expect("a group");
    assert!(other[0].committed_now(), "{other:?}");
    killed(&world.store);
    drop(world);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A file that is not of the store at `.mlog.next`, beside the log: no open
/// takes the two together. A stop says so, and replaces neither.
#[test]
fn a_stop_beside_a_file_left_at_the_new_segment_name_is_not_reported_done() {
    let dir = temp_dir("stop-beside-a-file");
    let path = dir.join("store.sqlite");
    let (wal, next) = (suffixed(&path, ".mlog"), suffixed(&path, ".mlog.next"));
    let mut store =
        LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
            .expect("created");
    store.admin(session("in-the-log")).expect("acknowledged");
    std::fs::write(&next, b"not of the store").unwrap();
    let log = std::fs::read(&wal).unwrap();
    assert!(store.compact().is_err(), "a stop that no open can follow");
    assert_eq!(std::fs::read(&wal).unwrap(), log, "the log is as it was");
    assert_eq!(std::fs::read(&next).unwrap(), b"not of the store");
    let expected = store.snapshot().unwrap();
    drop(store);

    std::fs::remove_file(&next).unwrap();
    let store = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
        .expect("reopen");
    assert_eq!(store.snapshot().unwrap(), expected);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The directory syncs that make the checkpoint's name durable: the one
/// after its rename, and the one owed before `.mlog.next` is promoted.
const CHECKPOINT_DIR_SYNCS: [StorePoint; 2] =
    [StorePoint::CheckpointDirSync, StorePoint::DirectorySync];

/// The same failed checkpoint, then a restart at once: the open finds
/// `<path>` at the new revision and the log based before it (sealed, beside
/// `.mlog.next`, or alone), and the checkpoint's name may not be
/// durable. That log is the only durable copy of every write acknowledged
/// since the previous checkpoint: it must not be replaced before the
/// directory is synced, or a power
/// loss could keep the replacement and restore the previous checkpoint.
#[test]
fn a_reopen_keeps_the_old_log_until_the_checkpoint_directory_is_synced() {
    for (way, save) in WAYS {
        let dir = temp_dir("reopen-checkpoint-sync");
        let path = dir.join("store.sqlite");
        let mut log_path = path.clone().into_os_string();
        log_path.push(".mlog");
        let mut store =
            LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
                .expect("created");
        for n in 0..3 {
            store
                .admin(session(&format!("before-{n}")))
                .expect("acknowledged");
        }
        let broken = Arc::new(Mutex::new(true));
        store.set_store_hook(Some(failing_any(&CHECKPOINT_DIR_SYNCS, &broken)));
        assert!(
            save(&mut store).is_err(),
            "the checkpoint is reported failed"
        );
        let expected = store.snapshot().unwrap();
        drop(store);
        let old_log = std::fs::read(&log_path).expect("the log");
        let reopened = LogStore::open_or_create_with_store_hook(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            true,
            failing(StorePoint::DirectorySync, &broken),
        );
        assert_eq!(
            std::fs::read(&log_path).expect("the log"),
            old_log,
            "{way}: the old log is kept byte for byte while the directory sync fails"
        );
        assert!(reopened.is_err(), "the open fails with the directory sync");
        drop(reopened);
        let again = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
            .expect("reopen");
        assert_eq!(
            again.snapshot().unwrap(),
            expected,
            "every acknowledged write"
        );
        drop(again);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A hook that removes the prepared checkpoint image of the store in `dir`
/// before its rename: the image is written in the store's temporary
/// directory, `store.sqlite.mqttiumd-tmp`.
fn image_vanishes(dir: PathBuf) -> StoreHook {
    let temp = dir.join("store.sqlite.mqttiumd-tmp");
    Box::new(move |point| {
        if point == StorePoint::CheckpointRenaming {
            for entry in std::fs::read_dir(&temp)? {
                let entry = entry?;
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with("snapshot.") && name.ends_with(".tmp") {
                    std::fs::remove_file(entry.path())?;
                }
            }
        }
        whole_image(point)
    })
}

/// The prepared checkpoint image disappears before its rename: the rename
/// fails and the temporary name is gone, which does not establish that the
/// image was installed (here it was not). The save must fail and keep
/// the frames of the old log (its header's flags aside, a rotation seals it),
/// the stalled store must refuse another write and leave its log or both
/// segments as they were, and every earlier acknowledgement is recovered.
#[test]
fn a_checkpoint_image_gone_before_its_rename_fails_the_compact_and_keeps_the_log() {
    for (way, save) in WAYS {
        let dir = temp_dir("image-gone");
        let path = dir.join("store.sqlite");
        let mut store =
            LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
                .expect("created");
        for n in 0..3 {
            store
                .admin(session(&format!("before-{n}")))
                .expect("acknowledged");
        }
        let expected = store.snapshot().unwrap();
        let mut log_path = path.clone().into_os_string();
        log_path.push(".mlog");
        let old_log = std::fs::read(&log_path).expect("the log");
        store.set_store_hook(Some(image_vanishes(dir.clone())));
        assert!(
            save(&mut store).is_err(),
            "{way}: a rename whose effect cannot be told fails the save"
        );
        let sealed_log = std::fs::read(&log_path).expect("the log");
        assert_eq!(
            sealed_log.get(WAL_HEADER_LEN..),
            old_log.get(WAL_HEADER_LEN..),
            "the frames of the old log are kept"
        );
        let mut next_path = log_path.clone();
        next_path.push(".next");
        let next = std::fs::read(&next_path).ok();
        assert_eq!(next.is_some(), way == "rotation");
        assert!(
            store.admin(session("after-stall")).is_err(),
            "the stalled store refuses another write"
        );
        assert_eq!(
            std::fs::read(&log_path).expect("the log"),
            sealed_log,
            "the refused write leaves the old log as it was"
        );
        assert_eq!(
            std::fs::read(&next_path).ok(),
            next,
            "and the second segment"
        );
        assert_eq!(store.snapshot().unwrap(), expected, "nothing applied");
        drop(store);
        let again = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
            .expect("reopen");
        assert_eq!(
            again.snapshot().unwrap(),
            expected,
            "every acknowledged write"
        );
        drop(again);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A writer stopped with a complete frame written and not synced
/// (`BeforeSync`): the frame is in the page cache only. A reopen replays it
/// from a clean tail. It must not open if the log's sync fails, and the
/// sync comes before the recovered outcome is visible, or a power loss
/// after the open could erase an outcome the store has confirmed. The
/// failure is injected through the operation that performs the sync (the
/// point and the sync are one call): an open without that sync fails this
/// witness.
#[test]
fn a_reopen_syncs_a_replayed_frame_before_exposing_it() {
    let dir = temp_dir("replayed-frame");
    let path = dir.join("store.sqlite");
    let mut store =
        LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
            .expect("created");
    store.admin(session("synced")).expect("acknowledged");
    let held = store.snapshot().unwrap();
    store.set_write_hook(Some(Box::new(|point| {
        if matches!(point, LogWritePoint::BeforeSync) {
            panic!("the writer stops before the frame's sync");
        }
    })));
    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _ = store.admin(session("unsynced"));
    }));
    assert!(stopped.is_err(), "the writer stopped at BeforeSync");

    let broken = Arc::new(Mutex::new(true));
    let refused = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
        failing(StorePoint::LogSync, &broken),
    );
    assert!(
        refused.is_err(),
        "no open exposes a replayed frame whose sync failed"
    );
    drop(refused);

    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&events);
    let store = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
        Box::new(move |point| {
            if point == StorePoint::LogSync {
                seen.lock().unwrap().push("log sync");
            }
            Ok(())
        }),
    )
    .expect("reopen");
    events.lock().unwrap().push("recovered state visible");
    assert_ne!(store.snapshot().unwrap(), held, "the frame is replayed");
    assert_eq!(
        *events.lock().unwrap(),
        ["log sync", "recovered state visible"]
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same for a frame of `.mlog.next`: a writer stopped during a
/// rotation (its image not installed) with a complete frame written to the
/// second segment and not synced. Recovery replays it: it must not open if
/// the sync of that segment fails, and the sync comes before the recovered
/// outcome is visible and before any name changes.
#[test]
fn a_recovery_syncs_a_replayed_frame_of_the_second_segment_before_exposing_it() {
    let dir = temp_dir("replayed-next-frame");
    let path = dir.join("store.sqlite");
    let mut next_path = path.clone().into_os_string();
    next_path.push(".mlog.next");
    let next_path = PathBuf::from(next_path);
    let mut store =
        LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
            .expect("created");
    store.admin(session("before")).expect("acknowledged");
    let broken = Arc::new(Mutex::new(true));
    store.set_store_hook(Some(failing(StorePoint::ImageWritten, &broken)));
    assert!(store.rotate().is_err(), "the image is not installed");
    assert!(next_path.exists(), "a rotation in progress");
    store.admin(session("synced")).expect("acknowledged");
    let held = store.snapshot().unwrap();
    store.set_write_hook(Some(Box::new(|point| {
        if matches!(point, LogWritePoint::BeforeSync) {
            panic!("the writer stops before the frame's sync");
        }
    })));
    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _ = store.admin(session("unsynced"));
    }));
    assert!(stopped.is_err(), "the writer stopped at BeforeSync");
    assert!(next_path.exists(), "still in rotation");

    let refused = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
        failing(StorePoint::LogSync, &broken),
    );
    assert!(
        refused.is_err(),
        "no open exposes a replayed frame whose sync failed"
    );
    drop(refused);
    assert!(next_path.exists(), "no name changed");

    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&events);
    let store = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
        Box::new(move |point| {
            match point {
                StorePoint::LogSync => seen.lock().unwrap().push("log sync"),
                StorePoint::DirectorySync => seen.lock().unwrap().push("directory sync"),
                _ => {}
            }
            Ok(())
        }),
    )
    .expect("reopen");
    events.lock().unwrap().push("recovered state visible");
    assert_ne!(store.snapshot().unwrap(), held, "the frame is replayed");
    assert_eq!(
        *events.lock().unwrap(),
        ["log sync", "directory sync", "recovered state visible"]
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The name of a log an open keeps may not be durable: a writer before the
/// directory sync at open could have reopened a fresh log whose directory
/// sync failed, then written and confirmed a frame there. An open that
/// replays that frame syncs the log, then the directory, before it exposes
/// the recovered outcome: a power loss afterwards could otherwise restore
/// the stale log the fresh one replaced, and lose the confirmed outcome.
#[test]
fn a_reopen_syncs_the_directory_of_a_kept_log_before_exposing_its_frames() {
    let dir = temp_dir("kept-log-name");
    let path = dir.join("store.sqlite");
    let mut store =
        LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
            .expect("created");
    let held = store.snapshot().unwrap();
    store.admin(session("confirmed")).expect("acknowledged");
    drop(store);

    let broken = Arc::new(Mutex::new(true));
    let refused = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
        failing(StorePoint::DirectorySync, &broken),
    );
    assert!(
        refused.is_err(),
        "no open exposes a replayed frame while the log's directory sync fails"
    );
    drop(refused);

    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&events);
    let store = LogStore::open_or_create_with_store_hook(
        &path,
        StoreIncarnation::new(9),
        limits(),
        None,
        true,
        Box::new(move |point| {
            match point {
                StorePoint::LogSync => seen.lock().unwrap().push("log sync"),
                StorePoint::DirectorySync => seen.lock().unwrap().push("directory sync"),
                _ => {}
            }
            Ok(())
        }),
    )
    .expect("reopen");
    events.lock().unwrap().push("recovered state visible");
    assert_ne!(store.snapshot().unwrap(), held, "the frame is replayed");
    assert_eq!(
        *events.lock().unwrap(),
        ["log sync", "directory sync", "recovered state visible"]
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A log an open keeps with no frame, at the checkpoint's revision: its
/// base matching the checkpoint does not make the checkpoint's name
/// durable. A writer can stop after renaming a checkpoint and before
/// syncing its directory, and an opener after replacing the stale log by an
/// empty one based there and before its own directory sync: a power loss
/// could then keep the older checkpoint beside the newer log, which the
/// next open refuses. The open itself syncs the directory and fails if
/// that sync fails. A torn first frame, cut by the open, leaves a log with
/// no frame and the same uncertainty about the names.
#[test]
fn a_reopen_of_a_log_with_no_frame_syncs_its_directory_or_fails() {
    for torn in [false, true] {
        let dir = temp_dir("header-only");
        let path = dir.join("store.sqlite");
        let mut log_path = path.clone().into_os_string();
        log_path.push(".mlog");
        let mut store =
            LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, false)
                .expect("created");
        for n in 0..2 {
            store
                .admin(session(&format!("before-{n}")))
                .expect("acknowledged");
        }
        store
            .compact()
            .expect("the log is emptied into a checkpoint");
        let expected = store.snapshot().unwrap();
        drop(store);
        let header = std::fs::read(&log_path).expect("the log");
        if torn {
            let mut log = header.clone();
            // A frame cut short: a length, then fewer bytes than it says.
            log.extend_from_slice(&64u32.to_be_bytes());
            log.extend_from_slice(&[0x5a; 12]);
            std::fs::write(&log_path, &log).expect("a torn first frame");
        }
        let broken = Arc::new(Mutex::new(true));
        let refused = LogStore::open_or_create_with_store_hook(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            true,
            failing(StorePoint::DirectorySync, &broken),
        );
        assert!(
            refused.is_err(),
            "no open returns while the directory sync fails (torn first frame: {torn})"
        );
        drop(refused);
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&events);
        let mut store = LogStore::open_or_create_with_store_hook(
            &path,
            StoreIncarnation::new(9),
            limits(),
            None,
            true,
            Box::new(move |point| {
                if point == StorePoint::DirectorySync {
                    seen.lock().unwrap().push("directory sync");
                }
                Ok(())
            }),
        )
        .expect("reopen");
        assert_eq!(
            *events.lock().unwrap(),
            ["directory sync"],
            "one directory sync, in the open (torn first frame: {torn})"
        );
        assert_eq!(
            std::fs::read(&log_path).expect("the log"),
            header,
            "the log is its header (torn first frame: {torn})"
        );
        assert_eq!(store.snapshot().unwrap(), expected);
        store
            .admin(session("after-reopen"))
            .expect("the first frame owes no other directory sync");
        assert_eq!(
            *events.lock().unwrap(),
            ["directory sync"],
            "no directory sync before the first frame (torn first frame: {torn})"
        );
        let expected = store.snapshot().unwrap();
        drop(store);
        let again = LogStore::open_or_create(&path, StoreIncarnation::new(9), limits(), None, true)
            .expect("reopen");
        assert_eq!(again.snapshot().unwrap(), expected);
        drop(again);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A checkpoint the store starts by itself at its threshold stalls it (its
/// image gone before the rename): the write that reached the threshold is
/// acknowledged and the checkpoint's error goes to no caller. The image is
/// written by the worker and installed by a later write: at the latest the
/// one that reaches the cap of `.mlog.next` waits for it, and is refused
/// with the stall as its cause. The stall is reported once, and every
/// later write is answered unknown with the stall as its cause, nothing
/// written.
#[test]
fn a_stall_in_a_threshold_checkpoint_is_reported_once_and_named_by_later_writes() {
    let dir = temp_dir("threshold-stall");
    let path = dir.join("store.sqlite");
    let mut log_path = path.clone().into_os_string();
    log_path.push(".mlog");
    let mut world = World::with_limits(
        &|incarnation, limits| {
            LogStore::open_or_create(&path, incarnation, limits, None, false).expect("log")
        },
        limits(),
    );
    world
        .store
        .set_store_hook(Some(image_vanishes(dir.clone())));
    world.store.set_checkpoint_bytes(0);
    let now = std::time::Instant::now();
    assert_eq!(world.store.take_report(now), None, "a healthy store");
    let first = world.admission(1, 1, b"first", &[world.b]);
    assert!(
        world.store.apply(&first).committed_now(),
        "the write that reached the threshold is acknowledged"
    );
    let mut seq = 10;
    while !world.store.is_stalled() {
        assert!(seq < 14, "the cap of the second segment installs the image");
        let more = world.admission(seq, u16::try_from(seq).unwrap(), b"more", &[world.b]);
        let answer = world.store.apply(&more);
        if answer == Applied::unknown(UnknownCause::Commit) && world.store.is_checkpoint_stalled() {
            // Refused at the cap while the worker writes the image, without
            // waiting for it: submitted again once it ended.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while world.store.image_in_progress() {
                assert!(std::time::Instant::now() < deadline, "the worker ends");
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            continue;
        }
        assert!(
            answer.committed_now() || answer == Applied::unknown(UnknownCause::Stalled),
            "{answer:?}"
        );
        seq += 1;
    }
    let told: Vec<Report> = std::iter::from_fn(|| world.store.take_report(now)).collect();
    let stalls = told.iter().filter(|report| **report == Report::Stalled);
    assert_eq!(stalls.count(), 1, "the stall is told once: {told:?}");
    let held = world.store.snapshot().unwrap();
    let stalled_log = std::fs::read(&log_path).expect("the log");
    let mut next_path = log_path.clone();
    next_path.push(".next");
    let stalled_next = std::fs::read(&next_path).expect("the second segment");
    let second = world.admission(2, 2, b"second", &[world.b]);
    assert_eq!(
        world.store.apply(&second),
        Applied::unknown(UnknownCause::Stalled)
    );
    let third = world.admission(3, 3, b"third", &[world.b]);
    let group = world
        .store
        .apply_group(&[&second, &third])
        .expect("a group");
    assert_eq!(group, [Applied::unknown(UnknownCause::Stalled); 2]);
    assert_eq!(std::fs::read(&log_path).expect("the log"), stalled_log);
    assert_eq!(
        std::fs::read(&next_path).expect("the second segment"),
        stalled_next
    );
    assert_eq!(world.store.snapshot().unwrap(), held);
    assert_eq!(world.store.take_report(now), None, "still told once");
    drop(world);
    let _ = std::fs::remove_dir_all(&dir);
}

/// An opening under other limits writes a checkpoint of its own, then a log
/// that starts there. Stopped at any of its steps, it leaves a store that
/// opens under either limits with all it acknowledged and what it refused: no
/// replay decides a command again under limits that are not its own.
#[test]
fn a_change_of_limits_stopped_at_any_step_replays_the_same_answers() {
    for history in [
        a_refused_subscription,
        a_refused_message,
        a_refused_message_counted_otherwise,
        a_refused_message_shared_otherwise,
        a_refused_session,
    ] {
        stopped_at_each_step(&|path| {
            history(&|incarnation, limits| {
                LogStore::open_or_create(path, incarnation, limits, None, false).expect("log")
            })
            .left()
        });
    }
}

/// The last checkpoint of a killed `durable` run is in the write-ahead log of
/// its file, whose name goes when a checkpoint takes the place of the file.
/// Opened in the log mode, it loses none of them, wherever the opening stops.
#[test]
fn a_killed_file_opened_as_a_log_keeps_its_last_commits() {
    for history in [
        a_refused_subscription,
        a_refused_message,
        a_refused_message_counted_otherwise,
        a_refused_message_shared_otherwise,
        a_refused_session,
    ] {
        stopped_at_each_step(&|path| {
            let live = suffixed(path, ".live");
            let mut refusal = history(&|incarnation, limits| {
                let contents = Contents::OnFile;
                LogStore::open_with_contents(&live, incarnation, limits, None, false, contents)
                    .expect("a file")
            });
            // As a kill leaves them: nothing closed the file. Its log, where
            // the same commits are until the checkpoint ends, is left out.
            let names = ["", "-wal"].map(|name| (suffixed(&live, name), suffixed(path, name)));
            let copied: ChangesGate = Arc::new(move |point| {
                if point == StorePoint::ChangesCommitted {
                    for (live, left) in &names {
                        std::fs::copy(live, left)?;
                    }
                }
                Ok(())
            });
            refusal.world.store.set_changes_gate(Some(copied));
            refusal.world.store.rotate().expect("a checkpoint");
            assert_ne!(std::fs::metadata(suffixed(path, "-wal")).unwrap().len(), 0);
            refusal.left()
        });
    }
}

/// A rotation a run left half done, with the refusal in the log it sealed or
/// in the one after it: both are replayed, and the rotation completed, under
/// the limits they were written under before any others take their place.
#[test]
fn a_rotation_left_half_done_is_completed_before_a_change_of_limits() {
    for sealed in [true, false] {
        stopped_at_each_step(&|path| {
            let mut refusal = a_refused_message(&|incarnation, limits| {
                // No image is installed.
                let hook: StoreHook = Box::new(|point| match point {
                    StorePoint::ImageWritten => Err(std::io::Error::other("injected")),
                    _ => whole_image(point),
                });
                let mut log = LogStore::open_or_create_with_store_hook(
                    path,
                    incarnation,
                    limits,
                    None,
                    false,
                    hook,
                )
                .expect("log");
                log.set_retry_pause(Duration::from_secs(3_600));
                if !sealed {
                    // What follows is in the second log.
                    let created = log.admin(session("before")).unwrap();
                    let AdminDone::SessionCreated { session, .. } = created else {
                        unreachable!("{created:?}");
                    };
                    log.admin(AdminCommand::DeleteSession { session }).unwrap();
                    log.rotate().expect_err("no image");
                }
                log
            });
            if sealed {
                refusal.world.store.rotate().expect_err("no image");
            }
            let left = refusal.left();
            let next = std::fs::metadata(suffixed(path, ".mlog.next")).expect("half done");
            assert_eq!(next.len() == WAL_HEADER_LEN as u64, sealed);
            left
        });
    }
}

/// A command that left nothing, not even a receipt, and whose frame is at the
/// end of the log: under other limits it would be accepted, and the
/// checkpoint they are written in is never the base of that log. The store
/// decides before it writes and leaves no such frame by itself; a crash or
/// another tool may.
#[test]
fn a_frame_that_left_nothing_is_not_replayed_under_other_limits() {
    stopped_at_each_step(&|path| {
        let live = suffixed(path, ".live");
        let mut world = World::new(&|incarnation, limits| {
            LogStore::open_or_create(&live, incarnation, limits, None, false).expect("log")
        });
        let kept = world.admission(1, 1, b"kept", &[world.b]);
        assert!(world.store.apply(&kept).committed_now());
        world.store.compact().expect("a checkpoint");
        let mut before = world.store.snapshot().unwrap();
        let roomier = before.limits;
        let last = world.admission(2, 2, b"last", &[world.b]);
        assert!(world.store.apply(&last).committed_now());
        // The run had no receipt left for it.
        before.limits.receipt_slots.slots = before.accounts.receipt_slots.get();
        std::fs::copy(suffixed(&live, ".mlog"), suffixed(path, ".mlog")).unwrap();
        let lease = acquire_writer_lock(path).expect("the lock");
        save_state_atomic(path, &before, None, &lease).expect("the image is written");
        (before, last, roomier)
    });
}

/// Stops the opening of the store `prepare` leaves at each of its steps, one
/// after the other, under the limits of that store, under higher ones and
/// under a calculated budget it is over.
fn stopped_at_each_step(prepare: &dyn Fn(&Path) -> (DurableState, Command, Limits)) {
    for other in 0..3 {
        // The next runs have the same limits, or those before.
        for again in [true, false] {
            // The opening has steps to stop at.
            assert!(
                (0..)
                    .take_while(|stop| stopped_at(prepare, other, *stop, again))
                    .count()
                    > if other == 0 { 1 } else { 4 }
            );
        }
    }
}

/// An opening stopped at its step `stop`, then others. Whether the first had
/// that step.
fn stopped_at(
    prepare: &dyn Fn(&Path) -> (DurableState, Command, Limits),
    other: usize,
    stop: u64,
    again: bool,
) -> bool {
    let dir = temp_dir("limits-stopped");
    let path = dir.join("store.sqlite");
    let (before, refused, roomier) = prepare(&path);
    let answer = before
        .operations
        .get(&refused.recipe.operation())
        .map(|receipt| receipt.decision);
    let lower = Limits {
        budget: Budget::of(1),
        ..before.limits
    };
    let lower = RunLimits {
        calculated: true,
        ..lower.into()
    };
    let next = [before.limits.into(), roomier.into(), lower][other];

    let steps = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&steps);
    let hook: StoreHook = Box::new(move |_| {
        if counted.fetch_add(1, Ordering::Relaxed) == stop {
            return Err(std::io::Error::other("injected"));
        }
        Ok(())
    });
    let incarnation = StoreIncarnation::new(9);
    drop(LogStore::open_or_create_with_store_hook(
        &path,
        incarnation,
        next,
        None,
        true,
        hook,
    ));
    let next = if again { next } else { before.limits.into() };
    let limits = next.limits;
    for run in 0..2 {
        let mut store =
            LogStore::open_or_create(&path, incarnation, next, None, true).expect("it opens");
        let after = store.snapshot().unwrap();
        assert_eq!(after.limits, limits, "stopped at {stop}, run {run}");
        let content = DurableState {
            limits: before.limits,
            revision: before.revision,
            ..after
        };
        assert_eq!(content, before, "stopped at {stop}, run {run}");
        if let Some(Decision::Rejected(reason)) = answer {
            let again = store.apply(&refused);
            assert!(!again.committed_now());
            assert_eq!(
                again.reply(),
                StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)),
                "stopped at {stop}, run {run}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    steps.load(Ordering::Relaxed) > stop
}
