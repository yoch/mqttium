//! The checkpoints of the `log` store that write into its file what changed
//! since the one before: a process killed at each of their steps and again at
//! each step of the recoveries that follow, a commit that a power cut undid,
//! failures reported before and after they took effect, a file replaced and a
//! reader that holds it.
//!
//! A killed process is a copy of its files as they are at that instant, which
//! another store opens.

#![cfg(feature = "log-write-points")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mqttiumd_contract::capacity::{ExchangeSlots, References};
use mqttiumd_contract::command::{
    AdmitPublication, AnnotatedPublication, ClaimedPublication, Command, FrozenRecipe, InlineClaim,
    Recipe,
};
use mqttiumd_contract::ids::{OutboundPacketId, SessionId, StoreIncarnation};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
use mqttiumd_lab::store::conformance::{World, fixture_limits};
use mqttiumd_store_api::{
    AdminCommand, AdminDone, Budget, DurableState, DurableStore, Limits, ReceiptLimit, Shares,
};
use mqttiumd_store_sqlite::{OpenError, inspect};
use mqttiumd_store_volatile::log::{ChangesGate, CheckpointStats, StoreHook, StorePoint};
use mqttiumd_store_volatile::{Contents, LogStore};

/// The log grows by this much before a rotation.
const THRESHOLD: u64 = 2048;
/// Far longer than any wait of these tests.
const PATIENCE: Duration = Duration::from_secs(60);

/// The steps of the worker.
const STEPS: [StorePoint; 3] = [
    StorePoint::ChangesOpened,
    StorePoint::ChangesWritten,
    StorePoint::ChangesCommitted,
];

/// The directory of a store, removed with it unless its test fails, and where
/// that store keeps the contents of its messages.
struct Files(PathBuf, Contents);

impl Files {
    fn new(contents: Contents) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("mqttiumd-log-changes-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).expect("a directory");
        Self(dir, contents)
    }

    fn store(&self) -> PathBuf {
        self.0.join("store.sqlite")
    }

    /// Holds what a commit replaces in the file, until it ends.
    fn journal(&self) -> PathBuf {
        self.0.join("store.sqlite-journal")
    }

    fn next(&self) -> PathBuf {
        self.0.join("store.sqlite.mlog.next")
    }

    /// Takes copies of the files, for as long as they are there.
    fn copier(&self) -> impl Fn() -> Self + Send + 'static {
        let files = std::mem::ManuallyDrop::new(Self(self.0.clone(), self.1));
        move || files.copy()
    }

    /// The files as they are now.
    fn copy(&self) -> Self {
        fn copy(from: &Path, to: &Path) {
            let mode = std::fs::metadata(from).expect("a directory").permissions();
            std::fs::set_permissions(to, mode).expect("its permissions");
            for entry in std::fs::read_dir(from).expect("a directory") {
                let entry = entry.expect("an entry");
                let to = to.join(entry.file_name());
                if entry.file_type().expect("a type").is_dir() {
                    std::fs::create_dir_all(&to).expect("a directory");
                    copy(&entry.path(), &to);
                } else {
                    std::fs::copy(entry.path(), &to).expect("a copy");
                }
            }
        }
        let files = Self::new(self.1);
        copy(&self.0, &files.0);
        files
    }

    /// What a start reads: the index of a write-ahead log is made again.
    fn contents(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut contents = BTreeMap::new();
        let mut directories = vec![self.0.clone()];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory).expect("a directory") {
                let path = entry.expect("an entry").path();
                if path.is_dir() {
                    directories.push(path);
                } else if !path.to_string_lossy().ends_with("-shm") {
                    let name = path.strip_prefix(&self.0).expect("in it").to_owned();
                    contents.insert(name, std::fs::read(path).expect("a file"));
                }
            }
        }
        contents
    }

    fn try_open(&self, hook: StoreHook) -> Result<LogStore, OpenError> {
        let incarnation = StoreIncarnation::new(1);
        let path = self.store();
        LogStore::open_with_contents_and_store_hook(&path, incarnation, limits(), self.1, hook)
    }

    fn open(&self, hook: StoreHook) -> LogStore {
        self.try_open(hook)
            .unwrap_or_else(|error| panic!("{}: {error:?}", self.0.display()))
    }

    fn revision(&self) -> u64 {
        inspect(&self.store()).expect("the file").revision
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

fn limits() -> Limits {
    Limits {
        budget: Budget::of(1024 * 1024),
        references: Shares::of(1024),
        exchange_slots: ExchangeSlots::new(1024),
        receipt_slots: ReceiptLimit::of(1024),
        max_sessions: 1024,
        ..fixture_limits()
    }
}

fn injected() -> std::io::Error {
    std::io::Error::other("injected")
}

fn altered(message: &Command, change: impl FnOnce(AdmitPublication) -> Recipe) -> Command {
    let mut canonical = Vec::new();
    let recipe = message.recipe.get();
    (recipe.encode_canonical(&mut canonical)).expect("well formed");
    let Ok(Recipe::AdmitPublication(admission)) = Recipe::decode_canonical(&canonical, 16, 1024)
    else {
        panic!("not an admission");
    };
    Command {
        recipe: FrozenRecipe::freeze(change(admission)).expect("well formed"),
        ..message.clone()
    }
}

/// This message, sent at once to its receiver as the packet `packet`.
fn claimed(message: &Command, packet: u16) -> Command {
    altered(message, |admission| {
        Recipe::ClaimedPublication(ClaimedPublication {
            admission,
            claim: InlineClaim {
                target_index: 0,
                packet_id: OutboundPacketId::new(packet).expect("not zero"),
            },
        })
    })
}

/// This message with a property, retained in place of the one before it.
fn retained(message: &Command) -> Command {
    altered(message, |mut admission| {
        admission.retain = true;
        admission.costs.references = References::new(2);
        Recipe::AnnotatedPublication(AnnotatedPublication {
            properties: Arc::new(PublishProperties {
                correlation_data: Some(admission.topic.clone()),
                ..PublishProperties::default()
            }),
            inner: Box::new(Recipe::RetainedPublication(RetainedPublication {
                admission,
                retain_targets: RetainMask::EMPTY,
            })),
        })
    })
}

/// A store whose file holds many more rows than change until a rotation. One
/// message in four is sent at once, and one takes the place of the retained one.
struct Run {
    world: World<LogStore>,
    sequence: u64,
    /// Sessions that the file holds.
    leaving: Vec<SessionId>,
    /// The checkpoints made before the run.
    before: CheckpointStats,
    files: Files,
}

impl Run {
    fn new(hook: impl FnMut(StorePoint) -> std::io::Result<()> + Send + 'static) -> Self {
        Self::with(Contents::InMemory, hook)
    }

    fn with(
        contents: Contents,
        hook: impl FnMut(StorePoint) -> std::io::Result<()> + Send + 'static,
    ) -> Self {
        let files = Files::new(contents);
        let world = World::with_limits(&|_, _| files.open(Box::new(|_| Ok(()))), limits());
        let leaving = Vec::new();
        let mut run = Self {
            world,
            sequence: 0,
            leaving,
            before: CheckpointStats::default(),
            files,
        };
        for n in 0..60 {
            let session = run.create(&format!("base-{n}"));
            run.leaving.push(session);
        }
        for _ in 0..40 {
            run.publish();
        }
        let store = &mut run.world.store;
        store.compact().expect("a checkpoint");
        store.set_checkpoint_bytes(store.wal_len() + THRESHOLD);
        store.set_store_hook(Some(Box::new(hook)));
        run.before = store.checkpoint_stats();
        run
    }

    fn create(&mut self, name: &str) -> SessionId {
        let client_id = name.as_bytes().to_vec();
        match self
            .world
            .store
            .admin(AdminCommand::CreateSession { client_id })
        {
            Ok(AdminDone::SessionCreated { session, .. }) => session,
            other => panic!("{other:?}"),
        }
    }

    fn publish(&mut self) {
        self.sequence += 1;
        let packet = u16::try_from(self.sequence).expect("small");
        let world = &mut self.world;
        // Each message has a content of its own.
        let content = [self.sequence.to_be_bytes(); 25].concat();
        let command = world.admission(self.sequence, packet, &content, &[world.b]);
        let command = match self.sequence % 4 {
            1 => claimed(&command, packet),
            3 => retained(&command),
            _ => command,
        };
        assert!(world.store.apply(&command).committed_now());
    }

    /// A message, then a new session or the end of one that the file holds.
    fn step(&mut self) {
        self.publish();
        if self.sequence.is_multiple_of(2) {
            self.create(&format!("new-{}", self.sequence));
        } else if let Some(session) = self.leaving.pop() {
            (self
                .world
                .store
                .admin(AdminCommand::DeleteSession { session }))
            .expect("deleted");
        }
    }

    /// The checkpoints started, those that failed and those that wrote the
    /// changes alone.
    fn checkpoints(&self) -> (u64, u64, u64) {
        let (now, before) = (self.world.store.checkpoint_stats(), self.before);
        (
            now.rotations - before.rotations,
            now.failures - before.failures,
            now.changes - before.changes,
        )
    }

    fn step_until(&mut self, reached: impl Fn(&Self) -> bool) {
        for _ in 0..64 {
            if reached(self) {
                return;
            }
            self.step();
            self.worker_ends();
        }
        panic!("not reached: {:?}", self.world.store.checkpoint_stats());
    }

    fn worker_ends(&self) {
        let deadline = Instant::now() + PATIENCE;
        while self.world.store.image_in_progress() {
            assert!(Instant::now() < deadline, "the worker ends");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn state(&self) -> DurableState {
        self.world.store.snapshot().expect("a state")
    }

    /// Steps until a rotation started and is complete.
    fn rotate(&mut self) {
        let (before, ..) = self.checkpoints();
        self.step_until(|run| run.checkpoints().0 > before);
        self.step_until(|run| !run.files.next().exists());
    }

    /// The store closed, then opened, holds the state it had.
    fn reopens(self) {
        let expected = self.state();
        let Self { world, files, .. } = self;
        drop(world);
        killed_again(&files, &expected, 0, "closed");
    }
}

/// Two writes complete the rotation that a start took up: the first starts its
/// worker and the second finds the worker ended. `next` is told of each before.
fn completed(store: &mut LogStore, name: &str, mut next: impl FnMut()) -> [DurableState; 2] {
    ["one", "two"].map(|write| {
        next();
        let client_id = format!("{name}-{write}").into_bytes();
        (store.admin(AdminCommand::CreateSession { client_id })).expect("a write");
        let deadline = Instant::now() + PATIENCE;
        while store.image_in_progress() {
            assert!(Instant::now() < deadline, "the worker ends");
            std::thread::sleep(Duration::from_millis(1));
        }
        store.snapshot().expect("a state")
    })
}

/// Opens copies of the store that a killed process left in `files`, and
/// completes the rotation found there: where the contents are in memory, one
/// writes the changes into the file and one replaces it. In the last two starts,
/// one more keeps the contents the other way. The state is `expected`, as it is,
/// with what was written since, for `kills` processes more, one after the other,
/// each killed at any step of the one before.
fn killed_again(files: &Files, expected: &DurableState, kills: u32, what: &str) {
    let starts = [
        ("changes", Contents::InMemory),
        ("image", Contents::InMemory),
        ("contents on file", Contents::OnFile),
    ];
    let starts = starts
        .into_iter()
        .filter(|(start, contents)| *contents == files.1 || (kills <= 1 && *start != "image"));
    for (start, contents) in starts {
        let what = format!("{what}, then {start}");
        let mut started = files.copy();
        started.1 = contents;
        // What is left at each step, and the writes it holds.
        let left = Arc::new(Mutex::new(Vec::new()));
        let writes = Arc::new(AtomicUsize::new(0));
        let (copy, taken) = (Mutex::new(started.copier()), Arc::clone(&left));
        let begun = Arc::clone(&writes);
        let step = Arc::new(move |point| {
            // The worker started there changes the files meanwhile.
            if kills > 0 && point != StorePoint::WorkerStarted {
                let mut left = taken.lock().unwrap();
                let files = copy.lock().unwrap()();
                // Where the step before changed no file, this start is played.
                let same = |(.., last): &(_, _, Files)| last.contents() == files.contents();
                if !left.last().is_some_and(same) {
                    // The frame of a write follows the zeros ahead of it.
                    let begun = begun.load(Ordering::Relaxed);
                    let held = begun - usize::from(point == StorePoint::ZerosAhead && begun > 0);
                    left.push((point, held, files));
                }
            }
            match point {
                StorePoint::ChangesDue if start == "image" => Err(injected()),
                _ => Ok(()),
            }
        });
        let of_writer = Arc::clone(&step);
        let mut store = started.open(Box::new(move |point| of_writer(point)));
        assert_eq!(store.snapshot().as_ref(), Ok(expected), "{what}");
        store.set_changes_gate(Some(step));
        let next = || {
            writes.fetch_add(1, Ordering::Relaxed);
        };
        let after = completed(&mut store, &format!("after-{kills}"), next);
        assert!(!started.next().exists(), "{what}: the rotation is complete");
        drop(store);
        let again = started.open(Box::new(|_| Ok(())));
        assert_eq!(again.snapshot().as_ref(), Ok(&after[1]), "{what}, again");
        let left = std::mem::take(&mut *left.lock().unwrap());
        for (point, writes, files) in left {
            let expected = [expected, &after[0], &after[1]][writes];
            killed_again(
                &files,
                expected,
                kills - 1,
                &format!("{what} up to {point:?} after {writes}"),
            );
        }
    }
}

/// Holds the first worker at `at` until it is told to go on.
fn held_at(at: StorePoint) -> (ChangesGate, Receiver<()>, Sender<()>) {
    let (reach, reached) = channel();
    let (go, wait) = channel();
    let wait = Mutex::new(Some(wait));
    let gate: ChangesGate = Arc::new(move |point| {
        if point == at
            && let Some(wait) = wait.lock().unwrap().take()
        {
            let _ = reach.send(());
            let _ = wait.recv_timeout(PATIENCE);
        }
        Ok(())
    });
    (gate, reached, go)
}

/// The files and the state of a process killed while its worker is at `at`,
/// `more` messages after the new log started.
fn killed_at(at: StorePoint, more: usize) -> (Files, DurableState) {
    run_killed_at(Run::new(|_| Ok(())), at, more)
}

fn run_killed_at(mut run: Run, at: StorePoint, more: usize) -> (Files, DurableState) {
    let (gate, reached, go) = held_at(at);
    run.world.store.set_changes_gate(Some(gate));
    while !run.files.next().exists() {
        run.step();
    }
    reached
        .recv_timeout(PATIENCE)
        .expect("the worker gets there");
    for _ in 0..more {
        run.step();
    }
    let (left, expected) = (run.files.copy(), run.state());
    go.send(()).expect("the worker waits");
    run.worker_ends();
    run.step_until(|run| !run.files.next().exists());
    assert_eq!(run.checkpoints().1, 0);
    assert!(!run.files.journal().exists());
    run.reopens();
    (left, expected)
}

#[test]
fn a_process_killed_at_any_step_and_twice_in_the_starts_that_follow_loses_nothing() {
    killed_twice(Contents::InMemory);
}

/// The same where the contents are read in the file. The state is read, contents
/// included, while the worker is at each step.
#[test]
fn a_content_is_read_at_every_step_of_a_checkpoint() {
    killed_twice(Contents::OnFile);
}

fn killed_twice(contents: Contents) {
    std::thread::scope(|scope| {
        for at in STEPS {
            for more in [0, 4] {
                scope.spawn(move || {
                    let run = Run::with(contents, |_| Ok(()));
                    let (left, expected) = run_killed_at(run, at, more);
                    killed_again(&left, &expected, 2, &format!("{at:?} and {more}"));
                });
            }
        }
    });
}

/// The contents in memory, and those in the file alone.
fn held(run: &Run) -> (usize, usize) {
    let (held, filed, whole) = run.world.store.held_and_filed();
    assert_eq!(whole, held, "the rest leaves with the content");
    (held, filed)
}

/// What a checkpoint brought to the file leaves the memory after its end, and
/// what came during it stays there until the next.
#[test]
fn a_content_stored_during_a_checkpoint_stays_in_memory() {
    let mut run = Run::with(Contents::OnFile, |_| Ok(()));
    assert_eq!(held(&run), (0, 40), "a checkpoint made them all");
    let (gate, reached, go) = held_at(StorePoint::ChangesCommitted);
    run.world.store.set_changes_gate(Some(gate));
    while !run.files.next().exists() {
        run.step();
    }
    reached.recv_timeout(PATIENCE).expect("it gets there");
    let brought = held(&run).0;
    for _ in 0..4 {
        run.step();
    }
    assert_eq!(held(&run), (brought + 4, 40), "before the end");
    let expected = run.state();
    go.send(()).expect("the worker waits");
    run.worker_ends();
    assert_eq!(held(&run), (brought + 4, 40), "the writer has not seen it");
    assert_eq!(run.state(), expected);
    run.world.store.set_checkpoint_bytes(1 << 30);
    run.step();
    run.step();
    assert_eq!(held(&run), (6, brought + 40), "its contents and no other");
    run.state();
    run.world.store.compact().expect("a checkpoint");
    assert_eq!(held(&run), (0, brought + 46));
    run.reopens();
}

/// A commit whose durability failed is found by the next attempt, which makes
/// it durable before the contents leave the memory and the log its name.
#[test]
fn a_commit_reported_failed_lets_its_contents_go_once_it_is_found() {
    let mut run = Run::with(Contents::OnFile, |_| Ok(()));
    let broken = Arc::new(AtomicBool::new(true));
    let fails = Arc::clone(&broken);
    let gate: ChangesGate = Arc::new(move |point| {
        if point == StorePoint::ChangesCommitted && fails.load(Ordering::Relaxed) {
            return Err(injected());
        }
        Ok(())
    });
    run.world.store.set_changes_gate(Some(gate));
    run.world.store.set_retry_pause(Duration::ZERO);
    let before = run.files.revision();
    while !run.files.next().exists() {
        run.step();
    }
    let brought = held(&run).0;
    for _ in 0..3 {
        let (_, failed, _) = run.checkpoints();
        run.step_until(|run| run.checkpoints().1 > failed);
        assert!(run.files.revision() > before, "the commit is visible");
        assert_eq!(held(&run).1, 40);
        assert!(run.files.next().exists(), "its log stays");
        undone(&run.files, &run.state());
    }
    broken.store(false, Ordering::Relaxed);
    run.world.store.set_checkpoint_bytes(1 << 30);
    run.step_until(|run| run.checkpoints().2 > 0);
    run.step();
    assert_eq!(held(&run).1, 40 + brought);
    run.reopens();
}

/// A power cut leaves any part of the write-ahead log of a commit that is not
/// durable, and no start trusts it before it is.
fn undone(files: &Files, expected: &DurableState) {
    let name = |files: &Files| files.0.join("store.sqlite-wal");
    let whole = std::fs::read(name(files)).expect("a write-ahead log");
    assert!(whole.len() > 8192, "{}", whole.len());
    for kept in [0, 31, 32, 4152, whole.len() / 2, whole.len() - 1] {
        let cut = files.copy();
        std::fs::write(name(&cut), &whole[..kept]).expect("its write-ahead log");
        killed_again(&cut, expected, 0, &format!("{kept} kept"));
    }
}

#[test]
fn a_start_makes_the_commit_it_finds_durable_first() {
    let run = Run::with(Contents::OnFile, |_| Ok(()));
    let (left, expected) = run_killed_at(run, StorePoint::ChangesCommitted, 4);
    undone(&left, &expected);
    left.try_open(Box::new(|point| match point {
        StorePoint::CommitSettling => Err(injected()),
        _ => Ok(()),
    }))
    .expect_err("a commit that is not durable");
    assert!(left.next().exists(), "no log is given up");
    undone(&left, &expected);
    killed_again(&left, &expected, 1, "a start refused");
}

/// Where the file cannot take the changes of a rotation taken up, an image
/// replaces the file, before their commit or after it.
#[test]
fn a_rotation_taken_up_that_cannot_write_the_changes_writes_the_state() {
    let (left, expected) = killed_at(StorePoint::ChangesOpened, 4);
    let start = |left: &Files, mut fails: Box<dyn FnMut(StorePoint) -> bool + Send>| {
        let images = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&images);
        let step = Arc::new(Mutex::new(move |point| {
            if point == StorePoint::ImageWritten {
                counted.fetch_add(1, Ordering::Relaxed);
            }
            if fails(point) {
                Err(injected())
            } else {
                Ok(())
            }
        }));
        let of_writer = Arc::clone(&step);
        let mut store = left.open(Box::new(move |point| of_writer.lock().unwrap()(point)));
        assert_eq!(store.snapshot().as_ref(), Ok(&expected));
        store.set_changes_gate(Some(Arc::new(move |point| step.lock().unwrap()(point))));
        let [_, after] = completed(&mut store, "after", || {});
        assert!(!left.next().exists());
        drop(store);
        killed_again(left, &after, 1, "after a failure");
        images.load(Ordering::Relaxed)
    };
    let images = start(&left.copy(), Box::new(|_| false));
    assert_eq!(images, 0, "no image where nothing fails");
    for at in [
        StorePoint::ChangesOpened,
        StorePoint::ChangesWritten,
        StorePoint::ChangesCommitted,
    ] {
        let images = start(&left.copy(), Box::new(move |point| point == at));
        assert_eq!(images, 1, "{at:?}");
    }
    // Another program begins to write in the file.
    let files = left.copy();
    let mut other = Some(rusqlite::Connection::open(files.store()).expect("a program"));
    let (held, holds) = channel();
    let images = start(
        &files,
        Box::new(move |point| {
            if point == StorePoint::ChangesDue
                && let Some(other) = other.take()
            {
                other.execute_batch("BEGIN IMMEDIATE").expect("its write");
                held.send(other).expect("the test keeps it");
            }
            false
        }),
    );
    assert_eq!(images, 1, "the file is held");
    drop(holds);
}

/// A power cut before a commit is durable leaves the file as it was: the journal
/// puts back what it holds, and is only cut where the file has not changed yet.
#[test]
fn a_commit_undone_by_a_power_cut_is_made_again() {
    let (written, expected) = killed_at(StorePoint::ChangesWritten, 4);
    let file_at = |at| killed_at(at, 4).0;
    let (before, committed) = (
        file_at(StorePoint::ChangesOpened),
        file_at(StorePoint::ChangesCommitted),
    );
    let content = |files: &Files| std::fs::read(files.store()).expect("the file");
    assert_ne!(content(&written), content(&before), "a part is written");
    let journal = std::fs::read(written.journal()).expect("a journal");
    let whole = journal.len();
    assert!(whole > 8192, "{whole}");
    let cut = [0, 27, 28, 512, 513, whole / 2, whole - 1];
    let left = (cut.map(|kept| (&before, kept)).into_iter())
        .chain([&before, &written, &committed].map(|files| (files, whole)));
    for (files, kept) in left {
        let left = written.copy();
        std::fs::copy(files.store(), left.store()).expect("the file");
        std::fs::write(left.journal(), &journal[..kept]).expect("its journal");
        let read = left.copy();
        let reader = rusqlite::Connection::open(read.store()).expect("a reader");
        let revision: Vec<u8> = reader
            .query_row("SELECT revision FROM meta", [], |row| row.get(0))
            .expect("a revision");
        assert_eq!(
            revision,
            before.revision().to_be_bytes(),
            "{kept} of {whole}"
        );
        killed_again(&left, &expected, 1, &format!("{kept} of {whole} kept"));
    }
}

/// The checkpoints write what changed, not the state, while that is less.
#[test]
fn a_checkpoint_writes_what_changed_while_it_is_less_than_the_state() {
    let images = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&images);
    let mut run = Run::new(move |point| {
        if point == StorePoint::ImageWritten {
            counted.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    });
    for _ in 0..4 {
        run.rotate();
    }
    assert_eq!(run.checkpoints(), (4, 0, 4));
    assert_eq!(images.load(Ordering::Relaxed), 0);
    let expected = run.state();
    drop(run.world);
    killed_again(&run.files, &expected, 0, "closed");
}

/// Where the changes fail, before or after their commit, an image is written at
/// once; if that fails too, the next attempt writes the changes, once.
#[test]
fn a_checkpoint_whose_changes_fail_at_any_step_writes_an_image() {
    for at in STEPS {
        for image_fails in [false, true] {
            let what = format!("{at:?}, the image fails: {image_fails}");
            let mut fails = image_fails;
            let mut run = Run::new(move |point| {
                if point == StorePoint::ImageWritten && std::mem::take(&mut fails) {
                    return Err(injected());
                }
                Ok(())
            });
            let first = Mutex::new(true);
            let gate: ChangesGate = Arc::new(move |point| {
                if point == at && std::mem::take(&mut *first.lock().unwrap()) {
                    return Err(injected());
                }
                Ok(())
            });
            run.world.store.set_changes_gate(Some(gate));
            run.world.store.set_retry_pause(Duration::ZERO);
            run.rotate();
            let failed = u64::from(image_fails);
            assert_eq!(run.checkpoints(), (1, failed, failed), "{what}");
            run.rotate();
            assert_eq!(run.checkpoints(), (2, failed, 1 + failed), "{what}");
            run.reopens();
        }
    }
}

/// A rotation that does not start loses nothing of what changed: it is the only
/// failure, and the next ones write the changes.
#[test]
fn a_rotation_that_does_not_start_keeps_the_changes() {
    for at in [
        StorePoint::Identifying,
        StorePoint::Sealing,
        StorePoint::NextWritten,
        StorePoint::NextRenamed,
        StorePoint::NextDirSync,
    ] {
        let mut first = true;
        let mut run = Run::new(move |point| {
            if point == at && std::mem::take(&mut first) {
                return Err(injected());
            }
            Ok(())
        });
        run.world.store.set_retry_pause(Duration::ZERO);
        for _ in 0..48 {
            run.step();
            run.worker_ends();
        }
        let (started, failed, changes) = run.checkpoints();
        assert!(
            changes >= 3,
            "{at:?}: {started} started, {changes} of changes"
        );
        assert!(failed <= 1, "{at:?}: {failed} failed");
        run.reopens();
    }
}

/// The changes are not in the file before the name of the log that follows is
/// durable: a power cut could take that name, and the frames of the log with
/// it, from a file already past them.
#[test]
fn the_file_takes_no_change_before_the_next_log_has_a_durable_name() {
    let broken = Arc::new(Mutex::new(true));
    let failing = Arc::clone(&broken);
    let mut run = Run::new(move |point| match point {
        StorePoint::NextDirSync | StorePoint::DirectorySync if *failing.lock().unwrap() => {
            Err(injected())
        }
        _ => Ok(()),
    });
    let before = run.files.revision();
    for _ in 0..64 {
        // Refused once the name is there and not durable.
        let client_id = format!("early-{}", run.world.store.wal_len()).into_bytes();
        let created = (run.world.store).admin(AdminCommand::CreateSession { client_id });
        run.worker_ends();
        if created.is_err() && run.files.next().exists() {
            break;
        }
    }
    assert!(run.files.next().exists());
    let _ = run.world.store.compact();
    run.worker_ends();
    assert_eq!(run.files.revision(), before);
    *broken.lock().unwrap() = false;
    run.rotate();
    assert!(run.files.revision() > before);
    run.reopens();

    // The same of a start.
    let (left, expected) = killed_at(StorePoint::ChangesOpened, 4);
    let before = left.revision();
    left.try_open(Box::new(|point| match point {
        StorePoint::DirectorySync => Err(injected()),
        _ => Ok(()),
    }))
    .expect_err("a name that is not durable");
    assert_eq!(left.revision(), before);
    killed_again(&left, &expected, 0, "a start refused");
}

/// Another file under the name of the store, at any step, is not taken for
/// the one that was written.
#[test]
fn a_file_replaced_during_a_checkpoint_does_not_hold_it() {
    for at in STEPS {
        let mut run = Run::new(|_| Ok(()));
        let path = run.files.store();
        let first = Mutex::new(true);
        let gate: ChangesGate = Arc::new(move |point| {
            if point == at && std::mem::take(&mut *first.lock().unwrap()) {
                let other = path.with_extension("other");
                std::fs::copy(&path, &other)?;
                std::fs::rename(&other, &path)?;
            }
            Ok(())
        });
        run.world.store.set_changes_gate(Some(gate));
        run.world.store.set_retry_pause(Duration::ZERO);
        run.rotate();
        // Before its commit SQLite sees the change of name, and an image follows
        // at once. After it, the writer does.
        let failed = u64::from(at != StorePoint::ChangesOpened);
        assert_eq!(run.checkpoints(), (1, failed, 0), "{at:?}");
        run.rotate();
        assert_eq!(run.checkpoints(), (2, failed, 1), "{at:?}");
        run.reopens();
    }
}

/// A reader that stays in the file keeps the state it reads and delays no
/// checkpoint: an image takes the name of that file, and the changes go into the
/// image from then on.
#[test]
fn a_reader_that_stays_in_the_file_delays_no_checkpoint() {
    let mut run = Run::new(|_| Ok(()));
    let read = |reader: &rusqlite::Connection| -> Vec<u8> {
        (reader.query_row("SELECT revision FROM meta", [], |row| row.get(0))).expect("a revision")
    };
    let open = |run: &Run| rusqlite::Connection::open(run.files.store()).expect("a reader");
    let mut readers = Vec::new();
    for images in 1..=3 {
        let reader = open(&run);
        reader.execute_batch("BEGIN").expect("a read");
        let revision = read(&reader);
        readers.push((reader, revision));
        run.rotate();
        run.rotate();
        assert_eq!(run.checkpoints(), (2 * images, 0, images));
        for (reader, revision) in &readers {
            assert_eq!(read(reader), *revision);
        }
        assert!(readers.last().expect("one").1 < read(&open(&run)));
        for beside in ["-journal", "-wal", "-shm"] {
            let beside = run.files.0.join(format!("store.sqlite{beside}"));
            assert!(!beside.exists(), "{beside:?}");
        }
    }
    run.reopens();
}

/// A store that is read beside its log has all that was answered before, also
/// where the log changes file meanwhile.
#[test]
fn a_store_read_while_its_log_changes_file_has_what_was_answered() {
    for contents in [Contents::InMemory, Contents::OnFile] {
        let mut run = Run::with(contents, |_| Ok(()));
        let path = run.files.store();
        let answered = Arc::new(AtomicU64::new(0));
        let ended = Arc::new(AtomicBool::new(false));
        let reader = {
            let (answered, ended) = (Arc::clone(&answered), Arc::clone(&ended));
            std::thread::spawn(move || {
                let mut reads = 0;
                while !ended.load(Ordering::Acquire) {
                    let before = answered.load(Ordering::Acquire);
                    match LogStore::inspect(&path) {
                        Ok(state) => assert!(
                            state.next_session.get() > before,
                            "{:?} after session {before} was created",
                            state.next_session
                        ),
                        // The log changed file at each attempt.
                        Err(OpenError::WriterLock(_)) => continue,
                        Err(error) => panic!("{error:?}"),
                    }
                    reads += 1;
                }
                reads
            })
        };
        let started = Instant::now();
        let mut n = 0;
        while !reader.is_finished() && started.elapsed() < Duration::from_secs(2) {
            n += 1;
            let session = run.create(&format!("passing-{n}"));
            answered.store(session.get(), Ordering::Release);
            (run.world
                .store
                .admin(AdminCommand::DeleteSession { session }))
            .expect("deleted");
            run.worker_ends();
        }
        ended.store(true, Ordering::Release);
        let reads = reader.join().expect("every read has what was answered");
        assert!(
            reads > 0 && run.checkpoints().0 > 10,
            "{reads} reads, {:?}",
            run.checkpoints()
        );
    }
}
