//! Which cause an undecided answer names when several apply, on every store
//! that realises the store interface: SQLite (`apply` and `apply_group`),
//! the volatile store, the log store (each `apply` and `apply_group`) and
//! the lab's model (`apply`). The answers are compared with `==`, cause
//! included.
//!
//! The order every store follows, for a command not already decided:
//! a failed read or no room for a receipt is found before anything is
//! staged; a command that needs no write is answered without the medium;
//! the end of the revision counter comes before the failing medium; and a
//! group is answered as a whole for the failure of its commit only when one
//! of its members needed that commit.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::capacity::ReceiptSlots;
use mqttiumd_contract::command::Command;
use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_lab::store::conformance::{World, fixture_limits};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_store_api::{Applied, Durability, DurableState, DurableStore, Limits, UnknownCause};
use mqttiumd_store_sqlite::{SqliteStore, acquire_writer_lock, save_state_atomic};
use mqttiumd_store_volatile::VolatileStore;
use mqttiumd_store_volatile::log::LogStore;

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-undecided-precedence-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("isolated directory");
        Self(dir)
    }

    fn path(&self) -> PathBuf {
        self.0.join("store.sqlite")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The same commands, given in one group and one at a time, on every store.
struct Stores {
    sqlite_group: SqliteStore,
    sqlite: SqliteStore,
    volatile_group: VolatileStore,
    volatile: VolatileStore,
    log_group: LogStore,
    log: LogStore,
    model: MemoryStore,
    // Dropped last so every store closes its files before the directories go.
    _dirs: Vec<TempDir>,
}

fn sqlite_at(path: &Path, incarnation: StoreIncarnation, limits: Limits) -> SqliteStore {
    SqliteStore::create(path, incarnation, limits).expect("sqlite store")
}

fn log_at(path: &Path, incarnation: StoreIncarnation, limits: Limits) -> LogStore {
    LogStore::open_or_create(path, incarnation, limits, None, false).expect("log store")
}

/// What `store` answers to `commands` applied one after the other.
fn one_at_a_time<S: DurableStore>(store: &mut S, commands: &[Command]) -> Vec<Applied> {
    commands
        .iter()
        .map(|command| store.apply(command))
        .collect()
}

impl Stores {
    /// Every store prepared like the fixture, and the world that names its
    /// sessions and its epoch.
    fn new(limits: Limits) -> (Self, World<MemoryStore>) {
        let model = World::with_limits(&MemoryStore::create, limits);
        let mut dirs = Vec::new();
        let sqlite_world = |dirs: &mut Vec<TempDir>, name: &str| {
            let dir = TempDir::new(name);
            let path = dir.path();
            dirs.push(dir);
            World::with_limits(&|i, l| sqlite_at(&path, i, l), limits).store
        };
        let log_world = |dirs: &mut Vec<TempDir>, name: &str| {
            let dir = TempDir::new(name);
            let path = dir.path();
            dirs.push(dir);
            World::with_limits(&|i, l| log_at(&path, i, l), limits).store
        };
        let sqlite_group = sqlite_world(&mut dirs, "sqlite-group");
        let sqlite = sqlite_world(&mut dirs, "sqlite");
        let log_group = log_world(&mut dirs, "log-group");
        let log = log_world(&mut dirs, "log");
        let stores = Self {
            sqlite_group,
            sqlite,
            volatile_group: World::with_limits(&VolatileStore::create, limits).store,
            volatile: World::with_limits(&VolatileStore::create, limits).store,
            log_group,
            log,
            model: MemoryStore::reopen(model.store.snapshot().expect("healthy")),
            _dirs: dirs,
        };
        (stores, model)
    }

    /// Every store reopened on `state`.
    fn reopened(state: &DurableState) -> Self {
        let mut dirs = Vec::new();
        let sqlite = |dirs: &mut Vec<TempDir>, name: &str| {
            let dir = TempDir::new(name);
            let path = dir.path();
            dirs.push(dir);
            let lease = acquire_writer_lock(&path).expect("a lease");
            save_state_atomic(&path, state, None, &lease).expect("saved");
            drop(lease);
            SqliteStore::open(&path).expect("reopened")
        };
        let log = |dirs: &mut Vec<TempDir>, name: &str| {
            let dir = TempDir::new(name);
            let path = dir.path();
            dirs.push(dir);
            let lease = acquire_writer_lock(&path).expect("a lease");
            save_state_atomic(&path, state, None, &lease).expect("saved");
            drop(lease);
            let incarnation = state.ledger.incarnation();
            log_at(&path, incarnation, state.limits)
        };
        let sqlite_group = sqlite(&mut dirs, "sqlite-group");
        let sqlite = sqlite(&mut dirs, "sqlite");
        let log_group = log(&mut dirs, "log-group");
        let log = log(&mut dirs, "log");
        Self {
            sqlite_group,
            sqlite,
            volatile_group: VolatileStore::reopen(state.clone()),
            volatile: VolatileStore::reopen(state.clone()),
            log_group,
            log,
            model: MemoryStore::reopen(state.clone()),
            _dirs: dirs,
        }
    }

    fn durability(&mut self, durability: Durability) {
        self.sqlite_group.set_durability(durability);
        self.sqlite.set_durability(durability);
        self.volatile_group.set_durability(durability);
        self.volatile.set_durability(durability);
        self.log_group.set_durability(durability);
        self.log.set_durability(durability);
        self.model.set_durability(durability);
    }

    /// Every store answers `commands` with `expected`, in a group and one
    /// at a time.
    fn answer(&mut self, commands: &[Command], expected: &[Applied]) {
        let members: Vec<&Command> = commands.iter().collect();
        assert_eq!(
            one_at_a_time(&mut self.model, commands),
            expected,
            "the model"
        );
        assert_eq!(
            one_at_a_time(&mut self.sqlite, commands),
            expected,
            "SQLite, apply"
        );
        assert_eq!(
            self.sqlite_group.apply_group(&members).expect("bounded"),
            expected,
            "SQLite, apply_group"
        );
        assert_eq!(
            one_at_a_time(&mut self.volatile, commands),
            expected,
            "volatile, apply"
        );
        assert_eq!(
            self.volatile_group.apply_group(&members).expect("bounded"),
            expected,
            "volatile, apply_group"
        );
        assert_eq!(
            one_at_a_time(&mut self.log, commands),
            expected,
            "log, apply"
        );
        assert_eq!(
            self.log_group.apply_group(&members).expect("bounded"),
            expected,
            "log, apply_group"
        );
    }
}

/// On a failing medium, a group of a committed operation presented again
/// and of a fresh one with no room for its receipt needs no write: each
/// member keeps its own answer, as it would one at a time.
#[test]
fn a_group_that_needs_no_write_keeps_its_answers_on_a_failing_medium() {
    let limits = Limits {
        receipt_slots: ReceiptSlots::new(1),
        ..fixture_limits()
    };
    let (mut stores, world) = Stores::new(limits);
    let committed = world.admission(1, 7, b"payload", &[world.b]);
    let once = std::slice::from_ref(&committed);
    let first = one_at_a_time(&mut stores.model, once);
    assert!(first[0].committed_now(), "{first:?}");
    assert_eq!(one_at_a_time(&mut stores.sqlite_group, once), first);
    assert_eq!(one_at_a_time(&mut stores.sqlite, once), first);
    assert_eq!(one_at_a_time(&mut stores.volatile_group, once), first);
    assert_eq!(one_at_a_time(&mut stores.volatile, once), first);
    assert_eq!(one_at_a_time(&mut stores.log_group, once), first);
    assert_eq!(one_at_a_time(&mut stores.log, once), first);

    stores.durability(Durability::Failing);
    let fresh = world.admission(2, 8, b"payload", &[world.b]);
    let again = one_at_a_time(&mut stores.model, once)[0];
    assert!(
        !again.committed_now() && !again.wrote(),
        "a repetition: {again:?}"
    );
    stores.answer(
        &[committed, fresh],
        &[again, Applied::unknown(UnknownCause::NoReceiptRoom)],
    );
}

/// With the revision counter at its end and the medium failing, a command
/// that needs a write names the end of the counter, in a group and alone.
#[test]
fn the_end_of_the_revision_comes_before_a_failing_medium() {
    let (stores, world) = Stores::new(fixture_limits());
    let mut state = stores.model.snapshot().expect("healthy");
    drop(stores);
    state.revision = u64::MAX;
    let mut stores = Stores::reopened(&state);
    stores.durability(Durability::Failing);
    let exhausted = Applied::unknown(UnknownCause::RevisionExhausted);
    stores.answer(
        &[
            world.admission(1, 7, b"payload", &[world.b]),
            world.admission(2, 8, b"payload", &[world.c]),
        ],
        &[exhausted, exhausted],
    );
}
