//! A commit that is durable and whose call returns an error (record 0045).
//!
//! SQLite runs the write-ahead-log callback of a connection after a commit
//! was written to the log and synchronised, and after its write lock was
//! released. The value the callback returns becomes the result of the
//! `COMMIT` statement: a callback that returns an error makes the call
//! fail for a transaction that is durable. The caller of `apply` or
//! `apply_group` is then told `PendingOrUnknown`, the answer for a commit
//! that failed, while every row is in the file.
//!
//! These tests install such a callback on the connection of a store, which
//! only a test inside this crate can reach: no public way to do it exists,
//! in any build. They need the callback interface of the binding, which
//! this crate compiles under its feature `kill-points` only, so they run
//! where that feature is tested. The engine is the one the product links.
//!
//! What they show is the reconciliation the uncertain answer calls for.
//! Each operation is found by its identity, with the outcome a second
//! store and the deterministic store of the lab gave to the same commands
//! applied one after the other, and nothing is fenced. The commands
//! presented again are recognised and write nothing. The same holds once
//! the file was closed and opened again, and in an image of the file taken
//! at the moment the call returned its error.

use std::collections::BTreeMap;
use std::ffi::c_int;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use mqttiumd_contract::command::{Command, FrozenRecipe, Recipe};
use mqttiumd_contract::ids::{OperationId, Revision};
use mqttiumd_contract::outcome::{CommitFacts, RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::{
    SessionAction, SessionChange, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_lab::store::conformance::{
    World, accounts_match_what_is_held, altered, fixture_limits, operation_id,
};
use mqttiumd_lab::store::durable::MemoryStore;
use mqttiumd_store_api::Limits;
use mqttiumd_store_api::{Applied, DurableState, DurableStore, Resolved, Settled, UnknownCause};

use crate::{Abort, SqliteStore, Txn};

/// What a store answers when the call of its commit failed.
const COMMIT_FAILED: Applied = Applied::unknown(UnknownCause::Commit);

/// A directory no other test uses.
fn fresh_directory(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "mqttiumd-commit-error-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a temporary directory");
    directory
}

/// Every row of every table, as the engine returns it, read on a
/// connection of its own while the writer lives.
fn tables(path: &Path) -> BTreeMap<String, Vec<String>> {
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .expect("a reader");
    let names: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
        .expect("the schema")
        .query_map([], |row| row.get(0))
        .expect("the tables")
        .collect::<Result<_, _>>()
        .expect("their names");
    assert!(names.iter().any(|name| name == "operations"));
    names
        .into_iter()
        .map(|name| {
            let mut statement = conn
                .prepare(&format!("SELECT * FROM \"{name}\""))
                .expect("the table");
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    let mut cells = Vec::with_capacity(columns);
                    for index in 0..columns {
                        cells.push(row.get::<_, rusqlite::types::Value>(index)?);
                    }
                    Ok(format!("{cells:?}"))
                })
                .expect("its rows")
                .collect::<Result<Vec<String>, _>>()
                .expect("decoded");
            (name, rows)
        })
        .collect()
}

/// The store whose commits return an error, a second SQLite store that
/// receives the same commands one transaction each and never fails, and
/// the deterministic store of the lab, which shares no code with either.
struct Trio {
    directory: PathBuf,
    faulted: World<SqliteStore>,
    faulted_path: PathBuf,
    reference: World<SqliteStore>,
    reference_path: PathBuf,
    model: World<MemoryStore>,
}

impl Trio {
    fn new(name: &str) -> Self {
        Self::with_limits(name, fixture_limits())
    }

    fn with_limits(name: &str, limits: Limits) -> Self {
        let directory = fresh_directory(name);
        let faulted_path = directory.join("faulted.sqlite");
        let reference_path = directory.join("reference.sqlite");
        let world = |path: &Path| {
            World::with_limits(
                &|incarnation, limits| {
                    SqliteStore::create(path, incarnation, limits).expect("a new store")
                },
                limits,
            )
        };
        let trio = Self {
            faulted: world(&faulted_path),
            reference: world(&reference_path),
            model: World::with_limits(&MemoryStore::create, limits),
            faulted_path,
            reference_path,
            directory,
        };
        trio.same_state();
        trio
    }

    /// One admission towards `b` and `c` and its release, numbered `n`.
    fn pair(&self, n: u64) -> [Command; 2] {
        let world = &self.reference;
        let packet = u16::try_from(n).expect("fits");
        [
            world.admission(2 * n, packet, b"payload", &[world.b, world.c]),
            world.release(2 * n + 1, packet, 2 * n),
        ]
    }

    /// An admission the store refuses: one of its targets is named at a
    /// revision it never had.
    fn stale(&self, n: u64) -> Command {
        let world = &self.reference;
        altered(
            &world.admission(n, 50, b"payload", &[world.b, world.c]),
            |admit| admit.targets.as_mut_slice()[1].session_revision = Revision::new(9),
        )
    }

    /// The same commands on the three stores, each call returning.
    fn everywhere(&mut self, commands: &[Command]) {
        for command in commands {
            let applied = self.faulted.store.apply(command);
            assert!(applied.wrote(), "{applied:?}");
            assert_eq!(self.reference.store.apply(command), applied);
            assert_eq!(self.model.store.apply(command), applied, "the model");
        }
        self.same_state();
    }

    /// What the two references answer to `commands` applied one after the
    /// other: the answers the faulted store could not give.
    fn sequentially(&mut self, commands: &[Command]) -> Vec<Applied> {
        commands
            .iter()
            .map(|command| {
                let applied = self.reference.store.apply(command);
                assert_eq!(self.model.store.apply(command), applied, "the model");
                applied
            })
            .collect()
    }

    /// The faulted store holds exactly what the references hold: the
    /// bounded snapshot of both, and the raw rows of the second store.
    fn same_state(&self) {
        let faulted = self.faulted.store.snapshot().expect("healthy snapshot");
        assert_eq!(accounts_match_what_is_held(&faulted), Ok(()));
        assert_eq!(
            faulted,
            self.reference.store.snapshot().expect("healthy snapshot"),
            "the durable state"
        );
        assert_eq!(
            faulted,
            self.model.store.snapshot().expect("healthy snapshot"),
            "the state of the model"
        );
        assert_eq!(
            tables(&self.faulted_path),
            tables(&self.reference_path),
            "the rows of every table"
        );
    }

    /// The state an image of the faulted file holds: the database and its
    /// write-ahead log copied as they stand, without the store being
    /// closed, then opened as a store after a crash is.
    fn image(&self, name: &str) -> DurableState {
        let directory = self.directory.join(name);
        std::fs::create_dir(&directory).expect("a directory for the image");
        let image = directory.join("image.sqlite");
        std::fs::copy(&self.faulted_path, &image).expect("the database");
        let log = |path: &Path| PathBuf::from(format!("{}-wal", path.display()));
        std::fs::copy(log(&self.faulted_path), log(&image)).expect("the write-ahead log");
        let store = SqliteStore::open(&image).expect("the image opens");
        store.try_snapshot().expect("decodes")
    }

    /// One resolution on the three stores: the same answer.
    fn resolve(&mut self, operation: OperationId) -> Resolved {
        let resolved = self.faulted.store.resolve_and_fence(operation);
        assert_eq!(self.reference.store.resolve_and_fence(operation), resolved);
        assert_eq!(
            self.model.store.resolve_and_fence(operation),
            resolved,
            "the model"
        );
        resolved
    }

    /// Reconciles the faulted store after uncertain answers: each
    /// operation is found by its identity with the outcome the references
    /// gave, nothing is fenced, and nothing is written.
    fn reconcile(&mut self, commands: &[Command], expected: &[Applied]) {
        let rows = tables(&self.faulted_path);
        for (command, applied) in commands.iter().zip(expected) {
            let outcome = outcome(applied);
            let operation = operation(command);
            assert_eq!(
                self.faulted.store.established(operation),
                Ok(Some(outcome)),
                "found by its identity"
            );
            assert_eq!(
                self.resolve(operation),
                Resolved {
                    outcome,
                    fenced_now: false,
                },
                "a durable decision is returned, not fenced"
            );
        }
        assert_eq!(
            tables(&self.faulted_path),
            rows,
            "a resolution of what is decided writes nothing"
        );
        self.same_state();
    }
}

fn operation(command: &Command) -> OperationId {
    command.recipe.get().operation()
}

fn outcome(applied: &Applied) -> StoreOutcome {
    match applied.reply() {
        StoreReply::Outcome(outcome) => outcome,
        StoreReply::Violation(violation) => panic!("a reference violated: {violation:?}"),
    }
}

/// What a store answers to a command it already decided: the outcome of
/// its receipt, and no write.
fn recognised(expected: &[Applied]) -> Vec<Applied> {
    expected
        .iter()
        .map(|applied| {
            Applied::settled(match outcome(applied) {
                StoreOutcome::Committed(facts) => Settled::Committed(facts),
                StoreOutcome::RejectedCertain(reason) => Settled::Rejected(reason),
                StoreOutcome::RetiredOutcomeUnavailable => Settled::Retired,
                StoreOutcome::PendingOrUnknown => panic!("a reference left it undecided"),
            })
        })
        .collect()
}

/// Makes every commit of `store` return an error once the engine logged
/// it, and counts those commits. The callback is the engine's own
/// write-ahead-log callback: it runs for a commit that wrote the log, and
/// for nothing else.
fn fail_logged_commits(store: &mut SqliteStore) -> Arc<AtomicU32> {
    let logged = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&logged);
    store
        .conn
        .wal_hook(Some(
            move |_wal: &mut rusqlite::hooks::Wal, frames: c_int| {
                assert!(frames > 0, "a logged commit has frames");
                counted.fetch_add(1, Ordering::SeqCst);
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                    Some("the commit is durable and its call fails".to_owned()),
                ))
            },
        ))
        .expect("the callback is installed");
    logged
}

/// Lets the commits of `store` return what the engine returns again.
fn heal(store: &mut SqliteStore) {
    store
        .conn
        .wal_hook(None::<fn(&mut rusqlite::hooks::Wal, c_int) -> rusqlite::Result<()>>)
        .expect("the callback is removed");
}

/// First the mechanism alone, on the engine linked here and without the
/// store: the call returns an error and the row is in the file.
#[test]
fn the_engine_reports_an_error_for_a_commit_it_made_durable() {
    let directory = fresh_directory("engine");
    let path = directory.join("engine.sqlite");
    let mut conn = rusqlite::Connection::open(&path).expect("a connection");
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE t (n INTEGER)",
    )
    .expect("configured");
    conn.wal_hook(Some(
        |_wal: &mut rusqlite::hooks::Wal, _frames: c_int| -> rusqlite::Result<()> {
            Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                None,
            ))
        },
    ))
    .expect("the callback is installed");
    let tx = conn.transaction().expect("a transaction");
    tx.execute("INSERT INTO t VALUES (1), (2)", [])
        .expect("staged");
    let failed = tx.commit().expect_err("the call returns an error");
    assert_eq!(
        failed.sqlite_error_code(),
        Some(rusqlite::ErrorCode::Unknown),
        "the engine reports its generic error for a failed callback: {failed}"
    );
    assert!(conn.is_autocommit(), "the transaction ended");
    // Read by a connection that shares nothing with the first.
    let count = |path: &Path| -> (i64, i64) {
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("a reader")
            .query_row("SELECT count(*), sum(n) FROM t", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .expect("read")
    };
    assert_eq!(count(&path), (2, 3), "both rows are committed");
    drop(conn);
    assert_eq!(count(&path), (2, 3), "and stay after the connection closed");
    println!(
        "SQLite {}: COMMIT returned `{failed}` for a transaction that is durable",
        rusqlite::version()
    );
    std::fs::remove_dir_all(directory).expect("cleanup");
}

/// A group whose `COMMIT` is durable and returns an error: every member
/// is answered `PendingOrUnknown`, and every member is in the file, the
/// refused one with its receipt.
#[test]
fn a_group_whose_durable_commit_returns_an_error_is_reconciled_without_a_second_effect() {
    let mut trio = Trio::new("group");
    let prefix = trio.pair(1);
    trio.everywhere(&prefix);
    let before = trio.faulted.store.snapshot().expect("healthy snapshot");

    let mut commands = trio.pair(2).to_vec();
    commands.push(trio.stale(8));
    commands.extend(trio.pair(3));
    let members: Vec<&Command> = commands.iter().collect();

    let logged = fail_logged_commits(&mut trio.faulted.store);
    assert_eq!(
        trio.faulted.store.apply_group(&members),
        Ok(vec![COMMIT_FAILED; 5]),
        "a commit whose call failed says nothing certain of any member"
    );
    assert_eq!(
        logged.load(Ordering::SeqCst),
        1,
        "the engine logged the one commit of the group before its call failed"
    );

    // What the caller was not told: the answers of the same commands
    // applied one after the other on stores that did not fail.
    let expected = trio.sequentially(&commands);
    assert_eq!(
        expected
            .iter()
            .map(|applied| (applied.committed_now(), applied.wrote()))
            .collect::<Vec<_>>(),
        [
            (true, true),
            (true, true),
            (false, true),
            (true, true),
            (true, true)
        ],
        "four commits and the receipt of one rejection"
    );
    assert!(matches!(
        expected[2].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_))
    ));

    // The group is durable: on the connection that failed, on a
    // connection of its own, and in an image of the file as it stands.
    let committed = trio.faulted.store.snapshot().expect("healthy snapshot");
    assert_ne!(committed, before);
    trio.same_state();
    assert_eq!(trio.image("after-the-error"), committed);

    // The reconciliation the uncertain answer calls for.
    trio.reconcile(&commands, &expected);

    // Presented again while commits still fail: every member is
    // recognised, so nothing is staged and no commit is attempted.
    let rows = tables(&trio.faulted_path);
    assert_eq!(
        trio.faulted.store.apply_group(&members),
        Ok(recognised(&expected)),
        "recognised member by member, with the outcome of its receipt"
    );
    assert_eq!(logged.load(Ordering::SeqCst), 1, "no second commit");
    assert_eq!(tables(&trio.faulted_path), rows, "no second effect");
    assert_eq!(trio.sequentially(&commands), recognised(&expected));
    trio.same_state();

    // The same after the file was closed and opened again.
    heal(&mut trio.faulted.store);
    let Trio {
        directory,
        faulted,
        faulted_path,
        reference,
        ..
    } = trio;
    drop(faulted);
    let mut reopened = SqliteStore::open(&faulted_path).expect("opened again");
    assert_eq!(reopened.try_snapshot().expect("decodes"), committed);
    for (command, applied) in commands.iter().zip(&expected) {
        assert_eq!(
            reopened.established(operation(command)),
            Ok(Some(outcome(applied)))
        );
        assert_eq!(
            reopened.resolve_and_fence(operation(command)),
            Resolved {
                outcome: outcome(applied),
                fenced_now: false,
            }
        );
    }
    assert_eq!(
        reopened.apply_group(&members),
        Ok(recognised(&expected)),
        "recognised after the restart too"
    );
    assert_eq!(reopened.try_snapshot().expect("decodes"), committed);
    assert_eq!(
        reopened.try_snapshot().expect("decodes"),
        reference.store.snapshot().expect("healthy snapshot"),
        "one admission and one release each, as on the store that never failed"
    );
    assert_eq!(tables(&faulted_path), rows);
    drop(reopened);
    drop(reference);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

/// The same outcome for `apply`: one command, one transaction, a commit
/// that is durable and returns an error. A command the store refuses has
/// no commit of its own; the commit that fails is the one of its receipt.
#[test]
fn a_command_whose_durable_commit_returns_an_error_is_reconciled_without_a_second_effect() {
    let mut trio = Trio::new("apply");
    let prefix = trio.pair(1);
    trio.everywhere(&prefix);

    let mut commands = trio.pair(2).to_vec();
    commands.push(trio.stale(8));
    let logged = fail_logged_commits(&mut trio.faulted.store);
    let mut expected = Vec::new();
    for (command, commits) in commands.iter().zip(1u32..) {
        let before = trio.faulted.store.snapshot().expect("healthy snapshot");
        assert_eq!(
            trio.faulted.store.apply(command),
            COMMIT_FAILED,
            "a commit whose call failed says nothing certain"
        );
        assert_eq!(
            logged.load(Ordering::SeqCst),
            commits,
            "the engine logged one commit for this command"
        );
        let applied = trio.sequentially(std::slice::from_ref(command));
        assert!(applied[0].wrote(), "{applied:?}");
        let committed = trio.faulted.store.snapshot().expect("healthy snapshot");
        assert_ne!(committed, before);
        assert!(
            COMMIT_FAILED
                .unknown_cause()
                .is_some_and(UnknownCause::attempt_may_have_committed),
            "the cause of a durable commit whose call failed says it may have committed"
        );
        trio.same_state();
        assert_eq!(trio.image(&format!("after-error-{commits}")), committed);
        trio.reconcile(std::slice::from_ref(command), &applied);

        let rows = tables(&trio.faulted_path);
        assert_eq!(
            trio.faulted.store.apply(command),
            recognised(&applied)[0],
            "recognised with the outcome of its receipt"
        );
        assert_eq!(logged.load(Ordering::SeqCst), commits, "no second commit");
        assert_eq!(tables(&trio.faulted_path), rows, "no second effect");
        assert_eq!(
            trio.sequentially(std::slice::from_ref(command)),
            recognised(&applied)
        );
        expected.extend(applied);
    }
    assert_eq!(
        expected
            .iter()
            .map(|applied| applied.committed_now())
            .collect::<Vec<_>>(),
        [true, true, false],
        "an admission, its release and a rejection"
    );
    assert!(matches!(
        expected[2].reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(_))
    ));

    // The same after the file was closed and opened again.
    heal(&mut trio.faulted.store);
    let committed = trio.faulted.store.snapshot().expect("healthy snapshot");
    let rows = tables(&trio.faulted_path);
    let Trio {
        directory,
        faulted,
        faulted_path,
        reference,
        ..
    } = trio;
    drop(faulted);
    let mut reopened = SqliteStore::open(&faulted_path).expect("opened again");
    assert_eq!(reopened.try_snapshot().expect("decodes"), committed);
    for (command, applied) in commands.iter().zip(&expected) {
        assert_eq!(
            reopened.established(operation(command)),
            Ok(Some(outcome(applied)))
        );
        assert_eq!(
            reopened.resolve_and_fence(operation(command)),
            Resolved {
                outcome: outcome(applied),
                fenced_now: false,
            }
        );
        assert_eq!(
            reopened.apply(command),
            recognised(std::slice::from_ref(applied))[0]
        );
    }
    assert_eq!(reopened.try_snapshot().expect("decodes"), committed);
    assert_eq!(tables(&faulted_path), rows);
    drop(reopened);
    drop(reference);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

/// A session Open of `client_id`, numbered `n` in the epoch of the fixture.
fn opening(
    world: &World<SqliteStore>,
    n: u64,
    client_id: &[u8],
    expected: Option<SessionGuard>,
) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(world.epoch, n),
            action: SessionAction::Open {
                client_id: SharedBytes::copy_from(client_id, 1024).expect("a client id"),
                expected,
                clean_start: false,
                expiry: SessionExpiry::Never,
            },
        }))
        .expect("a valid lifecycle recipe"),
        payload: None,
    }
}

/// Lot 14, slice 2: the mixed open group of the runtime (a fresh open
/// refused at capacity and a detached resume committed, in one
/// `apply_group`, `MSessionOpenBatch` `reach-mixed-capacity`) on a real
/// SQLite store whose durable commit returns an error. Both members are
/// answered `PendingOrUnknown`, so what the owner knows is not what the
/// store decided: the refusal has its receipt and the resume is
/// committed. Each operation is then resolved from its receipt, to the
/// outcome a store that never failed gave, nothing is fenced, the
/// members presented again are recognised, and the same holds after the
/// file was closed and opened again.
#[test]
fn a_mixed_open_group_whose_durable_commit_returns_an_error_is_resolved_from_its_receipts() {
    // The three sessions of the fixture fill the table.
    let mut limits = fixture_limits();
    limits.max_sessions = 3;
    let mut trio = Trio::with_limits("mixed-open", limits);
    let before = trio.faulted.store.snapshot().expect("healthy snapshot");
    assert_eq!(before.sessions.len(), 3, "the session table is full");

    let resumed = trio.reference.b;
    let commands = vec![
        opening(&trio.reference, 101, b"l14-fresh", None),
        opening(
            &trio.reference,
            102,
            b"p1-b",
            Some(SessionGuard {
                session: resumed,
                opened_by: None,
            }),
        ),
    ];
    let members: Vec<&Command> = commands.iter().collect();

    let logged = fail_logged_commits(&mut trio.faulted.store);
    assert_eq!(
        trio.faulted.store.apply_group(&members),
        Ok(vec![COMMIT_FAILED; 2]),
        "the owner is told nothing certain of either member"
    );
    assert_eq!(logged.load(Ordering::SeqCst), 1, "one logged commit");

    // What the store decided, as stores that did not fail answer it.
    let expected = trio.sequentially(&commands);
    assert!(
        matches!(
            expected[0].reply(),
            StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::SessionCapacityExceeded
            ))
        ) && !expected[0].committed_now()
            && expected[0].wrote(),
        "the fresh open is refused at capacity, with its receipt: {:?}",
        expected[0]
    );
    assert!(
        matches!(
            expected[1].reply(),
            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                SessionChange::Opened {
                    session,
                    session_present: true,
                    retired: None,
                    ..
                }
            ))) if session == resumed
        ) && expected[1].committed_now(),
        "the detached session resumes: {:?}",
        expected[1]
    );

    // The group is durable although its call failed.
    let committed = trio.faulted.store.snapshot().expect("healthy snapshot");
    assert_ne!(committed, before, "the resume and the receipt are written");
    assert_eq!(committed.sessions.len(), 3, "no session beyond capacity");
    trio.same_state();
    assert_eq!(trio.image("after-the-error"), committed);

    // Each member resolved from its receipt: the refusal stays a refusal,
    // the resume is a commit, nothing is fenced and nothing is written.
    trio.reconcile(&commands, &expected);

    // Presented again while commits still fail: recognised, no commit.
    let rows = tables(&trio.faulted_path);
    assert_eq!(
        trio.faulted.store.apply_group(&members),
        Ok(recognised(&expected))
    );
    assert_eq!(logged.load(Ordering::SeqCst), 1, "no second commit");
    assert_eq!(tables(&trio.faulted_path), rows, "no second effect");

    // The same after the file was closed and opened again.
    heal(&mut trio.faulted.store);
    let Trio {
        directory,
        faulted,
        faulted_path,
        reference,
        ..
    } = trio;
    drop(faulted);
    let mut reopened = SqliteStore::open(&faulted_path).expect("opened again");
    assert_eq!(reopened.try_snapshot().expect("decodes"), committed);
    for (command, applied) in commands.iter().zip(&expected) {
        assert_eq!(
            reopened.resolve_and_fence(operation(command)),
            Resolved {
                outcome: outcome(applied),
                fenced_now: false,
            },
            "resolved from its receipt after the restart"
        );
    }
    assert_eq!(reopened.apply_group(&members), Ok(recognised(&expected)));
    assert_eq!(
        reopened.try_snapshot().expect("decodes"),
        reference.store.snapshot().expect("healthy snapshot")
    );
    assert_eq!(tables(&faulted_path), rows);
    drop(reopened);
    drop(reference);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

/// A store with its message clock at `at(0)`, for expiring admissions.
fn expiring_world(name: &str) -> (PathBuf, World<SqliteStore>) {
    use mqttiumd_lab::store::retained_conformance::expiry::at;
    use mqttiumd_store_api::SessionClockReading;
    let path = fresh_directory(name).join("store.sqlite");
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("a store"),
        fixture_limits(),
    );
    let now = at(0);
    world
        .store
        .checkpoint_session_clock(
            None,
            SessionClockReading {
                domain: now.domain,
                tick: now.tick,
            },
        )
        .expect("the clock");
    (path, world)
}

/// A retained QoS 2 admission of `sequence` with no target, alive for
/// one second from `at(0)`.
fn expiring_retained(world: &World<SqliteStore>, sequence: u64, packet: u16) -> Command {
    use mqttiumd_contract::capacity::References;
    use mqttiumd_contract::message_expiry::{
        ExpiringAdmission, ExpiringPublication, MessageExpiry,
    };
    use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
    use mqttiumd_lab::store::retained_conformance::expiry::at;
    let plain = world.admission(sequence, packet, b"payload", &[]);
    let mut canonical = Vec::new();
    plain
        .recipe
        .get()
        .encode_canonical(&mut canonical)
        .expect("encoded");
    let Ok(Recipe::AdmitPublication(mut admission)) = Recipe::decode_canonical(&canonical, 16, 256)
    else {
        panic!("an admission")
    };
    admission.retain = true;
    admission.costs.references = References::new(1);
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ExpiringPublication(ExpiringPublication {
            admission: ExpiringAdmission::Qos12(RetainedPublication {
                admission,
                retain_targets: RetainMask::EMPTY,
            }),
            expiry: MessageExpiry {
                observed: at(0),
                interval: 1,
            },
        }))
        .expect("well formed"),
        payload: plain.payload,
    }
}

/// After a durable commit whose call failed and a retry the store
/// recognises, the store still says that something can expire, and its
/// sweep removes the retained value at its deadline.
fn the_durable_expiring_commit_is_swept(world: &mut World<SqliteStore>) {
    use mqttiumd_lab::store::retained_conformance::expiry::at;
    assert_eq!(
        world.store.try_snapshot().expect("decodes").retained.len(),
        1
    );
    assert!(
        world.store.has_expiring_publications(),
        "a durable expiring publication is reported as nothing to expire"
    );
    let swept = world.store.expire_messages(at(1), None, 4).expect("swept");
    assert_eq!(swept.retained_removed, 1);
    assert!(
        world
            .store
            .try_snapshot()
            .expect("decodes")
            .retained
            .is_empty()
    );
}

#[test]
fn an_expiring_commit_that_is_durable_and_whose_call_failed_is_still_swept() {
    let (_path, mut world) = expiring_world("expiring-apply");
    assert!(!world.store.has_expiring_publications());
    let command = expiring_retained(&world, 1, 1);
    fail_logged_commits(&mut world.store);
    assert_eq!(world.store.apply(&command), COMMIT_FAILED);
    heal(&mut world.store);
    let retried = world.store.apply(&command);
    assert!(!retried.wrote(), "recognised: {retried:?}");
    the_durable_expiring_commit_is_swept(&mut world);
}

#[test]
fn an_expiring_group_that_is_durable_and_whose_call_failed_is_still_swept() {
    let (_path, mut world) = expiring_world("expiring-group");
    assert!(!world.store.has_expiring_publications());
    let expiring = expiring_retained(&world, 1, 1);
    let plain = world.admission(2, 2, b"payload", &[world.b]);
    let members = [&expiring, &plain];
    fail_logged_commits(&mut world.store);
    assert_eq!(
        world.store.apply_group(&members),
        Ok(vec![COMMIT_FAILED; 2])
    );
    heal(&mut world.store);
    let retried = world.store.apply_group(&members).expect("a group");
    assert!(
        retried.iter().all(|applied| !applied.wrote()),
        "{retried:?}"
    );
    the_durable_expiring_commit_is_swept(&mut world);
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

/// A page of a policy purge whose commit is durable and whose call
/// returns an error is never answered as a deferral: a deferral says that
/// nothing was written, the same page is then sent again and finds
/// nothing to remove, and the removals the commit made would reach no
/// one. The answer is the store's failure.
#[test]
fn a_purge_page_whose_durable_commit_returns_an_error_is_not_a_deferral() {
    let directory = fresh_directory("purge");
    let path = directory.join("store.sqlite");
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("a store"),
        fixture_limits(),
    );
    let admission = world.admission(1, 1, b"payload", &[world.b, world.c]);
    assert!(world.store.apply(&admission).wrote());
    let scope = mqttiumd_store_api::PurgeScope::All;
    let logged = fail_logged_commits(&mut world.store);
    let answer = world
        .store
        .purge_unreadable(&ReadsNothing, &scope, None, 64);
    heal(&mut world.store);
    assert_eq!(logged.load(Ordering::SeqCst), 1, "the page committed");
    let again = world
        .store
        .purge_unreadable(&ReadsNothing, &scope, None, 64)
        .expect("a page");
    assert!(again.removed.is_empty(), "the commit was not durable");
    assert_eq!(
        answer.map(|page| page.removed.len()),
        Err(mqttiumd_store_api::ReadError::Io),
        "a durable purge answered as something else than a failure"
    );
    let _ = std::fs::remove_dir_all(&directory);
}

/// A store with one publication queued for two targets, and its state.
fn queued_for_two(path: &Path) -> (World<SqliteStore>, DurableState) {
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(path, incarnation, limits).expect("a store"),
        fixture_limits(),
    );
    let admission = world.admission(1, 1, b"payload", &[world.b, world.c]);
    assert!(world.store.apply(&admission).wrote());
    let state = world.store.snapshot().expect("healthy snapshot");
    assert_eq!(state.obligations.len(), 2);
    (world, state)
}

/// The page that purges everything, as the broker asks for it; its count
/// of removals.
fn purge_all(store: &mut SqliteStore) -> Result<usize, mqttiumd_store_api::ReadError> {
    let scope = mqttiumd_store_api::PurgeScope::All;
    store
        .purge_unreadable(&ReadsNothing, &scope, None, 64)
        .map(|page| {
            assert!(!page.more);
            page.removed.len()
        })
}

/// Bounds the pages of the file; the bound in force. Zero only reads it.
fn page_bound(store: &SqliteStore, pages: i64) -> i64 {
    store
        .conn
        .query_row(&format!("PRAGMA max_page_count = {pages}"), [], |row| {
            row.get(0)
        })
        .expect("the bound")
}

/// From here `change` (`DELETE ON obligations`) takes pages the file may not
/// take, until the trigger `grows` is dropped or the bound this returns is
/// set again.
fn no_room_for(store: &SqliteStore, change: &str) -> i64 {
    store
        .conn
        .execute_batch(&format!(
            "CREATE TABLE ballast (bytes BLOB);
             CREATE TRIGGER grows AFTER {change}
             BEGIN INSERT INTO ballast VALUES (zeroblob(1000000)); END;"
        ))
        .expect("the trigger");
    let room = page_bound(store, 0);
    let pages: i64 = store
        .conn
        .query_row("PRAGMA page_count", [], |row| row.get(0))
        .expect("the pages");
    assert_eq!(page_bound(store, pages), pages);
    room
}

/// A page of a policy purge the engine refuses for want of room while it
/// stages the removals (`SQLITE_FULL`, here from the bound on the pages of
/// the file) wrote nothing: it is a deferral, and the same page removes
/// the same copies once there is room, once. A statement or the metadata
/// row refused as invalid is no deferral.
#[test]
fn a_purge_page_refused_for_want_of_room_before_its_commit_is_a_deferral() {
    use mqttiumd_store_api::ReadError;
    let directory = fresh_directory("purge-room");
    let path = directory.join("store.sqlite");
    let (mut world, queued) = queued_for_two(&path);
    let store = &mut world.store;
    let room = no_room_for(store, "DELETE ON obligations");
    store.begin_policy_purge();
    for _ in 0..2 {
        assert_eq!(purge_all(store), Err(ReadError::Unavailable));
        assert!(store.policy_purging(), "a deferred page keeps the fence");
        assert_eq!(store.snapshot().expect("healthy snapshot"), queued);
    }
    page_bound(store, room);
    // A refusal that says the rows are wrong ends the run, whether a
    // removal or the metadata row meets it.
    for table in ["DELETE ON obligations", "UPDATE ON meta"] {
        store
            .conn
            .execute_batch(&format!(
                "DROP TRIGGER grows;
                 CREATE TRIGGER grows BEFORE {table}
                 BEGIN SELECT RAISE(ABORT, 'injected'); END;"
            ))
            .expect("the trigger");
        assert_eq!(purge_all(store), Err(ReadError::InvalidData), "{table}");
        assert_eq!(store.snapshot().expect("healthy snapshot"), queued);
    }
    store
        .conn
        .execute_batch("DROP TRIGGER grows; DROP TABLE ballast;")
        .expect("dropped");
    assert_eq!(purge_all(store), Ok(2));
    assert!(!store.policy_purging());
    assert_eq!(purge_all(store), Ok(0));
    let purged = store.snapshot().expect("healthy snapshot");
    assert!(purged.obligations.is_empty() && purged.payloads.is_empty());
    assert_eq!(accounts_match_what_is_held(&purged), Ok(()));
    drop(world);
    let reopened = SqliteStore::open(&path).expect("opened again");
    assert_eq!(reopened.try_snapshot().expect("decodes"), purged);
    drop(reopened);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

/// The same when it is the `COMMIT` that finds no room, as on a full
/// medium: the commit record is the last thing the engine writes, so none
/// is in the log, and the file opened again holds both copies. A clock
/// checkpoint refused there is submitted again as well. The engine
/// opens its log through no link, so no file stands for a full medium: run
/// on demand, `strace` answering `ENOSPC` to every write of that log:
///
/// ```text
/// strace -f -qq -o /dev/null -P "$TMPDIR/mqttiumd-full-log/full.sqlite-wal" \
///     -e trace=write,pwrite64 -e inject=write,pwrite64:error=ENOSPC \
///     <the test binary> --ignored --exact \
///     commit_error_tests::a_purge_page_whose_commit_finds_no_room_is_a_deferral
/// ```
#[ignore = "on demand, under strace: every write of the log answers ENOSPC"]
#[test]
fn a_purge_page_whose_commit_finds_no_room_is_a_deferral() {
    let directory = std::env::temp_dir().join("mqttiumd-full-log");
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a temporary directory");
    let (roomy, full) = (
        directory.join("store.sqlite"),
        directory.join("full.sqlite"),
    );
    let (world, queued) = queued_for_two(&roomy);
    drop(world);
    std::fs::rename(&roomy, &full).expect("renamed");
    let mut store = SqliteStore::open(&full).expect("opened on a full log");
    store.begin_policy_purge();
    let tx = store.conn.unchecked_transaction().expect("a transaction");
    tx.execute_batch("CREATE TABLE ballast (bytes BLOB)")
        .expect("staged");
    assert_eq!(
        tx.commit()
            .expect_err("the log is full")
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::DiskFull),
        "the engine names the want of room at the commit"
    );
    for _ in 0..2 {
        assert_eq!(
            purge_all(&mut store),
            Err(mqttiumd_store_api::ReadError::Unavailable)
        );
        assert!(store.policy_purging(), "a deferred page keeps the fence");
        assert_eq!(
            store.checkpoint_session_clock(queued.session_clock, clock_reading(1)),
            Err(mqttiumd_store_api::ReadError::Unavailable)
        );
        assert_eq!(store.try_snapshot().expect("decodes"), queued);
    }
    drop(store);
    std::fs::rename(&full, &roomy).expect("renamed");
    let mut reopened = SqliteStore::open(&roomy).expect("opened with room");
    assert_eq!(reopened.try_snapshot().expect("decodes"), queued);
    assert_eq!(purge_all(&mut reopened), Ok(2));
    let purged = reopened.try_snapshot().expect("decodes");
    assert!(purged.obligations.is_empty());
    assert_eq!(accounts_match_what_is_held(&purged), Ok(()));
    drop(reopened);
    std::fs::remove_dir_all(directory).expect("cleanup");
}

/// The same two answers for a page of the message-expiry sweep: refused
/// for want of room before its commit it wrote nothing, and the same page
/// is swept once there is room; one whose commit is durable and whose
/// call returns an error is no deferral.
#[test]
fn an_expiry_page_is_deferred_only_when_nothing_was_written() {
    use mqttiumd_lab::store::retained_conformance::expiry::at;
    use mqttiumd_store_api::ReadError;
    let (_path, mut world) = expiring_world("expiry-room");
    let command = expiring_retained(&world, 1, 1);
    assert!(world.store.apply(&command).wrote());
    let store = &mut world.store;
    let held = store.snapshot().expect("healthy snapshot");
    let room = no_room_for(store, "DELETE ON retained");
    for _ in 0..2 {
        assert_eq!(
            store.expire_messages(at(1), None, 4),
            Err(ReadError::Unavailable)
        );
        assert_eq!(store.snapshot().expect("healthy snapshot"), held);
        assert!(store.has_expiring_publications());
    }
    page_bound(store, room);
    store
        .conn
        .execute_batch("DROP TRIGGER grows; DROP TABLE ballast;")
        .expect("dropped");
    let logged = fail_logged_commits(store);
    let answer = store.expire_messages(at(1), None, 4);
    heal(store);
    assert_eq!(logged.load(Ordering::SeqCst), 1, "the page committed");
    assert_eq!(answer, Err(ReadError::Io));
    let swept = store.snapshot().expect("healthy snapshot");
    assert!(swept.retained.is_empty() && swept.payloads.is_empty());
}

/// The reading of the session clock `seconds` after its start.
fn clock_reading(seconds: u64) -> mqttiumd_store_api::SessionClockReading {
    let now = mqttiumd_lab::store::retained_conformance::expiry::at(seconds);
    mqttiumd_store_api::SessionClockReading {
        domain: now.domain,
        tick: now.tick,
    }
}

/// A clock checkpoint names the anchor it expects and is answered by the
/// anchor held, so the next one settles whatever became of it. Refused for
/// want of room before its commit, or rolled back by its commit, it left
/// the clock where it was, and the next one moves it. Durable although its
/// call returned an error, it is what the next one is answered. Only a
/// clock that cannot be read is no such refusal.
#[test]
fn a_clock_checkpoint_refused_or_undecided_is_settled_by_the_next_one() {
    use mqttiumd_store_api::{ReadError, SessionClockAnchor};
    let (_path, mut world) = expiring_world("clock-room");
    let store = &mut world.store;
    let anchor = |seconds| {
        let reading = clock_reading(seconds);
        SessionClockAnchor {
            reading,
            logical: reading.tick,
        }
    };
    let held = |store: &SqliteStore| store.snapshot().expect("healthy snapshot").session_clock;
    let ask = |store: &mut SqliteStore, expected, seconds| {
        store.checkpoint_session_clock(Some(anchor(expected)), clock_reading(seconds))
    };
    let room = no_room_for(store, "UPDATE ON session_clock");
    for seconds in 1..3 {
        assert_eq!(ask(store, 0, seconds), Err(ReadError::Unavailable));
        assert_eq!(held(store), Some(anchor(0)));
    }
    page_bound(store, room);
    store
        .conn
        .execute_batch("DROP TRIGGER grows; DROP TABLE ballast;")
        .expect("dropped");

    store
        .conn
        .commit_hook(Some(|| true))
        .expect("the callback is installed");
    assert_eq!(ask(store, 0, 3), Err(ReadError::Unavailable));
    store
        .conn
        .commit_hook(None::<fn() -> bool>)
        .expect("the callback is removed");
    assert_eq!(held(store), Some(anchor(0)));
    assert_eq!(ask(store, 0, 4), Ok(anchor(4)));

    let logged = fail_logged_commits(store);
    assert_eq!(ask(store, 4, 5), Err(ReadError::Unavailable));
    heal(store);
    assert_eq!(logged.load(Ordering::SeqCst), 1, "the anchor is durable");
    assert_eq!(ask(store, 4, 6), Ok(anchor(5)));
    assert_eq!(ask(store, 5, 6), Ok(anchor(6)));

    store
        .conn
        .execute("DELETE FROM session_clock", [])
        .expect("deleted");
    assert_eq!(ask(store, 6, 7), Err(ReadError::InvalidData));
}

/// Maintenance is sent again only for what can pass by itself: no room, or
/// a file another connection holds when the transaction begins. A file
/// that may only be read, a statement the engine cannot run and a page it
/// cannot read would refuse the same request for ever: the answer is an
/// error that is no deferral.
#[test]
fn maintenance_waits_only_for_what_can_pass_by_itself() {
    use mqttiumd_lab::store::retained_conformance::expiry::at;
    use mqttiumd_store_api::ReadError;
    use rusqlite::ffi;
    let (path, mut world) = expiring_world("for-good");
    let queued = world.admission(1, 1, b"queued", &[world.b]);
    assert!(world.store.apply(&queued).wrote());
    let value = expiring_retained(&world, 2, 2);
    assert!(world.store.apply(&value).wrote());
    let store = &mut world.store;
    let held = store.snapshot().expect("healthy snapshot");
    store.begin_policy_purge();
    let ask = |store: &mut SqliteStore| {
        [
            store
                .checkpoint_session_clock(held.session_clock, clock_reading(1))
                .err(),
            store.expire_messages(at(1), None, 4).err(),
            purge_all(store).err(),
        ]
    };
    let mut answers = Vec::new();

    let holder = rusqlite::Connection::open(&path).expect("a second connection");
    holder.execute_batch("BEGIN IMMEDIATE").expect("held");
    answers.push(("held", ask(store)));
    holder.execute_batch("ROLLBACK").expect("released");

    let query_only = |store: &SqliteStore, on: bool| {
        store
            .conn
            .pragma_update(None, "query_only", on)
            .expect("the setting");
    };
    query_only(store, true);
    answers.push(("read only", ask(store)));
    query_only(store, false);

    for (name, change) in [
        ("clock", "UPDATE ON session_clock"),
        ("sweep", "DELETE ON retained"),
        ("purge", "DELETE ON obligations"),
    ] {
        store
            .conn
            .execute_batch(&format!(
                "CREATE TRIGGER breaks_{name} BEFORE {change}
                 BEGIN SELECT no_such_function(); END;"
            ))
            .expect("the trigger");
    }
    answers.push(("no such function", ask(store)));
    store
        .conn
        .execute_batch(
            "DROP TRIGGER breaks_clock; DROP TRIGGER breaks_sweep; DROP TRIGGER breaks_purge;",
        )
        .expect("dropped");

    for (name, code) in [
        ("full", ffi::SQLITE_FULL),
        ("unreadable page", ffi::SQLITE_IOERR_READ),
    ] {
        let met = store.transact(|_, _| {
            Err::<(), Abort<()>>(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None).into())
        });
        let Txn::ReadFailed(error) = met else {
            panic!("the statement failed");
        };
        let answer = store.page_refused(UnknownCause::Read(error));
        answers.push((name, [Some(answer); 3]));
    }

    assert_eq!(store.snapshot().expect("healthy snapshot"), held);
    let (waits, ends) = (Some(ReadError::Unavailable), Some(ReadError::Io));
    assert_eq!(
        answers,
        [
            ("held", [waits; 3]),
            ("read only", [ends; 3]),
            ("no such function", [ends; 3]),
            ("full", [waits; 3]),
            ("unreadable page", [ends; 3]),
        ]
    );
    assert_eq!(ask(store), [None; 3]);
}
