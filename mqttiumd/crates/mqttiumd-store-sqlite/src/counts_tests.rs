//! The counts of the stored sessions and routes are those of the file, and
//! an operation does not count the rows to know them. The sessions that the
//! store remembers it has checked are sessions of the file.

use std::path::PathBuf;

use mqttiumd_contract::command::{FrozenRecipe, UpdateSubscriptions};
use mqttiumd_contract::outcome::StoreReply;
use mqttiumd_contract::pubsub::{
    GrantedSubscriptionChange, MAX_SUBSCRIPTIONS, SubscriptionOptions,
};
use mqttiumd_contract::session::{
    SessionAction, SessionEndReason, SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_lab::store::conformance::{World, fixture_limits, operation_id};
use rusqlite::StatementStatus;

use super::counts::{ROUTES, SESSIONS, Stored, settled};
use super::*;

/// A store of the fixture, three sessions and two routes of one topic, in
/// a directory removed when the test ends, passed or failed.
struct Bench {
    world: World<SqliteStore>,
    sequence: u64,
    scratch: Scratch,
}

struct Scratch(PathBuf);

impl Scratch {
    fn database(&self) -> PathBuf {
        self.0.join("store.sqlite")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Bench {
    fn new(name: &str, max_sessions: usize) -> Self {
        let limits = Limits {
            max_sessions,
            receipt_slots: ReceiptLimit::of(8192),
            ..fixture_limits()
        };
        Self::of(name, limits)
    }

    fn of(name: &str, limits: Limits) -> Self {
        let scratch = Scratch(
            std::env::temp_dir().join(format!("mqttiumd-counts-{name}-{}", std::process::id())),
        );
        let _ = std::fs::remove_dir_all(&scratch.0);
        std::fs::create_dir_all(&scratch.0).expect("test directory");
        let world = World::with_limits(
            &|incarnation, limits| {
                SqliteStore::create(&scratch.database(), incarnation, limits).expect("new store")
            },
            limits,
        );
        Self {
            world,
            sequence: 0,
            scratch,
        }
    }

    fn operation(&mut self) -> OperationId {
        self.sequence += 1;
        operation_id(self.world.epoch, self.sequence)
    }

    /// The session of `client`, as the file has it.
    fn guard(&self, client: &[u8]) -> Option<SessionGuard> {
        self.world
            .store
            .conn
            .query_row(
                "SELECT id,opened_by FROM sessions WHERE client_id=?1",
                [client],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .expect("sessions")
            .map(|(id, opened_by): (Vec<u8>, Option<Vec<u8>>)| SessionGuard {
                session: SessionId::from_be_slice(&id).expect("identity"),
                opened_by: opened_by.map(|id| OperationId::from_be_slice(&id).expect("identity")),
            })
    }

    fn open(
        &mut self,
        client: &[u8],
        expected: Option<SessionGuard>,
        clean_start: bool,
    ) -> Command {
        let operation = self.operation();
        lifecycle(
            operation,
            SessionAction::Open {
                client_id: SharedBytes::copy_from(client, 1024).expect("fits"),
                expected,
                clean_start,
                expiry: SessionExpiry::Never,
            },
        )
    }

    fn close(&mut self, guard: SessionGuard) -> Command {
        let operation = self.operation();
        lifecycle(
            operation,
            SessionAction::Close {
                guard,
                reason: SessionEndReason::Disconnect,
            },
        )
    }

    /// The first page of the queue of `session`: it has no message.
    fn read(&self, session: SessionId) {
        let page = self.world.store.read_work(session, None, 1).expect("page");
        assert!(page.items.as_slice().is_empty() && page.next.is_none());
    }

    /// The sessions that the store remembers it has checked, once other
    /// connections' commits are taken into account. Each must be in the file.
    fn checked(&mut self, after: &str) -> usize {
        let store = &mut self.world.store;
        let caches = store.caches.get_mut();
        caches.sync(&store.conn).expect("sync");
        for &session in &caches.work_verified {
            let stored = session_row(&store.conn, session).expect("session");
            assert!(stored.is_some(), "{session:?} has ended, after {after}");
        }
        caches.work_verified.len()
    }

    /// Each topic subscribed or unsubscribed by `session`.
    fn update(&mut self, session: SessionId, changes: &[(&str, bool)]) -> Command {
        let changes: Vec<GrantedSubscriptionChange> = changes
            .iter()
            .map(|&(topic, granted)| GrantedSubscriptionChange {
                topic: SharedBytes::copy_from(topic.as_bytes(), 1024).expect("fits"),
                granted: granted.then_some(Qos::AtLeastOnce),
                options: SubscriptionOptions::DEFAULT,
            })
            .collect();
        let route_revision = read_meta(&self.world.store.conn)
            .expect("meta")
            .route_revision;
        command(Recipe::UpdateSubscriptions(UpdateSubscriptions {
            operation: self.operation(),
            session,
            session_revision: Revision::new(1),
            route_revision,
            changes: BoundedVec::from_slice(&changes, 64).expect("bounded"),
        }))
    }

    /// Commits `sql` on another connection.
    fn outside(&self, sql: &str) {
        Connection::open(self.scratch.database())
            .expect("raw writer")
            .execute_batch(sql)
            .expect("outside write");
    }

    /// Requires each count, when known once other connections' commits are
    /// taken into account, to be that of the file. Which ones are known.
    fn exact(&mut self, after: &str) -> [bool; 2] {
        let store = &mut self.world.store;
        let caches = store.caches.get_mut();
        caches.sync(&store.conn).expect("sync");
        let counts = [caches.sessions, caches.routes];
        let tables = [
            "SELECT count(*) FROM sessions WHERE state=1",
            "SELECT count(*) FROM routes",
        ];
        let mut known = [false; 2];
        for ((count, table), known) in counts.into_iter().zip(tables).zip(&mut known) {
            let rows: i64 = store
                .conn
                .query_row(table, [], |row| row.get(0))
                .expect("count");
            *known = count != Stored::default();
            if *known {
                assert_eq!(count, Stored::known(rows as u64), "{table} after {after}");
            }
        }
        known
    }

    /// The runs and the steps so far of the two statements that count.
    fn counting(&self) -> [[i32; 2]; 2] {
        [SESSIONS, ROUTES].map(|sql| {
            let statement = self.world.store.conn.prepare_cached(sql).expect("cached");
            [StatementStatus::Run, StatementStatus::VmStep]
                .map(|status| statement.get_status(status))
        })
    }
}

fn command(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

fn lifecycle(operation: OperationId, action: SessionAction) -> Command {
    command(Recipe::SessionLifecycle(SessionLifecycle {
        operation,
        action,
    }))
}

fn refused_for(applied: Applied, reason: RejectReason) {
    assert_eq!(
        applied.reply(),
        StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
    );
}

/// Makes the next commit durable while its call fails, then lets the
/// commits return what the engine returns again.
#[cfg(feature = "kill-points")]
fn undecided(store: &mut SqliteStore, run: impl FnOnce(&mut SqliteStore)) {
    store
        .conn
        .wal_hook(Some(
            |_wal: &mut rusqlite::hooks::Wal, _frames: std::ffi::c_int| {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
                    None,
                ))
            },
        ))
        .expect("installed");
    run(store);
    store
        .conn
        .wal_hook(None::<fn(&mut rusqlite::hooks::Wal, std::ffi::c_int) -> rusqlite::Result<()>>)
        .expect("removed");
}

#[test]
fn a_settled_count_is_exact_or_not_known() {
    assert_eq!(settled(1, 1, true), Some(2));
    assert_eq!(settled(1, -1, true), Some(0));
    assert_eq!(settled(0, -1, true), None, "impossible");
    assert_eq!(settled(2, 1, false), None, "undecided");
    assert_eq!(settled(2, 0, false), Some(2));
}

/// Sessions opened, replaced and closed, topics subscribed and
/// unsubscribed, by single commands, by groups some members of which are
/// refused, by administration, on a medium that fails, by commits whose
/// call fails, and by another connection: after each step a count that is
/// known is the count of the file.
#[test]
fn a_known_count_is_that_of_the_file_after_any_operation() {
    const CLIENTS: [&[u8]; 9] = [
        b"p1-producer",
        b"p1-b",
        b"p1-c",
        b"d",
        b"e",
        b"f",
        b"g",
        b"h",
        b"i",
    ];
    const TOPICS: [&str; 5] = ["t/1", "t/2", "t/3", "t/4", "t/5"];
    let mut bench = Bench::new("random", 7);
    let mut random = 0x9e37_79b9_7f4a_7c15u64;
    let mut below = move |bound: usize| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % bound as u64) as usize
    };
    let (mut known, mut checked) = ([0usize; 2], 0);
    let (mut committed, mut refused, mut mixed_groups) = (0, 0, 0);
    let steps = 900;
    for step in 0..steps {
        let count = match below(4) {
            0 => 2 + below(4),
            _ => 1,
        };
        let commands: Vec<Command> = (0..count)
            .map(|_| {
                let client = CLIENTS[below(CLIENTS.len())];
                match (bench.guard(client), below(6)) {
                    (Some(guard), 0) => bench.close(guard),
                    (Some(guard), 1..=3) => {
                        let first = below(TOPICS.len());
                        let changes = [
                            (TOPICS[first], below(3) > 0),
                            (TOPICS[(first + 1) % TOPICS.len()], below(3) > 0),
                        ];
                        bench.update(guard.session, &changes)
                    }
                    (guard, _) => bench.open(client, guard, below(2) == 0),
                }
            })
            .collect();
        let members: Vec<&Command> = commands.iter().collect();
        // One page read before the step, and one after it, which was asked for
        // before: its session may have ended.
        let [before, late] = [0; 2].map(|_| bench.guard(CLIENTS[below(CLIENTS.len())]));
        if let Some(guard) = before {
            bench.read(guard.session);
        }
        let kind = match below(12) {
            0 => {
                let client = CLIENTS[below(CLIENTS.len())];
                let command = match bench.guard(client) {
                    Some(guard) if below(2) == 0 => AdminCommand::DeleteSession {
                        session: guard.session,
                    },
                    Some(guard) => AdminCommand::AddRoute {
                        topic: TOPICS[below(TOPICS.len())].as_bytes().to_vec(),
                        session: guard.session,
                        qos: Qos::AtLeastOnce,
                    },
                    None => AdminCommand::CreateSession {
                        client_id: client.to_vec(),
                    },
                };
                let _ = bench.world.store.admin(command);
                "an administration command"
            }
            1 => {
                bench.world.store.set_durability(Durability::Failing);
                let replies = bench.world.store.apply_group(&members).expect("bounded");
                assert!(replies.iter().all(|applied| !applied.committed_now()));
                bench.world.store.set_durability(Durability::Available);
                "a failing medium"
            }
            2 => {
                bench.outside(match below(3) {
                    0 => "DELETE FROM routes WHERE topic=CAST('t/1' AS BLOB)",
                    1 => {
                        "INSERT INTO routes(topic,position,session,qos) \
                         SELECT CAST('t/out' AS BLOB), \
                                unhex(printf('%016x',(SELECT count(*) FROM routes)+1000)),id,1 \
                         FROM sessions WHERE NOT EXISTS \
                             (SELECT 1 FROM routes WHERE topic=CAST('t/out' AS BLOB)) LIMIT 1"
                    }
                    _ => {
                        "INSERT OR IGNORE INTO sessions(id,revision,state,expiry,client_id) \
                         SELECT unhex(printf('%016x',1<<40)),unhex(printf('%016x',1)),1,1, \
                                CAST('outside' AS BLOB)"
                    }
                });
                "a commit of another connection"
            }
            #[cfg(feature = "kill-points")]
            3 => {
                undecided(&mut bench.world.store, |store| {
                    store.apply_group(&members).expect("bounded");
                });
                "an undecided commit"
            }
            _ => {
                let replies = bench.world.store.apply_group(&members).expect("bounded");
                let written = replies.iter().filter(|a| a.committed_now()).count();
                committed += written;
                refused += replies.len() - written;
                mixed_groups += usize::from(written > 0 && written < replies.len());
                "commands"
            }
        };
        if let Some(guard) = late {
            bench.read(guard.session);
        }
        checked += bench.checked(&format!("step {step}, {kind}"));
        let now = bench.exact(&format!("step {step}, {kind}"));
        for (known, now) in known.iter_mut().zip(now) {
            *known += usize::from(now);
        }
    }
    // The walk went through what it is for.
    assert!(known.iter().all(|&n| n > steps / 3), "known {known:?}");
    assert!(checked > steps, "{checked} sessions checked, all steps");
    assert!(committed > 200, "{committed} committed");
    assert!(refused > 50, "{refused} refused");
    assert!(mixed_groups > 10, "{mixed_groups} groups with both");
}

/// Clients come with a clean start, read their queue and leave: the store
/// remembers those that stay, and none of the others.
#[test]
fn a_session_that_ended_is_not_remembered() {
    let mut bench = Bench::new("remembered", 8);
    bench.read(bench.world.b);
    for n in 0..40u32 {
        let client = format!("clean-{}", n % 2);
        let open = bench.open(client.as_bytes(), None, true);
        assert!(bench.world.store.apply(&open).committed_now());
        let first = bench.guard(client.as_bytes()).expect("open");
        bench.read(first.session);
        // The same client again, with a clean start: the session is another.
        let open = bench.open(client.as_bytes(), Some(first), true);
        assert!(bench.world.store.apply(&open).committed_now());
        let second = bench.guard(client.as_bytes()).expect("open");
        assert_ne!(first.session, second.session);
        bench.read(second.session);
        assert_eq!(bench.checked("a clean start"), 2, "client {n}");
        let close = bench.close(second);
        assert!(bench.world.store.apply(&close).committed_now());
        // A page asked for before the end.
        bench.read(second.session);
        assert_eq!(bench.checked("an end"), 1, "client {n}");
    }
}

/// Sessions created and deleted by administration count for the next
/// client session.
#[test]
fn a_session_of_administration_counts_for_the_next_client_session() {
    let mut bench = Bench::new("admin", 5);
    let first = bench.open(b"client-1", None, false);
    assert!(bench.world.store.apply(&first).committed_now());
    assert_eq!(bench.exact("a session"), [true, false]);
    let created = bench.world.store.admin(AdminCommand::CreateSession {
        client_id: b"by-admin".to_vec(),
    });
    let Ok(AdminDone::SessionCreated { session, .. }) = created else {
        panic!("{created:?}");
    };
    assert_eq!(bench.exact("administration"), [true, false]);
    let second = bench.open(b"client-2", None, false);
    refused_for(
        bench.world.store.apply(&second),
        RejectReason::SessionCapacityExceeded,
    );
    assert_eq!(
        bench
            .world
            .store
            .admin(AdminCommand::DeleteSession { session }),
        Ok(AdminDone::SessionDeleted)
    );
    let third = bench.open(b"client-2", None, false);
    assert!(bench.world.store.apply(&third).committed_now());
}

/// Rows of another connection above a limit are counted, refuse as rows of
/// the store do, and are not taken for an exact count; once they are gone
/// the operation is accepted.
#[test]
fn rows_of_another_connection_above_a_limit_refuse() {
    let mut bench = Bench::new("above", 8);
    let session = bench.world.b;
    let warm = bench.open(b"client", None, false);
    assert!(bench.world.store.apply(&warm).committed_now());
    let warm = bench.update(session, &[("t/1", true)]);
    assert!(bench.world.store.apply(&warm).committed_now());
    assert_eq!(bench.exact("both used"), [true, true]);

    bench.outside(&format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{MAX_SUBSCRIPTIONS}) \
         INSERT INTO routes(topic,position,session,qos) \
         SELECT CAST(printf('out/%d',i) AS BLOB),zeroblob(8),(SELECT max(id) FROM sessions),1 FROM n; \
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20) \
         INSERT INTO sessions(id,revision,state,expiry,client_id) \
         SELECT unhex(printf('%016x',(1<<40)+i)),unhex(printf('%016x',1)),1,1, \
                CAST(printf('out-%d',i) AS BLOB) FROM n;"
    ));
    let route = bench.update(session, &[("t/2", true)]);
    refused_for(
        bench.world.store.apply(&route),
        RejectReason::CapacityExceeded(Resource::References),
    );
    let open = bench.open(b"other", None, false);
    refused_for(
        bench.world.store.apply(&open),
        RejectReason::SessionCapacityExceeded,
    );
    assert_eq!(bench.exact("counts stopped at their bound"), [false; 2]);

    bench.outside(
        "DELETE FROM routes WHERE topic>=CAST('out/' AS BLOB) AND topic<CAST('out0' AS BLOB); \
         DELETE FROM sessions WHERE client_id>=CAST('out-' AS BLOB) \
             AND client_id<CAST('out.' AS BLOB);",
    );
    let route = bench.update(session, &[("t/2", true)]);
    assert!(bench.world.store.apply(&route).committed_now());
    let open = bench.open(b"other", None, false);
    assert!(bench.world.store.apply(&open).committed_now());
    assert_eq!(bench.exact("both counted again"), [true; 2]);
}

/// With 100 sessions of a route each and with 4,000, the operations after
/// the first count no row: sessions opened and closed, topics subscribed
/// and unsubscribed, alone and in a group, and opens refused at the limit.
#[test]
fn an_operation_counts_no_stored_row() {
    for stored in [100usize, 4_000] {
        // The three sessions of the fixture, and room for ten more.
        let mut bench = Bench::new(&format!("cost-{stored}"), stored + 13);
        bench.outside(&format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<{stored}) \
             INSERT INTO sessions(id,revision,state,expiry,client_id) \
             SELECT unhex(printf('%016x',(1<<40)+i)),unhex(printf('%016x',1)),1,1, \
                    CAST(printf('stored-%d',i) AS BLOB) FROM n; \
             INSERT INTO routes(topic,position,session,qos) \
             SELECT CAST('stored/'||hex(id) AS BLOB),zeroblob(8),id,1 FROM sessions \
             WHERE id>unhex(printf('%016x',1<<40));"
        ));
        let session = bench.world.b;
        // The opening of the store may count with the same statements.
        let opened = bench.counting();
        let first = bench.open(b"new-0", None, false);
        assert!(bench.world.store.apply(&first).committed_now());
        let first = bench.update(session, &[("t/1", true)]);
        assert!(bench.world.store.apply(&first).committed_now());
        let counted = bench.counting();
        for ([runs, steps], [runs_before, steps_before]) in counted.into_iter().zip(opened) {
            assert_eq!(runs - runs_before, 1, "the first operation counts once");
            let steps = steps - steps_before;
            assert!(steps > i32::try_from(stored).expect("small"), "{steps}");
        }

        for round in 1..5 {
            let commands = [
                bench.open(format!("new-{round}").as_bytes(), None, false),
                bench.open(format!("group-{round}").as_bytes(), None, false),
                bench.update(session, &[("t/2", round % 2 == 0), ("t/3", round % 2 == 1)]),
            ];
            assert!(bench.world.store.apply(&commands[0]).committed_now());
            let replies = bench
                .world
                .store
                .apply_group(&[&commands[1], &commands[2]])
                .expect("bounded");
            assert!(replies.iter().all(Applied::committed_now), "{replies:?}");
        }
        // Nine opened: the tenth reaches the limit.
        let last = bench.open(b"last", None, false);
        assert!(bench.world.store.apply(&last).committed_now());
        for _ in 0..3 {
            let over = bench.open(b"over", None, false);
            refused_for(
                bench.world.store.apply(&over),
                RejectReason::SessionCapacityExceeded,
            );
        }
        let guard = bench.guard(b"new-0").expect("open");
        let close = bench.close(guard);
        assert!(bench.world.store.apply(&close).committed_now());
        let again = bench.open(b"over", None, false);
        assert!(bench.world.store.apply(&again).committed_now());
        assert_eq!(bench.counting(), counted, "{stored} sessions stored");
        assert_eq!(bench.exact("the operations"), [true; 2]);
    }
}

/// A new subscriber reads those the filter has already only if there is a
/// limit to them: as many as the sessions are never too many.
#[test]
fn the_subscribers_of_a_filter_are_counted_for_a_limit_only() {
    for (max_route_targets, runs) in [(8, 0), (7, 2)] {
        let limits = Limits {
            max_route_targets,
            ..fixture_limits()
        };
        assert_eq!(limits.max_sessions, 8);
        let mut bench = Bench::of(&format!("subscribers-{max_route_targets}"), limits);
        for session in [bench.world.b, bench.world.c] {
            let subscribe = bench.update(session, &[("one", true)]);
            assert!(bench.world.store.apply(&subscribe).committed_now());
        }
        let conn = &bench.world.store.conn;
        let count = conn.prepare_cached(pubsub::SUBSCRIBERS).expect("cached");
        assert_eq!(
            count.get_status(StatementStatus::Run),
            runs,
            "{max_route_targets} for 8 sessions"
        );
    }
}
