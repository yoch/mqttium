//! The sessions of a message to many are read together, and a session that
//! may not receive it is seen as when each was read alone.

use mqttiumd_contract::command::{Costs, FrozenRecipe};
use mqttiumd_contract::outcome::StoreReply;
use mqttiumd_contract::wide::{MIN_WIDE_TARGETS, WideAdmit, WideMessage, WideTarget, WideTargets};
use mqttiumd_lab::store::conformance::{World, fixture_limits};
use mqttiumd_lab::store::ownership_conformance::open_command;
use rusqlite::trace::{TraceEvent, TraceEventCodes};

use super::*;

/// The sessions of the store, and the receivers of the widest message.
pub(super) const RECEIVERS: u64 = 5_000;
/// The last session of the fixture, which others follow.
const FIXTURE: u64 = 3;

/// The statements that a connection runs.
pub(super) struct Statements(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl Statements {
    pub(super) fn of(store: &mut SqliteStore) -> Self {
        let run = Self(std::sync::Arc::default());
        let sink = run.0.clone();
        let traced = store.conn.trace_v2(
            TraceEventCodes::SQLITE_TRACE_PROFILE,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Profile(statement, _) = event {
                    sink.lock().expect("sink").push(statement.sql().to_string());
                }
            }),
        );
        traced.expect("traced");
        run
    }

    /// How many of them had `part` in their text, then none.
    pub(super) fn take(&self, part: &str) -> usize {
        let run = self.drain();
        run.iter().filter(|sql| sql.contains(part)).count()
    }

    fn drain(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().expect("sink"))
    }
}

pub(super) struct Bench {
    pub(super) world: World<SqliteStore>,
    sequence: u64,
    directory: std::path::PathBuf,
}

impl Drop for Bench {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

impl Bench {
    /// A store whose active sessions are numbered from 1 to [`RECEIVERS`].
    pub(super) fn new(name: &str) -> Self {
        let directory =
            std::env::temp_dir().join(format!("mqttiumd-targets-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("test directory");
        let limits = Limits {
            budget: Budget::of(1 << 30),
            references: Shares::of(8 * RECEIVERS),
            exchange_slots: ExchangeSlots::new(256),
            receipt_slots: ReceiptLimit::of(8192),
            max_sessions: RECEIVERS as usize + 1,
            max_targets_per_admission: RECEIVERS as usize,
            ..fixture_limits()
        };
        let world = World::with_limits(
            &|incarnation, limits| {
                SqliteStore::create(&directory.join("store.sqlite"), incarnation, limits)
                    .expect("new store")
            },
            limits,
        );
        let bench = Self {
            world,
            sequence: 0,
            directory,
        };
        let conn = &bench.world.store.conn;
        let transaction = conn.unchecked_transaction().expect("begin");
        for number in FIXTURE + 1..=RECEIVERS {
            conn.prepare_cached(
                "INSERT INTO sessions (id, revision, state, expiry, client_id) \
                 SELECT ?1, revision, state, expiry, ?1 FROM sessions WHERE id=?2",
            )
            .and_then(|mut insert| insert.execute([number.to_be_bytes(), FIXTURE.to_be_bytes()]))
            .expect("a session");
        }
        conn.prepare_cached("UPDATE meta SET next_session=?1")
            .and_then(|mut update| update.execute([(RECEIVERS + 1).to_be_bytes()]))
            .expect("the next session");
        transaction.commit().expect("commit");
        bench.world.store.caches.borrow_mut().clear();
        bench
    }

    /// A message to `receivers`, after the sessions were forgotten.
    pub(super) fn message(&mut self, receivers: impl Iterator<Item = u64> + Clone) -> Command {
        self.forget();
        self.sequence += 1;
        let packet = u16::try_from(self.sequence).expect("few messages");
        let listed: Vec<_> = receivers.clone().map(SessionId::new).collect();
        if listed.len() < MIN_WIDE_TARGETS {
            return (self.world).admission(self.sequence, packet, b"listed", &listed);
        }
        let command = self.world.admission(self.sequence, packet, b"wide", &[]);
        let Recipe::AdmitPublication(admit) = command.recipe.get() else {
            unreachable!("an admission")
        };
        let targets = WideTargets::pack(receivers.map(|session| WideTarget {
            session: SessionId::new(session),
            session_revision: Revision::new(1),
            effective_qos: Qos::AtLeastOnce,
            retain: false,
        }))
        .expect("in order");
        let recipe = Recipe::WideAdmit(WideAdmit {
            operation: admit.operation,
            request: admit.request,
            publication: admit.publication,
            source: admit.source,
            route_revision: admit.route_revision,
            qos: admit.qos,
            retain: false,
            message: WideMessage {
                topic: admit.topic.clone(),
                payload: admit.payload,
                costs: Costs {
                    references: References::new(targets.len() as u64),
                    ..admit.costs
                },
                targets,
            },
        });
        Command {
            recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
            payload: command.payload,
            digest: None,
        }
    }

    fn forget(&self) {
        self.world.store.caches.borrow_mut().active_sessions.clear();
    }

    fn execute(&self, sql: &str, session: u64) {
        let changed = self.world.store.conn.execute(sql, [session.to_be_bytes()]);
        assert_eq!(changed.expect("a session"), 1);
    }

    fn copies(&self) -> i64 {
        self.world
            .store
            .conn
            .query_row("SELECT count(*) FROM obligations", [], |row| row.get(0))
            .expect("count")
    }
}

#[test]
fn the_sessions_of_a_message_are_read_together() {
    let mut bench = Bench::new("together");
    let message = bench.message(1..=RECEIVERS);
    let run = Statements::of(&mut bench.world.store);
    assert!(bench.world.store.apply(&message).committed_now());
    let reads = run.take("FROM sessions");
    assert_eq!(bench.copies(), RECEIVERS as i64);
    // 256 sessions a reading, and that of the producer.
    assert!(reads <= 21, "{reads} reads of the sessions");
}

/// What is wrong with a session, what the store answers, and what makes it
/// so. The four checks of a session: it is there, active, at the revision
/// that the message names, and its columns agree.
const WRONG: [(&str, bool, &str); 5] = [
    ("gone", true, "DELETE FROM sessions WHERE id=?1"),
    ("ended", true, "UPDATE sessions SET state=2 WHERE id=?1"),
    (
        "of another revision",
        true,
        "UPDATE sessions SET revision=x'0000000000000002' WHERE id=?1",
    ),
    (
        "with a deadline and no detachment",
        false,
        "UPDATE sessions SET deadline=x'0000000000000002' WHERE id=?1",
    ),
    (
        "in an unknown state",
        false,
        "UPDATE sessions SET state=9 WHERE id=?1",
    ),
];

#[test]
fn one_wrong_receiver_stops_the_message_wherever_it_is() {
    for (wrong, refused, sql) in WRONG {
        // The first of a reading, inside one, its last, the last of all.
        for session in [1 + 256, 300, 2 * 256, RECEIVERS] {
            let mut bench = Bench::new("wrong");
            let message = bench.message(1..=RECEIVERS);
            bench.execute(sql, session);
            let answer = bench.world.store.apply(&message).reply();
            if refused {
                assert_eq!(
                    answer,
                    StoreReply::Outcome(StoreOutcome::RejectedCertain(
                        RejectReason::PreconditionFailed
                    )),
                    "session {session} is {wrong}"
                );
            } else {
                assert!(
                    !matches!(
                        answer,
                        StoreReply::Outcome(
                            StoreOutcome::Committed(_) | StoreOutcome::RejectedCertain(_)
                        )
                    ),
                    "session {session} is {wrong}: {answer:?}"
                );
            }
            assert_eq!(bench.copies(), 0, "session {session} is {wrong}");
        }
    }
}

#[test]
fn a_wrong_session_that_does_not_receive_the_message_does_not_stop_it() {
    for (_, _, sql) in WRONG {
        let mut bench = Bench::new("other");
        let message = bench.message((1..=RECEIVERS).filter(|&session| session != 300));
        bench.execute(sql, 300);
        assert!(bench.world.store.apply(&message).committed_now());
        assert_eq!(bench.copies(), RECEIVERS as i64 - 1);
    }
}

/// The sessions between those of a message cost no more than reading its own
/// one by one: a reading that meets few is not followed by another.
#[test]
fn a_message_to_few_of_the_sessions_does_not_read_them_all() {
    let mut bench = Bench::new("sparse");
    // One session of 20 receives the message, then one of 2.
    for (apart, most) in [(20, 700), (2, 5_300)] {
        let message = bench.message((1..=RECEIVERS).step_by(apart));
        let run = Statements::of(&mut bench.world.store);
        assert!(bench.world.store.apply(&message).committed_now());
        let run = run.drain();
        let count = |sql: &str| run.iter().filter(|one| *one == sql).count();
        let (alone, together) = (count(SESSION), count(target_sessions::SESSIONS));
        assert!(together > 0);
        // A reading stops at 256 rows.
        assert!(
            alone + 256 * together <= most,
            "{alone} alone, {together} together"
        );
    }
}

/// A command that opens or ends a session empties the cache, also for those
/// after it in the same transaction, which see what it did.
#[test]
fn a_message_after_a_change_of_a_session_in_one_transaction() {
    let mut bench = Bench::new("group");
    let message = bench.message(1..=RECEIVERS);
    let open = open_command(bench.world.epoch, 100, b"another", None, None, true, None);
    let run = Statements::of(&mut bench.world.store);
    let applied = bench.world.store.apply_group(&[&open, &message]);
    let applied = applied.expect("a group");
    let reads = run.take("FROM sessions");
    assert!(applied.iter().all(Applied::committed_now), "{applied:?}");
    assert_eq!(bench.copies(), RECEIVERS as i64);
    // As above, and those of the command that opens the session.
    assert!(reads <= 25, "{reads} reads of the sessions");
}
