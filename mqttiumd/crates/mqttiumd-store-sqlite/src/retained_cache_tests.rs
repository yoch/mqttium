//! The retained inventory a connection keeps answers as a cold read of the
//! same file would: over its read budget, with an entry the reader refuses,
//! with a damaged session row, and when a statement it relies on does not
//! do what it says. Each test drives the cached store and, where it says
//! so, a store reopened before every command on a twin file.
use super::*;
use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::command::{
    AdmitPublication, Costs, DeliveryCause, FrozenRecipe, PayloadRef, Source, Target, TargetVec,
    UpdateSubscriptions,
};
use mqttiumd_contract::ids::{
    DeliveryId, ExchangeGeneration, ExchangeId, LogicalOwnerId, PayloadId, PayloadSeq, RequestId,
    RequestSeq,
};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions};
use mqttiumd_contract::retained::{RetainMask, RetainedPublication, ReplaySubscriptions};
use mqttiumd_lab::store::conformance::{
    INCARNATION, World, fixture_limits, operation_id, publication_id,
};

const OWNER: LogicalOwnerId = LogicalOwnerId::new(0);
/// The fixture producer's client identifier.
const PRODUCER_CLIENT: &[u8] = b"p1-producer";

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "mqttiumd-retained-cache-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("temp dir");
        Self(path)
    }

    fn db(&self, name: &str) -> PathBuf {
        self.0.join(format!("{name}.sqlite"))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Resets the inventory read budget when a test ends, even on a failure.
struct BudgetGuard;

impl Drop for BudgetGuard {
    fn drop(&mut self) {
        retained::set_inventory_budget_for_test(None);
    }
}

#[derive(Clone, Copy)]
struct Ids {
    epoch: RunEpoch,
    producer: SessionId,
    b: SessionId,
    c: SessionId,
}

fn roomy() -> Limits {
    Limits {
        payload_bytes: PayloadBytes::new(1 << 20),
        references: References::new(1024),
        exchange_slots: ExchangeSlots::new(256),
        receipt_slots: ReceiptSlots::new(1024),
        ..fixture_limits()
    }
}

fn create(path: &Path, limits: Limits) -> (SqliteStore, Ids) {
    let World {
        store,
        producer,
        b,
        c,
        epoch,
        ..
    } = World::with_limits(
        &|incarnation, limits| SqliteStore::create(path, incarnation, limits).expect("create"),
        limits,
    );
    (
        store,
        Ids {
            epoch,
            producer,
            b,
            c,
        },
    )
}

fn reopen<'a>(store: &'a mut Option<SqliteStore>, path: &Path) -> &'a mut SqliteStore {
    drop(store.take());
    store.insert(SqliteStore::open(path).expect("reopen"))
}

fn route(store: &SqliteStore) -> Revision {
    store.snapshot().expect("snapshot").route_revision
}

fn payload_id(ids: Ids, seq: u64) -> PayloadId {
    PayloadId::new(INCARNATION, ids.epoch, OWNER, PayloadSeq::new(seq))
}

/// A retained admission whose operation, publication, payload and exchange
/// generation are all `seq`; each target is `(session, revision)`.
fn retained_admission(
    ids: Ids,
    route_revision: Revision,
    seq: u64,
    topic: &[u8],
    payload: &[u8],
    targets: &[(SessionId, u64)],
    qos: Qos,
) -> Command {
    let publication = publication_id(ids.epoch, seq);
    let length = PayloadBytes::new(payload.len() as u64);
    let refs = targets.len() as u64 + u64::from(!payload.is_empty());
    let items: Vec<Target> = targets
        .iter()
        .zip(0u32..)
        .map(|(&(session, revision), index)| Target {
            delivery: DeliveryId { publication, index },
            session,
            session_revision: Revision::new(revision),
            effective_qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        })
        .collect();
    let recipe = Recipe::RetainedPublication(RetainedPublication {
        admission: AdmitPublication {
            operation: operation_id(ids.epoch, seq),
            request: RequestId::new(INCARNATION, ids.epoch, OWNER, RequestSeq::new(seq)),
            publication,
            source: Source {
                session: ids.producer,
                session_revision: Revision::new(1),
                packet_id: InboundPacketId::new(((seq % 60_000) + 1) as u16).expect("nz"),
                exchange: ExchangeId {
                    session: ids.producer,
                    generation: ExchangeGeneration::new(seq),
                },
            },
            route_revision,
            qos,
            retain: true,
            topic: SharedBytes::copy_from(topic, 4096).expect("fits"),
            payload: PayloadRef {
                id: payload_id(ids, seq),
                length,
            },
            costs: Costs {
                payload_bytes: length,
                references: References::new(refs),
                exchange_slots: ExchangeSlots::new(u64::from(qos == Qos::ExactlyOnce)),
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: TargetVec::from_slice(&items, items.len().max(1)).expect("fits"),
        },
        retain_targets: RetainMask::EMPTY,
    });
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("valid"),
        payload: Some(SharedBytes::copy_from(payload, 4096).expect("fits")),
    }
}

fn retained(ids: Ids, route_revision: Revision, seq: u64, topic: &[u8], payload: &[u8]) -> Command {
    retained_admission(
        ids,
        route_revision,
        seq,
        topic,
        payload,
        &[],
        Qos::AtLeastOnce,
    )
}

fn subscribe(
    ids: Ids,
    route_revision: Revision,
    seq: u64,
    first_publication: u64,
    session: SessionId,
    filters: &[&[u8]],
) -> Command {
    let changes: Vec<GrantedSubscriptionChange> = filters
        .iter()
        .map(|filter| GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(filter, 4096).expect("fits"),
            granted: Some(Qos::AtLeastOnce),
            options: SubscriptionOptions::DEFAULT,
        })
        .collect();
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ReplaySubscriptions(ReplaySubscriptions {
            update: UpdateSubscriptions {
                operation: operation_id(ids.epoch, seq),
                session,
                session_revision: Revision::new(1),
                route_revision,
                changes: BoundedVec::from_slice(&changes, 8).expect("fits"),
            },
            first_publication: publication_id(ids.epoch, first_publication),
        }))
        .expect("valid"),
        payload: None,
    }
}

fn limit_exceeded() -> Applied {
    Applied::unknown(UnknownCause::Read(ReadError::LimitExceeded))
}

/// The logical charge the cold inventory reader puts on one retained row.
fn row_charge(topic: &[u8]) -> usize {
    256 + topic.len() + PRODUCER_CLIENT.len()
}

// --- Finding 1: the inventory read budget -------------------------------

/// Three rows cost three charges, one more than the budget allows: the
/// write that crosses it commits (it read two rows), and every later
/// retained write, clear or replay must refuse the read as a cold reader
/// does, on a warm handle, inside a group and after a reopen.
#[test]
fn retained_inventory_over_its_read_budget_is_refused_warm_grouped_and_reopened() {
    let dir = Dir::new("budget");
    let _budget = BudgetGuard;
    let topics: [&[u8]; 4] = [b"b/1", b"b/2", b"b/3", b"b/4"];
    retained::set_inventory_budget_for_test(Some(ReadBudget {
        max_bytes: 2 * row_charge(topics[0]),
        ..ReadBudget::SNAPSHOT
    }));

    // Warm handle.
    let path = dir.db("warm");
    let (store, ids) = create(&path, roomy());
    let mut store = Some(store);
    let warm = store.as_mut().expect("store");
    let rev = route(warm);
    for (seq, topic) in (1..=3).zip(topics) {
        assert!(
            warm.apply(&retained(ids, rev, seq, topic, b"v")).committed_now(),
            "write {seq} reads at most two rows"
        );
    }
    assert!(warm.caches.get_mut().retained.is_some(), "the cache is warm");
    let new_topic = retained(ids, rev, 4, topics[3], b"v");
    assert_eq!(warm.apply(&new_topic), limit_exceeded(), "new topic");
    let overwrite = retained(ids, rev, 5, topics[0], b"w");
    assert_eq!(warm.apply(&overwrite), limit_exceeded(), "overwrite");
    let clear = retained(ids, rev, 6, topics[1], b"");
    assert_eq!(warm.apply(&clear), limit_exceeded(), "clear");
    let replay = subscribe(ids, rev, 7, 100_000, ids.c, &[b"b/+"]);
    assert_eq!(warm.apply(&replay), limit_exceeded(), "replay");
    for command in [&new_topic, &overwrite, &clear, &replay] {
        assert_eq!(warm.established(command.recipe.operation()), Ok(None));
    }

    // Reopened handle: the cold read refuses the same commands.
    let cold = reopen(&mut store, &path);
    for command in [&new_topic, &overwrite, &clear, &replay] {
        assert_eq!(cold.apply(command), limit_exceeded(), "reopened");
    }

    // Same group: the member after the crossing write reads three rows.
    let path = dir.db("group");
    let (mut grouped, ids) = create(&path, roomy());
    let rev = route(&grouped);
    for (seq, topic) in (1..=2).zip(topics) {
        assert!(
            grouped
                .apply(&retained(ids, rev, seq, topic, b"v"))
                .committed_now()
        );
    }
    let crossing = retained(ids, rev, 3, topics[2], b"v");
    let after = retained(ids, rev, 4, topics[3], b"v");
    let replay = subscribe(ids, rev, 5, 100_000, ids.c, &[b"b/+"]);
    let replies = grouped
        .apply_group(&[&crossing, &after, &replay])
        .expect("group");
    assert!(replies[0].committed_now(), "the crossing write commits");
    assert_eq!(replies[1], limit_exceeded(), "next member");
    assert_eq!(replies[2], limit_exceeded(), "replay member");
    let state = grouped.snapshot().expect("snapshot");
    assert_eq!(state.retained.len(), 3);
}

// --- Finding 2: replay plans copy topics before the reference check -----

use mqttiumd_contract::outcome::StoreReply;
use mqttiumd_lab::store::conformance::accounts_match_what_is_held;

fn rejected(reason: RejectReason) -> StoreReply {
    StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
}

/// Clears the replay plan measurement when a test ends.
struct PlanGuard;

impl Drop for PlanGuard {
    fn drop(&mut self) {
        let _ = retained::take_replay_plan_topic_bytes_for_test();
    }
}

/// Eight overlapping filters select every retained topic up to eight
/// times; the replay needs more references than remain and is refused.
/// Planning it must not copy the selected topic bytes.
#[test]
fn replay_refused_for_references_copies_no_topic_bytes() {
    let dir = Dir::new("plans");
    let _plans = PlanGuard;
    let path = dir.db("store");
    let (mut store, ids) = create(
        &path,
        Limits {
            references: References::new(16),
            ..roomy()
        },
    );
    let rev = route(&store);
    let long = "x".repeat(200);
    let topics: Vec<Vec<u8>> = (0..4).map(|k| format!("a/{long}{k}").into_bytes()).collect();
    for (seq, topic) in (1..).zip(&topics) {
        assert!(
            store
                .apply(&retained(ids, rev, seq, topic, b"v"))
                .committed_now()
        );
    }
    let filters: [&[u8]; 8] = [
        b"#",
        b"a/#",
        b"a/+",
        b"+/+",
        b"+/#",
        b"a/+/#",
        b"+/+/#",
        topics[0].as_slice(),
    ];
    let replay = subscribe(ids, rev, 10, 100_000, ids.c, &filters);
    let _ = retained::take_replay_plan_topic_bytes_for_test();
    let reply = store.apply(&replay);
    assert_eq!(
        reply.reply(),
        rejected(RejectReason::CapacityExceeded(Resource::References))
    );
    assert_eq!(
        retained::take_replay_plan_topic_bytes_for_test(),
        Some(0),
        "29 planned replays of 4 topics must not own copies of their topics"
    );

    // The same replay with room for every reference still replays each
    // selected topic once per matching filter.
    let path = dir.db("roomy");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    for (seq, topic) in (1..).zip(&topics) {
        assert!(
            store
                .apply(&retained(ids, rev, seq, topic, b"v"))
                .committed_now()
        );
    }
    let replay = subscribe(ids, rev, 10, 100_000, ids.c, &filters);
    assert!(store.apply(&replay).committed_now());
    let state = store.snapshot().expect("snapshot");
    let replayed: Vec<_> = state
        .obligations
        .values()
        .filter(|o| o.target == ids.c)
        .collect();
    assert_eq!(replayed.len(), 7 * 4 + 1);
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

// --- Finding 3: an entry the cold reader refuses ------------------------

/// A typed retained admission can name a topic with a wildcard. The cold
/// inventory reader refuses such a row as invalid data, so installing it
/// would leave every later retained operation of a reopened store unable
/// to read the inventory while the warm cache went on. It is refused
/// before anything is written, and the store goes on on both handles.
#[test]
fn retained_topic_the_inventory_reader_refuses_is_never_installed() {
    let dir = Dir::new("wildcard");
    let path = dir.db("store");
    let (store, ids) = create(&path, roomy());
    let mut store = Some(store);
    let warm = store.as_mut().expect("store");
    let rev = route(warm);
    assert!(
        warm.apply(&retained(ids, rev, 1, b"w/0", b"v"))
            .committed_now()
    );
    for (seq, topic) in [(2, b"w/+".as_slice()), (3, b"w/#".as_slice())] {
        let wildcard = retained(ids, rev, seq, topic, b"v");
        let reply = warm.apply(&wildcard);
        assert_eq!(
            reply.reply(),
            rejected(RejectReason::PreconditionFailed),
            "typed recipe with topic {topic:?}"
        );
        assert!(reply.wrote(), "the rejection is durable");
    }
    let next = retained(ids, rev, 4, b"w/1", b"v");
    assert!(warm.apply(&next).committed_now(), "warm handle goes on");
    let state = warm.snapshot().expect("snapshot");
    assert_eq!(
        state.retained.keys().cloned().collect::<Vec<_>>(),
        [b"w/0".to_vec(), b"w/1".to_vec()]
    );

    let cold = reopen(&mut store, &path);
    let after = retained(ids, rev, 5, b"w/2", b"v");
    assert!(cold.apply(&after).committed_now(), "reopened handle goes on");
    let replay = subscribe(ids, rev, 6, 100_000, ids.c, &[b"w/#"]);
    assert!(cold.apply(&replay).committed_now());
    assert_eq!(cold.snapshot().expect("snapshot").retained.len(), 3);
}

// --- Finding 4: a client identifier nobody needs ------------------------

use mqttiumd_lab::store::conformance::{admission_in, altered};

/// A damaged client identifier on the source session does not hide the
/// certain rejection of a stale source revision: the cold path never read
/// that column for a revision check.
#[test]
fn stale_source_revision_is_rejected_despite_an_unreadable_client_id() {
    let dir = Dir::new("client-id");
    let path = dir.db("store");
    let (store, ids) = create(&path, roomy());
    let mut store = Some(store);
    let warm = store.as_mut().expect("store");
    let rev = route(warm);
    // Warm the session and retained caches.
    assert!(
        warm.apply(&retained(ids, rev, 1, b"c/0", b"v"))
            .committed_now()
    );
    let oversized = vec![b'a'; MAX_CLIENT_ID_BYTES + 1];
    let raw = Connection::open(&path).expect("raw");
    raw.execute_batch("PRAGMA ignore_check_constraints = ON;")
        .expect("ignore checks");
    raw.execute(
        "UPDATE sessions SET client_id = ?1 WHERE id = ?2",
        params![oversized, ids.producer.to_be_bytes().as_slice()],
    )
    .expect("damage the client id");
    drop(raw);

    let stale = altered(
        &admission_in(ids.epoch, rev, ids.producer, 2, 2, b"x", &[ids.b]),
        |admit| admit.source.session_revision = Revision::new(99),
    );
    let reply = warm.apply(&stale);
    assert_eq!(reply.reply(), rejected(RejectReason::PreconditionFailed));
    assert!(reply.wrote());
    let stale_retained = {
        let mut bytes = Vec::new();
        retained(ids, rev, 3, b"c/0", b"w")
            .recipe
            .get()
            .encode_canonical(&mut bytes)
            .expect("encode");
        let Ok(Recipe::RetainedPublication(mut ret)) = Recipe::decode_canonical(&bytes, 64, 4096)
        else {
            panic!("not retained");
        };
        ret.admission.source.session_revision = Revision::new(99);
        Command {
            recipe: FrozenRecipe::freeze(Recipe::RetainedPublication(ret)).expect("valid"),
            payload: Some(SharedBytes::copy_from(b"w", 16).expect("fits")),
        }
    };
    let reply = warm.apply(&stale_retained);
    assert_eq!(reply.reply(), rejected(RejectReason::PreconditionFailed));
    assert!(reply.wrote());

    let raw = Connection::open(&path).expect("raw");
    raw.execute(
        "UPDATE sessions SET client_id = ?1 WHERE id = ?2",
        params![PRODUCER_CLIENT, ids.producer.to_be_bytes().as_slice()],
    )
    .expect("repair the client id");
    drop(raw);
    let cold = reopen(&mut store, &path);
    for command in [&stale, &stale_retained] {
        assert_eq!(
            cold.established(command.recipe.operation()),
            Ok(Some(StoreOutcome::RejectedCertain(
                RejectReason::PreconditionFailed
            )))
        );
    }
}

// --- Finding 5: a statement that touched no row -------------------------

fn on_file(path: &Path, sql: &str) {
    Connection::open(path)
        .expect("raw connection")
        .execute_batch(sql)
        .expect("raw statement");
}

/// A trigger makes the deletion of a retained row a no-op. The clear must
/// not be recorded as removing the row: nothing commits, the publication
/// the row still names keeps its metadata and payload, and a replay on
/// the same handle afterwards delivers it.
#[test]
fn retained_row_deletion_that_touched_nothing_commits_nothing() {
    let dir = Dir::new("ignored-delete");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    assert!(
        store
            .apply(&retained(ids, rev, 1, b"t/x", b"kept"))
            .committed_now()
    );
    let before = store.snapshot().expect("snapshot");
    on_file(
        &path,
        "CREATE TRIGGER keeps_retained BEFORE DELETE ON retained
         BEGIN SELECT RAISE(IGNORE); END;",
    );
    let clear = retained(ids, rev, 2, b"t/x", b"");
    let reply = store.apply(&clear);
    assert!(!reply.committed_now(), "clear under the fault: {reply:?}");
    assert!(!reply.wrote());
    assert_eq!(store.snapshot().expect("snapshot"), before);
    let overwrite = retained(ids, rev, 3, b"t/x", b"newer");
    assert!(!store.apply(&overwrite).committed_now());
    assert_eq!(store.snapshot().expect("snapshot"), before);
    on_file(&path, "DROP TRIGGER keeps_retained;");

    let replay = subscribe(ids, rev, 4, 100_000, ids.c, &[b"t/#"]);
    assert!(store.apply(&replay).committed_now());
    let state = store.snapshot().expect("snapshot");
    assert_eq!(
        state.publications[&publication_id(ids.epoch, 100_000)].payload,
        payload_id(ids, 1)
    );
    assert_eq!(state.payloads[&payload_id(ids, 1)].references, 2);
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

/// A trigger makes the insertion of a retained row a no-op: the write is
/// not recorded as installing it, and nothing commits.
#[test]
fn retained_row_insertion_that_touched_nothing_commits_nothing() {
    let dir = Dir::new("ignored-insert");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    assert!(
        store
            .apply(&retained(ids, rev, 1, b"t/x", b"old"))
            .committed_now()
    );
    let before = store.snapshot().expect("snapshot");
    on_file(
        &path,
        "CREATE TRIGGER drops_retained BEFORE INSERT ON retained
         BEGIN SELECT RAISE(IGNORE); END;",
    );
    let write = retained(ids, rev, 2, b"t/y", b"new");
    let reply = store.apply(&write);
    assert!(!reply.committed_now(), "write under the fault: {reply:?}");
    assert!(!reply.wrote());
    assert_eq!(store.snapshot().expect("snapshot"), before);
    on_file(&path, "DROP TRIGGER drops_retained;");
    assert!(store.apply(&write).committed_now());
    let replay = subscribe(ids, rev, 3, 100_000, ids.c, &[b"t/+"]);
    assert!(store.apply(&replay).committed_now());
    let state = store.snapshot().expect("snapshot");
    assert_eq!(state.retained.len(), 2);
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
}

// --- The zero-target shortcut -------------------------------------------

/// A non-retained admission without targets still stages its publication
/// row: a fault on that statement leaves the admission undecided.
#[test]
fn non_retained_admission_without_targets_stages_its_publication() {
    let dir = Dir::new("zero-target");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    let zero_target = altered(
        &admission_in(ids.epoch, rev, ids.producer, 1, 1, b"x", &[]),
        |admit| {
            admit.qos = Qos::AtLeastOnce;
            admit.costs.exchange_slots = ExchangeSlots::new(0);
        },
    );
    on_file(
        &path,
        "CREATE TRIGGER refuses_publications BEFORE INSERT ON publications
         BEGIN SELECT RAISE(ABORT, 'injected'); END;",
    );
    let reply = store.apply(&zero_target);
    assert!(!reply.committed_now(), "admission under the fault: {reply:?}");
    assert!(!reply.wrote());
    on_file(&path, "DROP TRIGGER refuses_publications;");
    assert!(store.apply(&zero_target).committed_now());
}
