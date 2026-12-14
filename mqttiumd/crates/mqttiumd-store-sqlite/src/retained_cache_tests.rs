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
use mqttiumd_contract::retained::{ReplaySubscriptions, RetainMask, RetainedPublication};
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
            warm.apply(&retained(ids, rev, seq, topic, b"v"))
                .committed_now(),
            "write {seq} reads at most two rows"
        );
    }
    assert!(
        warm.caches.get_mut().retained.is_some(),
        "the cache is warm"
    );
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
    let topics: Vec<Vec<u8>> = (0..4)
        .map(|k| format!("a/{long}{k}").into_bytes())
        .collect();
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
    assert!(
        cold.apply(&after).committed_now(),
        "reopened handle goes on"
    );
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
    assert!(
        !reply.committed_now(),
        "admission under the fault: {reply:?}"
    );
    assert!(!reply.wrote());
    on_file(&path, "DROP TRIGGER refuses_publications;");
    assert!(store.apply(&zero_target).committed_now());
}

// --- Missing witnesses: a cached twin against a reopened twin -----------

use mqttiumd_contract::command::{ClaimDelivery, FinishDelivery};
use mqttiumd_contract::ids::OutboundPacketId;
use mqttiumd_contract::session::{SessionAction, SessionChange, SessionExpiry, SessionLifecycle};
use mqttiumd_contract::will::{WillPublication, WillSpec};

fn release(ids: Ids, seq: u64, admitted_as: u64) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ReleaseInbound(ReleaseInbound {
            operation: operation_id(ids.epoch, seq),
            source_session: ids.producer,
            packet_id: InboundPacketId::new(((admitted_as % 60_000) + 1) as u16).expect("nz"),
            exchange: ExchangeId {
                session: ids.producer,
                generation: ExchangeGeneration::new(admitted_as),
            },
        }))
        .expect("valid"),
        payload: None,
    }
}

fn claim(ids: Ids, seq: u64, publication: u64, target: SessionId, packet: u16) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::ClaimDelivery(ClaimDelivery {
            operation: operation_id(ids.epoch, seq),
            delivery: DeliveryId {
                publication: publication_id(ids.epoch, publication),
                index: 0,
            },
            target,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(packet).expect("nz"),
        }))
        .expect("valid"),
        payload: None,
    }
}

fn finish(
    ids: Ids,
    seq: u64,
    publication: u64,
    target: SessionId,
    packet: u16,
    claimed_by: u64,
) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::FinishDelivery(FinishDelivery {
            operation: operation_id(ids.epoch, seq),
            delivery: DeliveryId {
                publication: publication_id(ids.epoch, publication),
                index: 0,
            },
            target,
            target_revision: Revision::new(1),
            packet_id: OutboundPacketId::new(packet).expect("nz"),
            claim: operation_id(ids.epoch, claimed_by),
        }))
        .expect("valid"),
        payload: None,
    }
}

/// The same commands on two files: `warm` keeps its caches, `cold` is
/// reopened before every command. Replies and durable state must agree.
struct Twin {
    _dir: Dir,
    warm: SqliteStore,
    warm_path: PathBuf,
    cold: Option<SqliteStore>,
    cold_path: PathBuf,
    ids: Ids,
}

impl Twin {
    fn new(name: &str) -> Self {
        let dir = Dir::new(name);
        let warm_path = dir.db("warm");
        let cold_path = dir.db("cold");
        let (warm, ids) = create(&warm_path, roomy());
        let (cold, cold_ids) = create(&cold_path, roomy());
        assert_eq!(
            (ids.epoch, ids.producer, ids.b, ids.c),
            (cold_ids.epoch, cold_ids.producer, cold_ids.b, cold_ids.c)
        );
        Self {
            _dir: dir,
            warm,
            warm_path,
            cold: Some(cold),
            cold_path,
            ids,
        }
    }

    fn cold(&mut self) -> &mut SqliteStore {
        reopen(&mut self.cold, &self.cold_path)
    }

    fn route(&self) -> Revision {
        route(&self.warm)
    }

    fn apply(&mut self, command: &Command) -> Applied {
        let warm = self.warm.apply(command);
        let cold = self.cold().apply(command);
        assert_eq!(warm, cold, "warm and reopened replies differ");
        warm
    }

    fn group(&mut self, commands: &[&Command]) -> Vec<Applied> {
        let warm = self.warm.apply_group(commands).expect("warm group");
        let cold = self.cold().apply_group(commands).expect("cold group");
        assert_eq!(warm, cold, "warm and reopened group replies differ");
        warm
    }

    fn on_both(&self, sql: &str) {
        on_file(&self.warm_path, sql);
        on_file(&self.cold_path, sql);
    }

    fn same_state(&mut self) -> DurableState {
        let warm = self.warm.snapshot().expect("warm snapshot");
        let cold = self.cold().snapshot().expect("cold snapshot");
        assert_eq!(warm, cold, "warm and reopened states differ");
        assert_eq!(accounts_match_what_is_held(&warm), Ok(()));
        warm
    }

    fn same_receipts(&mut self, commands: &[&Command]) {
        for command in commands {
            let operation = command.recipe.operation();
            let warm = self.warm.established(operation);
            let cold = self.cold().established(operation);
            assert_eq!(warm, cold, "receipts differ for {operation:?}");
        }
    }
}

/// An overwrite removes the old value, then a later guard (a stale target
/// revision) refuses it; a subscriber in the same group must still be
/// replayed the old value.
#[test]
fn refused_overwrite_after_removal_leaves_old_value_for_same_group_replay() {
    let mut twin = Twin::new("refused-overwrite");
    let ids = twin.ids;
    let rev = twin.route();
    let seed = retained(ids, rev, 1, b"x/1", b"old");
    assert!(twin.apply(&seed).committed_now());
    let refused = retained_admission(
        ids,
        rev,
        2,
        b"x/1",
        b"new",
        &[(ids.b, 99)],
        Qos::AtLeastOnce,
    );
    let replay = subscribe(ids, rev, 3, 100_000, ids.c, &[b"x/+"]);
    let replies = twin.group(&[&refused, &replay]);
    assert_eq!(
        replies[0].reply(),
        rejected(RejectReason::PreconditionFailed)
    );
    assert!(replies[1].committed_now());
    let state = twin.same_state();
    assert_eq!(
        state.retained[b"x/1".as_slice()].publication,
        publication_id(ids.epoch, 1)
    );
    assert_eq!(
        state.publications[&publication_id(ids.epoch, 100_000)].payload,
        payload_id(ids, 1)
    );
    let later = subscribe(ids, twin.route(), 4, 200_000, ids.b, &[b"x/1"]);
    let reply = twin.apply(&later);
    assert!(reply.committed_now(), "{reply:?}");
    let state = twin.same_state();
    assert_eq!(
        state.publications[&publication_id(ids.epoch, 200_000)].payload,
        payload_id(ids, 1)
    );
    assert_eq!(state.payloads[&payload_id(ids, 1)].references, 3);
    twin.same_receipts(&[&seed, &refused, &replay, &later]);
}

fn lifecycle(ids: Ids, seq: u64, action: SessionAction) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(Recipe::SessionLifecycle(SessionLifecycle {
            operation: operation_id(ids.epoch, seq),
            action,
        }))
        .expect("valid"),
        payload: None,
    }
}

fn will_publication(ids: Ids, route_revision: Revision, will: OperationId, seq: u64) -> Command {
    let publication = publication_id(ids.epoch, seq);
    let targets: Vec<Target> = [ids.b, ids.c]
        .into_iter()
        .zip(0u32..)
        .map(|(session, index)| Target {
            session,
            session_revision: Revision::new(1),
            delivery: DeliveryId { publication, index },
            effective_qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
        })
        .collect();
    Command {
        recipe: FrozenRecipe::freeze(Recipe::WillPublication(WillPublication {
            live_retain: Some(RetainMask::from_u16(0b10)),
            operation: operation_id(ids.epoch, seq),
            will,
            publication,
            route_revision,
            topic: SharedBytes::copy_from(b"p1/topic", 64).expect("fits"),
            payload: PayloadRef {
                id: payload_id(ids, seq),
                length: PayloadBytes::new(7),
            },
            costs: Costs {
                payload_bytes: PayloadBytes::new(7),
                references: References::new(3),
                exchange_slots: ExchangeSlots::ZERO,
                receipt_slots: ReceiptSlots::new(1),
            },
            targets: BoundedVec::from_slice(&targets, 2).expect("fits"),
        }))
        .expect("valid"),
        payload: Some(SharedBytes::copy_from(b"offline", 64).expect("fits")),
    }
}

/// A whole group is dropped by the engine after it staged a retained
/// Will: nothing of the Will may be replayed afterwards, and once the
/// fault is gone the same group commits and replays it.
#[test]
fn group_dropped_after_staging_a_retained_will_leaves_no_retained_value() {
    let mut twin = Twin::new("dropped-will");
    let ids = twin.ids;
    let expiry = SessionExpiry::OnDisconnect;
    let open = lifecycle(
        ids,
        1,
        SessionAction::OpenWillAt {
            owner: None,
            client_id: SharedBytes::copy_from(b"will-source", 64).expect("fits"),
            expected: None,
            clean_start: false,
            expiry,
            now: 0,
            will: Some(WillSpec {
                retain: true,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"p1/topic", 64).expect("fits"),
                payload: SharedBytes::copy_from(b"offline", 64).expect("fits"),
            }),
        },
    );
    let opened = twin.apply(&open);
    let StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
        SessionChange::Opened { session, .. },
    ))) = opened.reply()
    else {
        panic!("will session not opened: {opened:?}");
    };
    let guard = mqttiumd_contract::session::SessionGuard {
        session,
        opened_by: Some(open.recipe.operation()),
    };
    let end = lifecycle(
        ids,
        2,
        SessionAction::EndWill {
            guard,
            expiry,
            observed_at: 0,
            publish: true,
        },
    );
    assert!(twin.apply(&end).committed_now());
    // Raised once the Will's retained row is staged, at the next
    // publication of the group.
    twin.on_both(
        "CREATE TRIGGER drops_the_group BEFORE INSERT ON publications
         WHEN (SELECT count(*) FROM retained WHERE topic = X'70312f746f706963') = 1
         BEGIN SELECT RAISE(ROLLBACK, 'the transaction is dropped'); END;",
    );
    let rev = twin.route();
    let warming = retained(ids, rev, 3, b"w/0", b"warm");
    assert!(twin.apply(&warming).committed_now());
    assert!(twin.warm.caches.get_mut().retained.is_some(), "cache warm");
    let will = will_publication(ids, rev, open.recipe.operation(), 4);
    let next = admission_in(ids.epoch, rev, ids.producer, 5, 5, b"after", &[ids.b]);
    let before = twin.same_state();
    let replies = twin.group(&[&will, &next]);
    assert!(replies.iter().all(|reply| !reply.committed_now()));
    assert_eq!(twin.same_state(), before);
    twin.same_receipts(&[&will, &next]);
    twin.on_both("DROP TRIGGER drops_the_group;");

    let replay = subscribe(ids, twin.route(), 6, 100_000, ids.c, &[b"p1/#", b"w/#"]);
    let reply = twin.apply(&replay);
    assert!(reply.committed_now(), "{reply:?}");
    let state = twin.same_state();
    assert!(!state.retained.contains_key(b"p1/topic".as_slice()));
    assert_eq!(
        state
            .obligations
            .values()
            .filter(|o| o.target == ids.c)
            .count(),
        1,
        "only w/0 is replayed"
    );

    let rev = twin.route();
    let will = will_publication(ids, rev, open.recipe.operation(), 4);
    let next = admission_in(ids.epoch, rev, ids.producer, 5, 5, b"after", &[ids.b]);
    let replies = twin.group(&[&will, &next]);
    assert!(replies.iter().all(Applied::committed_now));
    let replay = subscribe(ids, rev, 7, 200_000, ids.producer, &[b"p1/topic"]);
    assert!(twin.apply(&replay).committed_now());
    let state = twin.same_state();
    assert_eq!(
        state.retained[b"p1/topic".as_slice()].producer_client_id,
        b"will-source"
    );
    assert_eq!(
        state.publications[&publication_id(ids.epoch, 200_000)].payload,
        payload_id(ids, 4)
    );
    twin.same_receipts(&[&open, &end, &warming, &will, &next, &replay]);
}

/// A retained QoS 2 publication shares its payload with one delivery.
/// Finishing that delivery and releasing the inbound marker, in either
/// order, keeps the retained value whole; a replay and an overwrite after
/// both agree with a store reopened before every command.
#[test]
fn shared_delivery_finish_and_inbound_release_in_both_orders_keep_retained_value() {
    for finish_first in [true, false] {
        let mut twin = Twin::new(if finish_first {
            "finish-first"
        } else {
            "release-first"
        });
        let ids = twin.ids;
        let rev = twin.route();
        let admit = retained_admission(
            ids,
            rev,
            1,
            b"s/1",
            b"shared",
            &[(ids.b, 1)],
            Qos::ExactlyOnce,
        );
        assert!(twin.apply(&admit).committed_now());
        let claimed = claim(ids, 2, 1, ids.b, 7);
        assert!(twin.apply(&claimed).committed_now());
        let finished = finish(ids, 3, 1, ids.b, 7, 2);
        let released = release(ids, 4, 1);
        let steps = if finish_first {
            [&finished, &released]
        } else {
            [&released, &finished]
        };
        for step in steps {
            assert!(
                twin.apply(step).committed_now(),
                "finish_first={finish_first}"
            );
            let state = twin.same_state();
            assert_eq!(
                state.retained[b"s/1".as_slice()].publication,
                publication_id(ids.epoch, 1)
            );
            assert!(
                state
                    .publications
                    .contains_key(&publication_id(ids.epoch, 1))
            );
        }
        let state = twin.same_state();
        assert_eq!(state.payloads[&payload_id(ids, 1)].references, 1);
        let replay = subscribe(ids, rev, 5, 100_000, ids.c, &[b"s/#"]);
        assert!(twin.apply(&replay).committed_now());
        let overwrite = retained(ids, Revision::new(rev.get() + 1), 6, b"s/1", b"next");
        assert!(twin.apply(&overwrite).committed_now());
        let state = twin.same_state();
        assert_eq!(state.payloads[&payload_id(ids, 1)].references, 1);
        assert_eq!(
            state.retained[b"s/1".as_slice()].publication,
            publication_id(ids.epoch, 6)
        );
        twin.same_receipts(&[&admit, &claimed, &finished, &released, &replay, &overwrite]);
    }
}
