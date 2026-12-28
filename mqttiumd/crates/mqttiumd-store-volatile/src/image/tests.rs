//! The shared state against the state a copy gives at the same instant.

use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::access::{AccessCheck, SharedAccess};
use mqttiumd_contract::capacity::{PayloadBytes, References};
use mqttiumd_contract::command::{Command, DeliveryCause, EpochLedger, OpenEpoch};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OutboundPacketId, PayloadSeq, Revision, RunEpoch, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{OpeningOutcome, RejectReason, StoreOutcome};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptCollection, ReceiptCollectionReply,
};
use mqttiumd_contract::replay_page::InlineBounds;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_contract::session::{MAX_SESSION_OWNER_BYTES, SessionDetachment, SessionExpiry};
use mqttiumd_contract::will::WillState;
use mqttiumd_lab::store::{
    conformance, ownership_conformance, replay_conformance, retained_conformance,
};
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, AdminRefused, Applied, Decision, DurableState, DurableStore,
    ExpiryCursor, InventoryRows, Limits, MAX_CLIENT_ID_BYTES, MessageExpirySweep, ObligationPhase,
    PolicyPurgePage, PurgeScope, QueuedCount, ReadBudget, RecoveryCursor, RecoveryPage,
    RecoveryRefused, Resolved, SessionClockAnchor, SessionClockReading, SessionState, WillPage,
    WorkPage, will_content,
};
use mqttiumd_store_sqlite::{
    Journal, SqliteStore, StateFile, StoredState, WriterLease, acquire_writer_lock,
    save_state_atomic,
};

use super::*;
use crate::LogStore;
use crate::content::{Content, Contents};
use crate::tables::{VRecipe, VSession};
use crate::witness::CachedBounds;

/// Notes `row` under `key`, which comes after every other one.
fn note<K: Ord + Debug, V>(table: &mut BTreeMap<K, V>, key: K, row: V) -> Written {
    let last = table.last_key_value().map(|(last, _)| last);
    assert!(last.is_none_or(|last| *last < key), "{last:?} then {key:?}");
    table.insert(key, row);
    Ok(())
}

/// The rows as the writer of an image receives them.
fn state(view: &StateView) -> DurableState {
    let view = view.all();
    let meta = view.meta();
    let mut state = DurableState {
        ledger: meta.ledger,
        collected_through: meta.collected_through,
        revision: meta.revision,
        limits: meta.limits,
        accounts: meta.accounts,
        next_session: meta.next_session,
        session_clock: meta.session_clock,
        route_revision: meta.route_revision,
        sessions: BTreeMap::new(),
        routes: BTreeMap::new(),
        operations: BTreeMap::new(),
        fences: std::collections::BTreeSet::new(),
        receipt_frontiers: BTreeMap::new(),
        retained: BTreeMap::new(),
        wills: BTreeMap::new(),
        publications: BTreeMap::new(),
        payloads: BTreeMap::new(),
        obligations: BTreeMap::new(),
        replay_streams: BTreeMap::new(),
        inbound: BTreeMap::new(),
        outbound: BTreeMap::new(),
    };
    let s = &mut state;
    let mut routes = BTreeMap::new();
    let rows = [
        view.sessions(|id, row| note(&mut s.sessions, id, row.clone())),
        view.wills(|id, row| note(&mut s.wills, id, row.clone())),
        view.routes(|topic, at, row| note(&mut routes, (topic.to_vec(), at), *row)),
        view.operations(|id, row| note(&mut s.operations, id, row.clone())),
        view.fences(|id| {
            assert!(s.fences.last().is_none_or(|last| *last < id));
            s.fences.insert(id);
            Ok(())
        }),
        view.receipt_frontiers(|row| note(&mut s.receipt_frontiers, row.origin, *row)),
        view.publications(|id, row, _| note(&mut s.publications, id, row.clone())),
        view.retained(|topic, row| note(&mut s.retained, topic.to_vec(), row.clone())),
        view.payloads(|_, id, row| {
            assert_eq!(s.payloads.insert(id, row.clone()), None);
            Ok(())
        }),
        view.obligations(|id, row| note(&mut s.obligations, id, *row)),
        view.replay_streams(|session, filter, row| {
            note(
                &mut s.replay_streams,
                (session, filter.to_vec()),
                row.clone(),
            )
        }),
        view.outbound(|id, row| note(&mut s.outbound, id, *row)),
        view.inbound(|session, packet, row| note(&mut s.inbound, (session, packet), *row)),
    ];
    assert!(rows.into_iter().all(|written| written.is_ok()));
    for ((topic, at), target) in routes {
        let targets = s.routes.entry(topic).or_default();
        assert_eq!(targets.len(), at, "the positions of a topic");
        targets.push(target);
    }
    state
}

/// A store whose state is shared before each command. The last four views
/// are read again before the next one: each must hold what a copy did at
/// its instant, whatever the commands since have changed. A file that takes
/// only what changed, after one command or several, holds the state too.
struct Imaged {
    store: VolatileStore,
    views: Vec<(StateView, DurableState)>,
    path: PathBuf,
    lease: WriterLease,
    commands: usize,
}

impl Imaged {
    fn create(incarnation: StoreIncarnation, limits: Limits) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("mqttiumd-changes-{}-{number}", std::process::id());
        let path = std::env::temp_dir().join(name).join("store.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut store = VolatileStore::create(incarnation, limits);
        store.follow_file().expect("an empty file");
        let lease = acquire_writer_lock(&path).unwrap();
        save_state_atomic(&path, &store.share_for_file().all(), None, &lease).unwrap();
        Self {
            store,
            views: Vec::new(),
            path,
            lease,
            commands: 0,
        }
    }

    fn read_views(&self) {
        for (view, then) in &self.views {
            assert_eq!(view.check(), Ok(()));
            assert_eq!(state(view), *then);
        }
    }

    fn write_file(&mut self) {
        let state = &self.store.share_for_file();
        let mut file = StateFile::open(&self.path, None, &self.lease, Journal::Rollback).unwrap();
        let lacking = true;
        let written = file.write(&Rows { state, lacking }).unwrap();
        written.commit().unwrap();
        drop(file);
        let held = SqliteStore::inspect(&self.path);
        assert_eq!(held, self.store.snapshot());
    }

    fn change(&mut self) -> &mut VolatileStore {
        self.read_views();
        self.commands += 1;
        if matches!(self.commands % 12, 0 | 1 | 2 | 4 | 7) {
            self.write_file();
        }
        if self.views.len() == 4 {
            self.views.remove(1);
        }
        let then = self.store.snapshot().expect("a state");
        self.views.push((self.store.share_state(), then));
        &mut self.store
    }
}

impl Drop for Imaged {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.read_views();
            self.write_file();
            std::fs::remove_dir_all(self.path.parent().unwrap()).unwrap();
        }
    }
}

impl DurableStore for Imaged {
    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        self.change().expire_messages(now, after, limit)
    }

    fn checkpoint_session_clock(
        &mut self,
        expected: Option<SessionClockAnchor>,
        reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        self.change().checkpoint_session_clock(expected, reading)
    }

    fn collect_receipts(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        self.change().collect_receipts(collection)
    }

    fn receipt_frontier(&self, origin: ReceiptOrigin) -> Result<Option<ReceiptClosure>, ReadError> {
        self.store.receipt_frontier(origin)
    }

    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        self.change().collect_closed_receipts(collection)
    }

    fn ledger(&self) -> Result<EpochLedger, ReadError> {
        self.store.ledger()
    }

    fn limits(&self) -> Result<Limits, ReadError> {
        self.store.limits()
    }

    fn open_epoch(&mut self, command: &OpenEpoch) -> Result<OpeningOutcome, ReadError> {
        self.change().open_epoch(command)
    }

    fn apply(&mut self, command: &Command) -> Applied {
        self.change().apply(command)
    }

    fn established(&self, operation: OperationId) -> Result<Option<StoreOutcome>, ReadError> {
        self.store.established(operation)
    }

    fn resolve_and_fence(&mut self, operation: OperationId) -> Resolved {
        self.change().resolve_and_fence(operation)
    }

    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused> {
        self.change().admin(command)
    }

    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        self.store.recover_with_budget(cursor, limit, budget)
    }

    fn read_work_within(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        until: Option<DeliveryId>,
        limit: usize,
        bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        self.store
            .read_work_within(session, after, until, limit, bytes)
    }

    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        self.store.read_wills(after, limit, budget)
    }

    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        self.store.read_will_of(client)
    }

    fn set_access_policy(&mut self, policy: SharedAccess) {
        self.store.set_access_policy(policy);
    }

    fn begin_policy_purge(&mut self) {
        self.change().begin_policy_purge();
    }

    fn purge_unreadable(
        &mut self,
        policy: &dyn AccessCheck,
        scope: &PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<PolicyPurgePage, ReadError> {
        self.change().purge_unreadable(policy, scope, after, limit)
    }

    fn queued_counts(&self) -> Result<Vec<QueuedCount>, ReadError> {
        self.store.queued_counts()
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        self.store.snapshot_with_budget(budget)
    }
}

#[test]
fn a_shared_state_stays_that_of_its_instant_under_every_command() {
    conformance::all(&Imaged::create);
    ownership_conformance::all(&Imaged::create);
    retained_conformance::all(&Imaged::create);
    retained_conformance::expiry::all(&Imaged::create);
}

/// The same of the replays under way, which come in pages.
#[test]
fn a_file_follows_the_replays_under_way() {
    let paged = |incarnation, limits| {
        let mut imaged = Imaged::create(incarnation, limits);
        imaged.store.set_inline_replays(InlineBounds::FORMAT);
        imaged
    };
    replay_conformance::a_replay_asked_for_again_without_a_topic_ends(&paged);
    replay_conformance::the_end_of_a_session_ends_its_replays(&paged);
}

/// A state with one row of each kind, whose image opens, and the identities
/// of those that the damages change.
struct Furnished {
    store: VolatileStore,
    /// A copy that a session was sent, and one that waits.
    claimed: DeliveryId,
    waiting: DeliveryId,
    inline: PublicationId,
    /// A message that its topic alone keeps.
    retained: PublicationId,
    /// An armed Will of the session `owner`.
    will: OperationId,
    target: SessionId,
    owner: SessionId,
}

fn furnished() -> Furnished {
    let world = &mut conformance::World::new(&VolatileStore::create);
    for (seq, payload) in [(1, b"sent"), (2, b"kept")] {
        let packet = u16::try_from(seq).unwrap();
        let command = world.admission(seq, packet, payload, &[world.b, world.c]);
        assert!(world.store.apply(&command).committed_now());
    }
    let (epoch, target, owner) = (world.epoch, world.b, world.c);
    let mut store = std::mem::replace(
        &mut world.store,
        VolatileStore::create(StoreIncarnation::new(1), conformance::fixture_limits()),
    );
    let copy = |seq, index| DeliveryId {
        publication: conformance::publication_id(epoch, seq),
        index,
    };
    let (claimed, waiting) = (copy(1, 0), copy(1, 1));
    let revision = store.sessions.get(&target).unwrap().revision;
    let will = conformance::operation_id(epoch, 9);
    let outbound = OutboundRecord {
        target,
        target_revision: revision,
        packet_id: OutboundPacketId::new(1).unwrap(),
        claim: will,
    };
    store.obligations.unwritten().set_claim(claimed, outbound);
    let inline = conformance::publication_id(epoch, 3);
    store.revision += 1;
    store.inline_live.insert(
        inline,
        InlineLive {
            operation: conformance::operation_id(epoch, 3),
            payload_id: PayloadId::new(
                inline.incarnation(),
                epoch,
                inline.owner(),
                PayloadSeq::new(3),
            ),
            source: world.producer,
            target,
            target_revision: revision,
            packet_id: OutboundPacketId::new(2).unwrap(),
            order_rev: Revision::new(store.revision),
            topic: bytes(conformance::TOPIC),
            payload: Content::Held(bytes(b"live")),
        },
    );
    let retained = conformance::publication_id(epoch, 2);
    for index in 0..2 {
        store.obligations.unwritten().remove(&copy(2, index));
    }
    store
        .publications
        .unwritten()
        .get_mut(&retained)
        .unwrap()
        .retain = true;
    store.retained.unwritten().insert(
        conformance::TOPIC,
        RetainedRecord {
            publication: retained,
            stored_rev: Revision::new(store.revision),
            producer_client_id: b"p".to_vec(),
            producer_owner: None,
        },
    );
    let replay = ReplayStreamRecord {
        cutoff_rev: Revision::new(store.revision),
        after_topic: Some(conformance::TOPIC.to_vec()),
    };
    (store.streams)
        .unwritten()
        .insert(target, bytes(conformance::TOPIC), replay);
    store.sessions.unwritten().set_opened_by(owner, Some(will));
    store.wills.unwritten().insert(WillIntent {
        id: will,
        session: owner,
        client_id: store.sessions.get(&owner).unwrap().client_id.clone(),
        owner: None,
        spec: ownership_conformance::will(b"w", Qos::AtMostOnce, false),
        state: WillState::Armed,
    });
    let mut furnished = Furnished {
        store,
        claimed,
        waiting,
        inline,
        retained,
        will,
        target,
        owner,
    };
    furnished.recount();
    furnished
}

fn bytes(bytes: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(bytes, bytes.len()).unwrap()
}

impl Furnished {
    fn copy(&mut self, id: DeliveryId) -> &mut ObligationRecord {
        self.store.obligations.unwritten().get_mut(&id).unwrap()
    }

    fn change_claim(&mut self, change: impl FnOnce(&mut OutboundRecord)) {
        let held = self.store.obligations.unwritten();
        let (record, claim) = held.remove(&self.claimed).unwrap();
        let mut claim = claim.unwrap();
        change(&mut claim);
        held.insert(self.claimed, record);
        held.set_claim(self.claimed, claim);
    }

    fn message(&mut self, id: PublicationId) -> &mut VPublication {
        self.store.publications.unwritten().get_mut(&id).unwrap()
    }

    fn payload(&mut self, id: PublicationId) -> &mut VPayload {
        let payload = self.message(id).payload(id);
        self.store.payloads.unwritten().get_mut(&payload).unwrap()
    }

    fn session(&mut self, id: SessionId) -> &mut VSession {
        self.store.sessions.unwritten().get_mut(&id).unwrap()
    }

    fn change_kept(&mut self, change: impl FnOnce(&mut RetainedRecord)) {
        let mut kept = self
            .store
            .retained
            .unwritten()
            .remove(conformance::TOPIC)
            .unwrap();
        change(&mut kept);
        self.store
            .retained
            .unwritten()
            .insert(conformance::TOPIC, kept);
    }

    fn change_will(&mut self, change: impl FnOnce(&mut WillIntent)) {
        let mut will = self.store.wills.unwritten().remove(self.will).unwrap();
        change(&mut will);
        self.store.wills.unwritten().insert(will);
    }

    /// The accounts of what is stored now: a damage is refused for itself.
    fn recount(&mut self) {
        let held = state(&self.store.share_state());
        let accounts = &mut self.store.accounts;
        let bytes = held.payloads.values().map(|row| row.bytes.len() as u64);
        accounts.payloads = held.payloads.len() as u64;
        accounts.payload_bytes = PayloadBytes::new(bytes.sum());
        let messages = held.publications.values().map(PublicationRecord::own_bytes);
        let replays = (held.replay_streams.values()).map(ReplayStreamRecord::own_bytes);
        accounts.publication_bytes = messages.chain(replays).sum();
        accounts.wills = held.wills.len() as u64;
        accounts.will_bytes = (held.wills.values())
            .map(|will| will_content(&will.spec, &will.client_id, will.owner.as_ref()))
            .sum();
        (accounts.retained, accounts.retained_bytes) = (0, 0);
        for row in held.retained.values() {
            let message = held.publications.get(&row.publication);
            let payload = message.and_then(|message| held.payloads.get(&message.payload));
            let message = message.map_or(0, PublicationRecord::own_bytes)
                + payload.map_or(0, |payload| payload.bytes.len() as u64);
            *accounts = accounts.with(row.accounts(message)).unwrap();
        }
    }

    /// An operation of a run of the broker that has not begun.
    fn to_come(&self) -> OperationId {
        let next = RunEpoch::new(self.will.epoch().get() + 1);
        conformance::operation_id(next, 1)
    }

    fn set_clock(&mut self) {
        self.store.session_clock = Some(SessionClockAnchor {
            reading: SessionClockReading {
                domain: [1; 32],
                tick: 1,
                civil: 1,
            },
            logical: 1,
        });
    }

    fn set_expiry(&mut self) {
        self.message(self.claimed.publication).expiry = Some(Box::new(MessageExpiry {
            observed: MessageTime { logical: 1 },
            interval: 1,
        }));
    }
}

/// What the opening of the image of `view`, written at `path` without its
/// check, answers: its file is read, then every page of its recovery. `None`
/// if the tables of the file refuse a row: there is no image to open.
fn opens(view: &StateView, path: &Path) -> Option<Result<(), ReadError>> {
    let lease = acquire_writer_lock(path).unwrap();
    let written = save_state_atomic(path, &view.all(), None, &lease);
    drop(lease);
    written.is_ok().then(|| opening(view, path))
}

fn opening(view: &StateView, path: &Path) -> Result<(), ReadError> {
    let read = StoredState::read(path, None, |rows| VolatileStore::of_rows(rows))
        .map(|(store, _)| store)
        .map_err(|error| error.read_error());
    // A start whose contents stay in the file refuses the same.
    let (incarnation, limits) = (view.meta.ledger.incarnation(), view.meta.limits);
    let contents = Contents::OnFile;
    let durable = LogStore::open_with_contents(path, incarnation, limits, None, true, contents)
        .map_err(|error| error.read_error());
    assert_eq!(durable.err(), read.as_ref().err().copied(), "{path:?}");
    let store = read?;
    let mut cursor = None;
    loop {
        match store.recover_with_budget(cursor, 16, ReadBudget::PAGE) {
            Ok(page) if page.next.is_none() => return Ok(()),
            Ok(page) => cursor = page.next,
            Err(RecoveryRefused::Read(error)) => return Err(error),
            Err(refused) => panic!("{refused:?}"),
        }
    }
}

type Damage = fn(&mut Furnished);

/// What an opening refuses, one damage each.
const REFUSED: &[(&str, Damage)] = &[
    ("a copy of no message", |f| {
        f.store
            .publications
            .unwritten()
            .remove(&f.claimed.publication);
    }),
    ("a copy of a message without its payload", |f| {
        let id = f.claimed.publication;
        let payload = f.message(id).payload(id);
        f.store.payloads.unwritten().remove(&payload);
    }),
    ("a retained copy of a message that is not", |f| {
        f.copy(f.waiting).retain = true;
    }),
    ("a replayed copy of a live message", |f| {
        f.copy(f.waiting).cause = DeliveryCause::RetainedReplay;
    }),
    ("a live copy of a replayed message", |f| {
        let (id, version) = (f.claimed.publication, f.retained);
        f.message(id).copies(id, version);
    }),
    ("a copy for a session that ended", |f| {
        f.copy(f.waiting).target = SessionId::new(77);
    }),
    ("a copy for a session since taken over", |f| {
        f.copy(f.waiting).target_revision = Revision::new(7);
    }),
    ("a wait for PUBCOMP on a copy never sent", |f| {
        let copy = f.copy(f.waiting);
        copy.qos = Qos::ExactlyOnce;
        copy.phase = ObligationPhase::AwaitPubcomp;
    }),
    ("a wait for PUBCOMP on a copy of QoS 1", |f| {
        f.copy(f.claimed).phase = ObligationPhase::AwaitPubcomp;
    }),
    ("a claim of no copy", |f| {
        let (_, claim) = f.store.obligations.unwritten().remove(&f.claimed).unwrap();
        f.store
            .obligations
            .unwritten()
            .set_claim(f.claimed, claim.unwrap());
    }),
    ("a claim of a copy of QoS 0", |f| {
        f.copy(f.claimed).qos = Qos::AtMostOnce;
    }),
    ("a claim for another session than its copy", |f| {
        let owner = f.owner;
        f.change_claim(|claim| claim.target = owner);
    }),
    ("a claim at another revision than its copy", |f| {
        f.change_claim(|claim| claim.target_revision = Revision::new(7));
    }),
    ("a claim of another store", |f| {
        let (_, epoch, owner) = f.will.scope();
        let other = StoreIncarnation::new(77);
        let of_another = OperationId::new(other, epoch, owner, f.will.sequence());
        f.change_claim(|claim| claim.claim = of_another);
    }),
    ("an inline claim of a session since taken over", |f| {
        let inline = f.store.inline_live.get_mut(&f.inline).unwrap();
        inline.target_revision = Revision::new(7);
    }),
    ("a session that ended, with copies", |f| {
        f.session(f.target).state = SessionState::Terminal;
    }),
    ("a session taken over, with copies", |f| {
        f.session(f.target).revision = Revision::new(7);
    }),
    ("a session that expires, without a clock", |f| {
        f.session(f.owner).expiry = SessionExpiry::After(60);
    }),
    ("a session that expires at once", |f| {
        f.set_clock();
        f.session(f.owner).expiry = SessionExpiry::After(0);
    }),
    ("a session that waits for a client it never had", |f| {
        let operation = f.will;
        f.session(f.target).detached = Some(Box::new(SessionDetachment {
            operation,
            deadline: None,
        }));
    }),
    ("a session opened by a run to come", |f| {
        let to_come = f.to_come();
        f.store
            .sessions
            .unwritten()
            .set_opened_by(f.target, Some(to_come));
    }),
    ("a session of a client identifier too long", |f| {
        f.session(f.target).client_id = bytes(&vec![b'c'; MAX_CLIENT_ID_BYTES + 1]);
    }),
    ("a session of an owner that is no name", |f| {
        f.session(f.target).owner = Some(bytes(b"a\0b"));
    }),
    ("a session of an owner too long", |f| {
        f.session(f.target).owner = Some(bytes(&[b'o'; MAX_SESSION_OWNER_BYTES + 1]));
    }),
    ("a route to a session that ended", |f| {
        let targets = f
            .store
            .routes
            .unwritten()
            .get_mut(conformance::TOPIC)
            .unwrap();
        let mut target = *targets.iter().next().unwrap();
        target.session = SessionId::new(77);
        targets.push(target);
    }),
    ("a route of no filter", |f| {
        let targets = f.store.routes.get(conformance::TOPIC).unwrap().clone();
        f.store.routes.unwritten().insert(bytes(b"a/#/b"), targets);
    }),
    ("a message of no topic name", |f| {
        f.message(f.claimed.publication).topic = bytes(b"a/+");
    }),
    ("a message with properties, but none", |f| {
        f.message(f.claimed.publication).properties = Some(Arc::default());
    }),
    ("a message that expires, without a clock", |f| {
        f.set_expiry();
    }),
    ("a replay that outlives its subscription", |f| {
        f.store.routes.unwritten().remove(conformance::TOPIC);
    }),
    ("a replay that started after this state", |f| {
        let to_come = Revision::new(f.store.revision + 1);
        (f.store.streams)
            .unwritten()
            .start(f.target, &bytes(conformance::TOPIC), to_come);
    }),
    ("a replay that has gone on before an older one ended", |f| {
        let targets = f.store.routes.get(conformance::TOPIC).unwrap().clone();
        f.store
            .routes
            .unwritten()
            .insert(bytes(b"later/#"), targets);
        f.store.revision += 1;
        let replay = ReplayStreamRecord {
            cutoff_rev: Revision::new(f.store.revision),
            after_topic: Some(b"later/1".to_vec()),
        };
        (f.store.streams)
            .unwritten()
            .insert(f.target, bytes(b"later/#"), replay);
    }),
    ("a retained message that is not stored", |f| {
        f.store.publications.unwritten().remove(&f.retained);
    }),
    ("a retained message without its payload", |f| {
        let id = f.retained;
        let payload = f.message(id).payload(id);
        f.store.payloads.unwritten().remove(&payload);
    }),
    ("a retained message of an empty payload", |f| {
        f.payload(f.retained).bytes = Content::Held(bytes(b""));
    }),
    ("a retained message whose payload nothing holds", |f| {
        f.payload(f.retained).references = 0;
    }),
    ("a retained message of another topic", |f| {
        f.message(f.retained).topic = bytes(b"elsewhere");
    }),
    ("a retained message without its flag", |f| {
        f.message(f.retained).retain = false;
    }),
    ("a retained message that is a replay", |f| {
        let (id, version) = (f.retained, f.claimed.publication);
        f.message(id).copies(id, version);
    }),
    ("a retained message of no client", |f| {
        f.change_kept(|kept| kept.producer_client_id.clear());
    }),
    ("a retained message of an owner that is no name", |f| {
        f.change_kept(|kept| kept.producer_owner = Some(vec![0xff]));
    }),
    ("an armed Will of a session that ended", |f| {
        f.store.sessions.unwritten().remove(&f.owner);
        f.store.obligations.unwritten().remove(&f.waiting);
        let topic = conformance::TOPIC;
        f.store
            .routes
            .unwritten()
            .get_mut(topic)
            .unwrap()
            .remove(f.owner);
    }),
    ("an armed Will of an earlier connection", |f| {
        f.store.sessions.unwritten().set_opened_by(f.owner, None);
    }),
    ("an armed Will of another client", |f| {
        f.change_will(|will| will.client_id = bytes(b"another"));
    }),
    (
        "an armed Will of a session that waits for its client",
        |f| {
            let operation = f.will;
            f.session(f.owner).detached = Some(Box::new(SessionDetachment {
                operation,
                deadline: None,
            }));
        },
    ),
    ("a Will of a run to come", |f| {
        let to_come = f.to_come();
        f.change_will(|will| {
            will.id = to_come;
            will.state = WillState::Pending;
        });
    }),
    ("a Will of a session never made", |f| {
        let session = f.store.next_session;
        f.change_will(|will| {
            will.session = session;
            will.state = WillState::Pending;
        });
    }),
    ("a Will of no topic name", |f| {
        f.change_will(|will| will.spec.topic = bytes(b"a/#"));
    }),
    ("a Will of an owner that is no name", |f| {
        f.change_will(|will| will.owner = Some(bytes(&[0xff])));
    }),
    ("more receipts of openings than the bound", |f| {
        let epoch = f.will.epoch();
        for seq in 0..=OpenReceipts::MAX_ROWS as u64 {
            let seq = 100 + seq;
            let open =
                ownership_conformance::open_command(epoch, seq, b"c", None, None, true, None);
            f.store.operations.unwritten().insert(
                conformance::operation_id(epoch, seq),
                VOperation {
                    canonical_len: u32::try_from(open.recipe.canonical_len()).unwrap(),
                    recipe: VRecipe::Frozen(open.recipe),
                    decision: Decision::Rejected(RejectReason::PreconditionFailed),
                    cached_bounds: CachedBounds::Unknown,
                },
            );
        }
    }),
    ("the receipts of a run to come", |f| {
        let origin = ReceiptOrigin::of(f.to_come());
        let closure = ReceiptClosure::empty(origin);
        f.store.receipt_frontiers.insert(origin, closure);
    }),
];

/// What is wrong, and an opening takes.
const ACCEPTED: &[(&str, Damage)] = &[
    ("nothing", |_| {}),
    ("a message that expires", |f| {
        f.set_clock();
        f.set_expiry();
    }),
    ("a message that nothing holds", |f| {
        f.store.retained.unwritten().remove(conformance::TOPIC);
    }),
];

type Miscount = fn(&mut Accounts);

/// One account that is not that of what is stored, and whether an opening
/// takes it.
const MISCOUNTED: &[(&str, Miscount, bool)] = &[
    ("the payloads", |a| a.payloads += 1, false),
    (
        "their bytes",
        |a| a.payload_bytes = PayloadBytes::new(a.payload_bytes.get() - 1),
        false,
    ),
    ("the topics", |a| a.publication_bytes += 1, false),
    ("the Wills", |a| a.wills += 1, false),
    ("their contents", |a| a.will_bytes -= 1, false),
    ("the retained messages", |a| a.retained += 1, false),
    ("their contents", |a| a.retained_bytes -= 1, false),
    (
        "the references",
        |a| a.references = References::new(77),
        true,
    ),
];

/// The check of a state answers as the opening of its image does: a state
/// that no opening accepts never replaces the checkpoint before it, and one
/// that is accepted is not held back.
#[test]
fn a_state_is_refused_where_the_opening_of_its_image_would_be() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-image-check-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut wrong = Vec::new();
    let mut files = 0;
    let mut answer = |what, mut furnished: Furnished, accepted| {
        files += 1;
        let view = furnished.store.share_state();
        let opened = opens(&view, &dir.join(format!("{files}.db")));
        let checked = view.check();
        let agree = opened.map_or(checked.is_err(), |opened| opened == checked);
        if !agree || checked.is_ok() != accepted {
            wrong.push((what, checked, opened));
        }
    };
    let damages = (REFUSED.iter().map(|(what, damage)| (what, damage, false)))
        .chain(ACCEPTED.iter().map(|(what, damage)| (what, damage, true)));
    for (what, damage, accepted) in damages {
        let mut furnished = furnished();
        damage(&mut furnished);
        furnished.recount();
        answer(what, furnished, accepted);
    }
    for (what, miscount, accepted) in MISCOUNTED {
        let mut furnished = furnished();
        miscount(&mut furnished.store.accounts);
        answer(what, furnished, *accepted);
    }
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(wrong.is_empty(), "(check, opened): {wrong:#?}");
}

/// More rows than an opening reads are not written either.
#[test]
fn a_state_over_a_limit_of_the_format_is_not_written() {
    let mut store = furnished().store;
    let most = InventoryRows::FORMAT.receipt_origins as u64;
    for owner in 0..=most {
        assert_eq!(store.share_state().check(), Ok(()));
        let origin = ReceiptOrigin {
            incarnation: StoreIncarnation::new(1),
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(owner),
        };
        let closure = ReceiptClosure::empty(origin);
        store.receipt_frontiers.insert(origin, closure);
    }
    assert_eq!(store.share_state().check(), Err(ReadError::LimitExceeded));
}
