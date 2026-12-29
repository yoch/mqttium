//! The shared state against the state a copy gives at the same instant.

use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::access::{AccessCheck, SharedAccess};
use mqttiumd_contract::capacity::{PayloadBytes, References};
use mqttiumd_contract::command::{
    ClaimDelivery, Command, EpochLedger, FinishDelivery, FrozenRecipe, OpenEpoch, Recipe,
};
use mqttiumd_contract::ids::{
    LogicalOwnerId, OutboundPacketId, PayloadSeq, Revision, RunEpoch, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{OpeningOutcome, RejectReason, StoreOutcome};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{SubscriptionOptions, WorkCursor};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptCollection, ReceiptCollectionReply,
};
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_contract::session::{MAX_SESSION_OWNER_BYTES, SessionDetachment, SessionExpiry};
use mqttiumd_contract::will::WillState;
use mqttiumd_lab::store::{
    conformance, ownership_conformance, replay_conformance, retained_conformance,
};
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, AdminRefused, Applied, Decision, DurableState, DurableStore,
    ExpiryCursor, InventoryRows, Limits, MAX_CLIENT_ID_BYTES, MessageExpirySweep, PolicyPurgePage,
    PurgeScope, QueuedCount, ReadBudget, RecoveryCursor, RecoveryPage, RecoveryRefused, Resolved,
    SessionClockAnchor, SessionClockReading, SessionState, WillPage, WorkPage, crc32c,
    will_content,
};
use mqttiumd_store_sqlite::{
    Journal, StateFile, StoredState, WriterLease, acquire_writer_lock, inspect, save_state_atomic,
};

use super::*;
use crate::LogStore;
use crate::content::Contents;
use crate::messages::{Rest, SharedContent, Stage};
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
        kept: BTreeMap::new(),
        wills: BTreeMap::new(),
        publications: BTreeMap::new(),
        payloads: BTreeMap::new(),
        obligations: BTreeMap::new(),
        identifiers: BTreeMap::new(),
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
        view.obligations(|id, row, ids| {
            s.identifiers.extend(ids.map(|ids| (id, ids.clone())));
            note(&mut s.obligations, id, *row)
        }),
        view.kept(|end, row| note(&mut s.kept, end, row.clone())),
        view.replay_streams(|session, cutoff, change, row| {
            let key = (session, cutoff, change);
            note(&mut s.replay_streams, key, row.clone())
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
        let held = inspect(&self.path);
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
        &mut self,
        after: Option<OperationId>,
        now: u64,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        self.store.read_wills(after, now, limit, budget)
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

/// A claim, then a step of its exchange, each write their own row. The count
/// of the content is the one at the end.
#[test]
fn a_claim_does_not_write_its_delivery_again() {
    let mut world = conformance::World::new(&VolatileStore::create);
    let admission = world.admission(1, 1, b"x", &[world.b, world.c]);
    let admission = conformance::altered(&admission, |admit| {
        admit.targets.as_mut_slice()[0].effective_qos = Qos::ExactlyOnce;
    });
    assert!(world.store.apply(&admission).committed_now());
    world.store.follow_file().unwrap();
    let number = world.store.revision;
    let delivery = DeliveryId {
        publication: conformance::publication_id(world.epoch, 1),
        index: 0,
    };
    let [claim, released, finished] =
        [2, 3, 4].map(|at| conformance::operation_id(world.epoch, at));
    let sent = |operation| FinishDelivery {
        operation,
        delivery,
        target: world.b,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(1).unwrap(),
        claim,
    };
    let claimed = ClaimDelivery {
        operation: claim,
        delivery,
        target: world.b,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(1).unwrap(),
    };
    for (recipe, rows, counts) in [
        (Recipe::ClaimDelivery(claimed), (false, true), None),
        (Recipe::PreparePubrel(sent(released)), (true, false), None),
        (
            Recipe::FinishDelivery(sent(finished)),
            (true, true),
            Some((number, 1)),
        ),
    ] {
        let reply = world.store.apply(&Command {
            recipe: FrozenRecipe::freeze(recipe).unwrap(),
            payload: None,
            digest: None,
        });
        assert!(reply.committed_now(), "{reply:?}");
        let changes = world.store.take_changes().unwrap();
        let written = (
            changes.obligations.wants(&delivery),
            changes.claims.wants(&delivery),
        );
        assert_eq!(written, rows);
        assert!(changes.counts.into_iter().eq(counts));
        assert!(changes.publications.noted().is_empty());
    }
}

/// The same of the replays under way, which come in pages.
#[test]
fn a_file_follows_the_replays_under_way() {
    replay_conformance::the_values_kept_have_a_share(&Imaged::create);
    replay_conformance::the_replays_have_a_limit(&Imaged::create);
    replay_conformance::the_end_of_a_session_ends_its_replays(&Imaged::create);
}

/// A state with one row of each kind, whose image opens, and the identities
/// of those that the damages change.
struct Furnished {
    store: VolatileStore,
    /// A copy that a session was sent, and one that waits.
    claimed: DeliveryId,
    waiting: DeliveryId,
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
    let will = conformance::operation_id(epoch, 9);
    let place = store.sessions.place(&target).unwrap();
    let sent = |packet| Delivery {
        target: place,
        packet_id: OutboundPacketId::new(packet),
        stage: Stage::AtLeastOnce,
        retain: false,
    };
    let messages = store.messages.unwritten();
    let message = messages.get_mut(&claimed.publication).unwrap();
    *message.delivery_mut(claimed.index).unwrap() = sent(1);
    store.claims.unwritten().insert(claimed, will);
    let inline = conformance::publication_id(epoch, 3);
    store.revision += 1;
    let scope = inline.scope();
    let mut rest = Rest::new(
        inline,
        (
            conformance::operation_id(epoch, 3),
            PayloadId::from_parts(scope, PayloadSeq::new(3)),
        ),
        world.producer,
        bytes(conformance::TOPIC),
        None,
        (Qos::AtLeastOnce, false),
    );
    rest.content = Some(bytes(b"live"));
    rest.check = crc32c(b"live");
    let mut message = Message::new(Revision::new(store.revision), rest, 4);
    message.add_delivery(0, sent(2));
    store.messages.unwritten().insert(inline, message);
    let retained = conformance::publication_id(epoch, 2);
    let message = store.messages.unwritten().get_mut(&retained).unwrap();
    let row = SharedContent {
        number: message.number(),
        bytes: message.own_content().unwrap().bytes.cloned(),
        check: message.own_content().unwrap().check,
        length: message.length(),
        holders: 1,
        kept: false,
    };
    message.change_rest(|rest| (rest.content, rest.retain) = (None, true));
    for index in 0..2 {
        message.end_delivery(index).unwrap();
    }
    let payload = message.shared_payload(retained).unwrap();
    store.shared.insert(payload, row);
    store.retained.unwritten().insert(
        conformance::TOPIC,
        RetainedRecord {
            publication: retained,
            stored_rev: Revision::new(store.revision),
            producer_client_id: b"p".to_vec(),
            producer_owner: None,
        },
    );
    let cutoff = Revision::new(store.revision);
    let replay = replay_of(conformance::TOPIC, Some(conformance::TOPIC));
    store
        .streams
        .unwritten()
        .insert((target, cutoff, 0), replay);
    store.kept.unwritten().open(cutoff);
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
        retained,
        will,
        target,
        owner,
    };
    furnished.recount();
    furnished
}

/// A replay of `filter`, which has come to `after`.
fn replay_of(filter: &[u8], after: Option<&[u8]>) -> ReplayStreamRecord {
    ReplayStreamRecord {
        filter: bytes(filter),
        qos: Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
        identifier: None,
        after_topic: after.map(<[u8]>::to_vec),
    }
}

fn bytes(bytes: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(bytes, bytes.len()).unwrap()
}

impl Furnished {
    fn copy(&mut self, id: DeliveryId) -> &mut Delivery {
        let message = self.message(id.publication);
        message.delivery_mut(id.index).unwrap()
    }

    fn message(&mut self, id: PublicationId) -> &mut Message {
        self.store.messages.unwritten().get_mut(&id).unwrap()
    }

    /// The content of the retained message.
    fn kept(&mut self) -> &mut SharedContent {
        let id = self.retained;
        let payload = self.message(id).shared_payload(id).unwrap();
        self.store.shared.get_mut(&payload).unwrap()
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

    /// The next commit clears the retained message, which is kept for a replay
    /// as `change` leaves it.
    fn clear(&mut self, topic: &[u8], change: impl FnOnce(&mut RetainedRecord)) {
        let row = self.store.retained.unwritten().remove(conformance::TOPIC);
        let mut row = row.unwrap();
        change(&mut row);
        (self.kept().holders, self.kept().kept) = (0, true);
        self.store.revision += 1;
        let end = Revision::new(self.store.revision);
        self.store.kept.unwritten().keep(end, bytes(topic), row);
    }

    /// The accounts of what is stored now: a damage is refused for itself.
    fn recount(&mut self) {
        let held = state(&self.store.share_state());
        let accounts = &mut self.store.accounts;
        // What is kept for a replay counts apart, unless an exchange has the
        // message still: its content does then.
        let kept = |id: &PublicationId| {
            let mut kept = held.kept.values();
            kept.any(|row| row.value.publication == *id)
        };
        let exchanged = |id: &PublicationId| {
            let mut exchanged = held.inbound.values();
            exchanged.any(|row| row.publication == *id)
        };
        let messages = || held.publications.iter();
        let contents: BTreeMap<_, _> = messages()
            .filter(|(id, _)| !kept(id))
            .filter_map(|(_, row)| Some((row.payload, held.payloads.get(&row.payload)?)))
            .collect();
        let bytes = contents.values().map(|row| row.bytes.len() as u64);
        accounts.payloads = contents.len() as u64;
        accounts.payload_bytes = PayloadBytes::new(bytes.sum());
        let messages = messages().filter(|(id, _)| !kept(id) || exchanged(id));
        let messages = messages.map(|(_, row)| row.own_bytes());
        let replays = (held.replay_streams.values()).map(ReplayStreamRecord::own_bytes);
        accounts.publication_bytes = messages.chain(replays).sum();
        accounts.wills = held.wills.len() as u64;
        accounts.will_bytes = (held.wills.values())
            .map(|will| will_content(&will.spec, &will.client_id, will.owner.as_ref()))
            .sum();
        (accounts.retained, accounts.retained_bytes) = (0, 0);
        (accounts.kept, accounts.kept_bytes) = (0, 0);
        let message = |row: &RetainedRecord| {
            let message = held.publications.get(&row.publication);
            let payload = message.and_then(|message| held.payloads.get(&message.payload));
            message.map_or(0, PublicationRecord::own_bytes)
                + payload.map_or(0, |payload| payload.bytes.len() as u64)
        };
        for row in held.retained.values() {
            *accounts = accounts.with(row.accounts(message(row))).unwrap();
        }
        for KeptRecord { value, .. } in held.kept.values() {
            *accounts = accounts.with(value.kept_accounts(message(value))).unwrap();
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
        let expiry = MessageExpiry {
            observed: MessageTime { logical: 1 },
            interval: 1,
        };
        self.message(self.claimed.publication)
            .set_expiry(Some(expiry));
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
    ("a copy of a message without its payload", |f| {
        f.message(f.claimed.publication)
            .change_rest(|rest| rest.content = None);
    }),
    ("a retained copy of a message that is not", |f| {
        f.copy(f.waiting).retain = true;
    }),
    ("a copy of a replayed message without its flag", |f| {
        let (id, version) = (f.claimed.publication, f.retained);
        f.message(id).set_retained_version(version);
    }),
    ("a wait for PUBCOMP on a copy never sent", |f| {
        f.copy(f.waiting).stage = Stage::AwaitPubcomp;
    }),
    ("a claim of a copy of QoS 0", |f| {
        f.copy(f.claimed).stage = Stage::AtMostOnce;
    }),
    ("a claim of another store", |f| {
        let (_, epoch, owner) = f.will.scope();
        let other = StoreIncarnation::new(77);
        let of_another = OperationId::new(other, epoch, owner, f.will.sequence());
        f.store.claims.unwritten().insert(f.claimed, of_another);
    }),
    ("a session that ended, with copies", |f| {
        f.session(f.target).state = SessionState::Terminal;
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
        f.message(f.claimed.publication)
            .change_rest(|rest| rest.topic = bytes(b"a/+"));
    }),
    ("a message with properties, but none", |f| {
        f.message(f.claimed.publication)
            .change_rest(|rest| rest.properties = Some(Arc::default()));
    }),
    ("a message that expires, without a clock", |f| {
        f.set_expiry();
    }),
    ("a replay that outlives its subscription", |f| {
        f.store.routes.unwritten().remove(conformance::TOPIC);
    }),
    ("a replay that started after this state", |f| {
        let key = (f.target, Revision::new(f.store.revision + 1), 0);
        let replay = replay_of(conformance::TOPIC, None);
        f.store.streams.unwritten().insert(key, replay);
    }),
    ("a replay that has gone on before an older one ended", |f| {
        let targets = f.store.routes.get(conformance::TOPIC).unwrap().clone();
        f.store
            .routes
            .unwritten()
            .insert(bytes(b"later/#"), targets);
        f.store.revision += 1;
        let key = (f.target, Revision::new(f.store.revision), 0);
        let replay = replay_of(b"later/#", Some(b"later/1"));
        f.store.streams.unwritten().insert(key, replay);
    }),
    ("a replay of a change that no SUBSCRIBE has", |f| {
        let key = (f.target, Revision::new(f.store.revision), u8::MAX);
        let replay = replay_of(conformance::TOPIC, None);
        f.store.streams.unwritten().insert(key, replay);
    }),
    ("a value kept that ended after this state", |f| {
        f.clear(conformance::TOPIC, |_| ());
        f.store.revision -= 1;
    }),
    ("a value kept that ended before it was stored", |f| {
        let end = Revision::new(f.store.revision + 1);
        f.clear(conformance::TOPIC, |row| row.stored_rev = end);
    }),
    ("a value kept of another topic", |f| {
        f.clear(b"elsewhere", |_| ());
    }),
    ("a value kept that is not stored", |f| {
        f.clear(conformance::TOPIC, |_| ());
        f.store.messages.unwritten().remove(&f.retained);
    }),
    ("a retained message that is not stored", |f| {
        f.store.messages.unwritten().remove(&f.retained);
    }),
    ("a retained message without its payload", |f| {
        let id = f.retained;
        let payload = f.message(id).shared_payload(id).unwrap();
        f.store.shared.remove(&payload);
    }),
    ("a retained message of an empty payload", |f| {
        (f.kept().bytes, f.kept().length) = (Some(bytes(b"")), 0);
    }),
    ("a retained message whose payload nothing holds", |f| {
        f.kept().holders = 0;
    }),
    ("a retained message of another topic", |f| {
        f.message(f.retained)
            .change_rest(|rest| rest.topic = bytes(b"elsewhere"));
    }),
    ("a retained message without its flag", |f| {
        f.message(f.retained)
            .change_rest(|rest| rest.retain = false);
    }),
    ("a retained message that is a replay", |f| {
        let (id, version) = (f.retained, f.claimed.publication);
        f.message(id).set_retained_version(version);
    }),
    ("a retained message of no client", |f| {
        f.change_kept(|kept| kept.producer_client_id.clear());
    }),
    ("a retained message of an owner that is no name", |f| {
        f.change_kept(|kept| kept.producer_owner = Some(vec![0xff]));
    }),
    ("an armed Will of a session that ended", |f| {
        f.store.sessions.unwritten().remove(&f.owner);
        let waiting = f.waiting;
        f.message(waiting.publication).end_delivery(waiting.index);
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
            will.state = WillState::Due(0);
        });
    }),
    ("a Will of a session never made", |f| {
        let session = f.store.next_session;
        f.change_will(|will| {
            will.session = session;
            will.state = WillState::Due(0);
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
    ("a value kept for a replay", |f| {
        f.clear(conformance::TOPIC, |_| ());
    }),
    ("a value kept that no replay is owed", |f| {
        f.store.streams = crate::replay::Streams::default().into();
        f.clear(conformance::TOPIC, |_| ());
    }),
    ("a retained message with a copy that waits", |f| {
        let copy = *f.copy(f.waiting);
        f.message(f.retained).add_delivery(1, copy);
        f.kept().holders += 1;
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

/// The messages that the file alone has are held against the rules that do
/// not need what left the memory.
#[test]
fn a_state_whose_messages_have_left_the_memory_is_refused_as_well() {
    let left = || {
        let mut f = furnished();
        for id in [f.claimed.publication, f.retained] {
            let is_retained = id == f.retained;
            let claims = f.store.claims.unwritten();
            let message = f.store.messages.unwritten().get_mut(&id).unwrap();
            message.leave_memory(id, is_retained, claims);
            assert!(message.rest().is_none());
        }
        f
    };
    assert_eq!(left().store.share_state().check(), Ok(()));
    let damages: &[(&str, Damage)] = &[
        ("a claim that is lost", |f| {
            f.store.claims.unwritten().remove(&f.claimed);
        }),
        ("a claim of a copy of QoS 0", |f| {
            f.copy(f.claimed).stage = Stage::AtMostOnce;
        }),
        ("a wait for PUBCOMP on a copy never sent", |f| {
            f.copy(f.waiting).stage = Stage::AwaitPubcomp;
        }),
        ("a retained copy of a message that is not", |f| {
            f.copy(f.waiting).retain = true;
        }),
        ("a session that ended, with copies", |f| {
            f.session(f.target).state = SessionState::Terminal;
        }),
        ("a retained message without its payload", |f| {
            let id = f.retained;
            let payload = f.message(id).shared_payload(id).unwrap();
            f.store.shared.remove(&payload);
        }),
        ("a retained message that is not stored", |f| {
            f.store.messages.unwritten().remove(&f.retained);
        }),
        ("a copy that no account counts", |f| {
            f.message(f.claimed.publication).end_delivery(0);
            f.message(f.claimed.publication).end_delivery(1);
        }),
    ];
    for (what, damage) in damages {
        let mut damaged = left();
        damage(&mut damaged);
        let checked = damaged.store.share_state().check();
        assert_eq!(checked, Err(ReadError::InvalidData), "{what}");
    }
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
