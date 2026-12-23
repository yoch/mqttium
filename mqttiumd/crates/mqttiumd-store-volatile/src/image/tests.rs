//! The shared state against the state a copy gives at the same instant.

use std::fmt::Debug;

use mqttiumd_contract::access::{AccessCheck, SharedAccess};
use mqttiumd_contract::command::{Command, EpochLedger, OpenEpoch};
use mqttiumd_contract::ids::{LogicalOwnerId, OutboundPacketId, RunEpoch, StoreIncarnation};
use mqttiumd_contract::message_expiry::MessageTime;
use mqttiumd_contract::outcome::{OpeningOutcome, StoreOutcome};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptCollection, ReceiptCollectionReply,
};
use mqttiumd_contract::session::SessionDetachment;
use mqttiumd_lab::store::{conformance, ownership_conformance, retained_conformance};
use mqttiumd_store_api::{
    AdminCommand, AdminDone, AdminRefused, Applied, DurableState, DurableStore, ExpiryCursor,
    Limits, MessageExpirySweep, PolicyPurgePage, PurgeScope, QueuedCount, ReadBudget,
    RecoveryCursor, RecoveryPage, RecoveryRefused, Resolved, SessionClockAnchor,
    SessionClockReading, WillPage, WorkPage,
};

use super::*;

/// Notes `row` under `key`, which comes after every other one.
fn note<K: Ord + Debug, V>(table: &mut BTreeMap<K, V>, key: K, row: V) -> Written {
    let last = table.last_key_value().map(|(last, _)| last);
    assert!(last.is_none_or(|last| *last < key), "{last:?} then {key:?}");
    table.insert(key, row);
    Ok(())
}

/// The rows as the writer of an image receives them.
fn state(view: &StateView) -> DurableState {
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
        view.publications(|id, row| note(&mut s.publications, id, row.clone())),
        view.retained(|topic, row| note(&mut s.retained, topic.to_vec(), row.clone())),
        view.payloads(|id, row| note(&mut s.payloads, id, row.clone())),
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
/// its instant, whatever the commands since have changed.
struct Imaged {
    store: VolatileStore,
    views: Vec<(StateView, DurableState)>,
}

impl Imaged {
    fn create(incarnation: StoreIncarnation, limits: Limits) -> Self {
        Self {
            store: VolatileStore::create(incarnation, limits),
            views: Vec::new(),
        }
    }

    fn read_views(&self) {
        for (view, then) in &self.views {
            assert_eq!(view.check(), Ok(()));
            assert_eq!(state(view), *then);
        }
    }

    fn change(&mut self) -> &mut VolatileStore {
        self.read_views();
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

    fn read_work_with_budget(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WorkPage, ReadError> {
        self.store
            .read_work_with_budget(session, after, limit, budget)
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

/// A message with two copies, one of them claimed, a retained message, a
/// replay under way and an armed Will, with the identities of all.
struct Furnished {
    store: VolatileStore,
    claimed: DeliveryId,
    retained: PublicationId,
    will: OperationId,
    target: SessionId,
    owner: SessionId,
}

fn furnished() -> Furnished {
    let world = &mut conformance::World::new(&VolatileStore::create);
    for (seq, payload) in [(1, b"kept"), (2, b"seen")] {
        let packet = u16::try_from(seq).unwrap();
        let command = world.admission(seq, packet, payload, &[world.b, world.c]);
        assert!(world.store.apply(&command).committed_now());
    }
    let (epoch, target, owner) = (world.epoch, world.b, world.c);
    let mut store = std::mem::replace(
        &mut world.store,
        VolatileStore::create(StoreIncarnation::new(1), conformance::fixture_limits()),
    );
    let claimed = DeliveryId {
        publication: conformance::publication_id(epoch, 1),
        index: 0,
    };
    let will = conformance::operation_id(epoch, 9);
    let copy = *store.obligations.get(&claimed).unwrap();
    assert_eq!(copy.target, target);
    store.outbound.insert(
        claimed,
        OutboundRecord {
            started: false,
            target,
            target_revision: copy.target_revision,
            packet_id: OutboundPacketId::new(1).unwrap(),
            claim: will,
        },
    );
    // Held by the retained message alone.
    let retained = conformance::publication_id(epoch, 2);
    for index in 0..2 {
        store.obligations.remove(&DeliveryId {
            publication: retained,
            index,
        });
    }
    let message = store.publications.get_mut(&retained).unwrap();
    message.retain = true;
    store.retained.insert(
        conformance::TOPIC,
        RetainedRecord {
            publication: retained,
            stored_rev: Revision::new(1),
            producer_client_id: b"p".to_vec(),
            producer_owner: None,
        },
    );
    let topic = SharedBytes::copy_from(conformance::TOPIC, 64).unwrap();
    let cutoff = Revision::new(store.revision);
    store.streams.start(target, &topic, cutoff);
    store.sessions.set_opened_by(owner, Some(will));
    store.wills.insert(WillIntent {
        id: will,
        session: owner,
        client_id: store.sessions.get(&owner).unwrap().client_id.clone(),
        owner: None,
        spec: ownership_conformance::will(b"w", Qos::AtMostOnce, false),
        state: WillState::Armed,
    });
    Furnished {
        store,
        claimed,
        retained,
        will,
        target,
        owner,
    }
}

/// Each relation an opening relies on, broken alone.
#[test]
fn a_state_with_a_broken_relation_is_not_written() {
    type Break = fn(&mut Furnished);
    let broken: [(&str, Break); 13] = [
        ("a copy of no message", |f| {
            f.store.publications.remove(&f.claimed.publication);
        }),
        ("a claim of no copy", |f| {
            f.store.obligations.remove(&f.claimed);
        }),
        ("a claim for another session than its copy", |f| {
            f.store.outbound.get_mut(&f.claimed).unwrap().target = f.owner;
        }),
        ("a claim of a session that ended", |f| {
            f.store.sessions.get_mut(&f.target).unwrap().state = SessionState::Terminal;
        }),
        ("a claim of a session since taken over", |f| {
            f.store.sessions.get_mut(&f.target).unwrap().revision = Revision::new(7);
        }),
        ("a retained message that is not stored", |f| {
            f.store.publications.remove(&f.retained);
        }),
        ("a retained message without its payload", |f| {
            let payload = f.store.publications.get(&f.retained).unwrap().payload;
            f.store.payloads.remove(&payload);
        }),
        ("an armed Will of a session that ended", |f| {
            f.store.sessions.remove(&f.owner);
        }),
        ("an armed Will of an earlier connection", |f| {
            f.store.sessions.set_opened_by(f.owner, None);
        }),
        ("a replay that outlives its subscription", |f| {
            f.store.routes.remove(conformance::TOPIC);
        }),
        ("a replay that started after this state", |f| {
            f.store.revision = 0;
        }),
        ("a replay that has gone on before an older one ended", |f| {
            let filter = SharedBytes::copy_from(b"later/#", 64).unwrap();
            let targets = f.store.routes.get(conformance::TOPIC).unwrap().clone();
            f.store.routes.insert(filter.as_slice().to_vec(), targets);
            f.store.revision += 1;
            let row = ReplayStreamRecord {
                cutoff_rev: Revision::new(f.store.revision),
                after_topic: Some(b"later/1".to_vec()),
            };
            f.store.streams.insert(f.target, filter, row);
        }),
        (
            "an armed Will of a session that waits for its client",
            |f| {
                f.store.sessions.get_mut(&f.owner).unwrap().detached =
                    Some(Box::new(SessionDetachment {
                        operation: f.will,
                        deadline: None,
                    }));
            },
        ),
    ];
    for (what, break_it) in broken {
        let mut furnished = furnished();
        assert_eq!(furnished.store.share_state().check(), Ok(()), "{what}");
        break_it(&mut furnished);
        let refused = furnished.store.share_state().check();
        assert_eq!(refused, Err(ReadError::InvalidData), "{what}");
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
