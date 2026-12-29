//! What the storage engine owes whatever keeps it, asked of the log store:
//! the same commands give the answers and the state of the reference store
//! (`MemoryStore`), given one by one or in a group, and what was answered is
//! there when the store opens again.
//!
//! Each test runs with the contents of the messages in memory and in the
//! file, and the store opens again from its log alone and from a checkpoint
//! ([`each_case`]).

#[path = "engine/contents.rs"]
mod contents;
#[path = "engine/expiry.rs"]
mod expiry;
#[cfg(feature = "log-write-points")]
#[path = "engine/faults.rs"]
mod faults;
#[path = "engine/files.rs"]
mod files;
#[path = "engine/group.rs"]
mod group;
#[cfg(feature = "log-write-points")]
#[path = "engine/kills.rs"]
mod kills;
#[cfg(feature = "log-write-points")]
#[path = "engine/memory.rs"]
mod memory;
#[path = "engine/pubsub.rs"]
mod pubsub;
#[path = "engine/receipts.rs"]
mod receipts;
#[path = "engine/retained.rs"]
mod retained;
#[path = "engine/sessions.rs"]
mod sessions;
#[path = "engine/steps.rs"]
mod steps;
#[path = "engine/targets.rs"]
mod targets;
#[path = "engine/will.rs"]
mod will;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use mqttiumd_contract::capacity::{BoundedVec, ExchangeSlots, References};
use mqttiumd_contract::command::{
    AdmitPublication, ChangeSubscriptions, ClaimDelivery, Command, FinishDelivery, FrozenRecipe,
    Recipe, UpdateSubscriptions,
};
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, OutboundPacketId, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{
    ExpiringAdmission, ExpiringPublication, MessageExpiry, MessageTime,
};
use mqttiumd_contract::outcome::{RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{
    GrantedSubscriptionChange, SubscriptionChange, SubscriptionOptions, WorkItem,
};
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptCollection, ReceiptCollectionReply};
use mqttiumd_contract::replay_page::{PAGE_SIZE, ReplayPage};
use mqttiumd_contract::retained::{RetainMask, RetainedPublication};
use mqttiumd_lab::store::child_spawns::settle;
use mqttiumd_lab::store::conformance::{
    INCARNATION, TOPIC, World, accounts_match_what_is_held, altered, fixture_limits, open,
    operation_id, publication_id,
};
use mqttiumd_lab::store::durable::{MemoryStore, settled};
use mqttiumd_lab::store::retained_conformance::expiry::at;
use mqttiumd_store_api::{
    AdminCommand, Applied, Budget, Durability, DurableState, DurableStore, Limits, ReceiptLimit,
    Resolved, Shares,
};
use mqttiumd_store_volatile::{Contents, LogStore};

/// Where a store keeps the contents, and what it opens again from.
#[derive(Clone, Copy, Debug)]
struct Case {
    contents: Contents,
    /// A checkpoint follows each change and comes before each close: the
    /// contents are read from the file, and the log holds nothing.
    checkpointed: bool,
}

fn each_case(test: impl Fn(Case)) {
    for contents in [Contents::InMemory, Contents::OnFile] {
        for checkpointed in [false, true] {
            let case = Case {
                contents,
                checkpointed,
            };
            // Said by the test that fails.
            println!("{case:?}");
            test(case);
        }
    }
}

/// The directory of one store, removed with it.
struct Files {
    dir: PathBuf,
    case: Case,
}

impl Files {
    fn new(case: Case) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("mqttiumd-engine-{}-{number}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).expect("a directory");
        Self { dir, case }
    }

    fn path(&self) -> PathBuf {
        self.dir.join("store.sqlite")
    }

    fn create(&self, incarnation: StoreIncarnation, limits: Limits) -> LogStore {
        let contents = self.case.contents;
        LogStore::open_with_contents(&self.path(), incarnation, limits, None, false, contents)
            .expect("a new store")
    }

    fn world(&self, limits: Limits) -> World<LogStore> {
        World::with_limits(
            &|incarnation, limits| self.create(incarnation, limits),
            limits,
        )
    }

    /// Opens the store that was closed.
    fn open(&self, limits: Limits) -> LogStore {
        settle();
        let contents = self.case.contents;
        LogStore::open_with_contents(&self.path(), INCARNATION, limits, None, true, contents)
            .expect("the store opens again")
    }

    fn checkpoint(&self, store: &mut LogStore) {
        if self.case.checkpointed {
            store.compact().expect("a checkpoint");
            #[cfg(feature = "log-write-points")]
            if self.case.contents == Contents::OnFile {
                let (contents, _, whole) = store.held_and_filed();
                assert_eq!((contents, whole), (0, 0), "in memory");
            }
        }
    }

    fn reopen(&self, mut store: LogStore) -> LogStore {
        let limits = store.limits().expect("its limits");
        self.checkpoint(&mut store);
        drop(store);
        self.open(limits)
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Room for many exchanges and receipts.
fn roomy() -> Limits {
    Limits {
        budget: Budget::of(1 << 20),
        references: Shares::of(100_000),
        exchange_slots: ExchangeSlots::new(4),
        receipt_slots: ReceiptLimit::of(100_000),
        ..fixture_limits()
    }
}

/// Two log stores and the reference, prepared alike. One log store receives
/// groups; the other two receive the same commands one after the other.
struct Twin {
    grouped: World<LogStore>,
    sequential: World<LogStore>,
    model: World<MemoryStore>,
    failing: bool,
    files: [Files; 2],
}

impl Twin {
    fn new(case: Case, limits: Limits) -> Self {
        let files = [Files::new(case), Files::new(case)];
        let twin = Self {
            grouped: files[0].world(limits),
            sequential: files[1].world(limits),
            model: World::with_limits(&MemoryStore::create, limits),
            failing: false,
            files,
        };
        twin.state();
        twin
    }

    fn checkpoint(&mut self) {
        if !self.failing {
            self.files[0].checkpoint(&mut self.grouped.store);
            self.files[1].checkpoint(&mut self.sequential.store);
        }
    }

    /// One group on one store, the same commands in order on the others:
    /// equal answers, equal states.
    fn compare(&mut self, commands: &[Command]) -> Vec<Applied> {
        let members: Vec<&Command> = commands.iter().collect();
        let grouped = (self.grouped.store)
            .apply_group(&members)
            .expect("within the bound");
        let sequential = self.one_by_one(commands);
        assert_eq!(grouped, sequential, "the answers of the group");
        self.checkpoint();
        self.state();
        grouped
    }

    /// The commands in order on the two stores that receive no group.
    fn one_by_one(&mut self, commands: &[Command]) -> Vec<Applied> {
        commands
            .iter()
            .map(|command| {
                let applied = self.sequential.store.apply(command);
                assert_eq!(applied, self.model.store.apply(command), "the reference");
                applied
            })
            .collect()
    }

    fn apply(&mut self, command: &Command) -> Applied {
        self.compare(std::slice::from_ref(command))
            .pop()
            .expect("one answer")
    }

    /// Serves in one group a page of each replay open for `session`: the
    /// commands from `sequence`, whose copies are numbered from `first`.
    fn serve(&mut self, session: SessionId, sequence: u64, first: u64) {
        self.serve_at(session, (sequence, first), at(0));
    }

    fn serve_at(&mut self, session: SessionId, numbers: (u64, u64), now: MessageTime) {
        let pages = pages(&self.state(), self.model.epoch, session, numbers, now);
        assert!(!pages.is_empty(), "no replay is open");
        let served = committed_now(&self.compare(&pages));
        assert_eq!(served, vec![true; pages.len()]);
    }

    /// The same change on the three stores: the same answer.
    fn each<T: PartialEq + std::fmt::Debug>(
        &mut self,
        change: impl Fn(&mut dyn DurableStore) -> T,
    ) -> T {
        let answer = change(&mut self.grouped.store);
        assert_eq!(change(&mut self.sequential.store), answer);
        assert_eq!(change(&mut self.model.store), answer, "the reference");
        self.checkpoint();
        self.state();
        answer
    }

    /// The medium of the three stores at once.
    fn durability(&mut self, durability: Durability) {
        self.failing = durability != Durability::Available;
        self.grouped.store.set_durability(durability);
        self.sequential.store.set_durability(durability);
        self.model.store.set_durability(durability);
    }

    fn resolve(&mut self, operation: OperationId) -> Resolved {
        self.each(|store| store.resolve_and_fence(operation))
    }

    /// The next run begins on the three stores.
    fn open_epoch(&mut self) -> RunEpoch {
        let epoch = open(&mut self.model.store);
        assert_eq!(open(&mut self.grouped.store), epoch);
        assert_eq!(open(&mut self.sequential.store), epoch);
        self.checkpoint();
        self.state();
        epoch
    }

    /// The receipts that this closes leave the three stores.
    fn collect(&mut self, closure: ReceiptClosure) {
        let limit = 128;
        let collected =
            self.each(|store| store.collect_receipts(ReceiptCollection { closure, limit }));
        assert!(matches!(
            collected,
            Ok(ReceiptCollectionReply::Applied { .. })
        ));
    }

    /// The state of the three stores, which is one once each has let go the
    /// values that no replay owes.
    fn state(&self) -> DurableState {
        let state = self.model.store.snapshot().expect("healthy");
        assert_eq!(accounts_match_what_is_held(&state), Ok(()));
        let expected = settled(&state);
        for log in [&self.grouped, &self.sequential] {
            let held = log.store.snapshot().expect("healthy");
            assert_eq!(settled(&held), expected);
        }
        state
    }

    /// The log stores closed and opened again: they hold the same.
    fn reopen(self) -> Self {
        let twin = Self {
            grouped: self.grouped.wrap(|store| self.files[0].reopen(store)),
            sequential: self.sequential.wrap(|store| self.files[1].reopen(store)),
            ..self
        };
        twin.state();
        twin
    }
}

fn command(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
        digest: None,
    }
}

/// The copy of the message `publication` for its receiver of this place.
fn delivery(epoch: RunEpoch, publication: u64, index: u32) -> DeliveryId {
    DeliveryId {
        publication: publication_id(epoch, publication),
        index,
    }
}

fn claim(
    epoch: RunEpoch,
    sequence: u64,
    delivery: DeliveryId,
    target: SessionId,
    packet: u16,
) -> Command {
    command(Recipe::ClaimDelivery(ClaimDelivery {
        operation: operation_id(epoch, sequence),
        delivery,
        target,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(packet).expect("non-zero"),
    }))
}

/// The end of a delivery that the operation `claimed_as` of its run claimed.
fn finish(
    epoch: RunEpoch,
    sequence: u64,
    delivery: DeliveryId,
    target: SessionId,
    packet: u16,
    claimed_as: u64,
) -> Command {
    let claim = operation_id(epoch, claimed_as);
    finished_by(epoch, sequence, delivery, target, packet, claim)
}

fn finished_by(
    epoch: RunEpoch,
    sequence: u64,
    delivery: DeliveryId,
    target: SessionId,
    packet: u16,
    claim: OperationId,
) -> Command {
    command(Recipe::FinishDelivery(FinishDelivery {
        operation: operation_id(epoch, sequence),
        delivery,
        target,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(packet).expect("non-zero"),
        claim,
    }))
}

/// The route of the fixture towards `session` is made, or taken.
fn route(
    epoch: RunEpoch,
    sequence: u64,
    session: SessionId,
    routes: Revision,
    subscribe: bool,
) -> Command {
    let change = SubscriptionChange {
        topic: SharedBytes::copy_from(TOPIC, 256).expect("fits"),
        subscribe,
    };
    command(Recipe::ChangeSubscriptions(ChangeSubscriptions {
        operation: operation_id(epoch, sequence),
        session,
        session_revision: Revision::new(1),
        route_revision: routes,
        changes: BoundedVec::from_slice(&[change], 1).expect("fits"),
    }))
}

/// This message, as it is once retained on its topic, where nothing was if it
/// is empty; with this lifetime if it has one.
fn kept(message: &Command, expiry: Option<MessageExpiry>) -> Command {
    kept_as(message, expiry, |_| {})
}

/// The same with a last change, which may be one that no client can send.
fn kept_as(
    message: &Command,
    expiry: Option<MessageExpiry>,
    change: impl FnOnce(&mut AdmitPublication),
) -> Command {
    let mut canonical = Vec::new();
    let recipe = message.recipe.get();
    recipe
        .encode_canonical(&mut canonical)
        .expect("well formed");
    let Ok(Recipe::AdmitPublication(mut admission)) =
        Recipe::decode_canonical(&canonical, 16, 1024)
    else {
        panic!("not an admission");
    };
    admission.retain = true;
    let value = u64::from(admission.payload.length.get() != 0);
    admission.costs.references = References::new(admission.targets.len() as u64 + value);
    change(&mut admission);
    let publication = RetainedPublication {
        admission,
        retain_targets: RetainMask::EMPTY,
    };
    Command {
        payload: message.payload.clone(),
        ..command(match expiry {
            None => Recipe::RetainedPublication(publication),
            Some(expiry) => Recipe::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos12(publication),
                expiry,
            }),
        })
    }
}

/// `session` subscribes to `filters`, which opens a replay for each.
fn replay(
    epoch: RunEpoch,
    sequence: u64,
    session: SessionId,
    routes: Revision,
    qos: Qos,
    filters: &[&[u8]],
) -> Command {
    let changes: Vec<_> = (filters.iter())
        .map(|filter| GrantedSubscriptionChange {
            topic: SharedBytes::copy_from(filter, 256).expect("fits"),
            granted: Some(qos),
            options: SubscriptionOptions::DEFAULT,
            identifier: None,
        })
        .collect();
    command(Recipe::UpdateSubscriptions(UpdateSubscriptions {
        operation: operation_id(epoch, sequence),
        session,
        session_revision: Revision::new(1),
        route_revision: routes,
        changes: BoundedVec::from_slice(&changes, 8).expect("fits"),
    }))
}

/// At `now` a page of each replay open for `session` in `state`: the commands
/// from `sequence`, whose copies are numbered from `first`.
fn pages(
    state: &DurableState,
    epoch: RunEpoch,
    session: SessionId,
    (sequence, first): (u64, u64),
    now: MessageTime,
) -> Vec<Command> {
    let open = state.replay_streams.keys().filter(|key| key.0 == session);
    (0..)
        .zip(open)
        .map(|(place, &(session, cutoff, change))| {
            command(Recipe::ReplayPage(ReplayPage {
                operation: operation_id(epoch, sequence + place),
                session,
                session_revision: Revision::new(1),
                cutoff,
                change,
                first_publication: publication_id(epoch, first + place * u64::from(PAGE_SIZE)),
                limit: PAGE_SIZE,
                observed: now,
            }))
        })
        .collect()
}

/// This message, sent at QoS 1.
fn qos1(message: &Command) -> Command {
    altered(message, |admit| {
        admit.qos = Qos::AtLeastOnce;
        admit.costs.exchange_slots = ExchangeSlots::ZERO;
    })
}

fn operation(command: &Command) -> OperationId {
    command.recipe.get().operation()
}

fn rejected(reason: RejectReason) -> StoreReply {
    StoreReply::Outcome(StoreOutcome::RejectedCertain(reason))
}

fn committed_now(replies: &[Applied]) -> Vec<bool> {
    replies.iter().map(Applied::committed_now).collect()
}

fn wrote(replies: &[Applied]) -> Vec<bool> {
    replies.iter().map(Applied::wrote).collect()
}
