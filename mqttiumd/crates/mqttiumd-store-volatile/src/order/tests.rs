//! The pages of the purge and of the message expiry sweep against their
//! definition, read off the tables, on states and command sequences drawn at
//! random; and the size of the part of a large state that a page reads.
use std::collections::BTreeSet;

use mqttiumd_contract::access::AccessCheck;
use mqttiumd_contract::capacity::{ExchangeSlots, PayloadBytes, References};
use mqttiumd_contract::command::{
    ClaimDelivery, ClaimedPublication, Command, DeliveryCause, FinishDelivery, FrozenRecipe,
    InlineClaim, Recipe,
};
use mqttiumd_contract::flat_map::shared::Walk;
use mqttiumd_contract::ids::{
    OperationId, OutboundPacketId, PayloadId, PayloadSeq, Revision, SessionId,
};
use mqttiumd_contract::message_expiry::{ExpiryState, MessageExpiry, MessageTime};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::NO_ORDER_REV;
use mqttiumd_lab::store::conformance::{World, altered, operation_id};
use mqttiumd_store_api::{
    Budget, DurableState, DurableStore, ExpiryCursor, Limits, MESSAGE_EXPIRY_SWEEP_PUBLICATIONS,
    ObligationPhase, ObligationRecord, OutboundRecord, POLICY_PURGE_PAGE_ROWS, PayloadRecord,
    PublicationRecord, PurgeScope, ReceiptLimit, RetainedRecord, SessionClockAnchor,
    SessionClockReading, Shares,
};

use super::*;
use crate::messages::deliveries;

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// A set of numbers against the standard one, on numbers that share a word,
/// cross words, arrive out of order and leave again.
#[test]
fn a_number_set_is_the_ordered_set_of_its_numbers() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    for spread in [40, 64, 200, 5_000].repeat(10) {
        let (mut set, mut oracle) = (NumberSet::default(), BTreeSet::new());
        for step in 0..600 {
            let number = match random.below(16) {
                0 => u64::from(u32::MAX) - random.below(3),
                1 => u64::MAX - random.below(3),
                2..8 => step + random.below(spread),
                _ => random.below(spread),
            };
            if random.below(5) < 3 {
                set.insert(number);
                oracle.insert(number);
            } else {
                set.remove(number);
                oracle.remove(&number);
            }
            for first in [0, number, number.saturating_add(1), random.below(spread)] {
                assert!(set.from(first).eq(oracle.range(first..).copied()));
            }
        }
    }
}

/// Hides from everybody the topics that end in `0`, and from the second
/// target those that end in `1`.
struct Hides;

impl AccessCheck for Hides {
    fn can_read(&self, _: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        !(topic.ends_with(b"0") || client == b"p1-b" && topic.ends_with(b"1"))
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
}

fn limits() -> Limits {
    Limits {
        budget: Budget::of(1 << 40),
        references: Shares::of(1 << 30),
        exchange_slots: ExchangeSlots::new(1 << 30),
        receipt_slots: ReceiptLimit::of(1 << 30),
        max_targets_per_admission: 1024,
        max_topic_bytes: 256,
        max_payload_bytes: 1024,
        max_sessions: 1 << 20,
        max_subscriptions: 16_384,
        max_subscriptions_per_session: 16_384,
        max_route_targets: 1 << 20,
        max_retained_topics: 4_096,
        max_wills: 1_024,
    }
}

fn payload() -> SharedBytes {
    SharedBytes::copy_from(b"x", 1).unwrap()
}

fn packet(number: u64) -> OutboundPacketId {
    OutboundPacketId::new(u16::try_from(number % 65_535 + 1).unwrap()).unwrap()
}

/// The time of the sweeps.
const NOW: MessageTime = MessageTime {
    logical: 10_000_000_000,
};

/// An expiry of one second, observed at `logical`.
fn expiry(logical: u64) -> MessageExpiry {
    MessageExpiry {
        observed: MessageTime { logical },
        interval: 1,
    }
}

/// Adds to `state` the publication `id` with a live delivery at each of
/// `indexes`, towards `target`.
fn hold(state: &mut DurableState, id: PublicationId, indexes: &[u32], target: SessionId) {
    let sequence = id.sequence().get();
    let payload_id = PayloadId::new(
        id.incarnation(),
        id.epoch(),
        id.owner(),
        PayloadSeq::new(sequence),
    );
    let record = PublicationRecord {
        retained_version: None,
        operation: operation_id(id.epoch(), sequence),
        source: target,
        topic: format!("t/{sequence}").into_bytes(),
        qos: Qos::AtLeastOnce,
        retain: false,
        expiry: None,
        properties: None,
        payload: payload_id,
    };
    state.accounts.publication_bytes += record.own_bytes();
    state.publications.insert(id, record);
    for &index in indexes {
        state.obligations.insert(
            DeliveryId {
                publication: id,
                index,
            },
            ObligationRecord {
                retain: false,
                target,
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                cause: DeliveryCause::LiveExact,
                phase: ObligationPhase::Pending,
                order_rev: NO_ORDER_REV,
            },
        );
    }
    if !indexes.is_empty() {
        let row = PayloadRecord::new(payload(), indexes.len() as u64);
        state.payloads.insert(payload_id, row);
        state.accounts.payloads += 1;
        state.accounts.payload_bytes = PayloadBytes::new(state.accounts.payload_bytes.get() + 1);
        state.accounts.references =
            References::new(state.accounts.references.get() + indexes.len() as u64);
    }
}

/// A world and its state, which has a clock.
fn world() -> (World<VolatileStore>, DurableState) {
    let world = World::with_limits(&VolatileStore::create, limits());
    let mut state = world.store.snapshot().unwrap();
    state.session_clock = Some(SessionClockAnchor {
        reading: SessionClockReading {
            domain: [7; 32],
            tick: 1,
            civil: 1,
        },
        logical: 1,
    });
    (world, state)
}

/// A world whose store holds publications of several scopes, their sequences
/// and the indexes of their deliveries with gaps, some claimed, some
/// retained, some expired, some with nothing left to deliver.
fn drawn(random: &mut Random) -> World<VolatileStore> {
    let (mut world, mut state) = world();
    let spread = [30, 300, 5_000][random.below(3) as usize];
    for _ in 0..random.below(80) {
        let id = PublicationId::new(
            state.ledger.incarnation(),
            RunEpoch::new(1 + random.below(2)),
            LogicalOwnerId::new(random.below(3)),
            PublicationSeq::new(1 + random.below(spread)),
        );
        if state.publications.contains_key(&id) {
            continue;
        }
        let mut indexes = [0, 1, 2, 63, 64, 200, u32::MAX].to_vec();
        indexes.retain(|_| random.one_in(3));
        let target = if random.one_in(2) { world.b } else { world.c };
        hold(&mut state, id, &indexes, target);
        let publication = state.publications.get_mut(&id).unwrap();
        publication.expiry = match random.below(8) {
            0..5 => Some(expiry(1)),
            5 => Some(expiry(NOW.logical)),
            6 => Some(expiry(NOW.logical + 1)),
            _ => None,
        };
        for &index in &indexes {
            if random.one_in(4) {
                let packet_id = packet(state.outbound.len() as u64);
                state.outbound.insert(
                    DeliveryId {
                        publication: id,
                        index,
                    },
                    OutboundRecord {
                        target,
                        target_revision: Revision::new(1),
                        packet_id,
                        claim: operation_id(id.epoch(), id.sequence().get()),
                    },
                );
            }
        }
        let publication = state.publications.get_mut(&id).unwrap();
        if random.one_in(5) && !state.retained.contains_key(&publication.topic) {
            publication.retain = true;
            let row = state
                .payloads
                .entry(publication.payload)
                .or_insert_with(|| {
                    state.accounts.payloads += 1;
                    state.accounts.payload_bytes =
                        PayloadBytes::new(state.accounts.payload_bytes.get() + 1);
                    PayloadRecord::new(payload(), 0)
                });
            row.references += 1;
            state.accounts.references = References::new(state.accounts.references.get() + 1);
            let retained = RetainedRecord {
                publication: id,
                producer_client_id: b"p1-producer".to_vec(),
                producer_owner: None,
                stored_rev: NO_ORDER_REV,
            };
            let message = row.bytes.len() as u64 + publication.own_bytes();
            state.accounts = state.accounts.with(retained.accounts(message)).unwrap();
            state.retained.insert(publication.topic.clone(), retained);
        }
    }
    state.accounts.exchange_slots = ExchangeSlots::new(state.outbound.len() as u64);
    world.store = VolatileStore::reopen(state);
    world
}

fn frozen(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).unwrap(),
        payload: None,
        digest: None,
    }
}

/// The commands of a run: admissions to up to three targets, one of them
/// claimed in the admission at times, then claims and finishes in any order.
struct Run {
    sequence: u64,
    pending: Vec<(DeliveryId, SessionId)>,
    claimed: Vec<(DeliveryId, SessionId, OutboundPacketId, OperationId)>,
}

impl Run {
    /// Above every sequence of `drawn`.
    fn new() -> Self {
        Self {
            sequence: 10_000,
            pending: Vec::new(),
            claimed: Vec::new(),
        }
    }

    fn step(&mut self, world: &mut World<VolatileStore>, random: &mut Random) {
        self.sequence += 1 + random.below(3) * random.below(80);
        let operation = operation_id(world.epoch, self.sequence);
        // What the pages and the session's end took is no longer a command's.
        let store = &world.store;
        self.pending
            .retain(|(delivery, _)| store.delivery(delivery).is_some());
        self.claimed
            .retain(|(delivery, ..)| store.delivery(delivery).is_some());
        let command = match random.below(3) {
            0 => {
                let targets = &[world.b, world.c, world.producer][..random.below(4) as usize];
                let topic = format!("p1/{}", self.sequence);
                let admission =
                    altered(&world.admission(self.sequence, 1, b"x", targets), |admit| {
                        admit.qos = Qos::AtLeastOnce;
                        admit.costs.exchange_slots = ExchangeSlots::ZERO;
                        admit.topic = SharedBytes::copy_from(topic.as_bytes(), 256).unwrap();
                    });
                let publication =
                    mqttiumd_lab::store::conformance::publication_id(world.epoch, self.sequence);
                let deliveries = targets
                    .iter()
                    .zip(0..)
                    .map(|(&target, index)| (DeliveryId { publication, index }, target));
                if targets.len() == 1 && random.one_in(2) {
                    let packet_id = packet(self.sequence);
                    self.claimed.extend(
                        deliveries.map(|(delivery, to)| (delivery, to, packet_id, operation)),
                    );
                    let bytes = admission.recipe.to_canonical_bytes();
                    let Ok(Recipe::AdmitPublication(admit)) =
                        Recipe::decode_canonical(&bytes, 16, 65_535)
                    else {
                        panic!("an admission");
                    };
                    Command {
                        payload: admission.payload,
                        ..frozen(Recipe::ClaimedPublication(ClaimedPublication {
                            admission: admit,
                            claim: InlineClaim {
                                target_index: 0,
                                packet_id,
                            },
                        }))
                    }
                } else {
                    self.pending.extend(deliveries);
                    admission
                }
            }
            1 if !self.pending.is_empty() => {
                let at = random.below(self.pending.len() as u64) as usize;
                let (delivery, target) = self.pending.swap_remove(at);
                let packet_id = packet(self.sequence);
                self.claimed.push((delivery, target, packet_id, operation));
                frozen(Recipe::ClaimDelivery(ClaimDelivery {
                    operation,
                    delivery,
                    target,
                    target_revision: Revision::new(1),
                    packet_id,
                }))
            }
            _ if !self.claimed.is_empty() => {
                let at = random.below(self.claimed.len() as u64) as usize;
                let (delivery, target, packet_id, claim) = self.claimed.swap_remove(at);
                frozen(Recipe::FinishDelivery(FinishDelivery {
                    operation,
                    delivery,
                    target,
                    target_revision: Revision::new(1),
                    packet_id,
                    claim,
                }))
            }
            _ => return,
        };
        let applied = world.store.apply(&command);
        assert!(applied.committed_now(), "{applied:?} {command:?}");
    }
}

/// The order is that of the messages, and each has its deliveries in order.
fn check_order(store: &VolatileStore) {
    let live: BTreeSet<_> = deliveries(&store.messages, Walk::All)
        .map(|(id, ..)| id)
        .collect();
    let publications: BTreeSet<_> = store.messages.iter().map(|(id, _)| id).collect();
    assert!(store.publication_order.from(None).eq(publications));
    let ordered = store.deliveries_after(None).map(|(id, ..)| id);
    assert!(ordered.eq(live));
}

/// Whether the live delivery `id` is claimed.
fn is_claimed(store: &VolatileStore, id: &DeliveryId) -> bool {
    store.delivery(id).unwrap().1.packet_id.is_some()
}

/// The page of a purge as it is defined: of the live deliveries after the
/// cursor, the first `limit` in order; of those, the unclaimed ones their
/// target may not read.
fn purge_by_definition(
    store: &VolatileStore,
    after: Option<DeliveryId>,
    limit: usize,
) -> (Vec<DeliveryId>, Option<DeliveryId>) {
    let mut keys: Vec<_> = deliveries(&store.messages, Walk::All)
        .map(|(id, ..)| id)
        .filter(|delivery| after.is_none_or(|after| *delivery > after))
        .collect();
    keys.sort_unstable();
    let more = keys.len() > limit;
    keys.truncate(limit);
    let next = keys.last().copied().filter(|_| more);
    keys.retain(|delivery| {
        let (message, row) = store.delivery(delivery).unwrap();
        let (_, target) = store.sessions.at(row.target).unwrap();
        let topic = &message.rest().unwrap().topic;
        row.packet_id.is_none()
            && !Hides.can_read(None, target.client_id.as_slice(), topic.as_slice())
    });
    (keys, next)
}

/// Whole passes, commands between their pages.
#[test]
fn a_purge_page_is_the_one_its_definition_selects() {
    let mut random = Random(0x5851_f42d_4c95_7f2d);
    let mut removed = 0;
    for _ in 0..200 {
        let mut world = drawn(&mut random);
        check_order(&world.store);
        let mut run = Run::new();
        let mut after = None;
        loop {
            for _ in 0..random.below(12) {
                run.step(&mut world, &mut random);
            }
            check_order(&world.store);
            let limit = 1 + random.below(20) as usize;
            let (ends, next) = purge_by_definition(&world.store, after, limit);
            let page = world
                .store
                .purge_unreadable(&Hides, &PurgeScope::All, after, limit)
                .unwrap();
            let selected: Vec<_> = page
                .removed
                .as_slice()
                .iter()
                .map(|item| item.delivery)
                .collect();
            assert_eq!(
                (selected, page.more, page.next),
                (ends, next.is_some(), next)
            );
            check_order(&world.store);
            removed += page.removed.len();
            after = page.next;
            if !page.more {
                break;
            }
        }
    }
    assert!(removed > 500, "{removed} deliveries purged");
}

/// The page of a sweep as it is defined: of the publications after the
/// cursor, the first `limit` in order; of those that expired, the unclaimed
/// deliveries and the retained values. Third, the claimed ones, which stay.
fn sweep_by_definition(
    store: &VolatileStore,
    after: Option<PublicationId>,
    limit: usize,
) -> (Vec<DeliveryId>, u32, u32, Option<PublicationId>) {
    let mut ids: Vec<_> = store
        .messages
        .iter()
        .map(|(id, _)| id)
        .filter(|id| after.is_none_or(|after| *id > after))
        .collect();
    ids.sort_unstable();
    let more = ids.len() > limit;
    ids.truncate(limit);
    let (mut removed, mut retained, mut claimed) = (Vec::new(), 0, 0);
    for &id in &ids {
        let expiry = store.messages.get(&id).and_then(|row| row.expiry());
        if expiry.is_none_or(|expiry| expiry.state(NOW) != ExpiryState::Expired) {
            continue;
        }
        retained += (store.retained.values())
            .filter(|value| value.publication == id)
            .count() as u32;
        let (sent, waiting): (Vec<_>, Vec<_>) = deliveries(&store.messages, Walk::All)
            .map(|(id, ..)| id)
            .filter(|delivery| delivery.publication == id)
            .partition(|delivery| is_claimed(store, delivery));
        claimed += sent.len() as u32;
        removed.extend(waiting);
    }
    removed.sort_unstable();
    let next = ids.last().copied().filter(|_| more);
    (removed, retained, claimed, next)
}

/// Whole passes, commands between their pages.
#[test]
fn a_sweep_page_is_the_one_its_definition_selects() {
    let mut random = Random(0x2545_f491_4f6c_dd1d);
    let (mut removed, mut retained, mut claimed) = (0, 0, 0);
    for _ in 0..200 {
        let mut world = drawn(&mut random);
        assert!(world.store.validated);
        let mut run = Run::new();
        let mut after = None;
        loop {
            for _ in 0..random.below(4) {
                run.step(&mut world, &mut random);
            }
            let limit = 1 + random.below(u64::from(MESSAGE_EXPIRY_SWEEP_PUBLICATIONS)) as u32;
            let expected = sweep_by_definition(&world.store, after, limit as usize);
            claimed += expected.2;
            let page = world
                .store
                .expire_messages(NOW, after.map(ExpiryCursor::AfterPublication), limit)
                .unwrap();
            let next = page.next.map(|next| match next {
                ExpiryCursor::AfterPublication(id) => id,
                within => panic!("no message has more copies than a page: {within:?}"),
            });
            let ended: Vec<_> = page
                .removed
                .as_slice()
                .iter()
                .map(|item| item.delivery)
                .collect();
            removed += ended.len();
            retained += page.retained_removed;
            assert_eq!(page.more, expected.3.is_some());
            assert_eq!(
                (ended, page.retained_removed, next),
                (expected.0, expected.1, expected.3)
            );
            check_order(&world.store);
            after = next;
            if !page.more {
                break;
            }
        }
    }
    assert!(
        removed > 500 && retained > 100 && claimed > 500,
        "{removed} deliveries, {retained} retained values, {claimed} claimed"
    );
}

/// A sweep that starts each page where the store says that the first expired
/// message stands, with commands between its pages, leaves what a walk of every
/// message leaves, and ends.
#[test]
fn a_sweep_from_the_first_expired_removes_what_a_walk_of_all_removes() {
    let mut random = Random(0x6a09_e667_f3bc_c908);
    let (mut removed, mut claimed) = (0, 0);
    for _ in 0..300 {
        let mut world = drawn(&mut random);
        let mut run = Run::new();
        for now in [0, NOW.logical / 2, NOW.logical] {
            let now = MessageTime { logical: now };
            let mut pages = 0;
            while let Some(from) = world.store.first_expired(now) {
                let page = world.store.expire_messages(now, Some(from), 4).unwrap();
                removed += page.removed.len();
                pages += 1;
                assert!(pages < 1_000, "the sweep goes round at {from:?}");
                check_order(&world.store);
                if pages < 20 {
                    run.step(&mut world, &mut random);
                }
            }
        }
        let (waiting, retained, sent, _) = sweep_by_definition(&world.store, None, usize::MAX);
        assert_eq!((waiting, retained), (vec![], 0));
        claimed += sent;
    }
    assert!(
        removed > 500 && claimed > 500,
        "{removed} deliveries, {claimed} claimed"
    );
}

/// What has not expired is not visited, nor what a sweep has visited.
#[test]
fn a_sweep_of_a_large_state_reads_what_has_expired() {
    let (world, mut state) = world();
    let id = |sequence| mqttiumd_lab::store::conformance::publication_id(world.epoch, sequence);
    for sequence in 1..=50_000 {
        hold(&mut state, id(sequence), &[0], world.c);
        let interval = if sequence % 10_000 == 0 { 1 } else { 1_000 };
        state.publications.get_mut(&id(sequence)).unwrap().expiry = Some(MessageExpiry {
            interval,
            ..expiry(1)
        });
    }
    let mut store = VolatileStore::reopen(state);
    for sequence in (10_000..=50_000).step_by(10_000) {
        let (walked, page) = steps(|| {
            let from = store.first_expired(NOW);
            assert_eq!(from, Some(ExpiryCursor::AfterPublication(id(sequence - 1))));
            store.expire_messages(NOW, from, 4).unwrap()
        });
        assert_eq!(page.removed.len(), 1);
        assert!(walked <= 16, "{walked} steps");
    }
    assert_eq!(store.first_expired(NOW), None);
    assert!(store.has_expiring_publications());
}

/// `deliveries` live deliveries, four to a publication, all expired.
fn large(deliveries: u64) -> VolatileStore {
    let (world, mut state) = world();
    for sequence in 1..=deliveries / 4 {
        let id = mqttiumd_lab::store::conformance::publication_id(world.epoch, sequence);
        hold(&mut state, id, &[0, 1, 2, 3], world.c);
        state.publications.get_mut(&id).unwrap().expiry = Some(expiry(1));
    }
    let store = VolatileStore::reopen(state);
    assert!(store.validated);
    store
}

/// The walk steps of one call, and that call's result.
fn steps<T>(call: impl FnOnce() -> T) -> (u64, T) {
    let before = STEPS.with(std::cell::Cell::get);
    let result = call();
    (STEPS.with(std::cell::Cell::get) - before, result)
}

/// A page of a purge walks its own deliveries and their publications,
/// wherever its cursor is in a state of 200,000 deliveries.
#[test]
fn a_purge_page_of_a_large_state_walks_its_own_deliveries() {
    const DELIVERIES: usize = 200_000;
    let mut store = large(DELIVERIES as u64);
    let (mut after, mut pages) = (None, 0);
    loop {
        let (walked, page) = steps(|| {
            store
                .purge_unreadable(&Hides, &PurgeScope::All, after, POLICY_PURGE_PAGE_ROWS)
                .unwrap()
        });
        // Four deliveries of each publication.
        let rows = POLICY_PURGE_PAGE_ROWS as u64 / 4;
        assert!(
            page.more && walked >= rows && walked <= 2 * rows,
            "page {pages} walked {walked} steps"
        );
        pages += 1;
        after = page.next;
        if pages == DELIVERIES / POLICY_PURGE_PAGE_ROWS {
            break;
        }
    }
}

/// So does a page of a sweep, for its four publications.
#[test]
fn a_sweep_page_of_a_large_state_walks_its_own_publications() {
    let mut store = large(200_000);
    for sequence in (0..50_000).step_by(997) {
        let after = mqttiumd_lab::store::conformance::publication_id(RunEpoch::new(1), sequence);
        let after = Some(ExpiryCursor::AfterPublication(after));
        let (walked, page) = steps(|| store.expire_messages(NOW, after, 4).unwrap());
        assert_eq!((page.removed.len(), page.more), (16, true));
        assert!(
            (4..=16).contains(&walked),
            "the page after {sequence} walked {walked} steps"
        );
    }
}

/// So does a page of the queue of one client: the first one costs the same
/// however many messages wait.
#[test]
fn the_first_page_of_a_long_queue_walks_its_own_deliveries() {
    for waiting in [20, 10_000] {
        let store = large(waiting);
        let (.., row) = deliveries(&store.messages, Walk::All).next().expect("one");
        let (target, _) = *store.sessions.at(row.target).expect("its session");
        let (walked, page) = steps(|| store.read_work(target, None, 8).unwrap());
        assert_eq!(page.items.as_slice().len(), 8);
        assert!(page.next.is_some());
        assert!((8..=9).contains(&walked), "{waiting} wait, {walked} steps");
    }
}
