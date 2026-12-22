//! What a store admits, it recovers. Random histories, the same against the
//! store under test and against the reference, drive every account of the
//! limits to its bound; at any point of them the state is read whole, its
//! recovery is paged to its end, and the store is closed and opened again.
//!
//! The generator is seeded: a failure names its case, and the step.
use super::conformance::{
    INCARNATION, World, accounts_match_what_is_held, operation_id, publication_id,
};
use super::durable::*;
use super::ownership_conformance::{open_as, open_command, will};
use super::retained_conformance::admitted as retained_admission;
use mqttiumd_contract::capacity::{
    ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{ClaimDelivery, Command, FinishDelivery, FrozenRecipe, Recipe};
use mqttiumd_contract::effects::RecoveredFact;
use mqttiumd_contract::ids::{DeliveryId, OutboundPacketId, Revision, SessionId, StoreIncarnation};
use mqttiumd_contract::outcome::{RejectReason, StoreOutcome, StoreReply};
use mqttiumd_contract::packet::Qos;

/// The bound a history is driven to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Saturated {
    PayloadBytes,
    References,
    ExchangeSlots,
    ReceiptSlots,
    Sessions,
}

const SATURATED: [Saturated; 5] = [
    Saturated::PayloadBytes,
    Saturated::References,
    Saturated::ExchangeSlots,
    Saturated::ReceiptSlots,
    Saturated::Sessions,
];

/// Room for a whole history in every account but `saturated`, bounded at
/// `bound`.
fn limits(saturated: Saturated, bound: u64) -> Limits {
    let mut limits = Limits {
        payload_bytes: PayloadBytes::new(1 << 20),
        references: References::new(1 << 12),
        exchange_slots: ExchangeSlots::new(1 << 12),
        receipt_slots: ReceiptSlots::new(1 << 12),
        max_targets_per_admission: 8,
        max_topic_bytes: 64,
        max_payload_bytes: 512,
        max_sessions: 256,
        max_route_targets: 256,
    };
    match saturated {
        Saturated::PayloadBytes => limits.payload_bytes = PayloadBytes::new(bound * 64),
        Saturated::References => limits.references = References::new(bound),
        Saturated::ExchangeSlots => limits.exchange_slots = ExchangeSlots::new(bound),
        Saturated::ReceiptSlots => limits.receipt_slots = ReceiptSlots::new(bound),
        Saturated::Sessions => limits.max_sessions = usize::try_from(bound).expect("small"),
    }
    limits
}

/// xorshift64*.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let value = self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 32;
        usize::try_from(value).expect("32 bits") % bound
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.below(from.len())])
    }
}

/// Every fact of a recovery in pages of `limit`.
fn recovered<S: DurableStore>(store: &S, limit: usize) -> Vec<RecoveredFact> {
    let mut facts = Vec::new();
    let mut cursor = None;
    loop {
        let page = store.recover(cursor, limit).expect("a page");
        facts.extend_from_slice(page.facts.as_slice());
        cursor = page.next;
        if cursor.is_none() {
            return facts;
        }
    }
}

/// The two stores under the same history.
struct Pair<S> {
    tested: World<S>,
    reference: World<MemoryStore>,
    sequence: u64,
    /// Refusals for want of the saturated resource.
    refused: usize,
}

impl<S: DurableStore> Pair<S> {
    fn apply(&mut self, command: &Command, saturated: Saturated) {
        let reply = self.tested.store.apply(command);
        assert_eq!(reply, self.reference.store.apply(command), "{command:?}");
        let short = match reply.reply() {
            StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::CapacityExceeded(
                resource,
            ))) => matches!(
                (saturated, resource),
                (Saturated::PayloadBytes, Resource::PayloadBytes)
                    | (Saturated::References, Resource::References)
                    | (Saturated::ExchangeSlots, Resource::ExchangeSlots)
            ),
            // With no slot for a receipt a refusal is not recorded either.
            _ => {
                saturated == Saturated::ReceiptSlots
                    && reply.unknown_cause() == Some(UnknownCause::NoReceiptRoom)
            }
        };
        self.refused += usize::from(short);
    }

    fn admin(&mut self, command: &AdminCommand) -> Result<AdminDone, AdminRefused> {
        let done = self.tested.store.admin(command.clone());
        assert_eq!(
            done,
            self.reference.store.admin(command.clone()),
            "{command:?}"
        );
        done
    }

    fn next(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    /// One step of the history, chosen among those the state allows.
    fn step(&mut self, rng: &mut Rng, saturated: Saturated) {
        let state = self.reference.store.snapshot().expect("the reference");
        let sessions: Vec<SessionId> = state
            .sessions
            .iter()
            .filter(|(_, row)| row.state == SessionState::Active)
            .map(|(id, _)| *id)
            .collect();
        let sequence = self.next();
        let packet = u16::try_from(sequence).expect("a short history");
        let epoch = self.tested.epoch;
        // Sessions are created more often when they are what is to run out.
        let creates = saturated == Saturated::Sessions && rng.below(3) == 0;
        match if creates { 0 } else { rng.below(100) } {
            // A session nobody attached, routed or not.
            0..12 => {
                let client_id = format!("client-{sequence}").into_bytes();
                match self.admin(&AdminCommand::CreateSession { client_id }) {
                    Ok(AdminDone::SessionCreated { session, .. }) => {
                        if rng.below(4) > 0 {
                            let topic = super::conformance::TOPIC.to_vec();
                            let qos = Qos::AtLeastOnce;
                            let _ = self.admin(&AdminCommand::AddRoute {
                                topic,
                                session,
                                qos,
                            });
                        }
                    }
                    Err(AdminRefused::TableFull) if saturated == Saturated::Sessions => {
                        self.refused += 1;
                    }
                    other => panic!("{other:?}"),
                }
            }
            // A session goes with all it holds.
            12..14 => {
                let others: Vec<SessionId> = sessions
                    .into_iter()
                    .filter(|id| *id != self.tested.producer)
                    .collect();
                if let Some(session) = rng.pick(&others) {
                    let _ = self.admin(&AdminCommand::DeleteSession { session });
                }
            }
            // A session with a Will.
            14..20 => {
                let client = format!("will-{}", rng.below(12)).into_bytes();
                let will = (rng.below(3) > 0)
                    .then(|| will(b"will/topic", Qos::AtLeastOnce, rng.below(2) == 0));
                let reply = open_as(
                    &mut self.tested.store,
                    epoch,
                    sequence,
                    &client,
                    None,
                    None,
                    true,
                    will.clone(),
                );
                let expected = open_as(
                    &mut self.reference.store,
                    epoch,
                    sequence,
                    &client,
                    None,
                    None,
                    true,
                    will,
                );
                assert_eq!(reply, expected);
            }
            // A retained message replaces, or with no payload removes.
            20..32 => {
                let topic = format!("retained/{}", rng.below(24));
                let payload = vec![b'r'; rng.below(4) * 40];
                let targets: Vec<SessionId> = Vec::new();
                let command = retained_admission(
                    &self.reference,
                    sequence,
                    topic.as_bytes(),
                    &payload,
                    Qos::AtLeastOnce,
                    &targets,
                );
                self.apply(&command, saturated);
            }
            // The release of an exchange.
            32..38 => {
                let markers: Vec<_> = state
                    .inbound
                    .iter()
                    .filter(|((session, _), _)| *session == self.tested.producer)
                    .map(|((_, packet), marker)| (*packet, marker.exchange))
                    .collect();
                if let Some((packet, exchange)) = rng.pick(&markers) {
                    let command =
                        self.tested
                            .release(sequence, packet.get(), exchange.generation.get());
                    self.apply(&command, saturated);
                }
            }
            // The claim of a queued delivery.
            38..52 => {
                let queued: Vec<(DeliveryId, ObligationRecord)> = state
                    .obligations
                    .iter()
                    .filter(|(id, _)| !state.outbound.contains_key(id))
                    .map(|(id, row)| (*id, *row))
                    .collect();
                if let Some((delivery, row)) = rng.pick(&queued) {
                    let recipe = Recipe::ClaimDelivery(ClaimDelivery {
                        operation: operation_id(epoch, sequence),
                        delivery,
                        target: row.target,
                        target_revision: row.target_revision,
                        packet_id: OutboundPacketId::new(packet).expect("non-zero"),
                    });
                    self.apply(&command(recipe), saturated);
                }
            }
            // The acknowledgement of a claimed one.
            52..58 => {
                let claimed: Vec<(DeliveryId, OutboundRecord)> =
                    state.outbound.iter().map(|(id, row)| (*id, *row)).collect();
                if let Some((delivery, row)) = rng.pick(&claimed) {
                    let recipe = Recipe::FinishDelivery(FinishDelivery {
                        operation: operation_id(epoch, sequence),
                        delivery,
                        target: row.target,
                        target_revision: row.target_revision,
                        packet_id: row.packet_id,
                        claim: row.claim,
                    });
                    self.apply(&command(recipe), saturated);
                }
            }
            // The next epoch, and the receipts of the older ones collected.
            58 => {
                let command = super::conformance::opening_command(&self.reference.store);
                let opened = self.tested.store.open_epoch(&command);
                assert_eq!(opened, self.reference.store.open_epoch(&command));
                let epoch = self.reference.store.ledger().expect("ledger").last_opened();
                self.tested.epoch = epoch;
                self.reference.epoch = epoch;
                if rng.below(2) == 0 {
                    let through = state.ledger.last_opened();
                    let _ = self.admin(&AdminCommand::CollectClosedEpochs { through });
                }
            }
            // A message queued for some of the routed sessions.
            _ => {
                let mut routed: Vec<SessionId> = state
                    .routes
                    .get(super::conformance::TOPIC)
                    .into_iter()
                    .flatten()
                    .map(|target| target.session)
                    .collect();
                while routed.len() > 1 + rng.below(8) {
                    routed.remove(rng.below(routed.len()));
                }
                let payload = vec![b'p'; 1 + rng.below(200)];
                self.tested.route_revision = state.route_revision;
                let command = self.tested.admission(sequence, packet, &payload, &routed);
                self.apply(&command, saturated);
            }
        }
    }

    /// The states are the same, within their limits and recovered whole.
    fn check(&self, rng: &mut Rng) {
        let expected = self.reference.store.snapshot().expect("the reference");
        accounts_match_what_is_held(&expected).expect("the accounts");
        let state = self.tested.store.snapshot().expect("the state is read");
        assert!(state == expected, "{state:?}\n{expected:?}");
        let facts = recovered(&self.reference.store, 64);
        assert!(facts.len() <= InventoryRows::admitted_by(expected.limits).facts());
        let limit = [1, 3, 64][rng.below(3)];
        assert_eq!(recovered(&self.tested.store, limit), facts);
    }
}

fn command(recipe: Recipe) -> Command {
    Command {
        recipe: FrozenRecipe::freeze(recipe).expect("well formed"),
        payload: None,
    }
}

/// Histories of `steps` steps that bring each account to its bound, at
/// three bounds one apart. `reopen` closes a store and opens it again.
pub fn what_is_admitted_is_recovered<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
    reopen: &dyn Fn(S) -> S,
    steps: usize,
) {
    for saturated in SATURATED {
        for bound in 23..=25 {
            let limits = limits(saturated, bound);
            let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (bound << 8 | saturated as u64));
            let mut pair = Pair {
                tested: World::with_limits(make, limits),
                reference: World::with_limits(&MemoryStore::create, limits),
                sequence: 0,
                refused: 0,
            };
            for step in 0..steps {
                pair.step(&mut rng, saturated);
                let reopened = step % (steps / 2) == steps / 2 - 1;
                if reopened {
                    pair.tested = pair.tested.wrap(reopen);
                }
                if reopened || step.is_multiple_of(16) {
                    pair.check(&mut rng);
                }
            }
            assert!(pair.refused > 0, "{saturated:?} at {bound}: not reached");
        }
    }
}

/// A store that holds rows of every account: inbound exchanges and a claim,
/// deliveries and a retained value.
pub fn a_store_of_every_account<S: DurableStore>(
    make: &dyn Fn(StoreIncarnation, Limits) -> S,
) -> World<S> {
    let mut world = World::with_limits(make, limits(Saturated::Sessions, 8));
    let queued = world.admission(1, 1, b"payload", &[world.b, world.c]);
    assert!(world.store.apply(&queued).committed_now());
    let nobody: [SessionId; 0] = [];
    let retained = retained_admission(&world, 2, b"kept", b"value", Qos::AtLeastOnce, &nobody);
    assert!(world.store.apply(&retained).committed_now());
    let claim = Recipe::ClaimDelivery(ClaimDelivery {
        operation: operation_id(world.epoch, 3),
        delivery: DeliveryId {
            publication: publication_id(world.epoch, 1),
            index: 0,
        },
        target: world.b,
        target_revision: Revision::new(1),
        packet_id: OutboundPacketId::new(1).expect("non-zero"),
    });
    assert!(world.store.apply(&command(claim)).committed_now());
    world
}

/// A state with one more row of a kind than its limits admit, for each
/// kind: what no admission makes, and what a store refuses to read. The
/// kinds one limit covers count against it together.
pub fn states_past_a_bound() -> Vec<(&'static str, DurableState)> {
    let world = a_store_of_every_account(&MemoryStore::create);
    let mut full = world.store.snapshot().expect("within every bound");
    full.limits.references = full.accounts.references;
    full.limits.exchange_slots = full.accounts.exchange_slots;
    full.limits.receipt_slots = full.accounts.receipt_slots;
    assert!(MemoryStore::reopen(full.clone()).recover(None, 64).is_ok());
    let delivery = |index| DeliveryId {
        publication: publication_id(world.epoch, 1),
        index,
    };
    let mut past = Vec::new();
    let mut with = |name, change: &dyn Fn(&mut DurableState)| {
        let mut state = full.clone();
        change(&mut state);
        past.push((name, state));
    };
    with("a session", &|state| {
        let row = state.sessions[&world.producer].clone();
        for extra in 0..state.limits.max_sessions as u64 {
            let mut row = row.clone();
            row.client_id = format!("extra-{extra}").into_bytes();
            state.sessions.insert(SessionId::new(1_000 + extra), row);
        }
    });
    with("a delivery", &|state| {
        let row = state.obligations[&delivery(0)];
        state.obligations.insert(delivery(2), row);
    });
    with("a retained value", &|state| {
        let row = state.retained.first_key_value().expect("one").1.clone();
        state.retained.insert(b"another".to_vec(), row);
    });
    with("an inbound exchange", &|state| {
        let ((session, _), marker) = state.inbound.first_key_value().expect("one");
        let (session, marker) = (*session, *marker);
        let packet = mqttiumd_contract::ids::InboundPacketId::new(9).expect("non-zero");
        state.inbound.insert((session, packet), marker);
    });
    with("a claim", &|state| {
        let mut row = state.outbound[&delivery(0)];
        row.target = world.c;
        state.outbound.insert(delivery(1), row);
    });
    with("a receipt", &|state| {
        state.fences.insert(operation_id(world.epoch, 9));
    });
    assert_eq!(full.ledger.incarnation(), INCARNATION);
    past
}

/// A store that holds the receipts of all the openings but one it has room
/// for takes that one, refuses the next without a trace, and reads back what
/// it holds. `from` makes a store of a state, `reopen` closes one and opens
/// it again.
pub fn the_last_opening_receipt_is_read_back<S: DurableStore>(
    from: &dyn Fn(&DurableState) -> S,
    reopen: &dyn Fn(S) -> S,
) {
    let mut limits = limits(Saturated::Sessions, 8);
    limits.receipt_slots = ReceiptSlots::new(1 << 14);
    let world = World::with_limits(&MemoryStore::create, limits);
    let epoch = world.epoch;
    let mut state = world.store.snapshot().expect("a new store");
    let most = OpenReceipts::MAX_ROWS as u64;
    // Refusals hold the receipt of their command as a commit does.
    for sequence in 1..most {
        let open = open_command(epoch, sequence, b"client", None, None, true, None);
        state.operations.insert(
            operation_id(epoch, sequence),
            OperationRecord {
                recipe: open.recipe.to_canonical_bytes(),
                decision: Decision::Rejected(RejectReason::PreconditionFailed),
            },
        );
    }
    state.accounts.receipt_slots = ReceiptSlots::new(most - 1);
    let mut reference = MemoryStore::reopen(state.clone());
    let mut store = from(&state);
    let last = open_command(epoch, most, b"client", None, None, true, None);
    assert!(store.apply(&last).committed_now(), "the last one has room");
    assert!(reference.apply(&last).committed_now());
    let one_more = open_command(epoch, most + 1, b"other", None, None, true, None);
    for _ in 0..2 {
        let full = Applied::unknown(UnknownCause::NoReceiptRoom);
        assert_eq!(store.apply(&one_more), full);
        assert_eq!(reference.apply(&one_more), full);
        let held = reference.snapshot().expect("the reference");
        assert!(store.snapshot().expect("the state is read") == held);
        assert_eq!(
            recovered(&store, 4_096),
            recovered(&reference, 4_096),
            "the pages of the recovery"
        );
        store = reopen(store);
    }
}
