//! The checks of a recovery page as they were written before they used
//! indexes: each fact compared with every row held and every earlier fact
//! of its page. They are the reference of `Owner::plan_recovery`, which
//! must accept and refuse exactly the pages they accept and refuse.

use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{InboundPhase, OwnerAuthority};
use crate::contract::outcome::{
    EpochOpened, EpochOpening, Knowledge, OpeningOutcome, OpeningReply,
};
use crate::contract::pubsub::{DeliveryClaim, NO_ORDER_REV, SubscriptionOptions};
use crate::contract::receipts::{ReceiptClosure, ReceiptOrigin};
use crate::contract::session::SessionExpiry;
use alloc::vec::Vec;

/// The facts of one kind read so far on a page, before `upto`. The order
/// of an inventory puts the facts of one kind together: they start where
/// the first of them was seen and end where a later kind starts.
pub(super) fn run<'a>(
    facts: &'a [RecoveredFact],
    starts: &[Option<usize>; 10],
    rank: FactRank,
    upto: usize,
) -> &'a [RecoveredFact] {
    let index = rank as usize;
    let Some(start) = starts.get(index).copied().flatten() else {
        return &[];
    };
    let end = starts
        .iter()
        .skip(index + 1)
        .find_map(|later| *later)
        .unwrap_or(upto)
        .min(upto);
    facts.get(start..end).unwrap_or(&[])
}

impl Owner {
    /// The linear checks of a recovery page.
    fn plan_recovery_linear(&self, facts: &[RecoveredFact], last: bool) -> Result<Change, Stop> {
        let Some(mut order) = self.recovery.clone() else {
            return Err(IMPOSSIBLE);
        };
        let mut epoch_recovered = self.epoch_recovered;
        let mut limits = self.limits.is_some();
        let mut route_table = self.route_revision.is_some();
        let mut starts = [None; 10];
        let session_named = |sessions: &[RecoveredFact], id: SessionId| {
            self.sessions.as_slice().iter().any(|held| held.id == id)
                || sessions.iter().any(
                    |fact| matches!(fact, RecoveredFact::Session { session, .. } if *session == id),
                )
        };
        for (position, fact) in facts.iter().enumerate() {
            order.admit(fact).map_err(|_| IMPOSSIBLE)?;
            let rank = fact.rank();
            if let Some(start) = starts.get_mut(rank as usize)
                && start.is_none()
            {
                *start = Some(position);
            }
            let same = run(facts, &starts, rank, position);
            let valid = match fact {
                RecoveredFact::ReceiptFrontier(closure) => {
                    closure.origin.incarnation == self.incarnation
                        && closure.origin.epoch < self.epoch
                }
                RecoveredFact::OutboundDelivery {
                    delivery,
                    target,
                    target_revision,
                    qos,
                    claim,
                    expiry,
                    ..
                } => self.valid_outbound_fact_linear(
                    *delivery,
                    *target,
                    *target_revision,
                    (*qos, *claim, *expiry),
                    same,
                    run(facts, &starts, FactRank::Session, position),
                ),
                RecoveredFact::Epoch { incarnation, epoch } => {
                    epoch_recovered = true;
                    *incarnation == self.incarnation && *epoch == self.epoch
                }
                RecoveredFact::Limits { .. } => {
                    limits = true;
                    true
                }
                RecoveredFact::RouteTable { .. } => {
                    route_table = true;
                    true
                }
                RecoveredFact::Route { topic, target, .. } => {
                    route_table
                        && crate::contract::topic::valid_filter(topic.as_slice())
                        && self.routes.len() + same.len() < self.routes.capacity()
                        && !self
                            .routes
                            .as_slice()
                            .iter()
                            .any(|held| held.topic == *topic && held.target == *target)
                        && !same.iter().any(|other| {
                            matches!(other, RecoveredFact::Route { topic: name, target: to, .. }
                                if name == topic && to == target)
                        })
                }
                RecoveredFact::Session {
                    session,
                    client_id,
                    expiry,
                    detached,
                    ..
                } => self.session_metadata_valid(*expiry, *detached)
                    && self.sessions.len() + same.len() < self.sessions.capacity()
                    && !self
                        .sessions
                        .as_slice()
                        .iter()
                        .any(|held| held.id == *session || held.client_id == *client_id)
                    && !same.iter().any(|other| {
                        matches!(other, RecoveredFact::Session { session: id, client_id: name, .. }
                                if id == session || name == client_id)
                    }),
                RecoveredFact::ReplayStream {
                    session,
                    cutoff,
                    change,
                    filter,
                } => {
                    let routes = run(facts, &starts, FactRank::Route, position);
                    let routed = self
                        .routes
                        .as_slice()
                        .iter()
                        .any(|held| held.topic == *filter && held.target == *session)
                        || routes.iter().any(|route| {
                            matches!(route, RecoveredFact::Route { topic, target, .. }
                                if topic == filter && target == session)
                        });
                    routed
                        && !self.replays.holds(*session, *cutoff, *change)
                        && !same.iter().any(|other| {
                            matches!(other, RecoveredFact::ReplayStream { session: of, cutoff: at, change: place, .. }
                                if (of, at, place) == (session, cutoff, change))
                        })
                }
                RecoveredFact::InboundExchange {
                    exchange,
                    packet_id,
                    ..
                } => {
                    let sessions = run(facts, &starts, FactRank::Session, position);
                    let older = generation_epoch(exchange.generation) < self.epoch.get();
                    self.slots.len() + same.len() < self.slots.capacity()
                        && session_named(sessions, exchange.session)
                        && !self.slots.values().any(|held| {
                            held.exchange == *exchange
                                || (held.session == exchange.session
                                    && held.packet_id == *packet_id)
                        })
                        && !same.iter().any(|other| {
                            matches!(other, RecoveredFact::InboundExchange { exchange: id, packet_id: packet, .. }
                                if id == exchange
                                    || (id.session == exchange.session && packet == packet_id))
                        })
                        && older
                }
                RecoveredFact::Operation { operation, .. } => {
                    operation.incarnation() == self.incarnation && operation.epoch() < self.epoch
                }
            };
            if !valid {
                return Err(IMPOSSIBLE);
            }
        }
        if last {
            if !(epoch_recovered && limits && route_table) {
                return Err(IMPOSSIBLE);
            }
            let routes = run(facts, &starts, FactRank::Route, facts.len());
            let sessions = run(facts, &starts, FactRank::Session, facts.len());
            let targets = self
                .routes
                .as_slice()
                .iter()
                .map(|route| route.target)
                .chain(routes.iter().filter_map(|fact| match fact {
                    RecoveredFact::Route { target, .. } => Some(*target),
                    _ => None,
                }));
            for target in targets {
                if !session_named(sessions, target) {
                    return Err(IMPOSSIBLE);
                }
            }
        }
        Ok(Change::Recover)
    }

    fn valid_outbound_fact_linear(
        &self,
        delivery: DeliveryId,
        target: SessionId,
        revision: Revision,
        kind: (Qos, Option<DeliveryClaim>, Option<MessageExpiry>),
        same: &[RecoveredFact],
        sessions: &[RecoveredFact],
    ) -> bool {
        let (qos, claim, _) = kind;
        let session_ok = self
            .sessions
            .as_slice()
            .iter()
            .any(|s| s.id == target && s.revision == revision)
            || sessions.iter().any(|f| {
                matches!(f, RecoveredFact::Session { session, revision: rev, .. }
                    if *session == target && *rev == revision)
            });
        let conflict = |id: DeliveryId, to: SessionId, other: Option<DeliveryClaim>| {
            // They come in the order of their identities.
            id >= delivery
                || (to == target
                    && claim.is_some()
                    && other.is_some_and(|c| Some(c.packet_id) == claim.map(|c| c.packet_id)))
                || (claim.is_some()
                    && other.is_some_and(|c| {
                        Some(c.operation) == claim.map(|c| c.operation)
                            && (to == target || id.publication != delivery.publication)
                    }))
        };
        claim.is_none_or(|claim| claim.valid_for(qos))
            && session_ok
            && self.recovered.deliveries + same.len() < self.pubsub.deliveries.capacity()
            && claim.is_none_or(|c| {
                c.operation.incarnation() == self.incarnation && c.operation.epoch() < self.epoch
            })
            && (self.recovered.last_delivery).is_none_or(|last| last < delivery)
            && !self
                .pubsub
                .deliveries
                .iter()
                .any(|(_, d)| conflict(d.id, d.target, d.claim))
            && !same.iter().any(|f| {
                matches!(f, RecoveredFact::OutboundDelivery { delivery: id, target: to, claim: other, .. }
                    if conflict(*id, *to, *other))
            })
    }
}

const INCARNATION: u64 = 1;
const EPOCH: u64 = 3;

/// A small deterministic generator (xorshift64*).
struct Choice(u64);

impl Choice {
    fn next(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) % below.max(1)
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.next(n) == 0
    }
}

fn nonzero(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("at least one")
}

fn owner(choice: &mut Choice) -> Owner {
    let incarnation = StoreIncarnation::new(INCARNATION);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([3; 16]));
    let command = opening
        .submit(RunEpoch::new(EPOCH - 1))
        .expect("nothing in flight");
    let reply = OpeningReply {
        command,
        outcome: OpeningOutcome::Committed(EpochOpened {
            incarnation,
            epoch: RunEpoch::new(EPOCH),
        }),
    };
    assert!(opening.observe(reply).is_ok());
    let grant = opening.hand_over().expect("committed");
    let mut authority = OwnerAuthority::from_grant(grant, nonzero(2)).expect("small");
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            NonZeroUsize::new(8).expect("non-zero"),
            nonzero(2),
        )
        .expect("first box");
    // Small tables, so that some pages fill them.
    let table = |choice: &mut Choice| nonzero(2 + choice.next(7) as u32);
    let config = OwnerConfig {
        max_sessions: table(choice),
        max_routes: table(choice),
        max_exchanges: table(choice),
        max_deliveries: table(choice),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(9),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(16),
        resolution_delay: LogicalDuration::new(5),
        retained_operations: nonzero(4),
        remembered_connections: nonzero(4),
        filter_key: FilterKey::new([7; 16]),
    };
    Owner::new(config, outbox).expect("large enough")
}

fn bytes(content: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(content, 64).expect("short")
}

fn operation(epoch: u64, seq: u64) -> OperationId {
    OperationId::new(
        StoreIncarnation::new(INCARNATION),
        RunEpoch::new(epoch),
        LogicalOwnerId::new(4),
        OperationSeq::new(seq),
    )
}

fn publication(seq: u64) -> PublicationId {
    PublicationId::new(
        StoreIncarnation::new(INCARNATION),
        RunEpoch::new(EPOCH - 1),
        LogicalOwnerId::new(4),
        PublicationSeq::new(seq),
    )
}

/// The revision of session `id` in the inventory; a fact that names
/// another one is refused.
fn revision_of(id: u64) -> Revision {
    Revision::new(id + 10)
}

const TOPICS: [&[u8]; 6] = [b"a", b"a/+", b"b", b"b/#", b"c/#/x", b"#"];

/// One fact of the given rank, its fields drawn from small domains so that
/// facts meet: same identities, same keys, same operations.
fn fact(rank: FactRank, choice: &mut Choice) -> RecoveredFact {
    let session = |choice: &mut Choice| SessionId::new(1 + choice.next(6));
    match rank {
        FactRank::Epoch => RecoveredFact::Epoch {
            incarnation: StoreIncarnation::new(INCARNATION),
            epoch: RunEpoch::new(if choice.one_in(20) { EPOCH - 1 } else { EPOCH }),
        },
        FactRank::Limits => RecoveredFact::Limits {
            max_targets_per_admission: 4,
            max_topic_bytes: 16,
            max_payload_bytes: PayloadBytes::new(8),
        },
        FactRank::RouteTable => RecoveredFact::RouteTable {
            revision: Revision::new(3),
        },
        FactRank::Route => {
            let target = session(choice);
            RecoveredFact::Route {
                options: SubscriptionOptions::DEFAULT,
                topic: bytes(TOPICS[choice.next(TOPICS.len() as u64) as usize]),
                target,
                target_revision: revision_of(target.get()),
                max_qos: Qos::AtLeastOnce,
                identifier: None,
            }
        }
        FactRank::Session => {
            let id = session(choice);
            let client = if choice.one_in(6) {
                1 + choice.next(6)
            } else {
                id.get()
            };
            RecoveredFact::Session {
                session: id,
                client_id: bytes(&[b'c', b'0' + client as u8]),
                revision: revision_of(id.get()),
                expiry: if choice.one_in(25) {
                    SessionExpiry::After(0)
                } else {
                    SessionExpiry::Never
                },
                opened_by: None,
                detached: None,
                owner: None,
            }
        }
        FactRank::ReplayStream => RecoveredFact::ReplayStream {
            session: session(choice),
            filter: bytes(TOPICS[choice.next(6) as usize]),
            cutoff: Revision::new(1 + choice.next(3)),
            change: choice.next(2) as u8,
        },
        FactRank::InboundExchange => {
            let epoch = if choice.one_in(15) { EPOCH } else { EPOCH - 1 };
            let sequence = 1 + choice.next(4);
            RecoveredFact::InboundExchange {
                exchange: ExchangeId {
                    session: session(choice),
                    generation: ExchangeGeneration::new((epoch << GENERATION_BITS) | sequence),
                },
                packet_id: InboundPacketId::new(1 + choice.next(4) as u16).expect("non-zero"),
                publication: publication(1 + choice.next(4)),
                phase: InboundPhase::AwaitPubrel,
                digest: crate::contract::message_digest::MessageDigest::from_be_bytes([0; 8]),
            }
        }
        FactRank::OutboundDelivery => {
            let target = session(choice);
            let qos = if choice.one_in(2) {
                Qos::AtLeastOnce
            } else {
                Qos::ExactlyOnce
            };
            let claim = (!choice.one_in(3)).then(|| DeliveryClaim {
                operation: operation(
                    if choice.one_in(15) { EPOCH } else { EPOCH - 1 },
                    1 + choice.next(4),
                ),
                packet_id: OutboundPacketId::new(1 + choice.next(4) as u16).expect("non-zero"),
                await_pubcomp: qos == Qos::ExactlyOnce && choice.one_in(4),
            });
            RecoveredFact::OutboundDelivery {
                delivery: DeliveryId {
                    publication: publication(1 + choice.next(3)),
                    index: choice.next(3) as u32,
                },
                target,
                target_revision: if choice.one_in(12) {
                    Revision::new(99)
                } else {
                    revision_of(target.get())
                },
                qos,
                claim,
                expiry: None,
                cause: DeliveryCause::LiveExact,
                order_rev: NO_ORDER_REV,
            }
        }
        FactRank::ReceiptFrontier => {
            RecoveredFact::ReceiptFrontier(ReceiptClosure::empty(ReceiptOrigin {
                incarnation: StoreIncarnation::new(INCARNATION),
                epoch: RunEpoch::new(if choice.one_in(10) { EPOCH } else { EPOCH - 1 }),
                owner: LogicalOwnerId::new(4),
            }))
        }
        FactRank::Operation => RecoveredFact::Operation {
            operation: operation(if choice.one_in(10) { EPOCH } else { EPOCH - 1 }, 1),
            knowledge: Knowledge::Unknown,
        },
    }
}

/// An inventory in the order of record 0014, its deliveries in that of their
/// identities, then disturbed: a fact repeated, two facts swapped.
fn inventory(choice: &mut Choice) -> Vec<RecoveredFact> {
    let mut facts = Vec::new();
    for rank in [FactRank::Epoch, FactRank::Limits, FactRank::RouteTable] {
        if !choice.one_in(25) {
            facts.push(fact(rank, choice));
        }
    }
    let mut routes: Vec<RecoveredFact> = (0..choice.next(7))
        .map(|_| fact(FactRank::Route, choice))
        .collect();
    routes.sort_by(|a, b| match (a, b) {
        (RecoveredFact::Route { topic: x, .. }, RecoveredFact::Route { topic: y, .. }) => {
            x.as_slice().cmp(y.as_slice())
        }
        _ => core::cmp::Ordering::Equal,
    });
    facts.extend(routes);
    for (rank, most) in [
        (FactRank::Session, 7),
        (FactRank::ReplayStream, 2),
        (FactRank::InboundExchange, 6),
        (FactRank::OutboundDelivery, 9),
        (FactRank::ReceiptFrontier, 2),
        (FactRank::Operation, 2),
    ] {
        let of_rank = facts.len();
        for _ in 0..choice.next(most) {
            facts.push(fact(rank, choice));
        }
        facts[of_rank..].sort_by_key(|fact| match fact {
            RecoveredFact::OutboundDelivery { delivery, .. } => Some(*delivery),
            _ => None,
        });
    }
    if !facts.is_empty() && choice.one_in(4) {
        let at = choice.next(facts.len() as u64) as usize;
        let copy = facts[at].clone();
        let to = (at + choice.next(3) as usize).min(facts.len());
        facts.insert(to, copy);
    }
    if facts.len() > 1 && choice.one_in(10) {
        let a = choice.next(facts.len() as u64) as usize;
        let b = choice.next(facts.len() as u64) as usize;
        facts.swap(a, b);
    }
    facts
}

/// The recovery index the facts applied call for: the deliveries `read`,
/// the exchanges of the slots and the claims of the deliveries held.
fn held_index(owner: &Owner, read: &[RecoveredFact]) -> recovery_index::RecoveryIndex {
    let mut index = recovery_index::RecoveryIndex::default();
    let deliveries = read.iter().filter_map(|fact| match fact {
        RecoveredFact::OutboundDelivery { delivery, .. } => Some(*delivery),
        _ => None,
    });
    index.deliveries = deliveries.clone().count();
    index.last_delivery = deliveries.max();
    for (_, slot) in owner.slots.iter() {
        index.exchanges.insert(slot.exchange);
    }
    for (_, delivery) in owner.pubsub.deliveries.iter() {
        if let Some(claim) = delivery.claim {
            index.claims.note(delivery.id, delivery.target, claim);
        }
    }
    index
}

/// Over generated inventories cut into pages, of every kind of fact and
/// with repeated, conflicting, misplaced and cross-page facts, the indexed
/// checks accept and refuse each page exactly as the linear ones do. A
/// page both accept is applied; a refused one is skipped, so that the
/// next pages meet a held state the inventory did not complete.
#[test]
fn the_indexed_checks_of_a_recovery_page_decide_as_the_linear_ones() {
    let mut choice = Choice(0x9e37_79b9_7f4a_7c15);
    let grant = TurnGrant {
        work_limit: WorkUnits::new(u64::MAX),
    };
    let (mut accepted, mut refused, mut closed) = (0usize, 0usize, 0usize);
    // The kinds of fact the refused pages hold.
    let mut refused_with = [0usize; 10];
    for _ in 0..20_000 {
        let mut owner = owner(&mut choice);
        let facts = inventory(&mut choice);
        let mut rest = facts.as_slice();
        let mut read = Vec::new();
        while !rest.is_empty() || owner.recovery.is_some() {
            let size = (1 + choice.next(5) as usize).min(rest.len());
            let (page, after) = rest.split_at(size);
            rest = after;
            let last = rest.is_empty() || choice.one_in(30);
            let indexed = owner.plan_recovery(page, last);
            let linear = owner.plan_recovery_linear(page, last);
            // Accepted by both, or refused by both for the same reason.
            assert_eq!(
                indexed.as_ref().err(),
                linear.as_ref().err(),
                "page {page:?} (last: {last}) after {facts:?}"
            );
            if linear.is_err() {
                refused += 1;
                for fact in page {
                    refused_with[fact.rank() as usize] += 1;
                }
                if rest.is_empty() {
                    break;
                }
                continue;
            }
            accepted += 1;
            let input = Input::Recovery {
                facts: BoundedVec::from_slice(page, page.len()).expect("fits"),
                last,
            };
            assert!(
                matches!(owner.step(input, grant), StepOutcome::Applied { .. }),
                "an accepted page applies"
            );
            read.extend_from_slice(page);
            if !last {
                assert_eq!(
                    owner.recovered,
                    held_index(&owner, &read),
                    "the index follows the tables"
                );
            }
            if last {
                closed += 1;
                assert!(owner.recovery.is_none());
                assert!(owner.recovered.exchanges.is_empty());
                break;
            }
        }
    }
    // Both outcomes are common, and refused pages hold every kind.
    assert!(
        accepted > 30_000 && refused > 60_000 && closed > 1_000,
        "{accepted} accepted, {refused} refused, {closed} closed"
    );
    for rank in [
        FactRank::Route,
        FactRank::Session,
        FactRank::ReplayStream,
        FactRank::InboundExchange,
        FactRank::OutboundDelivery,
        FactRank::ReceiptFrontier,
        FactRank::Operation,
    ] {
        assert!(refused_with[rank as usize] > 0, "{rank:?}");
    }
}

/// A page refused on its last fact leaves no key behind; the corrected
/// page adds its keys once; a later page meets them.
#[test]
fn a_refused_page_leaves_no_key_and_an_applied_one_is_met_by_the_next() {
    let mut choice = Choice(7);
    let mut owner = owner(&mut choice);
    let grant = TurnGrant {
        work_limit: WorkUnits::new(u64::MAX),
    };
    let session = |id: u64| RecoveredFact::Session {
        session: SessionId::new(id),
        client_id: bytes(&[b'c', b'0' + id as u8]),
        revision: revision_of(id),
        expiry: SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    };
    let exchange = RecoveredFact::InboundExchange {
        exchange: ExchangeId {
            session: SessionId::new(1),
            generation: ExchangeGeneration::new(((EPOCH - 1) << GENERATION_BITS) | 1),
        },
        packet_id: InboundPacketId::new(1).expect("non-zero"),
        publication: publication(9),
        phase: InboundPhase::AwaitPubrel,
        digest: crate::contract::message_digest::MessageDigest::from_be_bytes([0; 8]),
    };
    let delivery = |publication_seq: u64, index: u32, target: u64, claim: Option<(u64, u16)>| {
        RecoveredFact::OutboundDelivery {
            delivery: DeliveryId {
                publication: publication(publication_seq),
                index,
            },
            target: SessionId::new(target),
            target_revision: revision_of(target),
            qos: Qos::AtLeastOnce,
            claim: claim.map(|(op, packet)| DeliveryClaim {
                operation: operation(EPOCH - 1, op),
                packet_id: OutboundPacketId::new(packet).expect("non-zero"),
                await_pubcomp: false,
            }),
            expiry: None,
            cause: DeliveryCause::LiveExact,
            order_rev: NO_ORDER_REV,
        }
    };
    let decide = |owner: &Owner, facts: &[RecoveredFact], last: bool| {
        let indexed = owner.plan_recovery(facts, last).is_ok();
        assert_eq!(indexed, owner.plan_recovery_linear(facts, last).is_ok());
        indexed
    };
    let mut read = Vec::new();
    let mut apply = |owner: &mut Owner, facts: &[RecoveredFact], last: bool| {
        assert!(decide(owner, facts, last), "{facts:?}");
        let input = Input::Recovery {
            facts: BoundedVec::from_slice(facts, facts.len()).expect("fits"),
            last,
        };
        assert!(matches!(
            owner.step(input, grant),
            StepOutcome::Applied { .. }
        ));
        read.extend_from_slice(facts);
        if !last {
            assert_eq!(owner.recovered, held_index(owner, &read));
        }
    };
    let header = [
        RecoveredFact::Epoch {
            incarnation: StoreIncarnation::new(INCARNATION),
            epoch: RunEpoch::new(EPOCH),
        },
        fact(FactRank::Limits, &mut Choice(1)),
        fact(FactRank::RouteTable, &mut Choice(1)),
        session(1),
        session(2),
    ];
    apply(&mut owner, &header, false);
    let claimed = delivery(1, 0, 1, Some((1, 1)));
    let refused = [exchange.clone(), claimed.clone(), claimed.clone()];
    let (slots, deliveries) = (owner.slots.len(), owner.pubsub.deliveries.len());
    assert!(!decide(&owner, &refused, false));
    assert_eq!(owner.recovered, recovery_index::RecoveryIndex::default());
    assert_eq!(
        (owner.slots.len(), owner.pubsub.deliveries.len()),
        (slots, deliveries)
    );
    apply(&mut owner, &[exchange.clone(), claimed.clone()], false);
    assert_eq!(owner.recovered.exchanges.len(), 1);
    for probe in [
        // The same delivery, unclaimed.
        delivery(1, 0, 2, None),
        // The same target and Packet Identifier under another operation.
        delivery(2, 0, 1, Some((2, 1))),
        // The same operation for another publication.
        delivery(2, 0, 2, Some((1, 2))),
        // The same operation for the same target.
        delivery(1, 1, 1, Some((1, 2))),
    ] {
        assert!(
            !decide(&owner, core::slice::from_ref(&probe), false),
            "{probe:?}"
        );
    }
    // The same operation for another target of the same publication.
    apply(&mut owner, &[delivery(1, 1, 2, Some((1, 1)))], false);
    // ... and for a third time, against both earlier targets.
    assert!(!decide(&owner, &[delivery(1, 2, 2, Some((1, 3)))], false));
    apply(&mut owner, &[], true);
    assert!(owner.recovery.is_none());
    assert_eq!(owner.recovered, recovery_index::RecoveryIndex::default());
}
