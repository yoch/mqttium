//! A subscription change moves the route table once at most, and not at
//! all when it replaces no route. Apart from `tests.rs`, whose text
//! between its tests is bound into the digest of a conformance witness it
//! holds.

use super::close_work::Counts;
use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::work::Work;
use alloc::vec::Vec;

/// The routes of session 2, after the eight of session 1.
const OTHERS: u32 = 16_000;
const CONN: u64 = 1;
const WHOLE: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(u64::MAX),
};

struct Taking(Vec<OwnedEffect>);

impl EffectSink for Taking {
    fn offer<'o>(
        &mut self,
        offer: crate::contract::effects::EffectOffer<'o>,
    ) -> crate::contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: OwnedEffect| -> SubmitResult {
            self.0.push(effect);
            SubmitResult::Accepted
        })
    }
}

fn bound(count: u32) -> NonZeroU32 {
    NonZeroU32::new(count).expect("at least one")
}

fn bytes(content: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(content, 64).expect("short")
}

/// The bytes of `prefix` followed by `n`, a name of a fixture.
fn named(prefix: &str, n: u32) -> SharedBytes {
    use core::fmt::Write;
    let mut name = alloc::string::String::new();
    write!(name, "{prefix}{n:05}").expect("written");
    bytes(name.as_bytes())
}

fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

/// An owner that recovered `mine` routes of session 1, then `others` of
/// session 2, session 1 connected on `CONN`.
fn subscribed(mine: &[SharedBytes], others: u32) -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([6; 16]));
    let command = opening.submit(RunEpoch::new(1)).expect("first");
    let reply = OpeningReply {
        command,
        outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
    };
    assert!(opening.observe(reply).is_ok());
    let grant = opening.hand_over().expect("committed");
    let mut authority = OwnerAuthority::from_grant(grant, bound(1)).expect("small");
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(0),
            NonZeroUsize::new(64).unwrap(),
            bound(64),
        )
        .expect("first box");
    let routes = u32::try_from(mine.len()).expect("few") + others + 32;
    let config = OwnerConfig {
        max_sessions: bound(4),
        max_routes: bound(routes),
        max_exchanges: bound(64),
        max_deliveries: bound(64),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(1),
        payload_bytes: PayloadBytes::new(4096),
        resolution_delay: LogicalDuration::new(100),
        retained_operations: bound(64),
        remembered_connections: bound(8),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    let route = |topic: SharedBytes, target: u64| RecoveredFact::Route {
        topic,
        target: SessionId::new(target),
        target_revision: Revision::new(1),
        max_qos: Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
    };
    let mut facts = alloc::vec![
        RecoveredFact::Epoch { incarnation, epoch },
        RecoveredFact::Limits {
            max_targets_per_admission: 4,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(1024),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
    ];
    facts.extend(mine.iter().map(|topic| route(topic.clone(), 1)));
    facts.extend((0..others).map(|n| route(named("other/", n), 2)));
    for id in [1u8, 2] {
        facts.push(RecoveredFact::Session {
            session: SessionId::new(u64::from(id)),
            client_id: bytes(&[b'0' + id]),
            revision: Revision::new(1),
            expiry: crate::contract::session::SessionExpiry::Never,
            opened_by: None,
            detached: None,
            owner: None,
        });
    }
    let page = Input::Recovery {
        facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
        last: true,
    };
    assert!(applied(&mut owner, page).is_empty());
    applied(
        &mut owner,
        Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"1"),
            },
        },
    );
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: ConnectionGeneration::new(CONN),
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    owner
}

/// Commits the subscription change in flight at route revision
/// `revision`.
fn commit(owner: &mut Owner, revision: u64) -> Vec<(EffectId, Effect)> {
    let (effect, operation) = {
        let flight = &owner.pubsub.control.as_ref().expect("in flight").in_flight;
        (flight.answers.persist_id(), flight.operation)
    };
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: SessionId::new(1),
                    route_revision: Revision::new(revision),
                    replayed: 0,
                },
            )),
        },
    )
}

fn unsubscribe(owner: &mut Owner, order: u64, filters: &[SharedBytes]) {
    let packet = InboundPacket::Unsubscribe {
        packet_id: InboundPacketId::new(u16::try_from(order).expect("small")).expect("non-zero"),
        filters: FilterList::copy_from(filters).expect("few"),
    };
    applied(
        owner,
        Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: order,
            packet,
        },
    );
}

fn subscribe(owner: &mut Owner, order: u64, filters: &[(SharedBytes, Qos)]) {
    let filters: Vec<SubscriptionFilter> = filters
        .iter()
        .map(|(filter, qos)| SubscriptionFilter {
            filter: filter.clone(),
            qos: *qos,
            options: SubscriptionOptions::DEFAULT,
        })
        .collect();
    let packet = InboundPacket::Subscribe {
        denied: 0,
        packet_id: InboundPacketId::new(u16::try_from(order).expect("small")).expect("non-zero"),
        filters: FilterList::copy_from(&filters).expect("few"),
    };
    applied(
        owner,
        Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: order,
            packet,
        },
    );
}

/// The routes read, moved, and index rebuilds since the last call.
fn take(counts: &Counts) -> [usize; 3] {
    [
        Work::RouteInspected,
        Work::RouteMoved,
        Work::RouteIndexRebuilt,
    ]
    .map(|work| counts.take(work))
}

/// The eight filters of session 1.
fn mine() -> Vec<SharedBytes> {
    (0..8).map(|n| named("mine/", n)).collect()
}

/// Among 16 000 routes of session 2, an UNSUBSCRIBE of the eight filters
/// of session 1, whose routes head the table, reads each route once and
/// moves each of the 16 000 others once, not once per filter, and
/// rebuilds the indexes once.
#[test]
fn an_unsubscribe_moves_the_route_table_once() {
    let mut owner = subscribed(&mine(), OTHERS);
    let counts = Counts::watch(&mut owner);
    unsubscribe(&mut owner, 1, &mine());
    let _ = take(&counts);
    commit(&mut owner, 2);
    let removal = take(&counts);
    assert_eq!(owner.routes.len(), OTHERS as usize);
    let others = OTHERS as usize;
    assert_eq!(
        removal,
        [others + 8, others, 1],
        "unsubscribe: read, moved, rebuilt"
    );
}

/// A SUBSCRIBE of filters session 1 has no route for leaves the table of
/// 16 008 routes unread and its indexes as they are; one that replaces a
/// route of session 1 reads it and moves those after it once.
#[test]
fn a_subscription_reads_the_route_table_only_when_it_replaces_a_route() {
    let mut owner = subscribed(&mine(), OTHERS);
    let counts = Counts::watch(&mut owner);
    subscribe(
        &mut owner,
        1,
        &[
            (named("new/", 1), Qos::AtLeastOnce),
            (named("new/", 2), Qos::AtMostOnce),
        ],
    );
    let _ = take(&counts);
    commit(&mut owner, 2);
    let fresh = take(&counts);
    assert_eq!(owner.routes.len(), OTHERS as usize + 10);
    subscribe(&mut owner, 2, &[(named("mine/", 3), Qos::ExactlyOnce)]);
    let _ = take(&counts);
    commit(&mut owner, 3);
    let replaced = take(&counts);
    assert_eq!(owner.routes.len(), OTHERS as usize + 10);
    let all = OTHERS as usize + 10;
    assert_eq!(
        (fresh, replaced),
        ([0, 0, 0], [all, all - 4, 1]),
        "fresh, replaced: read, moved, rebuilt"
    );
}

/// On random tables of three sessions, a random subscription change of
/// session 1 (filters subscribed, replaced or removed, some twice in one
/// request) leaves the routes in the order the removal of each route in
/// turn left, each granted filter appended once, in the order of its last
/// occurrence, and the indexes as a rebuild from that order makes them.
#[test]
fn a_subscription_change_keeps_the_order_of_the_other_routes() {
    let mut seed = 0x1b87_3593_u32;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed
    };
    for round in 0..48 {
        let topics: Vec<SharedBytes> = (0..12).map(|n| named("t/", n)).collect();
        let mut mine = Vec::new();
        for topic in &topics {
            if next() % 2 == 0 {
                mine.push(topic.clone());
            }
        }
        let mut owner = subscribed(&mine, 0);
        // Routes of sessions 1 and 2 interleaved after recovery.
        for _ in 0..next() % 24 {
            let topic = topics[(next() % 12) as usize].clone();
            let target = SessionId::new(u64::from(next() % 2 + 1));
            if !owner.route_by_key.contains_key(&(target, topic.clone())) {
                owner
                    .push_route(Route {
                        fully_covered: true,
                        topic,
                        target,
                        target_revision: Revision::new(1),
                        max_qos: Qos::AtMostOnce,
                        options: SubscriptionOptions::DEFAULT,
                    })
                    .expect("room");
            }
        }
        let chosen: Vec<SharedBytes> = (0..next() % 4 + 1)
            .map(|_| topics[(next() % 12) as usize].clone())
            .collect();
        let session = SessionId::new(1);
        let mut expected: Vec<Route> = owner
            .routes
            .as_slice()
            .iter()
            .filter(|route| route.target != session || !chosen.contains(&route.topic))
            .cloned()
            .collect();
        if round % 2 == 0 {
            unsubscribe(&mut owner, 1, &chosen);
        } else {
            let granted: Vec<(SharedBytes, Qos)> = chosen
                .iter()
                .map(|topic| (topic.clone(), Qos::AtLeastOnce))
                .collect();
            subscribe(&mut owner, 1, &granted);
            for (position, topic) in chosen.iter().enumerate() {
                if !chosen[position + 1..].contains(topic) {
                    expected.push(Route {
                        fully_covered: true,
                        topic: topic.clone(),
                        target: session,
                        target_revision: Revision::new(1),
                        max_qos: Qos::AtLeastOnce,
                        options: SubscriptionOptions::DEFAULT,
                    });
                }
            }
        }
        commit(&mut owner, 2);
        assert_eq!(owner.routes.as_slice(), expected.as_slice());
        let by_key = owner.route_by_key.clone();
        let by_session = owner.routes_by_session.clone();
        owner.rebuild_route_index();
        assert_eq!(owner.route_by_key, by_key);
        assert_eq!(owner.routes_by_session, by_session);
    }
}
