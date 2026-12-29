//! A subscription change and the end of a session touch their own routes
//! only, whatever the others hold, and leave the indexes as the table alone
//! makes them. Apart from `tests.rs`, whose text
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

/// The routes of session 2, after the eight of session 1: the work of
/// session 1 is the same beside either.
const OTHERS: [u32; 2] = [16, 16_000];
const CONN: u64 = 1;
pub(super) const WHOLE: TurnGrant = TurnGrant {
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

pub(super) fn bytes(content: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(content, 64).expect("short")
}

/// The bytes of `prefix` followed by `n`, a name of a fixture.
pub(super) fn named(prefix: &str, n: u32) -> SharedBytes {
    use core::fmt::Write;
    let mut name = alloc::string::String::new();
    write!(name, "{prefix}{n:05}").expect("written");
    bytes(name.as_bytes())
}

pub(super) fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    emitted(owner)
}

/// What waits in the box of `owner`, taken out.
pub(super) fn emitted(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

/// An owner that recovered `mine` routes of session 1, then `others` of
/// session 2, session 1 connected on `CONN`.
fn subscribed(mine: &[SharedBytes], others: u32) -> Owner {
    let routes = u32::try_from(mine.len()).expect("few") + others + 1_024;
    let mut owner = recovered(mine, others, 2, routes);
    connect(&mut owner, CONN, client(1));
    owner
}

/// The client of session `n`.
pub(super) fn client(n: u64) -> SharedBytes {
    bytes(alloc::format!("{n}").as_bytes())
}

/// An owner of at most `max_routes` routes that recovered `mine` of session 1,
/// `others` of session 2, and the sessions 1 to `sessions`, none connected.
pub(super) fn recovered(
    mine: &[SharedBytes],
    others: u32,
    sessions: u64,
    max_routes: u32,
) -> Owner {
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
    let config = OwnerConfig {
        max_sessions: bound(u32::try_from(sessions).expect("few") + 2),
        max_routes: bound(max_routes),
        max_exchanges: bound(64),
        max_deliveries: bound(64),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(1),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(4096),
        resolution_delay: LogicalDuration::new(100),
        retained_operations: bound(64),
        remembered_connections: bound(8),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    let route = |topic: SharedBytes, target: u64| RecoveredFact::Route {
        topic,
        target: SessionId::new(target),
        target_revision: Revision::new(1),
        max_qos: Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
        identifier: None,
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
    for id in 1..=sessions {
        facts.push(RecoveredFact::Session {
            session: SessionId::new(id),
            client_id: client(id),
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
    owner
}

/// Binds the session of `client_id` to the connection `connection`.
pub(super) fn connect(owner: &mut Owner, connection: u64, client_id: SharedBytes) {
    let connection = ConnectionGeneration::new(connection);
    applied(
        owner,
        Input::Packet {
            connection,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume { client_id },
        },
    );
    applied(
        owner,
        Input::ConnectionSettings {
            connection,
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
}

/// Commits the subscription change in flight at route revision
/// `revision`.
fn commit(owner: &mut Owner, revision: u64) -> Vec<(EffectId, Effect)> {
    let (session, effect, operation) = {
        let control = owner.pubsub.changes.iter().next().expect("in flight");
        let flight = &control.in_flight;
        (
            control.session,
            flight.answers.persist_id(),
            flight.operation,
        )
    };
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session,
                    route_revision: Revision::new(revision),
                    replays: None,
                },
            )),
        },
    )
}

/// Sends `packet` on `connection`, as its request number `order`.
fn request(owner: &mut Owner, connection: u64, order: u64, packet: InboundPacket) {
    applied(
        owner,
        Input::Packet {
            connection: ConnectionGeneration::new(connection),
            ingress_order: order,
            packet,
        },
    );
}

pub(super) fn at(filter: SharedBytes, qos: Qos) -> SubscriptionFilter {
    SubscriptionFilter {
        filter,
        qos,
        options: SubscriptionOptions::DEFAULT,
        identifier: None,
    }
}

fn packet_id(order: u64) -> InboundPacketId {
    InboundPacketId::new(u16::try_from(order).expect("small")).expect("non-zero")
}

pub(super) fn unsubscribe(filters: &[SharedBytes], order: u64) -> InboundPacket {
    InboundPacket::Unsubscribe {
        packet_id: packet_id(order),
        filters: FilterList::copy_from(filters).expect("few"),
    }
}

pub(super) fn subscribe(filters: &[SubscriptionFilter], order: u64) -> InboundPacket {
    InboundPacket::Subscribe {
        denied: 0,
        packet_id: packet_id(order),
        filters: FilterList::copy_from(filters).expect("few"),
    }
}

/// The routes read and moved since the last call.
fn take(counts: &Counts) -> [usize; 2] {
    [Work::RouteInspected, Work::RouteMoved].map(|work| counts.take(work))
}

/// The eight filters of session 1.
fn mine() -> Vec<SharedBytes> {
    (0..8).map(|n| named("mine/", n)).collect()
}

/// An UNSUBSCRIBE of the eight filters of session 1 reads its eight routes
/// and moves one route for each at most.
#[test]
fn an_unsubscribe_reads_its_own_routes_only() {
    for others in OTHERS {
        let mut owner = subscribed(&mine(), others);
        let counts = Counts::watch(&mut owner);
        request(&mut owner, CONN, 1, unsubscribe(&mine(), 1));
        commit(&mut owner, 2);
        assert_eq!(owner.routes.len(), others as usize);
        assert_eq!(take(&counts), [8, 8], "read, moved beside {others}");
    }
}

/// A SUBSCRIBE of a new filter adds its route. One of a filter session 1
/// holds sets the route in its place: the index stays as it is.
#[test]
fn a_subscription_moves_no_route() {
    for others in OTHERS {
        let mut owner = subscribed(&mine(), others);
        let counts = Counts::watch(&mut owner);
        request(
            &mut owner,
            CONN,
            1,
            subscribe(&[at(named("new/", 1), Qos::AtLeastOnce)], 1),
        );
        commit(&mut owner, 2);
        let all = others as usize + 9;
        assert_eq!(owner.routes.len(), all);
        let before = (owner.route_index.listed(), owner.route_by_key.clone());
        for (order, qos) in [(2, Qos::AtLeastOnce), (3, Qos::ExactlyOnce)] {
            let filter = at(named("mine/", 3), qos);
            request(&mut owner, CONN, order, subscribe(&[filter], order));
            commit(&mut owner, order + 1);
            assert_eq!(owner.routes.as_slice()[3].max_qos, qos);
        }
        assert_eq!(owner.routes.len(), all);
        let after = (owner.route_index.listed(), owner.route_by_key.clone());
        assert_eq!(after, before);
        assert_eq!(take(&counts), [0, 0], "read, moved beside {others}");
    }
}

/// Rules under which the filters of `b` are asked about per message, and
/// even clients may read them.
struct AsksAboutB;

impl crate::contract::access::AccessCheck for AsksAboutB {
    fn can_read(&self, _: Option<&[u8]>, client: &[u8], topic: &[u8]) -> bool {
        !topic.starts_with(b"b") || client.last().is_some_and(|digit| digit % 2 == 0)
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], filter: &[u8]) -> bool {
        filter.starts_with(b"a")
    }
}

/// Four sessions subscribe, repeat, unsubscribe and end at random, over
/// filters they share, some of them never seen before, for themselves and in
/// groups. All along, the indexes are those the table alone makes, no node nor
/// group left behind, and so are
/// the receivers of a publication: who, in which order, their QoS and their
/// retain flag.
#[test]
fn the_route_index_is_the_one_its_table_makes() {
    let mut seed = 0x1b87_3593_u32;
    let mut next = move |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed as usize % below
    };
    const LEVELS: [&str; 5] = ["a", "b", "c", "+", "#"];
    let mut owner = subscribed(&[], 0);
    owner.set_access(alloc::sync::Arc::new(AsksAboutB));
    let model = owner.sessions.as_slice()[0].clone();
    owner.retire_session(SessionId::new(1)).expect("held");
    owner.retire_session(SessionId::new(2)).expect("held");
    // Each session has the number of its connection, and its requests.
    let mut live: Vec<(u64, u64)> = Vec::new();
    let mut last = 10;
    let mut revision = 1;
    let (mut ended, mut repeated, mut removed, mut widest) = (0, 0, 0, 0);
    for round in 0..2_000_u32 {
        while live.len() < 4 {
            last += 1;
            let client_id = named("client-", last);
            let id = u64::from(last);
            owner
                .push_session(Session {
                    id: SessionId::new(id),
                    client_id: client_id.clone(),
                    connection: None,
                    ..model.clone()
                })
                .expect("room");
            connect(&mut owner, id, client_id);
            live.push((id, 0));
        }
        let turn = next(4);
        let kind = next(24);
        if kind == 0 {
            let (id, _) = live.swap_remove(turn);
            owner.retire_session(SessionId::new(id)).expect("held");
            ended += 1;
        } else {
            let filters: Vec<SharedBytes> = (0..next(4) + 1)
                .map(|n| {
                    if next(8) == 0 {
                        let new = named(["a/new/", "b/+/new/"][n % 2], round);
                        return new;
                    }
                    let group = ["", "", "$share/g/", "$share/h/"][next(4)];
                    let mut filter = alloc::string::String::from(group);
                    for depth in 0..next(3) + 1 {
                        let level = LEVELS[next(5)];
                        if depth > 0 {
                            filter.push('/');
                        }
                        filter.push_str(level);
                        if level == "#" {
                            break;
                        }
                    }
                    bytes(filter.as_bytes())
                })
                .collect();
            let (id, order) = &mut live[turn];
            *order += 1;
            let session = SessionId::new(*id);
            let held = filters
                .iter()
                .filter(|f| owner.route_by_key.contains_key(&(session, (*f).clone())))
                .count();
            let packet = if kind < 13 {
                repeated += held;
                let filters: Vec<_> = filters
                    .iter()
                    .map(|filter| SubscriptionFilter {
                        filter: filter.clone(),
                        qos: [Qos::AtMostOnce, Qos::AtLeastOnce, Qos::ExactlyOnce][next(3)],
                        // No Local, Retain As Published, both or neither.
                        options: [0, 4, 8, 12]
                            .map(|bits| SubscriptionOptions::from_bits(bits).expect("valid"))
                            [next(4)],
                        identifier: None,
                    })
                    .collect();
                subscribe(&filters, *order)
            } else {
                removed += held;
                unsubscribe(&filters, *order)
            };
            request(&mut owner, *id, *order, packet);
            // An UNSUBSCRIBE from nothing changes nothing.
            if !owner.pubsub.changes.is_empty() {
                revision += 1;
                commit(&mut owner, revision);
            }
        }
        let routes = owner.routes.as_slice();
        let mut made = owner.route_index.empty();
        made.rebuild(routes);
        assert_eq!(owner.route_index.listed(), made.listed());
        let keys: BTreeMap<_, _> = routes
            .iter()
            .enumerate()
            .map(|(at, route)| ((route.target, route.topic.clone()), at))
            .collect();
        assert_eq!(owner.route_by_key, keys);
        let topic = [["a", "b", "c"][next(3)], ["a", "b", "new"][next(3)]].join("/");
        let receivers = |index: &routing::RouteIndex| {
            let selected = index
                .select(
                    routes,
                    owner.sessions.as_slice(),
                    &owner.session_by_id,
                    SessionId::new(live[0].0),
                    topic.as_bytes(),
                    Qos::ExactlyOnce,
                    16,
                )
                .expect("few");
            selected.iter().copied().collect::<Vec<_>>()
        };
        let selected = receivers(&owner.route_index);
        assert_eq!(selected, receivers(&made));
        widest = widest.max(selected.len());
    }
    assert!(
        ended > 40 && repeated > 150 && removed > 150 && widest == 4,
        "{ended} {repeated} {removed} {widest}"
    );
}
