//! The work the coordinator charges each input class at the product's
//! bounds, against the grant the runtime gives it: `turn_work` for every
//! ordinary input, an unbounded grant for recovery pages and message
//! expiry sweeps. A refusal for work by the ordinary grant is a fatal
//! invariant failure of the runtime, so each class pins its largest
//! charge. Apart from `tests.rs`, whose text between its tests is bound
//! into the digest of a conformance witness it holds.

use super::*;
use crate::contract::access::AccessCheck;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::message_expiry::ExpiredDelivery;
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::pubsub::{
    FilterList, NO_ORDER_REV, SubscriptionFilter, SubscriptionOptions, WorkItem,
};
use alloc::vec::Vec;

/// The grant of every ordinary coordinator input (`Runtime::drain_inputs`).
const TURN_GRANT: u64 = turn_work(SESSIONS, ROUTES, RECEIVERS).get();
/// The product's default bounds (`Capacities::DEFAULT`).
const SESSIONS: u32 = 4_096;
const ROUTES: u32 = crate::contract::pubsub::MAX_SUBSCRIPTIONS as u32;
const RECEIVERS: u32 = routing::DEFAULT_TARGETS as u32;
const EXCHANGES: u32 = 4_096 * 8;
/// The base charge of an input with pub/sub connections and the session
/// lifecycle on: one unit, 16 + 32 for pub/sub, 32 for the lifecycle.
const B: u64 = 1 + 48 + 32;
/// The base charge of an explicit session request.
const L: u64 = 1 + 48 + 64;
/// The close surcharge at the product's bounds: 3 x 32 exchange slots,
/// 16 sessions, 16 connections and 32 delivery slots.
const CLOSE: u64 = 160;
/// The charge of the selection of a PUBLISH or of a Will at the product's
/// bounds: two units per wildcard filter, four per session with a filter the
/// access rules do not cover, sixteen per target and sixteen for the route
/// table.
const SELECTION: u64 = 2 * 16_384 + 4 * 4_096 + 16 * 1_024 + 16;
const CONN: u64 = 1;
const UNBOUNDED: TurnGrant = TurnGrant {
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

fn named(prefix: &str, n: u32) -> SharedBytes {
    use core::fmt::Write;
    let mut name = alloc::string::String::new();
    write!(name, "{prefix}{n}").expect("written");
    bytes(name.as_bytes())
}

fn grant(units: u64) -> TurnGrant {
    TurnGrant {
        work_limit: WorkUnits::new(units),
    }
}

fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, UNBOUNDED);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

/// Access rules that allow every topic and cover no filter: every route is
/// checked per message.
struct CoversNothing;

impl AccessCheck for CoversNothing {
    fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        true
    }
    fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
        false
    }
}

/// An owner at the product's capacities, the session lifecycle on, that
/// recovered as many sessions as it can hold, session 1 connected on `CONN`,
/// with `routes` wildcard routes of session 2, none covered by the access
/// rules.
fn product(routes: u32) -> Owner {
    filled(SESSIONS, ROUTES, routes)
}

/// `product`, for an owner that holds `max_sessions` and `max_routes`.
fn filled(max_sessions: u32, max_routes: u32, routes: u32) -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([8; 16]));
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
            NonZeroUsize::new(1024).unwrap(),
            bound(1024),
        )
        .expect("first box");
    let config = OwnerConfig {
        max_sessions: bound(max_sessions),
        max_routes: bound(max_routes),
        max_exchanges: bound(EXCHANGES),
        max_deliveries: bound(EXCHANGES),
        session_qos2_exchanges: bound(16),
        account: AccountId::new(1),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(64 * 1024 * 1024),
        resolution_delay: LogicalDuration::new(10_000),
        retained_operations: bound(128),
        remembered_connections: bound(8),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    owner.enable_session_lifecycle();
    let mut facts = alloc::vec![
        RecoveredFact::Epoch { incarnation, epoch },
        RecoveredFact::Limits {
            max_targets_per_admission: RECEIVERS,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(32_768),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
    ];
    for id in 1..=max_sessions {
        facts.push(RecoveredFact::Session {
            session: SessionId::new(u64::from(id)),
            client_id: named("", id),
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
    owner.set_access(alloc::sync::Arc::new(CoversNothing));
    // Pushed rather than recovered: the final page compares every route
    // with every session, which is the cost the recovery pin states.
    for n in 0..routes {
        owner
            .push_route(Route {
                fully_covered: true,
                topic: named("w/+/", n),
                target: SessionId::new(2),
                target_revision: Revision::new(1),
                max_qos: Qos::ExactlyOnce,
                options: SubscriptionOptions::DEFAULT,
                identifier: None,
            })
            .expect("room");
    }
    assert_eq!(owner.route_index.uncovered(), routes as usize);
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
            maximum_packet_size: 65_536,
        },
    );
    owner
}

/// The charge of the input `make` builds, read from the refusal of a step
/// granted nothing: the units missing, the input handed back intact.
fn charge(owner: &mut Owner, make: &dyn Fn() -> Input) -> u64 {
    match owner.step(make(), grant(0)) {
        StepOutcome::NeedCapacity {
            input,
            need:
                CapacityNeed {
                    resource: Resource::Work,
                    amount,
                    ..
                },
            work_used,
        } => {
            assert_eq!(input, make(), "the refused input comes back intact");
            assert_eq!(work_used, WorkUnits::ZERO);
            amount
        }
        other => panic!("not refused for work: {other:?}"),
    }
}

fn packet(order: u64, packet: InboundPacket) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: order,
        packet,
    }
}

fn publish(qos: Qos, packet_id: Option<u16>) -> Input {
    packet(
        1,
        InboundPacket::Publish {
            topic: bytes(b"w/1/x"),
            qos,
            retain: true,
            dup: false,
            packet_id: packet_id.map(|id| InboundPacketId::new(id).expect("non-zero")),
            expiry: None,
            properties: None,
            payload: bytes(b"p"),
        },
    )
}

fn delivery_id(n: u32) -> DeliveryId {
    DeliveryId {
        publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            PublicationSeq::new(u64::from(n) + 1),
        ),
        index: 0,
    }
}

/// Every packet type, at its largest request: the charge the reviewer
/// computed, within the ordinary grant.
#[test]
fn every_packet_class_fits_the_runtime_turn_grant_at_the_product_bounds() {
    let mut owner = product(ROUTES);
    let eight = |prefix| -> Vec<SharedBytes> { (0..8).map(|n| named(prefix, n)).collect() };
    let subscribe = || {
        let filters: Vec<SubscriptionFilter> = eight("s/")
            .into_iter()
            .map(|filter| SubscriptionFilter {
                filter,
                qos: Qos::ExactlyOnce,
                options: SubscriptionOptions::DEFAULT,
                identifier: None,
            })
            .collect();
        packet(
            2,
            InboundPacket::Subscribe {
                denied: 0,
                packet_id: InboundPacketId::new(2).unwrap(),
                filters: FilterList::copy_from(&filters).expect("eight"),
            },
        )
    };
    let unsubscribe = || {
        packet(
            3,
            InboundPacket::Unsubscribe {
                packet_id: InboundPacketId::new(3).unwrap(),
                filters: FilterList::copy_from(&eight("s/")).expect("eight"),
            },
        )
    };
    let outbound = OutboundPacketId::new(1).unwrap();
    let cases: [(&str, &dyn Fn() -> Input, u64); 11] = [
        (
            "PUBLISH",
            &|| publish(Qos::ExactlyOnce, Some(1)),
            B + SELECTION,
        ),
        ("SUBSCRIBE x8", &subscribe, B + 8 * 8 + 256),
        ("UNSUBSCRIBE x8", &unsubscribe, B + 8 * 8),
        (
            "CONNECT resume",
            &|| {
                packet(
                    4,
                    InboundPacket::ConnectResume {
                        client_id: bytes(b"1"),
                    },
                )
            },
            B,
        ),
        ("PINGREQ", &|| packet(5, InboundPacket::Pingreq), B),
        (
            "PUBREL",
            &|| {
                packet(
                    6,
                    InboundPacket::Pubrel {
                        packet_id: InboundPacketId::new(1).unwrap(),
                    },
                )
            },
            B,
        ),
        (
            "PUBACK",
            &|| {
                packet(
                    7,
                    InboundPacket::Puback {
                        packet_id: outbound,
                        reason: 0,
                    },
                )
            },
            B,
        ),
        (
            "PUBREC",
            &|| {
                packet(
                    8,
                    InboundPacket::Qos2Ack {
                        kind: crate::contract::packet::Qos2Ack::Pubrec,
                        packet_id: outbound,
                        reason: 0,
                    },
                )
            },
            B,
        ),
        (
            "PUBCOMP",
            &|| {
                packet(
                    9,
                    InboundPacket::Qos2Ack {
                        kind: crate::contract::packet::Qos2Ack::Pubcomp,
                        packet_id: outbound,
                        reason: 0,
                    },
                )
            },
            B,
        ),
        (
            "ConnectionClosed",
            &|| Input::ConnectionClosed {
                connection: ConnectionGeneration::new(CONN),
            },
            B,
        ),
        (
            "ConnectionSettings",
            &|| Input::ConnectionSettings {
                connection: ConnectionGeneration::new(CONN),
                receive_maximum: 8,
                maximum_packet_size: 65_536,
            },
            B,
        ),
    ];
    let mut found = Vec::new();
    for (class, make, figure) in cases {
        let charged = charge(&mut owner, make);
        assert!(charged <= TURN_GRANT, "{class}: {charged}");
        found.push((class, charged, figure));
    }
    let differing: Vec<_> = found
        .iter()
        .filter(|(_, charged, figure)| charged != figure)
        .collect();
    assert!(
        differing.is_empty(),
        "class, charged, figure: {differing:?}"
    );
}

/// The session requests and the work and expiry inputs, at their largest:
/// eight work items, 4 093 and 4 096 expired deliveries.
#[test]
fn session_work_and_expiry_inputs_are_charged_the_reviewed_figures() {
    let mut owner = product(1);
    let key = ConnectionKey {
        session: SessionId::new(1),
        generation: ConnectionGeneration::new(CONN),
    };
    let items = || {
        let items: Vec<WorkItem> = (0..8)
            .map(|n| WorkItem {
                delivery: delivery_id(n),
                target: SessionId::new(1),
                target_revision: Revision::new(1),
                qos: Qos::AtLeastOnce,
                cause: crate::contract::command::DeliveryCause::LiveExact,
                retain: false,
                expiry: None,
                properties: None,
                topic: bytes(b"t"),
                payload: bytes(b"p"),
                claim: None,
                order_rev: NO_ORDER_REV,
            })
            .collect();
        BoundedVec::from_slice(&items, 8).expect("eight")
    };
    let expired = |count: u32| {
        let removed: Vec<ExpiredDelivery> = (0..count)
            .map(|n| ExpiredDelivery {
                payload_len: 0,
                qos: crate::contract::packet::Qos::AtLeastOnce,
                delivery: delivery_id(n),
                target: SessionId::new(2),
            })
            .collect();
        Input::MessagesExpired {
            deliveries: BoundedVec::from_slice(&removed, removed.len()).expect("fits"),
        }
    };
    let effect = EffectId {
        epoch: RunEpoch::new(2),
        owner: LogicalOwnerId::new(0),
        sequence: EffectSeq::new(1),
    };
    let cases: [(&str, &dyn Fn() -> Input, u64); 7] = [
        (
            "OpenSession",
            &|| Input::OpenSession {
                connection: ConnectionGeneration::new(9),
                client_id: bytes(b"9"),
                clean_start: false,
                expiry: crate::contract::session::SessionExpiry::Never,
            },
            L,
        ),
        (
            "DetachSession",
            &|| Input::DetachSession {
                connection: key,
                opened_by: None,
                expiry: crate::contract::session::SessionExpiry::Never,
                observed_at: 0,
            },
            L,
        ),
        (
            "WorkAvailable",
            &|| Input::WorkAvailable {
                session: SessionId::new(1),
            },
            B,
        ),
        (
            "WorkPage x8",
            &|| Input::WorkPage {
                effect,
                session: SessionId::new(1),
                items: items(),
                next: None,
                left_out: 0,
                frontier: None,
                read_rev: Revision::new(99),
            },
            B + 16 * 8,
        ),
        ("DiscoverWills", &|| Input::DiscoverWills, B),
        ("MessagesExpired 4 093", &|| expired(4_093), 65_537),
        ("MessagesExpired 4 096", &|| expired(4_096), 65_585),
    ];
    let mut found = Vec::new();
    for (class, make, figure) in cases {
        let charged = charge(&mut owner, make);
        found.push((class, charged, figure));
    }
    let differing: Vec<_> = found
        .iter()
        .filter(|(_, charged, figure)| charged != figure)
        .collect();
    assert!(
        differing.is_empty(),
        "class, charged, figure: {differing:?}"
    );
}

/// Receipt maintenance, once collection is enabled.
#[test]
fn receipt_maintenance_is_charged_the_reviewed_figure() {
    let mut owner = product(1);
    owner.receipts.enabled = true;
    let charged = charge(&mut owner, &|| Input::MaintainReceipts);
    assert_eq!(charged, B + 512 + 16, "MaintainReceipts");
}

/// A recovery page of 64 exchanges compares each with every session and
/// every exchange slot; the final page adds every route against every
/// session. Both exceed the ordinary grant; recovery is granted without
/// bound.
#[test]
fn recovery_pages_are_charged_the_reviewed_figures() {
    let mut owner = product(1);
    let page = |last: bool| {
        let facts: Vec<RecoveredFact> = (1..=64u16)
            .map(|raw| RecoveredFact::InboundExchange {
                exchange: ExchangeId {
                    session: SessionId::new(1),
                    generation: ExchangeGeneration::new(u64::from(raw)),
                },
                packet_id: InboundPacketId::new(raw).expect("non-zero"),
                publication: PublicationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(1),
                    LogicalOwnerId::new(0),
                    PublicationSeq::new(u64::from(raw)),
                ),
                phase: crate::contract::effects::InboundPhase::AwaitPubrel,
                digest: crate::contract::message_digest::MessageDigest::from_be_bytes([0; 8]),
            })
            .collect();
        Input::Recovery {
            facts: BoundedVec::from_slice(&facts, 64).expect("fits"),
            last,
        }
    };
    let middle = charge(&mut owner, &|| page(false));
    let last = charge(&mut owner, &|| page(true));
    assert_eq!(
        (middle, last),
        (2_359_360, 69_468_225),
        "non-final, final page"
    );
}

/// A PUBLISH at the largest routing bound that closes its connection (a
/// QoS 2 PUBLISH whose packet identifier a QoS 1 exchange holds) is charged its planned work
/// and the close surcharge: applied with exactly that grant, refused one
/// unit below with the input handed back intact and nothing changed.
#[test]
fn a_closing_publication_at_the_largest_bounds_fits_exactly_its_charge() {
    let mut owner = product(ROUTES);
    applied(&mut owner, publish(Qos::AtLeastOnce, Some(1)));
    let planned = charge(&mut owner, &|| publish(Qos::ExactlyOnce, Some(1)));
    let figure = B + SELECTION + CLOSE;
    let full = planned + CLOSE;
    match owner.step(publish(Qos::ExactlyOnce, Some(1)), grant(full - 1)) {
        StepOutcome::NeedCapacity {
            input,
            need:
                CapacityNeed {
                    resource: Resource::Work,
                    amount,
                    ..
                },
            work_used,
        } => {
            assert_eq!(input, publish(Qos::ExactlyOnce, Some(1)));
            assert_eq!((amount, work_used.get()), (1, planned));
        }
        other => panic!("one unit below: {other:?}"),
    }
    assert_eq!(
        owner.connection_of(SessionId::new(1)),
        Some(ConnectionGeneration::new(CONN))
    );
    match owner.step(publish(Qos::ExactlyOnce, Some(1)), grant(full)) {
        StepOutcome::Applied { work_used, .. } => assert_eq!(work_used.get(), full),
        other => panic!("exact grant: {other:?}"),
    }
    assert_eq!(owner.connection_of(SessionId::new(1)), None, "closed");
    assert!(full <= TURN_GRANT);
    assert_eq!(full, figure, "charged {full}, reviewed {figure}");
}

/// A CONNECT that takes over the session of another connection closes it:
/// charged its planned work and the close surcharge, applied with exactly
/// that grant and refused one unit below with the input intact.
#[test]
fn a_takeover_fits_exactly_its_charge() {
    let mut owner = product(1);
    let take_over = || Input::Packet {
        connection: ConnectionGeneration::new(CONN + 1),
        ingress_order: 0,
        packet: InboundPacket::ConnectResume {
            client_id: bytes(b"1"),
        },
    };
    let planned = charge(&mut owner, &take_over);
    let full = planned + CLOSE;
    match owner.step(take_over(), grant(full - 1)) {
        StepOutcome::NeedCapacity { input, need, .. } => {
            assert_eq!(input, take_over());
            assert_eq!((need.resource, need.amount), (Resource::Work, 1));
        }
        other => panic!("one unit below: {other:?}"),
    }
    match owner.step(take_over(), grant(full)) {
        StepOutcome::Applied { work_used, .. } => assert_eq!(work_used.get(), full),
        other => panic!("exact grant: {other:?}"),
    }
    assert_eq!(
        owner.connection_of(SessionId::new(1)),
        Some(ConnectionGeneration::new(CONN + 1))
    );
    assert_eq!(full, B + CLOSE, "charged {full}, reviewed {}", B + CLOSE);
}

/// What an input may be charged above its charge in this module's owner, the
/// surcharge of a step that closes a connection included: `None` for the two
/// kinds the runtime grants without bound. A new kind of input is named here,
/// and in the list of the test below.
fn beyond(input: &Input) -> Option<u64> {
    match input {
        Input::Recovery { .. } | Input::MessagesExpired { .. } => None,
        // The commit of a retained publication or of a Will visits each of
        // its targets, and those of the older retained messages it ends.
        Input::StoreResult { .. } => {
            Some(pubsub::stored_targets_work(2 * routing::DEFAULT_TARGETS) + CLOSE)
        }
        // The page of a Will closes no connection.
        Input::WillPage { .. } => Some(0),
        Input::OpenSession { .. }
        | Input::OpenSessionAt { .. }
        | Input::OpenSessionWillAt { .. }
        | Input::SessionEstablished { .. }
        | Input::EndSession { .. }
        | Input::EndSessionWill { .. }
        | Input::DetachSession { .. }
        | Input::ExpireSession { .. }
        | Input::EndAbsentSession { .. }
        | Input::DiscoverWills
        | Input::MessageClock { .. }
        | Input::MaintainReceipts
        | Input::ReceiptsCollected { .. }
        | Input::Qos0EmitRefused { .. }
        | Input::LiveRefused { .. }
        | Input::OutputGone { .. }
        | Input::ExchangesGone { .. }
        | Input::ConnectionSettings { .. }
        | Input::ConnectionClosed { .. }
        | Input::WorkAvailable { .. }
        | Input::WorkPage { .. }
        | Input::Packet { .. }
        | Input::ReplaceExchange { .. }
        | Input::ObservedPuback { .. }
        | Input::ObservedQos2Ack { .. }
        | Input::FrameResult { .. }
        | Input::Deadline { .. }
        | Input::Continue { .. } => Some(CLOSE),
    }
}

/// Every kind of input the runtime gives the ordinary grant fits it at the
/// product's bounds: refused for work it would be refused for ever, which
/// stops the broker.
#[test]
fn every_ordinary_input_fits_the_runtime_turn_grant_at_the_product_bounds() {
    let largest = largest_ordinary_charge(filled(SESSIONS, ROUTES, ROUTES), TURN_GRANT);
    assert_eq!(largest, TURN_GRANT, "the grant is the largest charge");
}

/// It fits as well under the smallest bounds and under larger ones.
#[test]
fn every_ordinary_input_fits_the_grant_of_other_bounds() {
    for (sessions, routes, receivers) in [
        (2, 1, 1),
        (3 * SESSIONS, 2 * ROUTES, RECEIVERS),
        (SESSIONS, ROUTES, 4 * RECEIVERS),
    ] {
        let grant = turn_work(sessions, routes, receivers).get();
        let mut owner = filled(sessions, routes, routes);
        owner.limits.as_mut().unwrap().max_targets = receivers;
        largest_ordinary_charge(owner, grant);
    }
}

/// The most `owner` charges an ordinary input, none above `turn`.
fn largest_ordinary_charge(mut owner: Owner, turn: u64) -> u64 {
    use crate::contract::ids::{ContinuationId, LogicalTime};
    use crate::contract::live::OutputMark;
    use crate::contract::pubsub::{
        LiveOrigin, Qos0DropReason, VolatilePublicationId, WORK_PAGE_LIMIT,
    };
    use crate::contract::receipts::{
        ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
    };
    use crate::contract::session::{
        SessionDetachment, SessionEndReason, SessionExpiry, SessionGuard,
    };
    use crate::contract::will::{WillIntent, WillSpec, WillState};
    owner.receipts.enabled = true;
    let session = SessionId::new(1);
    let connection = ConnectionGeneration::new(CONN);
    let key = ConnectionKey {
        session,
        generation: connection,
    };
    let client_id = || bytes(b"1");
    let expiry = SessionExpiry::Never;
    let effect = EffectId {
        epoch: RunEpoch::new(2),
        owner: LogicalOwnerId::new(0),
        sequence: EffectSeq::new(1),
    };
    let operation = OperationId::new(
        StoreIncarnation::new(1),
        RunEpoch::new(2),
        LogicalOwnerId::new(0),
        OperationSeq::new(1),
    );
    let guard = SessionGuard {
        session,
        opened_by: Some(operation),
    };
    let spec = || WillSpec {
        retain: true,
        qos: Qos::ExactlyOnce,
        topic: bytes(b"w/1/x"),
        payload: bytes(b"p"),
        properties: Default::default(),
    };
    let items: Vec<WorkItem> = (0..WORK_PAGE_LIMIT)
        .map(|n| WorkItem {
            delivery: delivery_id(n),
            target: session,
            target_revision: Revision::new(1),
            qos: Qos::AtLeastOnce,
            cause: crate::contract::command::DeliveryCause::LiveExact,
            retain: false,
            expiry: None,
            properties: None,
            topic: bytes(b"t"),
            payload: bytes(b"p"),
            claim: None,
            order_rev: NO_ORDER_REV,
        })
        .collect();
    let filters: Vec<SubscriptionFilter> = (0..8)
        .map(|n| SubscriptionFilter {
            filter: named("s/", n),
            qos: Qos::ExactlyOnce,
            options: SubscriptionOptions::DEFAULT,
            identifier: None,
        })
        .collect();
    let outbound = OutboundPacketId::new(1).unwrap();
    let inputs = [
        Input::OpenSession {
            connection,
            client_id: client_id(),
            clean_start: true,
            expiry,
        },
        Input::OpenSessionAt {
            connection,
            client_id: client_id(),
            clean_start: true,
            expiry,
            now: 0,
        },
        Input::OpenSessionWillAt {
            connection,
            client_id: client_id(),
            clean_start: true,
            expiry,
            now: 0,
            will: Some(spec()),
            owner: None,
        },
        Input::SessionEstablished {
            connection: Some(connection),
            session,
            client_id: client_id(),
            revision: Revision::new(1),
            session_present: true,
        },
        Input::EndSession {
            connection: key,
            opened_by: Some(operation),
            reason: SessionEndReason::Disconnect,
        },
        Input::EndSessionWill {
            connection: key,
            opened_by: Some(operation),
            expiry,
            observed_at: 0,
            publish: true,
        },
        Input::DetachSession {
            connection: key,
            opened_by: Some(operation),
            expiry,
            observed_at: 0,
        },
        Input::ExpireSession {
            guard,
            detached: SessionDetachment {
                operation,
                deadline: Some(1),
            },
            now: 1,
        },
        Input::EndAbsentSession {
            guard,
            reason: SessionEndReason::PolicyRevoked,
        },
        Input::DiscoverWills,
        Input::WillPage {
            effect,
            items: BoundedVec::from_slice(
                &[WillIntent {
                    id: operation,
                    session,
                    client_id: client_id(),
                    owner: None,
                    spec: spec(),
                    state: WillState::Due(0),
                }],
                1,
            )
            .expect("one"),
            next: None,
            next_due: None,
        },
        Input::MaintainReceipts,
        Input::ReceiptsCollected {
            effect,
            collection: ReceiptCollection {
                closure: ReceiptClosure::empty(ReceiptOrigin::of(operation)),
                limit: crate::contract::receipts::MAX_COLLECTION_ROWS,
            },
            reply: ReceiptCollectionReply::PendingOrUnknown,
        },
        Input::Qos0EmitRefused {
            effect,
            connection: key,
            reason: Qos0DropReason::OutputSaturated,
        },
        Input::LiveRefused {
            connection: key,
            origin: LiveOrigin::Volatile {
                publication: VolatilePublicationId {
                    source: key,
                    ingress_order: 1,
                },
            },
            bytes: 1,
            reason: Qos0DropReason::OutputSaturated,
        },
        Input::OutputGone {
            connection: key,
            gone: OutputMark::new(1, 1),
            waited: true,
        },
        Input::ExchangesGone {
            connection: key,
            gone: OutputMark::new(1, 1),
        },
        Input::ConnectionSettings {
            connection,
            receive_maximum: 8,
            maximum_packet_size: 65_536,
        },
        Input::ConnectionClosed { connection },
        Input::WorkAvailable { session },
        Input::WorkPage {
            effect,
            session,
            items: BoundedVec::from_slice(&items, items.len()).expect("a page"),
            next: None,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(99),
        },
        packet(
            2,
            InboundPacket::Subscribe {
                denied: 0,
                packet_id: InboundPacketId::new(2).unwrap(),
                filters: FilterList::copy_from(&filters).expect("eight"),
            },
        ),
        publish(Qos::ExactlyOnce, Some(1)),
        Input::ReplaceExchange {
            connection,
            packet_id: InboundPacketId::new(1).unwrap(),
        },
        Input::ObservedPuback {
            connection: key,
            packet_id: outbound,
            reason: 0,
            target: None,
        },
        Input::ObservedQos2Ack {
            connection: key,
            kind: crate::contract::packet::Qos2Ack::Pubrec,
            packet_id: outbound,
            reason: 0,
            target: None,
        },
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        },
        Input::FrameResult {
            effect,
            connection: key,
            progress: crate::contract::effects::FrameProgress::Failed,
        },
        Input::Deadline {
            token: DeadlineToken::new(1),
            now: LogicalTime::new(1),
        },
        Input::Continue {
            continuation: ContinuationId::new(1),
            budget: WorkUnits::new(turn),
        },
    ];
    let mut over = Vec::new();
    let mut largest = 0;
    for input in inputs {
        let beyond = beyond(&input).expect("an ordinary input");
        // A message clock alone is charged nothing: it is not listed.
        let (input, planned) = match owner.step(input, grant(0)) {
            StepOutcome::NeedCapacity { input, need, .. } if need.resource == Resource::Work => {
                (input, need.amount)
            }
            other => panic!("not refused for work: {other:?}"),
        };
        let full = planned + beyond;
        largest = largest.max(full);
        if full > turn {
            over.push((full, input));
        }
    }
    assert!(over.is_empty(), "above the grant of {turn}: {over:?}");
    largest
}
