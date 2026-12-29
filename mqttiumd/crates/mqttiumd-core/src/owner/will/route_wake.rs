//! A Will deferred for its fan-out is read again when a subscription
//! change removes or replaces a route, not only at its retry deadline:
//! the change may have brought its destinations within the limit, and a
//! reconnect of its ClientID waits behind it (record 0037).

use super::super::*;
use super::WillDeferredReason;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions};
use crate::contract::session::SessionExpiry;
use crate::contract::will::{WillIntent, WillSpec, WillState};
use alloc::vec::Vec;

const CONN: u64 = 1;
/// The destinations of one admission.
const LIMIT: u32 = 4;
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

/// An owner whose sessions 1 to `LIMIT + 1` each subscribe to
/// `atelier/#`, session 1 connected on `CONN`, with `extra` (a topic
/// after `atelier/#`) also subscribed by session 1.
pub(super) fn subscribed(extra: &[u8]) -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([7; 16]));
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
            LogicalOwnerId::new(4),
            NonZeroUsize::new(64).unwrap(),
            bound(64),
        )
        .expect("first box");
    let config = OwnerConfig {
        max_sessions: bound(16),
        max_routes: bound(32),
        max_exchanges: bound(64),
        max_deliveries: bound(64),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(1),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(4096),
        resolution_delay: LogicalDuration::new(10_000),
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
            max_targets_per_admission: LIMIT,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(1024),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
    ];
    // Recovered routes come in the order of their topics.
    let sessions = 1..=u64::from(LIMIT) + 1;
    facts.extend(sessions.clone().map(|id| route(bytes(b"atelier/#"), id)));
    facts.push(route(bytes(extra), 1));
    for id in sessions {
        facts.push(RecoveredFact::Session {
            session: SessionId::new(id),
            client_id: bytes(&[b'0' + u8::try_from(id).expect("few")]),
            revision: Revision::new(1),
            expiry: SessionExpiry::Never,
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

/// The Pending Will of `presence`, whose session ended, on
/// `atelier/presence/status`.
fn presence() -> WillIntent {
    WillIntent {
        id: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(9),
        ),
        session: SessionId::new(99),
        client_id: bytes(b"presence"),
        owner: None,
        spec: WillSpec {
            retain: false,
            qos: crate::contract::packet::Qos::AtLeastOnce,
            topic: bytes(b"atelier/presence/status"),
            payload: bytes(b"offline"),
            properties: Default::default(),
        },
        state: WillState::Due(0),
    }
}

/// Reads the inventory once: `items` on the first page, then nothing.
fn read(owner: &mut Owner, items: &[WillIntent]) -> Vec<(EffectId, Effect)> {
    let load = applied(owner, Input::DiscoverWills);
    let [(effect, Effect::LoadWills { .. })] = load.as_slice() else {
        panic!("no read of the inventory: {load:?}");
    };
    applied(
        owner,
        Input::WillPage {
            effect: *effect,
            items: BoundedVec::from_slice(items, 1).expect("one"),
            next: items.first().map(|item| item.id),
            next_due: None,
        },
    )
}

/// The Will of `presence` matches `LIMIT + 1` destinations: deferred for
/// its fan-out, with its retry deadline armed, and the continuation of
/// the read finds nothing after it. No read is owed until that deadline.
fn deferred(owner: &mut Owner) {
    let will = presence();
    let effects = read(owner, core::slice::from_ref(&will));
    assert!(
        matches!(effects.as_slice(), [(_, Effect::ArmDeadline { .. })]),
        "{effects:?}"
    );
    assert_eq!(
        owner.will_status().deferred,
        Some((will.id, WillDeferredReason::Fanout))
    );
    assert!(read(owner, &[]).is_empty());
    assert!(!owner.will_discovery_owed(), "an idle inventory is read");
}

fn change(owner: &mut Owner, packet: InboundPacket) {
    applied(
        owner,
        Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: 1,
            packet,
        },
    );
    let (effect, operation) = {
        let flight = &owner
            .pubsub
            .changes
            .iter()
            .next()
            .expect("in flight")
            .in_flight;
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
                    route_revision: Revision::new(2),
                    replays: None,
                },
            )),
        },
    );
}

fn unsubscribe(filter: &[u8]) -> InboundPacket {
    InboundPacket::Unsubscribe {
        packet_id: InboundPacketId::new(1).expect("non-zero"),
        filters: FilterList::copy_from(&[bytes(filter)]).expect("one"),
    }
}

fn subscribe(filter: &[u8]) -> InboundPacket {
    InboundPacket::Subscribe {
        denied: 0,
        packet_id: InboundPacketId::new(1).expect("non-zero"),
        filters: FilterList::copy_from(&[SubscriptionFilter {
            filter: bytes(filter),
            qos: Qos::AtLeastOnce,
            options: SubscriptionOptions::DEFAULT,
            identifier: None,
        }])
        .expect("one"),
    }
}

/// One destination unsubscribes: the Will is read again at once, not at
/// its retry deadline, and admitted with the `LIMIT` destinations left.
#[test]
fn an_unsubscribe_reads_again_a_will_deferred_for_its_fanout() {
    let mut owner = subscribed(b"elsewhere");
    deferred(&mut owner);
    change(&mut owner, unsubscribe(b"atelier/#"));
    assert!(
        owner.will_discovery_owed(),
        "the Will deferred for its fan-out waits for its retry deadline \
         although a destination left"
    );
    let effects = read(&mut owner, &[presence()]);
    let Some((_, Effect::Persist { command })) = effects.first() else {
        panic!("the Will is not admitted: {effects:?}");
    };
    let Recipe::WillPublication(value) = command.recipe.get().inner_publication() else {
        panic!("wrong recipe");
    };
    assert_eq!(value.targets.len(), LIMIT as usize);
}

/// A subscription that removes or replaces no route cannot bring the Will
/// within its limit: no read is owed, and an idle inventory stays unread.
#[test]
fn a_new_route_owes_no_read_of_a_will_deferred_for_its_fanout() {
    let mut owner = subscribed(b"elsewhere");
    deferred(&mut owner);
    change(&mut owner, subscribe(b"another/topic"));
    assert!(!owner.will_discovery_owed());
}

/// With no Will deferred for its fan-out, removing a route owes no read:
/// an idle owner reads no inventory.
#[test]
fn an_unsubscribe_owes_no_read_without_a_deferred_will() {
    let mut owner = subscribed(b"elsewhere");
    assert!(read(&mut owner, &[]).is_empty());
    assert!(!owner.will_discovery_owed());
    change(&mut owner, unsubscribe(b"elsewhere"));
    assert!(!owner.will_discovery_owed());
}
