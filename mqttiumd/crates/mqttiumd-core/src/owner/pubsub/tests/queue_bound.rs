//! The per-session bound on queued messages (`owner/queue_bound.rs`): a
//! reservation taken when a receiver is chosen, released one for one by
//! each definitive outcome; a receiver at `limit + 2 × W` is skipped and
//! its publisher answered as usual.
use super::*;

const PUBLISHER: ConnectionGeneration = ConnectionGeneration::new(11);
/// The subscriber's window in these tests (`resume`): its bound is the
/// limit plus twice this.
const WINDOW: u32 = 8;

/// A publisher on `PUBLISHER` and the target subscribed to `t/q` at QoS 1,
/// the bound set to `limit`, the target's count seeded at `held`.
fn bounded(limit: u32, held: u64) -> Owner {
    let mut owner = world_with_exchanges(16);
    owner.set_queue_limit(limit);
    let _ = apply(
        &mut owner,
        Input::Packet {
            connection: PUBLISHER,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"other"),
            },
        },
    );
    let _ = apply(
        &mut owner,
        Input::ConnectionSettings {
            connection: PUBLISHER,
            receive_maximum: 64,
            maximum_packet_size: 4096,
        },
    );
    subscribe(&mut owner, 0);
    owner.seed_queued_counts([(TARGET, held)]).unwrap();
    owner
}

/// The target subscribes to `t/q` at QoS 1; its replay queued `replayed`.
fn subscribe(owner: &mut Owner, replayed: u32) {
    let filters = crate::contract::pubsub::FilterList::copy_from(&[
        crate::contract::pubsub::SubscriptionFilter {
            filter: bytes(b"t/q"),
            qos: Qos::AtLeastOnce,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        },
    ])
    .unwrap();
    let effects = apply(
        owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: InboundPacket::Subscribe {
                packet_id: InboundPacketId::new(1).unwrap(),
                filters,
                denied: 0,
            },
        },
    );
    let (effect, Effect::Persist { command }) = &effects[0] else {
        panic!("a subscription is stored: {effects:?}");
    };
    let revision = owner.route_revision.unwrap().checked_next().unwrap();
    let _ = apply(
        owner,
        Input::StoreResult {
            effect: *effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: TARGET,
                    route_revision: revision,
                    replayed,
                    replayed_qos0: 0,
                    replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
                },
            )),
        },
    );
}

fn publish(seq: u16) -> Input {
    Input::Packet {
        connection: PUBLISHER,
        ingress_order: u64::from(seq),
        packet: InboundPacket::Publish {
            topic: bytes(b"t/q"),
            qos: Qos::AtLeastOnce,
            retain: false,
            dup: false,
            packet_id: Some(InboundPacketId::new(seq).unwrap()),
            expiry: None,
            properties: None,
            payload: bytes(b"m"),
        },
    }
}

/// The admission a PUBLISH's step submitted.
struct Admitted {
    effect: EffectId,
    operation: OperationId,
    publication: PublicationId,
    exchange: ExchangeId,
    names_target: bool,
}

fn admitted(effects: &[(EffectId, Effect)]) -> Admitted {
    effects
        .iter()
        .find_map(|(id, effect)| match effect {
            Effect::Persist { command } => command.recipe.get().admission().map(|a| Admitted {
                effect: *id,
                operation: command.recipe.operation(),
                publication: a.publication,
                exchange: a.source.exchange,
                names_target: a.targets.as_slice().iter().any(|t| t.session == TARGET),
            }),
            _ => None,
        })
        .unwrap_or_else(|| panic!("an admission is submitted: {effects:?}"))
}

fn answer(
    owner: &mut Owner,
    admitted: &Admitted,
    outcome: StoreOutcome,
) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::StoreResult {
            effect: admitted.effect,
            operation: admitted.operation,
            reply: StoreReply::Outcome(outcome),
        },
    )
}

fn committed(admitted: &Admitted) -> StoreOutcome {
    StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
        publication: admitted.publication,
        exchange: admitted.exchange,
    })
}

/// The reason of the PUBACK of packet `id` among `effects`.
fn puback_reason(effects: &[(EffectId, Effect)], id: u16) -> Option<PubackReason> {
    effects.iter().find_map(|(_, effect)| match effect {
        Effect::EmitFrame {
            frame: OutboundFrame::Puback { reason, packet_id },
            ..
        } if packet_id.get() == id => Some(*reason),
        _ => None,
    })
}

/// Two publications chosen while the target holds one below its bound:
/// the first reserves the last place, the second skips the target, before
/// either is committed. The publisher of the skipped one is answered
/// Success (receivers matched), not "no matching subscribers".
#[test]
fn two_selections_at_999_admit_one() {
    let limit = 1_000 - 2 * WINDOW;
    let mut owner = bounded(limit, 999);
    let first = admitted(&apply(&mut owner, publish(1)));
    assert!(first.names_target, "the last place is reserved");
    assert_eq!(owner.queued_count(TARGET), Some(1_000));
    let second = admitted(&apply(&mut owner, publish(2)));
    assert!(!second.names_target, "the target is at its bound");
    assert_eq!(owner.queued_count(TARGET), Some(1_000));
    // Acknowledgements leave in arrival order: both are answered.
    let mut acks = answer(&mut owner, &second, committed(&second));
    acks.extend(answer(&mut owner, &first, committed(&first)));
    acks.extend(drain(&mut owner));
    assert_eq!(puback_reason(&acks, 2), Some(PubackReason::Success));
    assert_eq!(puback_reason(&acks, 1), Some(PubackReason::Success));
    assert_eq!(
        owner.queued_count(TARGET),
        Some(1_000),
        "a commit keeps the count"
    );
    let mut dropped = Vec::new();
    owner.take_queue_dropped(&mut dropped);
    assert_eq!(
        dropped,
        [(TARGET, 1)],
        "the skipped receiver is counted once"
    );
    owner.take_queue_dropped(&mut dropped);
    assert_eq!(dropped.len(), 1, "taken once");
}

/// A refused admission gives its reservations back.
#[test]
fn a_refused_admission_releases_its_reservation() {
    let mut owner = bounded(10, 0);
    let first = admitted(&apply(&mut owner, publish(1)));
    assert!(first.names_target);
    assert_eq!(owner.queued_count(TARGET), Some(1));
    let _ = answer(
        &mut owner,
        &first,
        StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed),
    );
    assert_eq!(owner.queued_count(TARGET), Some(0));
}

/// The expiry sweep ends one obligation per QoS 1/2 copy it removed; a
/// QoS 0 copy was never counted. "Started" is not a release.
#[test]
fn the_expiry_sweep_releases_only_the_qos12_copies() {
    let mut owner = bounded(10, 5);
    let copy = |index, qos| crate::contract::message_expiry::ExpiredDelivery {
        delivery: delivery(index),
        target: TARGET,
        payload_len: 0,
        qos,
    };
    let removed = [
        copy(0, Qos::AtLeastOnce),
        copy(1, Qos::AtMostOnce),
        copy(2, Qos::ExactlyOnce),
    ];
    let _ = apply(
        &mut owner,
        Input::MessagesExpired {
            deliveries: BoundedVec::from_slice(&removed, removed.len()).unwrap(),
        },
    );
    assert_eq!(owner.queued_count(TARGET), Some(3));
}

/// The copies a subscription's retained replay queued are counted at its
/// commit; the replay itself is never truncated, so the session may stand
/// above its bound, and publications skip it until it is below.
#[test]
fn a_replay_counts_its_copies_and_the_next_publication_skips_a_full_session() {
    let mut owner = bounded(2, 0);
    subscribe(&mut owner, 2 + 2 * WINDOW + 3);
    assert_eq!(owner.queued_count(TARGET), Some(2 + 2 * WINDOW + 3));
    assert!(!admitted(&apply(&mut owner, publish(1))).names_target);
}

/// The bound is the limit plus twice the window of the session's current
/// connection; 0 is no bound.
#[test]
fn the_bound_counts_the_window_twice_and_zero_is_none() {
    let limit = 3;
    let mut owner = bounded(limit, u64::from(limit + 2 * WINDOW - 1));
    assert!(
        admitted(&apply(&mut owner, publish(1))).names_target,
        "one place left"
    );
    assert!(
        !admitted(&apply(&mut owner, publish(2))).names_target,
        "at the bound"
    );

    let mut unbounded = bounded(0, 1_000_000);
    assert!(
        admitted(&apply(&mut unbounded, publish(1))).names_target,
        "no bound"
    );
    let mut dropped = Vec::new();
    unbounded.take_queue_dropped(&mut dropped);
    assert!(dropped.is_empty());
}

/// The bound is an admission threshold: a retained replay that took the
/// session above it leaves the copies queued, and each new publication
/// skips the session while its count is at or above `limit + 2 × W`; once
/// definitive outcomes bring it below, the next one is admitted again and
/// counted, and the count is exactly what is held (no drift).
#[test]
fn a_session_a_replay_took_above_its_bound_admits_again_once_below() {
    let limit = 2;
    let cap = limit + 2 * WINDOW;
    let mut owner = bounded(limit, 0);
    subscribe(&mut owner, cap + 3);
    assert_eq!(owner.queued_count(TARGET), Some(cap + 3));
    let expire = |owner: &mut Owner, count: u32| {
        let removed: Vec<_> = (0..count)
            .map(|index| crate::contract::message_expiry::ExpiredDelivery {
                delivery: delivery(index),
                target: TARGET,
                payload_len: 0,
                qos: Qos::AtLeastOnce,
            })
            .collect();
        let _ = apply(
            owner,
            Input::MessagesExpired {
                deliveries: BoundedVec::from_slice(&removed, removed.len()).unwrap(),
            },
        );
    };
    let mut seq = 0;
    let mut publish_once = |owner: &mut Owner| {
        seq += 1;
        let admitted = admitted(&apply(owner, publish(seq)));
        let _ = answer(owner, &admitted, committed(&admitted));
        let _ = drain(owner);
        admitted.names_target
    };
    assert!(
        !publish_once(&mut owner),
        "above the bound after the replay"
    );
    assert_eq!(owner.queued_count(TARGET), Some(cap + 3));
    expire(&mut owner, 3);
    assert_eq!(owner.queued_count(TARGET), Some(cap));
    assert!(!publish_once(&mut owner), "at the bound");
    assert_eq!(owner.queued_count(TARGET), Some(cap));
    expire(&mut owner, 1);
    assert!(publish_once(&mut owner), "below the bound: admitted again");
    assert_eq!(owner.queued_count(TARGET), Some(cap), "counted once");
    assert!(!publish_once(&mut owner), "at the bound again");
    assert_eq!(owner.queued_count(TARGET), Some(cap));
    let mut dropped = Vec::new();
    owner.take_queue_dropped(&mut dropped);
    assert_eq!(dropped, [(TARGET, 3)], "every skip counted");
}
