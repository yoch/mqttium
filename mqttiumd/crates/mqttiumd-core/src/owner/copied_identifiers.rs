//! The Subscription Identifiers of the copies of a message (MQTT 5.0, 3.3.4): on
//! each way from a publisher to a receiver, and how many a copy may have.

use super::wide_commands::{CONN, applied, bytes, command, some_properties, world_with};
use super::*;
use crate::contract::properties::PublishProperties;
use crate::contract::pubsub::{
    FilterList, MAX_FILTERS, Qos0DropReason, SubscriptionFilter, SubscriptionOptions, WorkItem,
};
use crate::contract::subscription_id::{
    MAX_IDS, MAX_IDS_BYTES, MAX_SUBSCRIPTION_ID, MAX_WILDCARD_IDS,
};
use crate::contract::will::{WillIntent, WillSpec, WillState};
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use alloc::vec::Vec;

/// What comes of `input`. No session has a message in the store.
pub(super) fn run(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    run_with(owner, input, &mut &[][..])
}

/// `run`, whose first read of the store finds `stored`.
fn run_with(owner: &mut Owner, input: Input, stored: &mut &[WorkItem]) -> Vec<(EffectId, Effect)> {
    let (mut seen, mut next) = (Vec::new(), alloc::vec![input]);
    // Then each session that has something to do gets its turn.
    let ready = |owner: &Owner| {
        let mut sessions = (2..=4).map(SessionId::new);
        let session = sessions.find(|to| owner.has_ready_work(*to))?;
        Some(Input::WorkAvailable { session })
    };
    let mut steps = 0;
    while let Some(input) = next.pop().or_else(|| ready(owner)) {
        steps += 1;
        assert!(steps < 1_000, "it does not end");
        for (id, effect) in applied(owner, input) {
            match effect {
                Effect::Continue { continuation } => next.push(Input::Continue {
                    continuation,
                    budget: WorkUnits::new(1 << 16),
                }),
                Effect::LoadWork { session, .. } => {
                    let found = core::mem::take(stored);
                    next.push(Input::WorkPage {
                        effect: id,
                        session,
                        next: None,
                        items: BoundedVec::from_slice(found, found.len()).unwrap(),
                        left_out: 0,
                        frontier: None,
                        read_rev: Revision::new(1),
                    });
                }
                other => seen.push((id, other)),
            }
        }
    }
    seen
}

/// The store commits the command of `effects`.
pub(super) fn commit(owner: &mut Owner, effects: &[(EffectId, Effect)]) -> Vec<(EffectId, Effect)> {
    let (effect, command) = command(effects);
    committed(owner, effect, command)
}

/// The store commits the commands of `effects`, and those that follow.
fn commit_all(owner: &mut Owner, effects: Vec<(EffectId, Effect)>) -> Vec<(EffectId, Effect)> {
    let (mut seen, mut next) = (Vec::new(), VecDeque::from(effects));
    while let Some((id, effect)) = next.pop_front() {
        match effect {
            Effect::Persist { command } => next.extend(committed(owner, id, &command)),
            other => seen.push((id, other)),
        }
    }
    seen
}

fn committed(owner: &mut Owner, effect: EffectId, command: &Command) -> Vec<(EffectId, Effect)> {
    let recipe = command.recipe.get();
    let changed = |update: &crate::contract::command::UpdateSubscriptions| {
        CommitFacts::SubscriptionsChanged {
            session: update.session,
            route_revision: update.route_revision.checked_next().unwrap(),
            replays: None,
        }
    };
    let facts = match recipe.inner_publication() {
        Recipe::UpdateSubscriptions(update) => changed(update),
        Recipe::RetainedQos0(stored) => CommitFacts::RetainedQos0Stored {
            publication: stored.publication,
        },
        Recipe::ClaimDelivery(claim) => CommitFacts::DeliveryClaimed {
            delivery: claim.delivery,
            target: claim.target,
            packet_id: claim.packet_id,
            claim: claim.operation,
        },
        Recipe::FinishDelivery(finished) => CommitFacts::DeliveryFinished {
            delivery: finished.delivery,
            target: finished.target,
            packet_id: finished.packet_id,
            claim: finished.claim,
        },
        Recipe::WillPublication(will) => CommitFacts::WillPublished {
            will: will.will,
            publication: will.publication,
        },
        other => match other.admission() {
            Some(admission) => CommitFacts::PublicationAdmitted {
                publication: admission.publication,
                exchange: admission.source.exchange,
            },
            None => panic!("not awaited: {other:?}"),
        },
    };
    let answer = Input::StoreResult {
        effect,
        operation: recipe.operation(),
        reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
    };
    run(owner, answer)
}

pub(super) fn packet(session: u64, ingress_order: u64, packet: InboundPacket) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN + session),
        ingress_order,
        packet,
    }
}

fn connect(owner: &mut Owner, session: u64, maximum_packet_size: u32) {
    connect_with(owner, session, 8, maximum_packet_size);
}

pub(super) fn connect_with(
    owner: &mut Owner,
    session: u64,
    receive_maximum: u16,
    maximum_packet_size: u32,
) {
    connect_to(owner, session, (receive_maximum, maximum_packet_size), &[]);
}

/// The connection of `session`, for which the store has `stored`, and what comes
/// of it.
fn connect_to(
    owner: &mut Owner,
    session: u64,
    (receive_maximum, maximum_packet_size): (u16, u32),
    mut stored: &[WorkItem],
) -> Vec<(EffectId, Effect)> {
    let client_id = bytes(&session.to_be_bytes());
    let connect = packet(session, 0, InboundPacket::ConnectResume { client_id });
    let mut effects = run_with(owner, connect, &mut stored);
    let settings = Input::ConnectionSettings {
        connection: ConnectionGeneration::new(CONN + session),
        receive_maximum,
        maximum_packet_size,
    };
    effects.extend(run_with(owner, settings, &mut stored));
    // Its first read of the store.
    let session = SessionId::new(session);
    let available = Input::WorkAvailable { session };
    effects.extend(run_with(owner, available, &mut stored));
    assert!(stored.is_empty(), "read");
    effects
}

/// The answer to each filter of a SUBSCRIBE or an UNSUBSCRIBE of `session`.
pub(super) fn answers(owner: &mut Owner, session: u64, of: InboundPacket) -> Vec<u8> {
    let mut effects = run(owner, packet(session, 1, of));
    if (effects.iter()).any(|(_, effect)| matches!(effect, Effect::Persist { .. })) {
        effects = commit(owner, &effects);
    }
    let codes = effects.iter().find_map(|(_, effect)| match effect {
        Effect::EmitFrame {
            frame: OutboundFrame::Suback { results, .. } | OutboundFrame::Unsuback { results, .. },
            ..
        } => results.as_slice(),
        _ => None,
    });
    codes.expect("an answer").to_vec()
}

/// A SUBSCRIBE of `session` to `filters` at QoS 1, with the identifier `id`.
fn subscribe<F: AsRef<[u8]>>(
    owner: &mut Owner,
    session: u64,
    id: Option<u32>,
    filters: &[F],
) -> Vec<u8> {
    let filter = |filter: &F| SubscriptionFilter {
        filter: bytes(filter.as_ref()),
        qos: Qos::AtLeastOnce,
        options: SubscriptionOptions::DEFAULT,
        identifier: id.map(|id| SubscriptionId::new(id).expect("an identifier")),
    };
    let filters: Vec<_> = filters.iter().map(filter).collect();
    let of = InboundPacket::Subscribe {
        denied: 0,
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&filters).unwrap(),
    };
    answers(owner, session, of)
}

pub(super) fn publish(
    order: u64,
    (qos, retain): (Qos, bool),
    topic: &[u8],
    properties: Option<Arc<PublishProperties>>,
) -> Input {
    let of = InboundPacket::Publish {
        topic: bytes(topic),
        qos,
        retain,
        dup: false,
        packet_id: (qos != Qos::AtMostOnce).then(|| InboundPacketId::new(order as u16).unwrap()),
        expiry: None,
        properties,
        payload: bytes(b"p"),
    };
    packet(1, order, of)
}

fn values(ids: Option<&SubscriptionIds>) -> Vec<u32> {
    let ids = ids.into_iter().flat_map(SubscriptionIds::iter);
    ids.map(SubscriptionId::get).collect()
}

/// Who gets a copy in `effects`, with which identifiers and which Content Type.
pub(super) fn copies(effects: &[(EffectId, Effect)]) -> Vec<(u64, Vec<u32>, Option<SharedBytes>)> {
    let copy = |(_, effect): &(EffectId, Effect)| {
        let (Effect::EmitQos0 {
            connection,
            properties,
            ..
        }
        | Effect::EmitPublish {
            connection,
            properties,
            ..
        }) = effect
        else {
            return None;
        };
        let of = properties.as_deref();
        let ids = values(of.and_then(|of| of.subscription_ids.as_ref()));
        let content_type = of.and_then(|of| of.content_type.clone());
        Some((connection.session.get(), ids, content_type))
    };
    let mut copies: Vec<_> = effects.iter().filter_map(copy).collect();
    copies.sort_unstable_by_key(|copy| copy.0);
    copies
}

/// The receivers that the command of `effects` names, with their identifiers.
pub(super) fn named(effects: &[(EffectId, Effect)]) -> Vec<(u64, Vec<u32>)> {
    let (_, command) = command(effects);
    let recipe = command.recipe.get();
    let targets = match recipe.inner_publication() {
        Recipe::RetainedQos0(stored) => stored.targets.as_slice(),
        Recipe::WillPublication(will) => will.targets.as_slice(),
        other => other.admission().expect("a message").targets.as_slice(),
    };
    let ids = |place| recipe.identifiers().and_then(|ids| ids.of(place));
    (targets.iter().zip(0..))
        .map(|(to, place)| (to.session.get(), values(ids(place).as_ref())))
        .collect()
}

/// The effects of a Will of QoS 1 for `topic`, which the store has.
pub(super) fn will(owner: &mut Owner, topic: &[u8]) -> Vec<(EffectId, Effect)> {
    let will = WillIntent {
        id: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(9),
        ),
        session: SessionId::new(99_999),
        client_id: bytes(b"gone"),
        owner: None,
        spec: WillSpec {
            retain: false,
            qos: Qos::AtLeastOnce,
            topic: bytes(topic),
            payload: bytes(b"p"),
            properties: Default::default(),
        },
        state: WillState::Due(0),
    };
    let read = applied(owner, Input::DiscoverWills);
    let page = Input::WillPage {
        effect: read[0].0,
        items: BoundedVec::from_slice(core::slice::from_ref(&will), 1).unwrap(),
        next: None,
        next_due: None,
    };
    run(owner, page)
}

/// Session 2 has three subscriptions with an identifier that match the topic
/// `a`, two with the same one, beside another without; session 3 has only the
/// latter; session 4, which is away, has one with an identifier.
fn three_receivers() -> (Owner, [(u64, Vec<u32>); 3]) {
    let mut owner = world_with(3, 16);
    for session in 2..=4 {
        connect(&mut owner, session, 65_536);
    }
    assert_eq!(subscribe(&mut owner, 2, Some(7), &["#", "a/#"]), [1, 1]);
    assert_eq!(subscribe(&mut owner, 2, Some(300), &["+", "b/+"]), [1, 1]);
    assert_eq!(subscribe(&mut owner, 4, Some(5), &["+"]), [1]);
    let closed = Input::ConnectionClosed {
        connection: ConnectionGeneration::new(CONN + 4),
    };
    run(&mut owner, closed);
    let ids = [
        (2, alloc::vec![7, 7, 300]),
        (3, alloc::vec![]),
        (4, alloc::vec![5]),
    ];
    (owner, ids)
}

/// On each way that a message takes, a copy has the identifier of every
/// subscription of its receiver that matches, the same one as many times as it
/// was given, and none of another receiver. The other properties stay.
#[test]
fn a_copy_has_the_identifiers_of_the_subscriptions_that_match() {
    let (mut owner, ids) = three_receivers();
    let text = || some_properties().content_type.clone();
    let connected = |content_type: Option<SharedBytes>| {
        let copy = |(to, ids): &(u64, Vec<u32>)| (*to, ids.clone(), content_type.clone());
        ids[..2].iter().map(copy).collect::<Vec<_>>()
    };
    let zero = (Qos::AtMostOnce, false);
    let effects = run(&mut owner, publish(1, zero, b"a", Some(some_properties())));
    assert_eq!(copies(&effects), connected(text()));

    // One receiver: the message goes on at once.
    let effects = applied(&mut owner, publish(2, zero, b"a/x", None));
    assert_eq!(copies(&effects), [(2, alloc::vec![7, 7], None)]);

    let stored = (Qos::AtMostOnce, true);
    let effects = run(
        &mut owner,
        publish(3, stored, b"a", Some(some_properties())),
    );
    assert_eq!(copies(&effects), connected(text()));
    assert_eq!(named(&effects), ids[2..]);
    commit(&mut owner, &effects);

    for (order, retain) in [(4, false), (5, true)] {
        let one = (Qos::AtLeastOnce, retain);
        let sent = publish(order, one, b"a", Some(some_properties()));
        let effects = run(&mut owner, sent);
        assert_eq!(named(&effects), ids, "retain {retain}");
        let (_, command) = command(&effects);
        assert_eq!(command.recipe.get().claims().len(), 2, "retain {retain}");
        let effects = commit(&mut owner, &effects);
        assert_eq!(copies(&effects), connected(text()), "retain {retain}");
    }

    let effects = will(&mut owner, b"a");
    assert_eq!(named(&effects), ids);
    let effects = commit(&mut owner, &effects);
    assert_eq!(copies(&effects), connected(None));
}

/// A subscription without an identifier takes that of the one it replaces away
/// ([MQTT-3.8.4-3]), and one with another identifier gives its own.
#[test]
fn a_subscription_that_replaces_another_replaces_its_identifier() {
    let (mut owner, _) = three_receivers();
    for (order, id, expected) in [
        (1, None, alloc::vec![7, 7]),
        (2, Some(1), alloc::vec![1, 7, 7]),
    ] {
        assert_eq!(subscribe(&mut owner, 2, id, &["+"]), [1]);
        let sent = publish(order, (Qos::AtMostOnce, false), b"a", None);
        let effects = run(&mut owner, sent);
        assert_eq!(copies(&effects)[0].1, expected, "{id:?}");
    }
}

/// A message that expires waits for the window of its receiver, and memory keeps
/// it meanwhile. Its copy has the identifiers of its admission, whatever the
/// client asks for before it is sent.
#[test]
fn a_copy_that_memory_keeps_has_the_identifiers_of_its_admission() {
    let mut owner = world_with(2, 16);
    let now = MessageTime { logical: 1 };
    run(&mut owner, Input::MessageClock { now });
    connect_with(&mut owner, 2, 1, 65_536);
    connect(&mut owner, 3, 65_536);
    assert_eq!(subscribe(&mut owner, 2, Some(7), &["+"]), [1]);
    let one = (Qos::AtLeastOnce, false);
    let first = run(&mut owner, publish(1, one, b"a", None));
    let first = commit(&mut owner, &first);
    let ids = |effects: &[_]| -> Vec<_> {
        let copies = copies(effects).into_iter();
        copies.map(|(to, ids, _)| (to, ids)).collect()
    };
    let none = Vec::new;
    assert_eq!(ids(&first), [(2, alloc::vec![7]), (3, none())]);

    let mut expires = publish(2, one, b"a", None);
    let Input::Packet {
        packet: InboundPacket::Publish { expiry, .. },
        ..
    } = &mut expires
    else {
        panic!("a PUBLISH")
    };
    *expiry = Some(MessageExpiry {
        observed: now,
        interval: 3600,
    });
    let effects = run(&mut owner, expires);
    assert_eq!(named(&effects), [(2, alloc::vec![7]), (3, none())]);
    let effects = commit(&mut owner, &effects);
    assert_eq!(ids(&effects), [(3, none())]);
    assert_eq!(
        owner.pubsub.deliveries.len(),
        4,
        "memory keeps the last one"
    );

    assert_eq!(subscribe(&mut owner, 2, Some(8), &["+"]), [1]);
    let packet_id = first.iter().find_map(|(_, effect)| match effect {
        Effect::EmitPublish {
            connection,
            packet_id,
            ..
        } if connection.session.get() == 2 => Some(*packet_id),
        _ => None,
    });
    let of = InboundPacket::Puback {
        packet_id: packet_id.expect("sent"),
        reason: 0,
    };
    let effects = run(&mut owner, packet(2, 2, of));
    let effects = commit_all(&mut owner, effects);
    assert_eq!(ids(&effects), [(2, alloc::vec![7])]);
}

/// What the store kept for a client that was away is sent to it with the
/// identifiers that each copy has there.
#[test]
fn a_copy_that_the_store_kept_is_sent_with_its_identifiers() {
    let kept = [
        (Qos::AtLeastOnce, &[7, 300][..], None),
        (Qos::ExactlyOnce, &[1], Some(some_properties())),
        (Qos::AtLeastOnce, &[], None),
    ];
    let mut owner = world_with(2, 16);
    let stored: Vec<_> = (kept.iter().zip(1..))
        .map(|((qos, ids, message), place)| {
            let ids = ids.iter().map(|id| ((), SubscriptionId::new(*id).unwrap()));
            let ids = ReceiverIds::new(ids.collect()).unwrap();
            WorkItem {
                order_rev: Revision::new(place),
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        owner.incarnation,
                        RunEpoch::new(1),
                        LogicalOwnerId::new(4),
                        PublicationSeq::new(place),
                    ),
                    index: 0,
                },
                target: SessionId::new(2),
                target_revision: Revision::new(1),
                qos: *qos,
                cause: DeliveryCause::LiveExact,
                retain: false,
                expiry: None,
                properties: PublishProperties::of_copy(
                    message.clone(),
                    ids.and_then(|ids| ids.of(())),
                ),
                topic: bytes(b"a"),
                payload: bytes(b"p"),
                claim: None,
            }
        })
        .collect();
    let effects = connect_to(&mut owner, 2, (8, 65_536), &stored);
    let effects = commit_all(&mut owner, effects);
    let mut seen: Vec<_> = copies(&effects).into_iter().map(|copy| copy.1).collect();
    seen.sort();
    assert_eq!(seen, [alloc::vec![], alloc::vec![1], alloc::vec![7, 300]]);
}

/// The identifiers count in the length of the packet: a client that does not
/// take the longer one does not get it ([MQTT-3.1.2-25]).
#[test]
fn a_copy_too_long_with_its_identifiers_is_not_sent() {
    let mut owner = world_with(3, 16);
    // A PUBLISH to `c` with one byte is 7 bytes long, and 9 with an identifier.
    connect(&mut owner, 2, 8);
    connect(&mut owner, 3, 65_536);
    let mut order = 0;
    for alone in [true, false] {
        if !alone {
            assert_eq!(subscribe(&mut owner, 3, None, &["c"]), [1]);
        }
        for (id, fits) in [(None, true), (Some(1), false)] {
            assert_eq!(subscribe(&mut owner, 2, id, &["c"]), [1]);
            order += 1;
            let sent = publish(order, (Qos::AtMostOnce, false), b"c", None);
            let effects = run(&mut owner, sent);
            let has_it = copies(&effects).iter().any(|copy| copy.0 == 2);
            assert_eq!(has_it, fits, "alone {alone}, {id:?}");
            let too_long = effects.iter().any(|(_, effect)| {
                matches!(
                    effect,
                    Effect::Qos0Dropped {
                        reason: Qos0DropReason::PacketTooLarge,
                        ..
                    }
                )
            });
            assert_eq!(too_long, !fits, "alone {alone}, {id:?}");
        }
    }
}

/// Every filter with a wildcard that matches `1/2/3/4/5/6/7` with one level for
/// each of its own: as many as a copy takes the identifiers of.
fn filters() -> Vec<std::string::String> {
    let level = |of: usize, at: usize| match of & (1 << at) {
        0 => std::format!("{}", at + 1),
        _ => std::string::String::from("+"),
    };
    let filter = |of| (0..7).map(|at| level(of, at)).collect::<Vec<_>>().join("/");
    (1..1 << 7).map(filter).collect()
}

/// A message may match 127 subscriptions of a client that have a wildcard and
/// an identifier, and the one without a wildcard: its copy has them all. A
/// SUBSCRIBE that could make it more is refused for this filter alone. One that
/// no message can match with them, one without an identifier, and one that
/// replaces another are not. What is unsubscribed leaves its place.
#[test]
fn a_subscribe_that_could_pass_the_identifiers_of_a_copy_is_refused() {
    const TOPIC: &str = "1/2/3/4/5/6/7";
    let mut owner = world_with(2, 400);
    connect(&mut owner, 2, 65_536);
    connect(&mut owner, 3, 65_536);
    let filters = filters();
    assert_eq!(filters.len(), MAX_WILDCARD_IDS);
    let most = Some(MAX_SUBSCRIPTION_ID);
    for some in filters.chunks(MAX_FILTERS) {
        let answer = subscribe(&mut owner, 2, most, some);
        assert_eq!(answer, alloc::vec![1; some.len()]);
    }
    assert_eq!(subscribe(&mut owner, 2, most, &[TOPIC]), [1]);
    let mut order = 0;
    let mut ids = |owner: &mut Owner| {
        order += 1;
        let sent = publish(order, (Qos::AtMostOnce, false), TOPIC.as_bytes(), None);
        copies(&run(owner, sent)).swap_remove(0).1
    };
    assert_eq!(ids(&mut owner), alloc::vec![MAX_SUBSCRIPTION_ID; MAX_IDS]);
    assert_eq!(MAX_IDS_BYTES, 5 * MAX_IDS);

    let answer = subscribe(&mut owner, 2, Some(1), &["#", "9/+", "1/2"]);
    assert_eq!(answer, [0x97, 1, 1]);
    assert_eq!(subscribe(&mut owner, 2, None, &["#"]), [1]);
    assert_eq!(subscribe(&mut owner, 2, Some(1), &["#"]), [0x97]);
    assert_eq!(ids(&mut owner).len(), MAX_IDS);
    assert_eq!(subscribe(&mut owner, 2, Some(1), &filters[..1]), [1]);
    assert_eq!(ids(&mut owner)[..2], [1, MAX_SUBSCRIPTION_ID]);

    let of = InboundPacket::Unsubscribe {
        packet_id: InboundPacketId::new(1).unwrap(),
        filters: FilterList::copy_from(&[bytes(filters[5].as_bytes())]).unwrap(),
    };
    assert_eq!(answers(&mut owner, 2, of), [0]);
    assert_eq!(subscribe(&mut owner, 2, Some(1), &["#"]), [1]);
    assert_eq!(ids(&mut owner)[..3], [1, 1, MAX_SUBSCRIPTION_ID]);

    // Those of one packet count together, the same filter once.
    for some in filters[..120].chunks(MAX_FILTERS) {
        subscribe(&mut owner, 3, most, some);
    }
    let mut last: Vec<_> = filters[120..].iter().map(|filter| &filter[..]).collect();
    last[1] = last[0];
    last.push("#");
    let mut answer = alloc::vec![1; MAX_FILTERS];
    assert_eq!(subscribe(&mut owner, 3, most, &last), answer);
    last[1] = &filters[121];
    answer[1] = 0x97;
    assert_eq!(subscribe(&mut owner, 3, most, &last), answer);

    // `9/+` is counted too.
    let listed = |session, count| (SessionId::new(session), count, true);
    let both = [listed(2, MAX_WILDCARD_IDS + 1), listed(3, MAX_WILDCARD_IDS)];
    assert_eq!(owner.identified.listed(), both);
    // The copy for a group has its own identifier alone: it takes no place here.
    assert_eq!(subscribe(&mut owner, 3, most, &["$share/g/#"]), [1]);
    assert_eq!(owner.identified.listed(), both);
    owner.retire_session(SessionId::new(2)).expect("held");
    assert_eq!(owner.identified.listed(), both[1..]);
}
