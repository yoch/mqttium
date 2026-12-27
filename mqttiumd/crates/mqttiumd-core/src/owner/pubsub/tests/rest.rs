//! A session whose discovery is complete and whose next frame waits for a
//! store answer rests: no read of its work until an event (a store result,
//! a commit notification, a release) can change what it may send.
//!
//! Each case plays the rule of the owner after every applied step: while the
//! owner reports ready work
//! (`Owner::has_ready_work`), it is offered `Input::WorkAvailable`, and
//! each read it starts (`Effect::LoadWork`) is answered by the store's
//! empty terminal page, nothing being committed meanwhile.
use super::*;

const ROUNDS: usize = 16;

/// The reads and the other effects of the runtime's rule, at most
/// `ROUNDS` offers of work. An offer that changes nothing while the owner
/// still reports ready work would be offered again for ever: it fails.
fn rest(owner: &mut Owner) -> (usize, Vec<(EffectId, Effect)>) {
    let mut reads = 0;
    let mut others = Vec::new();
    for _ in 0..ROUNDS {
        if !owner.has_ready_work(TARGET) {
            break;
        }
        let effects = apply(owner, Input::WorkAvailable { session: TARGET });
        assert!(
            !effects.is_empty(),
            "an offer of work changed nothing, yet the session stays ready"
        );
        for (id, effect) in effects {
            if matches!(effect, Effect::LoadWork { .. }) {
                reads += 1;
                others.extend(apply(owner, empty_page(id)));
            } else {
                others.push((id, effect));
            }
        }
    }
    (reads, others)
}

/// The store's answer to the read `effect`: nothing after its cursor.
fn empty_page(effect: EffectId) -> Input {
    Input::WorkPage {
        effect,
        session: TARGET,
        items: BoundedVec::with_capacity(0).unwrap(),
        next: None,
        left_out: 0,
        frontier: None,
        read_rev: Revision::new(99),
    }
}

fn key() -> ConnectionKey {
    ConnectionKey {
        session: TARGET,
        generation: CONNECTION,
    }
}

fn qos2_ack(
    owner: &mut Owner,
    kind: Qos2Ack,
    packet_id: OutboundPacketId,
) -> Vec<(EffectId, Effect)> {
    let target = owner.qos2_ack_target(key(), packet_id, kind);
    apply(
        owner,
        Input::ObservedQos2Ack {
            connection: key(),
            kind,
            packet_id,
            reason: 0,
            target,
        },
    )
}

fn persisted(effects: &[(EffectId, Effect)]) -> Vec<(EffectId, Command)> {
    effects
        .iter()
        .filter_map(|(id, effect)| match effect {
            Effect::Persist { command } => Some((*id, command.clone())),
            _ => None,
        })
        .collect()
}

/// The frames of `effects`: a PUBLISH or a PUBREL and its packet identifier.
fn frames(effects: &[(EffectId, Effect)]) -> Vec<(&'static str, u16)> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::EmitPublish { packet_id, .. } => Some(("PUBLISH", packet_id.get())),
            Effect::EmitFrame {
                frame: OutboundFrame::Pubrel { packet_id },
                ..
            } => Some(("PUBREL", packet_id.get())),
            _ => None,
        })
        .collect()
}

/// Claims and publishes every queued row, the claims answered at once;
/// returns the packet identifiers in publication order.
fn publish_all(owner: &mut Owner) -> Vec<OutboundPacketId> {
    let mut published = Vec::new();
    for _ in 0..ROUNDS {
        let effects = apply(owner, Input::WorkAvailable { session: TARGET });
        for (id, effect) in &effects {
            if matches!(effect, Effect::LoadWork { .. }) {
                let _ = apply(owner, empty_page(*id));
            }
        }
        let commands = persisted(&effects);
        if commands.is_empty() {
            break;
        }
        for (effect, command) in commands {
            assert!(matches!(command.recipe.get(), Recipe::ClaimDelivery(_)));
            for (_, emitted) in known(owner, effect, &command) {
                if let Effect::EmitPublish { packet_id, .. } = emitted {
                    published.push(packet_id);
                }
            }
        }
    }
    published
}

fn queued_qos(owner: &mut Owner, index: u32, qos: Qos) {
    queued(owner, index);
    owner.pubsub.deliveries.last_mut().unwrap().qos = qos;
}

/// How m0's PUBREL-ready answer stands while the session waits.
#[derive(Clone, Copy, Debug)]
enum M0 {
    /// Submitted, its answer not yet come: an ordinary slow store.
    Submitted,
    /// Answered PendingOrUnknown: undecided until its resolution.
    Undecided,
}

/// QoS 2 to the subscriber: m0 and m1 published and PUBREC'd; m0's
/// PUBREL-ready command waits for its answer, m1's is committed, so m1's
/// PUBREL waits behind m0's (MQTT-4.6.0-4); m2, read later, is claimed and
/// its PUBLISH held behind m1. Nothing new is committed for the session:
/// it must not read its work again. Then a fresh commit costs one read,
/// and m0's answer sends m0's PUBREL, then m1's, then m2's PUBLISH.
#[test]
fn a_qos2_session_waiting_for_a_pubrel_ready_answer_rests() {
    for m0 in [M0::Submitted, M0::Undecided] {
        let mut owner = world();
        queued_qos(&mut owner, 0, Qos::ExactlyOnce);
        queued_qos(&mut owner, 1, Qos::ExactlyOnce);
        let published = publish_all(&mut owner);
        let [p0, p1] = published[..] else {
            panic!("{m0:?}: two PUBLISH: {published:?}");
        };
        let prepare0 = persisted(&qos2_ack(&mut owner, Qos2Ack::Pubrec, p0));
        let [(effect0, command0)] = &prepare0[..] else {
            panic!("{m0:?}: m0's PUBREL-ready command");
        };
        assert!(matches!(command0.recipe.get(), Recipe::PreparePubrel(_)));
        if matches!(m0, M0::Undecided) {
            let unknown = apply(
                &mut owner,
                Input::StoreResult {
                    effect: *effect0,
                    operation: command0.recipe.operation(),
                    reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                },
            );
            assert!(frames(&unknown).is_empty(), "{m0:?}");
        }
        let prepare1 = persisted(&qos2_ack(&mut owner, Qos2Ack::Pubrec, p1));
        let [(effect1, command1)] = &prepare1[..] else {
            panic!("{m0:?}: m1's PUBREL-ready command");
        };
        let ready1 = known(&mut owner, *effect1, command1);
        assert!(
            frames(&ready1).is_empty(),
            "{m0:?}: m1's PUBREL waits for m0's"
        );
        queued_qos(&mut owner, 2, Qos::ExactlyOnce);
        let claim2 = persisted(&apply(&mut owner, Input::WorkAvailable { session: TARGET }));
        let [(effect2, command2)] = &claim2[..] else {
            panic!("{m0:?}: m2's claim");
        };
        let claimed2 = known(&mut owner, *effect2, command2);
        assert!(
            frames(&claimed2).is_empty(),
            "{m0:?}: m2's PUBLISH waits for m1's PUBREL"
        );

        let (reads, others) = rest(&mut owner);
        assert_eq!(
            (reads, frames(&others)),
            (0, Vec::new()),
            "{m0:?}: reads of the session's work with nothing committed"
        );
        assert!(!owner.has_ready_work(TARGET), "{m0:?}");

        owner.mark_session_dirty(TARGET, true);
        let (reads, others) = rest(&mut owner);
        assert_eq!(
            (reads, frames(&others)),
            (1, Vec::new()),
            "{m0:?}: a fresh commit costs one read"
        );

        let mut sent = frames(&known(&mut owner, *effect0, command0));
        let (reads, others) = rest(&mut owner);
        sent.extend(frames(&others));
        assert_eq!(
            (reads, sent),
            (
                0,
                alloc::vec![("PUBREL", p0.get()), ("PUBREL", p1.get()), ("PUBLISH", 3)]
            ),
            "{m0:?}: m0's answer releases the PUBRELs in PUBREC order, then m2"
        );
    }
}

/// QoS 1: m0 and m1 published, m0's PUBACK observed; its finish waits for
/// its answer, with room in the window. Nothing to discover, nothing to
/// send: no read.
#[test]
fn a_qos1_session_waiting_for_a_finish_answer_rests() {
    let mut owner = world();
    queued_qos(&mut owner, 0, Qos::AtLeastOnce);
    queued_qos(&mut owner, 1, Qos::AtLeastOnce);
    let published = publish_all(&mut owner);
    let [p0, _] = published[..] else {
        panic!("two PUBLISH: {published:?}");
    };
    let finish = persisted(&message_puback(&mut owner, key(), p0));
    let [(effect, command)] = &finish[..] else {
        panic!("m0's finish");
    };
    assert!(matches!(command.recipe.get(), Recipe::FinishDelivery(_)));
    let (reads, others) = rest(&mut owner);
    assert_eq!((reads, frames(&others)), (0, Vec::new()));
    let _ = known(&mut owner, *effect, command);
    let (reads, others) = rest(&mut owner);
    assert_eq!((reads, frames(&others)), (0, Vec::new()));
}

/// QoS 2, one row: its PUBREL-ready command waits for its answer, with
/// room in the window. No read; the answer sends the PUBREL.
#[test]
fn a_lone_qos2_row_waiting_for_its_pubrel_ready_answer_rests() {
    let mut owner = world();
    queued_qos(&mut owner, 0, Qos::ExactlyOnce);
    let published = publish_all(&mut owner);
    let [p0] = published[..] else {
        panic!("one PUBLISH: {published:?}");
    };
    let prepare = persisted(&qos2_ack(&mut owner, Qos2Ack::Pubrec, p0));
    let [(effect, command)] = &prepare[..] else {
        panic!("the PUBREL-ready command");
    };
    let (reads, others) = rest(&mut owner);
    assert_eq!((reads, frames(&others)), (0, Vec::new()));
    let mut sent = frames(&known(&mut owner, *effect, command));
    let (reads, others) = rest(&mut owner);
    sent.extend(frames(&others));
    assert_eq!((reads, sent), (0, alloc::vec![("PUBREL", p0.get())]));
}

/// QoS 1 with a Receive Maximum of one: m0 sent and not acknowledged, m1
/// claimed and behind the window. Nothing can leave before m0's PUBACK: no
/// read, no offer that changes nothing; the PUBACK's finish sends m1.
#[test]
fn a_qos1_row_behind_the_receive_maximum_rests() {
    let mut owner = world();
    owner.pubsub.connections.as_mut_slice()[0].receive_maximum = 1;
    queued_qos(&mut owner, 0, Qos::AtLeastOnce);
    queued_qos(&mut owner, 1, Qos::AtLeastOnce);
    let published = publish_all(&mut owner);
    let [p0] = published[..] else {
        panic!("one PUBLISH within the window: {published:?}");
    };
    let (reads, others) = rest(&mut owner);
    assert_eq!((reads, frames(&others)), (0, Vec::new()));
    let finish = persisted(&message_puback(&mut owner, key(), p0));
    let [(effect, command)] = &finish[..] else {
        panic!("m0's finish");
    };
    let (reads, others) = rest(&mut owner);
    assert_eq!((reads, frames(&others)), (0, Vec::new()));
    let mut sent = frames(&known(&mut owner, *effect, command));
    let (reads, others) = rest(&mut owner);
    sent.extend(frames(&others));
    assert_eq!(
        (reads, sent),
        (0, alloc::vec![("PUBLISH", 2)]),
        "m1 after m0's finish"
    );
}

/// Inline claims: two QoS 1 publications claimed in their admissions, the
/// second committed first. Its PUBLISH waits behind the first, whose
/// admission is not answered: no read, no offer that changes nothing.
#[test]
fn an_inline_claim_held_behind_an_earlier_one_rests() {
    let mut owner = world();
    owner.enable_inline_claims();
    let publisher = ConnectionGeneration::new(11);
    let _ = apply(
        &mut owner,
        Input::Packet {
            connection: publisher,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"other"),
            },
        },
    );
    let filters = crate::contract::pubsub::FilterList::copy_from(&[
        crate::contract::pubsub::SubscriptionFilter {
            filter: bytes(b"fast/topic"),
            qos: Qos::AtLeastOnce,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        },
    ])
    .unwrap();
    let subscribed = persisted(&apply(
        &mut owner,
        Input::Packet {
            connection: CONNECTION,
            ingress_order: 1,
            packet: InboundPacket::Subscribe {
                denied: 0,
                packet_id: InboundPacketId::new(1).unwrap(),
                filters,
            },
        },
    ));
    let [(effect, command)] = &subscribed[..] else {
        panic!("the subscription");
    };
    let _ = apply(
        &mut owner,
        Input::StoreResult {
            effect: *effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: TARGET,
                    route_revision: Revision::new(1),
                    replayed: 0,
                    replayed_qos0: 0,
                    replay_order: mqttiumd_contract::outcome::ReplayOrder::None,
                },
            )),
        },
    );
    let (reads, _) = rest(&mut owner);
    assert_eq!(reads, 1, "the scan the subscription owes");
    let publish = |owner: &mut Owner, order: u64, id: u16| {
        persisted(&apply(
            owner,
            Input::Packet {
                connection: publisher,
                ingress_order: order,
                packet: InboundPacket::Publish {
                    qos: Qos::AtLeastOnce,
                    retain: false,
                    dup: false,
                    packet_id: Some(InboundPacketId::new(id).unwrap()),
                    topic: bytes(b"fast/topic"),
                    payload: bytes(b"m"),
                    expiry: None,
                    properties: None,
                },
            },
        ))
    };
    let first = publish(&mut owner, 2, 1);
    let second = publish(&mut owner, 3, 2);
    let ([(_, first)], [(effect2, second)]) = (&first[..], &second[..]) else {
        panic!("two admissions");
    };
    assert!(matches!(first.recipe.get(), Recipe::ClaimedPublication(_)));
    let Recipe::ClaimedPublication(claimed) = second.recipe.get() else {
        panic!("an inline claim");
    };
    let committed = apply(
        &mut owner,
        Input::StoreResult {
            effect: *effect2,
            operation: second.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
                publication: claimed.admission.publication,
                exchange: claimed.admission.source.exchange,
            })),
        },
    );
    assert!(
        frames(&committed).is_empty(),
        "the second waits for the first"
    );
    let (reads, others) = rest(&mut owner);
    assert_eq!((reads, frames(&others)), (0, Vec::new()));
}
