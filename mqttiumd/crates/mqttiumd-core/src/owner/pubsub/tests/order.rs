//! The one order of the deliveries of a session: that of the commits, and
//! that of the identities within one (`WorkCursor`).
use super::*;
use crate::contract::ids::LogicalTime;
use crate::contract::will::{WillIntent, WillSpec, WillState};

pub(super) const PUBLISHER: ConnectionGeneration = ConnectionGeneration::new(11);

/// `owner` with a publisher on `PUBLISHER` and its target subscribed to
/// `t/order`, the work of the target read to its end: a publication may be
/// claimed with its admission.
pub(super) fn claimable(owner: Owner) -> Owner {
    claimable_at(owner, Qos::AtLeastOnce)
}

/// `claimable`, its target subscribed at `qos`.
pub(super) fn claimable_at(mut owner: Owner, qos: Qos) -> Owner {
    owner.enable_inline_claims();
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
    subscribe(&mut owner, (CONNECTION, TARGET), b"t/order", qos, 1);
    let (read, _) = scan(&mut owner);
    let _ = page(&mut owner, read, &[], None);
    owner
}

/// `subscriber` subscribed to `topic` at `qos`, at the route revision
/// `revision`.
fn subscribe(
    owner: &mut Owner,
    subscriber: (ConnectionGeneration, SessionId),
    topic: &[u8],
    qos: Qos,
    revision: u64,
) {
    let filters = crate::contract::pubsub::FilterList::copy_from(&[
        crate::contract::pubsub::SubscriptionFilter {
            filter: bytes(topic),
            qos,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        },
    ])
    .unwrap();
    let (effect, command) = persisted(apply(
        owner,
        Input::Packet {
            connection: subscriber.0,
            ingress_order: 1,
            packet: InboundPacket::Subscribe {
                packet_id: InboundPacketId::new(1).unwrap(),
                filters,
                denied: 0,
            },
        },
    ));
    let _ = apply(
        owner,
        Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: subscriber.1,
                    route_revision: Revision::new(revision),
                    replayed: 0,
                    replayed_qos0: 0,
                    cutoff_rev: None,
                },
            )),
        },
    );
}

/// The command an answer persists.
pub(super) fn persisted(effects: Vec<(EffectId, Effect)>) -> (EffectId, Command) {
    effects
        .into_iter()
        .find_map(|(id, effect)| match effect {
            Effect::Persist { command } => Some((id, command)),
            _ => None,
        })
        .expect("a command for the store")
}

/// The publication `seq` of the publisher, at QoS 1.
fn publication(seq: u16) -> Input {
    Input::Packet {
        connection: PUBLISHER,
        ingress_order: u64::from(seq),
        packet: InboundPacket::Publish {
            topic: bytes(b"t/order"),
            qos: Qos::AtLeastOnce,
            retain: false,
            dup: false,
            packet_id: Some(InboundPacketId::new(seq).unwrap()),
            expiry: None,
            properties: None,
            payload: bytes(&seq.to_be_bytes()),
        },
    }
}

pub(super) fn publish(owner: &mut Owner, seq: u16) -> (EffectId, Command) {
    persisted(apply(owner, publication(seq)))
}

pub(super) fn is_claimed(command: &Command) -> bool {
    matches!(command.recipe.get(), Recipe::ClaimedPublication(_))
}

/// The delivery to the target of the publication `command` admits.
pub(super) fn delivery_of(command: &Command) -> DeliveryId {
    let publication = match command.recipe.get() {
        Recipe::AdmitPublication(admission) => admission.publication,
        Recipe::ClaimedPublication(claimed) => claimed.admission.publication,
        other => panic!("an admission: {other:?}"),
    };
    DeliveryId {
        publication,
        index: 0,
    }
}

/// The store committed the publication `command` admits.
pub(super) fn admitted(
    owner: &mut Owner,
    effect: EffectId,
    command: &Command,
) -> Vec<(EffectId, Effect)> {
    let exchange = match command.recipe.get() {
        Recipe::AdmitPublication(admission) => admission.source.exchange,
        Recipe::ClaimedPublication(claimed) => claimed.admission.source.exchange,
        other => panic!("an admission: {other:?}"),
    };
    apply(
        owner,
        Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
                publication: delivery_of(command).publication,
                exchange,
            })),
        },
    )
}

/// The read of the target's stored work, and where it begins.
pub(super) fn scan(owner: &mut Owner) -> (EffectId, Option<WorkCursor>) {
    apply(owner, Input::WorkAvailable { session: TARGET })
        .into_iter()
        .find_map(|(effect, value)| match value {
            Effect::LoadWork { after, .. } => Some((effect, after)),
            _ => None,
        })
        .expect("a read of the stored work")
}

pub(super) fn page(
    owner: &mut Owner,
    effect: EffectId,
    items: &[WorkItem],
    next: Option<WorkCursor>,
) -> Vec<(EffectId, Effect)> {
    apply(
        owner,
        Input::WorkPage {
            effect,
            session: TARGET,
            items: BoundedVec::from_slice(items, items.len()).unwrap(),
            next,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(99),
        },
    )
}

pub(super) fn at(order_rev: u64, delivery: DeliveryId) -> WorkCursor {
    WorkCursor {
        order_rev: Revision::new(order_rev),
        delivery,
    }
}

/// A delivery the store held before this run, of the publication `seq`.
pub(super) fn stored(seq: u64) -> DeliveryId {
    DeliveryId {
        publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            PublicationSeq::new(seq),
        ),
        index: 0,
    }
}

/// The unclaimed QoS 1 delivery at `place`; its payload is its number.
pub(super) fn item(place: WorkCursor) -> WorkItem {
    let body = u8::try_from(place.delivery.publication.sequence().get()).unwrap();
    WorkItem {
        order_rev: place.order_rev,
        delivery: place.delivery,
        target: TARGET,
        target_revision: Revision::new(1),
        qos: Qos::AtLeastOnce,
        cause: DeliveryCause::LiveExact,
        retain: false,
        expiry: None,
        properties: None,
        topic: bytes(b"t/order"),
        payload: bytes(&[body]),
        claim: None,
    }
}

/// The answer to `read`: one pending Will, to `topic`.
pub(super) fn will_page(read: EffectId, topic: &[u8]) -> Input {
    let will = WillIntent {
        id: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(1),
        ),
        session: SessionId::new(99),
        client_id: bytes(b"gone"),
        owner: None,
        spec: WillSpec {
            retain: false,
            qos: Qos::AtLeastOnce,
            topic: bytes(topic),
            payload: bytes(b"will"),
        },
        state: WillState::Pending,
    };
    Input::WillPage {
        effect: read,
        items: BoundedVec::from_slice(core::slice::from_ref(&will), 1).unwrap(),
        next: None,
    }
}

fn is_will(effect: &Effect) -> bool {
    matches!(effect, Effect::Persist { command }
        if matches!(command.recipe.get().inner_publication(), Recipe::WillPublication(_)))
}

/// For each command to the store of `effects`, whether it is a Will's.
fn wills<'a>(effects: impl IntoIterator<Item = &'a Effect>) -> Vec<bool> {
    effects
        .into_iter()
        .filter(|effect| matches!(effect, Effect::Persist { .. }))
        .map(is_will)
        .collect()
}

/// Takes every effect but the Wills, as the runtime does while a
/// publication it submitted has no answer.
struct NoWill(Vec<Effect>);
impl EffectSink for NoWill {
    fn offer<'o>(
        &mut self,
        offer: crate::contract::effects::EffectOffer<'o>,
    ) -> crate::contract::effects::SubmitDecision<'o> {
        offer.submit_with(|effect: OwnedEffect| {
            if is_will(effect.effect()) {
                return SubmitResult::NotSubmitted {
                    effect,
                    reason: crate::contract::effects::SubmitBlock::QueueFull,
                };
            }
            self.0.push(effect.into_parts().1);
            SubmitResult::Accepted
        })
    }
}

/// A Will commits in its place among the publications: it does not pass
/// those that wait before it in the box of the owner, and those after it
/// wait behind it, so they cannot hold it back for ever.
#[test]
fn a_will_keeps_its_place_in_the_box() {
    let mut owner = claimable(world());
    let read = apply(&mut owner, Input::DiscoverWills);
    let [(read, Effect::LoadWills { .. })] = read.as_slice() else {
        panic!("the pending Wills are read: {read:?}");
    };
    for input in [
        publication(1),
        publication(2),
        will_page(*read, b"t/order"),
        publication(3),
    ] {
        let result = owner.step_checked(input, TURN);
        assert!(matches!(result, StepOutcome::Applied { .. }), "{result:?}");
    }
    let mut before = NoWill(Vec::new());
    let _ = owner.dispatch(&mut before);
    assert_eq!(wills(&before.0), [false, false], "those before it only");
    let after = drain(&mut owner);
    let after = wills(after.iter().map(|(_, effect)| effect));
    assert_eq!(after, [true, false], "the Will, then the last");
}

/// A publication stored without a claim commits after the claims before it
/// and before those after it: while it is open, and until the read that
/// brings it, no publication of the session is claimed.
#[test]
fn no_claim_behind_a_stored_publication() {
    let mut owner = claimable(world());
    owner.inline_claim_enabled = false;
    let open = publish(&mut owner, 1);
    owner.inline_claim_enabled = true;
    assert!(!is_claimed(&open.1), "the first is stored without a claim");
    let behind = publish(&mut owner, 2);
    assert!(!is_claimed(&behind.1), "a stored publication is open");
    let _ = admitted(&mut owner, open.0, &open.1);
    let _ = admitted(&mut owner, behind.0, &behind.1);
    let unread = publish(&mut owner, 3);
    assert!(!is_claimed(&unread.1), "the stored ones are not read yet");
}

/// The store gives the deliveries of a session in the order of their
/// commits, whatever their identities: a Will chose its own long before.
#[test]
fn a_page_in_commit_order_with_falling_ids_is_accepted() {
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let (read, after) = scan(&mut owner);
    assert_eq!(after, None);
    let places = [at(5, stored(9)), at(6, stored(3))];
    let _ = page(&mut owner, read, &places.map(item), Some(places[1]));
    assert_eq!(owner.pubsub.deliveries.len(), 2, "both rows are held");
    assert_eq!(
        owner.pubsub.connections.after_of(CONNECTION),
        Some(places[1]),
        "the next read begins after the last place"
    );
}

/// The place of a row never changes while the row is held: a page that
/// brings back its bytes leaves it. A claim takes its place without the
/// store's, and its neighbours may still hold their bytes: moved alone, it
/// would pass them.
#[test]
fn a_page_that_brings_bytes_back_keeps_the_key() {
    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let (read, _) = scan(&mut owner);
    let held = at(5, stored(9));
    let _ = page(&mut owner, read, &[item(held)], None);
    let (freed, _) = owner.pubsub.deliveries.evict_session(TARGET, None, 0);
    assert!(freed > 0 && owner.pubsub.deliveries.row(0).payload.is_none());

    owner.mark_session_dirty(TARGET, true);
    let (read, after) = scan(&mut owner);
    assert_eq!(after, None, "the row is read again");
    let _ = page(&mut owner, read, &[item(at(8, stored(9)))], None);
    let row = owner.pubsub.deliveries.row(0);
    assert!(row.payload.is_some(), "the page brought the bytes back");
    assert_eq!(at(row.order_rev.get(), row.id), held);
}

/// The deliveries sent among `effects`, in order.
pub(super) fn sent(effects: &[(EffectId, Effect)]) -> Vec<DeliveryId> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::EmitPublish { delivery, .. } => Some(*delivery),
            _ => None,
        })
        .collect()
}

/// Offers the target its work until it has none, each command of it
/// committed at once and each read finding nothing: the deliveries sent, in
/// order.
pub(super) fn sent_of_all_work(owner: &mut Owner) -> Vec<DeliveryId> {
    let mut all = Vec::new();
    for _ in 0..8 {
        let effects = apply(owner, Input::WorkAvailable { session: TARGET });
        all.extend(sent(&effects));
        for (effect, value) in effects {
            match value {
                Effect::Persist { command } => {
                    all.extend(sent(&known(owner, effect, &command)));
                }
                Effect::LoadWork { .. } => all.extend(sent(&page(owner, effect, &[], None))),
                _ => {}
            }
        }
    }
    all
}

/// The first sendings follow the commits, whatever the identities, and so
/// do the sendings again after a restart (MQTT-4.6.0-1).
#[test]
fn rows_are_resent_in_commit_order() {
    let places = [at(5, stored(9)), at(6, stored(3)), at(7, stored(4))];
    let order = places.map(|place| place.delivery);

    let mut owner = world();
    owner.mark_session_dirty(TARGET, true);
    let (read, _) = scan(&mut owner);
    let _ = page(&mut owner, read, &places.map(item), None);
    assert_eq!(sent_of_all_work(&mut owner), order, "sent first");

    let claimed: Vec<WorkItem> = (1u16..)
        .zip(places)
        .map(|(number, place)| WorkItem {
            claim: Some(DeliveryClaim {
                operation: OperationId::new(
                    StoreIncarnation::new(1),
                    RunEpoch::new(1),
                    LogicalOwnerId::new(4),
                    OperationSeq::new(u64::from(number)),
                ),
                packet_id: OutboundPacketId::new(number).unwrap(),
                await_pubcomp: false,
            }),
            ..item(place)
        })
        .collect();
    let facts: Vec<RecoveredFact> = claimed
        .iter()
        .map(|item| RecoveredFact::OutboundDelivery {
            delivery: item.delivery,
            target: item.target,
            target_revision: item.target_revision,
            qos: item.qos,
            claim: item.claim,
            expiry: None,
            cause: item.cause,
            order_rev: item.order_rev,
        })
        .collect();
    let mut owner = world_recovered(8, &facts);
    let (read, _) = scan(&mut owner);
    let _ = page(&mut owner, read, &claimed, None);
    assert_eq!(sent_of_all_work(&mut owner), order, "sent again");
}

/// A claim made with its admission holds its place from the moment it is
/// planned: nothing is read until the store has answered, so a row committed
/// after it goes after it, even one whose identity is lower.
#[test]
fn a_claim_without_answer_holds_the_rows_after_it() {
    let mut owner = claimable(world());
    let (effect, claim) = publish(&mut owner, 1);
    assert!(is_claimed(&claim));
    owner.mark_session_dirty(TARGET, true);
    let waiting = apply(&mut owner, Input::WorkAvailable { session: TARGET });
    assert!(waiting.is_empty(), "the claim has no answer: {waiting:?}");
    let answered = admitted(&mut owner, effect, &claim);
    let mut order = sent(&answered);
    let (read, _) = scan(&mut owner);
    let later = at(7, stored(3));
    let _ = page(&mut owner, read, &[item(later)], None);
    order.extend(sent_of_all_work(&mut owner));
    assert_eq!(order, [delivery_of(&claim), later.delivery]);
}

/// A claim whose answer was lost may still have committed: it holds the
/// claim made after it, whose own commit is known, until its outcome is
/// resolved.
#[test]
fn a_claim_of_unknown_outcome_holds_the_claim_after_it() {
    let mut owner = claimable(world());
    let planned = apply(&mut owner, publication(1));
    let token = planned
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::ArmDeadline { token, .. } => Some(*token),
            _ => None,
        })
        .expect("a deadline for the answer");
    let (effect, first) = persisted(planned);
    let (later_effect, later) = publish(&mut owner, 2);
    assert!(is_claimed(&first) && is_claimed(&later));
    let lost = apply(
        &mut owner,
        Input::StoreResult {
            effect,
            operation: first.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        },
    );
    let mut order = sent(&lost);
    order.extend(sent(&admitted(&mut owner, later_effect, &later)));
    order.extend(sent_of_all_work(&mut owner));
    assert_eq!(order, [], "the outcome of the first is unknown");
    let now = LogicalTime::new(10_000);
    let resolution = apply(&mut owner, Input::Deadline { token, now })
        .into_iter()
        .find_map(|(id, effect)| {
            matches!(effect, Effect::ResolveAndFence { operation }
                if operation == first.recipe.operation())
            .then_some(id)
        })
        .expect("the first is resolved");
    order.extend(sent(&admitted(&mut owner, resolution, &first)));
    order.extend(sent_of_all_work(&mut owner));
    assert_eq!(order, [delivery_of(&first), delivery_of(&later)]);
}

/// The answer of a claim made with its admission carries no revision: the
/// claim takes its place after every row the session holds, and is sent
/// again there. It says nothing of what the store holds below it: the next
/// read begins where the last page ended.
#[test]
fn a_claim_goes_after_every_row_held() {
    let mut owner = claimable(world());
    owner.mark_session_dirty(TARGET, true);
    let (read, _) = scan(&mut owner);
    let first = at(7, stored(9));
    let _ = page(&mut owner, read, &[item(first)], None);
    assert_eq!(sent_of_all_work(&mut owner), [first.delivery]);

    let (effect, claim) = publish(&mut owner, 1);
    assert!(is_claimed(&claim));
    let claimed = delivery_of(&claim);
    let row = owner.pubsub.delivery(claimed).unwrap();
    assert_eq!(
        owner.pubsub.deliveries.row(row).cursor(),
        at(7, claimed),
        "the greatest order held, and its own identity"
    );
    assert_eq!(
        owner.pubsub.connections.known_through_of(CONNECTION),
        Some(first),
        "a claim moves no read"
    );
    assert_eq!(sent(&admitted(&mut owner, effect, &claim)), [claimed]);

    let store = owner.pubsub.stored();
    resume(&mut owner, ConnectionGeneration::new(12));
    let (read, _) = scan(&mut owner);
    let _ = page(&mut owner, read, &store, None);
    assert_eq!(
        sent_of_all_work(&mut owner),
        [first.delivery, claimed],
        "sent again in the same order"
    );
}

/// A finish leaves a read in flight alone only if both the place and the
/// identity of its row are before the start of the read. The place of a
/// claim may be below its exact one, and the last row of a page may be a
/// claim at its exact one: either alone would spare a read that brings the
/// finished row back.
#[test]
fn a_finish_spares_a_read_only_when_key_and_id_are_before_it() {
    let spared = |done: WorkCursor, after: Option<WorkCursor>| {
        let mut owner = world();
        let index = owner.pubsub.connection(CONNECTION).unwrap();
        let read = Read {
            effect: EffectId {
                epoch: RunEpoch::new(2),
                owner: LogicalOwnerId::new(4),
                sequence: crate::contract::ids::EffectSeq::new(1_000),
            },
            session: TARGET,
            after,
            rows: 1,
            bytes: 1,
            invalidated: false,
            known_only: false,
        };
        let connections = &mut owner.pubsub.connections;
        connections.begin_scan(index, read).unwrap();
        connections.invalidate_reads_for(TARGET, done);
        !connections.loading_of(CONNECTION).unwrap().invalidated
    };
    let after = Some(at(7, stored(5)));
    assert!(spared(at(6, stored(4)), after), "before by both");
    assert!(
        !spared(at(6, stored(6)), after),
        "its place alone is before"
    );
    assert!(
        !spared(at(8, stored(4)), after),
        "its identity alone is before"
    );
    assert!(!spared(at(7, stored(5)), after), "where the read begins");
    assert!(!spared(at(6, stored(4)), None), "a read from the start");
}

/// A Will in flight without a claim forbids those of the sessions it is stored
/// for, from its submission until the read that follows its commit, and those
/// of no other session.
#[test]
fn a_pending_will_refuses_claims_of_its_receivers_only() {
    for (topic, receiver) in [(b"t/order", true), (b"t/other", false)] {
        for committed in [true, false] {
            let mut owner = claimable(world());
            let _ = apply(
                &mut owner,
                Input::ConnectionSettings {
                    connection: PUBLISHER,
                    receive_maximum: 8,
                    maximum_packet_size: 65536,
                },
            );
            subscribe(
                &mut owner,
                (PUBLISHER, OTHER),
                b"t/other",
                Qos::AtLeastOnce,
                2,
            );
            let read = apply(&mut owner, Input::DiscoverWills);
            let [(read, Effect::LoadWills { .. })] = read.as_slice() else {
                panic!("the pending Wills are read: {read:?}");
            };
            owner.inline_claim_enabled = false;
            let (effect, will) = persisted(apply(&mut owner, will_page(*read, topic)));
            owner.inline_claim_enabled = true;
            let Recipe::WillPublication(planned) = will.recipe.get() else {
                panic!("a Will: {will:?}");
            };
            assert_eq!(planned.targets.len(), 1);
            let pending = publish(&mut owner, 2);
            assert_eq!(is_claimed(&pending.1), !receiver, "{topic:?} in flight");
            let _ = admitted(&mut owner, pending.0, &pending.1);

            let outcome = if committed {
                StoreOutcome::Committed(CommitFacts::WillPublished {
                    will: planned.will,
                    publication: planned.publication,
                })
            } else {
                StoreOutcome::RejectedCertain(RejectReason::PreconditionFailed)
            };
            let _ = apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation: planned.operation,
                    reply: StoreReply::Outcome(outcome),
                },
            );
            let after = publish(&mut owner, 3);
            assert_eq!(is_claimed(&after.1), !receiver, "{topic:?} not read yet");
            assert!(owner.pubsub.pending_non_inline_pubs.len() <= 1);
        }
    }
}
