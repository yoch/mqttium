//! The one order of the deliveries of a session: that of the commits, and
//! that of the identities within one (`WorkCursor`).
use super::*;
use crate::contract::will::{WillIntent, WillSpec, WillState};

const PUBLISHER: ConnectionGeneration = ConnectionGeneration::new(11);

/// `owner` with a publisher on `PUBLISHER` and its target subscribed to
/// `t/order`, the work of the target read to its end: a publication may be
/// claimed with its admission.
fn claimable(mut owner: Owner) -> Owner {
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
    let filters = crate::contract::pubsub::FilterList::copy_from(&[
        crate::contract::pubsub::SubscriptionFilter {
            filter: bytes(b"t/order"),
            qos: Qos::AtLeastOnce,
            options: crate::contract::pubsub::SubscriptionOptions::DEFAULT,
        },
    ])
    .unwrap();
    let subscribe = apply(
        &mut owner,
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
    let (effect, command) = persisted(subscribe);
    let _ = apply(
        &mut owner,
        Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(
                CommitFacts::SubscriptionsChanged {
                    session: TARGET,
                    route_revision: Revision::new(1),
                    replayed: 0,
                    cutoff_rev: None,
                },
            )),
        },
    );
    let (read, _) = scan(&mut owner);
    let _ = page(&mut owner, read, &[], None);
    owner
}

/// The command an answer persists.
fn persisted(effects: Vec<(EffectId, Effect)>) -> (EffectId, Command) {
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

fn publish(owner: &mut Owner, seq: u16) -> (EffectId, Command) {
    persisted(apply(owner, publication(seq)))
}

fn is_claimed(command: &Command) -> bool {
    matches!(command.recipe.get(), Recipe::ClaimedPublication(_))
}

/// The delivery to the target of the publication `command` admits.
fn delivery_of(command: &Command) -> DeliveryId {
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
fn admitted(owner: &mut Owner, effect: EffectId, command: &Command) -> Vec<(EffectId, Effect)> {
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
fn scan(owner: &mut Owner) -> (EffectId, Option<WorkCursor>) {
    apply(owner, Input::WorkAvailable { session: TARGET })
        .into_iter()
        .find_map(|(effect, value)| match value {
            Effect::LoadWork { after, .. } => Some((effect, after)),
            _ => None,
        })
        .expect("a read of the stored work")
}

fn page(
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
            frontier: None,
        },
    )
}

fn at(order_rev: u64, delivery: DeliveryId) -> WorkCursor {
    WorkCursor {
        order_rev: Revision::new(order_rev),
        delivery,
    }
}

/// A delivery the store held before this run, of the publication `seq`.
fn stored(seq: u64) -> DeliveryId {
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
fn item(place: WorkCursor) -> WorkItem {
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
fn will_page(read: EffectId, topic: &[u8]) -> Input {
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
        if matches!(command.recipe.get(), Recipe::WillPublication(_)))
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
    let mut owed = Vec::new();
    let freed = owner
        .pubsub
        .deliveries
        .evict_detached_payloads(1, |_| true, &mut owed);
    assert_eq!((freed, owed.as_slice()), (1, [TARGET].as_slice()));

    owner.mark_session_dirty(TARGET, true);
    let (read, after) = scan(&mut owner);
    assert_eq!(after, None, "the row is read again");
    let _ = page(&mut owner, read, &[item(at(8, stored(9)))], None);
    let row = owner.pubsub.deliveries.row(0);
    assert!(row.payload.is_some(), "the page brought the bytes back");
    assert_eq!(at(row.order_rev.get(), row.id), held);
}
