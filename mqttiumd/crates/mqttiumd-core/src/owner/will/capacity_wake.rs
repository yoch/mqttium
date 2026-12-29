//! A Will refused for a capacity is read again at its retry deadline or as
//! soon as the owner observes that capacity released, whichever comes
//! first (record 0071); a fenced Will keeps its delay. A reconnect of its
//! ClientID waits behind it (record 0037), within the CONNECT deadline.
//!
//! The causes and the releases the owner observes:
//! - the receipt window of the owner (`ReceiptCapacity`) and the receipt
//!   slots of the store: a collection of receipts confirmed;
//! - the message references and the payload bytes of the store, its
//!   accounts and its retained inventory alike (the same refusal names
//!   both): a stored delivery finished or consumed, a retained value
//!   cleared or replaced, at QoS 0 or at QoS 1 and 2, or by a Will, a QoS 2
//!   exchange released, a Will published to nobody or cancelled, a replay
//!   that ends, a session that goes.
//!
//! The negative cases: a release owes no read with no Will waiting for
//! that capacity, nor with one waiting for another.

use super::super::*;
use super::WillDeferredReason;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::ids::LogicalTime;
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::pubsub::{FilterList, SubscriptionFilter, SubscriptionOptions, WorkCursor};
use crate::contract::receipts::ReceiptCollectionReply;
use crate::contract::session::SessionExpiry;
use crate::contract::will::{WillIntent, WillSpec, WillState};
use alloc::vec::Vec;

pub(super) const CONN: ConnectionGeneration = ConnectionGeneration::new(10);
const TARGET: SessionId = SessionId::new(1);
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

pub(super) fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    taken(owner)
}

/// The effects the owner hands on.
pub(super) fn taken(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

/// An owner with the sessions `subscriber` (connected on `CONN`) and
/// `other`, no route, the retained and lifecycle paths enabled.
pub(super) fn world() -> Owner {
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
        max_sessions: bound(8),
        max_routes: bound(8),
        max_exchanges: bound(16),
        max_deliveries: bound(16),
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
    let session = |id: u64, client_id: &[u8]| RecoveredFact::Session {
        session: SessionId::new(id),
        client_id: bytes(client_id),
        revision: Revision::new(1),
        expiry: SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    };
    let facts = alloc::vec![
        RecoveredFact::Epoch { incarnation, epoch },
        RecoveredFact::Limits {
            max_targets_per_admission: 4,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(1024),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
        session(1, b"subscriber"),
        session(2, b"other"),
    ];
    let page = Input::Recovery {
        facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
        last: true,
    };
    assert!(applied(&mut owner, page).is_empty());
    owner.enable_session_lifecycle();
    applied(
        &mut owner,
        Input::Packet {
            connection: CONN,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"subscriber"),
            },
        },
    );
    applied(
        &mut owner,
        Input::ConnectionSettings {
            connection: CONN,
            receive_maximum: 8,
            maximum_packet_size: 65536,
        },
    );
    // Recovery leaves a read of the inventory owed, from its start.
    assert!(owner.will_discovery_owed());
    owner
}

/// The inventory read to its end, empty: nothing is owed.
pub(super) fn idle(owner: &mut Owner) {
    assert!(read(owner, &[]).is_empty());
    assert!(!owner.will_discovery_owed());
}

/// The Pending Will `sequence` of `presence`, whose session ended.
pub(super) fn will(sequence: u64) -> WillIntent {
    WillIntent {
        id: OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            OperationSeq::new(sequence),
        ),
        session: SessionId::new(99),
        client_id: bytes(b"presence"),
        owner: None,
        spec: WillSpec {
            retain: true,
            qos: crate::contract::packet::Qos::AtLeastOnce,
            topic: bytes(b"atelier/presence/status"),
            payload: bytes(b"offline"),
            properties: Default::default(),
        },
        state: WillState::Due(0),
    }
}

/// Reads the inventory once: `items` on the page, then nothing.
pub(super) fn read(owner: &mut Owner, items: &[WillIntent]) -> Vec<(EffectId, Effect)> {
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

/// The admission of the Will among `effects`: its `Persist` and operation.
pub(super) fn admission(effects: &[(EffectId, Effect)]) -> (EffectId, OperationId, CommitFacts) {
    let Some((effect, Effect::Persist { command })) = effects.first() else {
        panic!("the Will is not admitted: {effects:?}");
    };
    let recipe = command.recipe.get();
    let (will, publication) = match recipe.inner_publication() {
        Recipe::WillPublication(value) => (value.will, value.publication),
        Recipe::WideWill(value) => (value.will, value.publication),
        _ => panic!("wrong recipe"),
    };
    let facts = CommitFacts::WillPublished { will, publication };
    (*effect, recipe.operation(), facts)
}

/// The deadline the effects arm, if any.
fn armed(effects: &[(EffectId, Effect)]) -> Option<DeadlineToken> {
    effects.iter().find_map(|(_, effect)| match effect {
        Effect::ArmDeadline { token, .. } => Some(*token),
        _ => None,
    })
}

/// The read the cursor owes after a deferred Will finds nothing after it:
/// then nothing is owed until the retry deadline.
fn settle(owner: &mut Owner) {
    assert!(read(owner, &[]).is_empty());
    assert!(!owner.will_discovery_owed(), "an idle inventory is read");
}

/// The store refuses `operation` for `reason`.
pub(super) fn refuse(
    owner: &mut Owner,
    effect: EffectId,
    operation: OperationId,
    reason: RejectReason,
) -> Vec<(EffectId, Effect)> {
    let reply = StoreReply::Outcome(StoreOutcome::RejectedCertain(reason));
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply,
        },
    )
}

/// Will 9 admitted, then refused by the store for `reason`: deferred with
/// its retry deadline armed, and nothing owed until it. The deadline.
pub(super) fn refused(owner: &mut Owner, reason: RejectReason) -> DeadlineToken {
    let (effect, operation, _) = admission(&read(owner, &[will(9)]));
    let effects = refuse(owner, effect, operation, reason);
    let retry = armed(&effects).expect("the refused Will has its retry deadline");
    assert_eq!(
        owner.will_status().deferred,
        Some((will(9).id, WillDeferredReason::StoreRefusal))
    );
    settle(owner);
    retry
}

/// The receipt window registered with the store.
pub(super) fn register(owner: &mut Owner) {
    collect(owner);
}

/// One collection of receipts, confirmed by the store.
pub(super) fn collect(owner: &mut Owner) {
    owner.receipts.test_request_sweep();
    let effects = applied(owner, Input::MaintainReceipts);
    let Some((effect, collection)) = effects.iter().find_map(|(effect, value)| match value {
        Effect::CollectReceipts { collection } => Some((*effect, *collection)),
        _ => None,
    }) else {
        panic!("no collection: {effects:?}");
    };
    applied(
        owner,
        Input::ReceiptsCollected {
            effect,
            collection,
            reply: ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 0,
                retained: 0,
                more: false,
            },
        },
    );
}

/// The receipt window registered and full, the first `consumed` receipts
/// consumed: will 9 is deferred for it, and nothing is read until its retry
/// deadline, returned.
pub(super) fn deferred_for_receipts(owner: &mut Owner, consumed: usize) -> DeadlineToken {
    register(owner);
    // One Will published first leaves a consumed receipt in the window.
    let (effect, operation, facts) = admission(&read(owner, &[will(8)]));
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        },
    );
    settle(owner);
    owner.receipts.test_fill_window(consumed);
    // Another session ends with its Will: the inventory owes a read.
    owner.wills.rescan = true;
    let effects = read(owner, &[will(9)]);
    assert_eq!(
        owner.will_status().deferred,
        Some((will(9).id, WillDeferredReason::ReceiptCapacity))
    );
    armed(&effects).expect("the Will put off has its retry deadline")
}

/// The facts the store commits for a delivery command.
fn delivered(owner: &mut Owner, effect: EffectId, command: &Command) -> Vec<(EffectId, Effect)> {
    let facts = match command.recipe.get() {
        Recipe::ClaimDelivery(c) => CommitFacts::DeliveryClaimed {
            delivery: c.delivery,
            target: c.target,
            packet_id: c.packet_id,
            claim: c.operation,
        },
        Recipe::FinishDelivery(c) => CommitFacts::DeliveryFinished {
            delivery: c.delivery,
            target: c.target,
            packet_id: c.packet_id,
            claim: c.claim,
        },
        other => panic!("not a delivery command: {other:?}"),
    };
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        },
    )
}

/// The stored QoS 1 delivery to `subscriber` of a publication, queued.
fn queued(owner: &mut Owner) -> DeliveryId {
    let id = DeliveryId {
        publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            PublicationSeq::new(1),
        ),
        index: 0,
    };
    let mut row = super::super::deliveries::Delivery::metadata(
        WorkCursor::unordered(id),
        TARGET,
        Revision::new(1),
        Qos::AtLeastOnce,
        None,
    );
    row.topic = Some(bytes(b"atelier/value"));
    row.payload = Some(bytes(b"value"));
    owner.pubsub.deliveries.push(row).unwrap();
    owner.pubsub.rebuild_indices();
    id
}

/// One stored QoS 1 delivery to `subscriber`, healthy: claimed, sent,
/// acknowledged, finished. The store returns its reference.
fn deliver(owner: &mut Owner) {
    queued(owner);
    let claim = applied(owner, Input::WorkAvailable { session: TARGET });
    let Some((effect, Effect::Persist { command })) = claim.first() else {
        panic!("no claim: {claim:?}");
    };
    let sent = delivered(owner, *effect, command);
    let Some((_, Effect::EmitPublish { packet_id, .. })) = sent.first() else {
        panic!("no PUBLISH: {sent:?}");
    };
    let key = ConnectionKey {
        session: TARGET,
        generation: CONN,
    };
    let target = owner.puback_target(key, *packet_id);
    let finish = applied(
        owner,
        Input::ObservedPuback {
            connection: key,
            packet_id: *packet_id,
            reason: 0,
            target,
        },
    );
    let Some((effect, Effect::Persist { command })) = finish.first() else {
        panic!("no finish: {finish:?}");
    };
    delivered(owner, *effect, command);
    assert!(owner.pubsub.deliveries.is_empty(), "the delivery finished");
}

/// `subscriber` clears the retained value of `atelier/old` at `qos`: the
/// store commits the mutation.
fn clear_retained(owner: &mut Owner, qos: Qos, order: u64) {
    let packet_id = (qos != Qos::AtMostOnce).then(|| InboundPacketId::new(7).unwrap());
    let effects = applied(
        owner,
        Input::Packet {
            connection: CONN,
            ingress_order: order,
            packet: InboundPacket::Publish {
                expiry: None,
                properties: None,
                qos,
                retain: true,
                dup: false,
                packet_id,
                topic: bytes(b"atelier/old"),
                payload: bytes(b""),
            },
        },
    );
    commit(owner, &effects, |recipe| match recipe {
        Recipe::RetainedQos0(value) => CommitFacts::RetainedQos0Stored {
            publication: value.publication,
        },
        Recipe::RetainedPublication(value) => CommitFacts::PublicationAdmitted {
            publication: value.admission.publication,
            exchange: value.admission.source.exchange,
        },
        other => panic!("not a retained mutation: {other:?}"),
    });
}

/// The commit of the only command among `effects`, with the facts `committed`
/// gives of it.
pub(super) fn commit(
    owner: &mut Owner,
    effects: &[(EffectId, Effect)],
    committed: impl FnOnce(&Recipe) -> CommitFacts,
) {
    let Some((effect, command)) = effects.iter().find_map(|(effect, value)| match value {
        Effect::Persist { command } => Some((*effect, command)),
        _ => None,
    }) else {
        panic!("no command: {effects:?}");
    };
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation: command.recipe.operation(),
            reply: StoreReply::Outcome(StoreOutcome::Committed(committed(command.recipe.get()))),
        },
    );
}

/// The Will owed is read at once and admitted.
fn admitted_at_once(owner: &mut Owner, release: &str) {
    assert!(
        owner.will_discovery_owed(),
        "the refused Will waits for its retry deadline although {release}"
    );
    let (_, _, _) = admission(&read(owner, &[will(9)]));
}

#[test]
fn a_finished_delivery_reads_again_a_will_refused_for_message_references() {
    let mut owner = world();
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::References),
    );
    deliver(&mut owner);
    admitted_at_once(&mut owner, "a delivery returned its reference");
}

/// The expiry sweep of the store removes an expired delivery and returns
/// its reference.
#[test]
fn an_expired_delivery_reads_again_a_will_refused_for_message_references() {
    let mut owner = world();
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::References),
    );
    let delivery = queued(&mut owner);
    let expired = crate::contract::message_expiry::ExpiredDelivery {
        payload_len: 0,
        qos: crate::contract::packet::Qos::AtLeastOnce,
        delivery,
        target: TARGET,
    };
    applied(
        &mut owner,
        Input::MessagesExpired {
            deliveries: BoundedVec::from_slice(&[expired], 1).unwrap(),
        },
    );
    assert!(owner.pubsub.deliveries.is_empty(), "the delivery expired");
    admitted_at_once(&mut owner, "an expired delivery returned its reference");
}

#[test]
fn a_finished_delivery_reads_again_a_will_refused_for_payload_bytes() {
    let mut owner = world();
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::PayloadBytes),
    );
    deliver(&mut owner);
    admitted_at_once(&mut owner, "a delivery returned its payload");
}

/// The retained inventory full refuses a retained Will for its references
/// (a new topic) or its bytes: a retained value cleared, at QoS 0 or at
/// QoS 1, makes room.
#[test]
fn a_retained_clear_reads_again_a_will_refused_for_the_retained_inventory() {
    for (reason, qos) in [
        (Resource::References, Qos::AtMostOnce),
        (Resource::References, Qos::AtLeastOnce),
        (Resource::PayloadBytes, Qos::AtMostOnce),
        (Resource::PayloadBytes, Qos::AtLeastOnce),
    ] {
        let mut owner = world();
        refused(&mut owner, RejectReason::CapacityExceeded(reason));
        clear_retained(&mut owner, qos, 1);
        admitted_at_once(&mut owner, "a retained value was cleared");
    }
}

/// A QoS 2 message keeps its topic and its properties in the store until its
/// PUBREL, delivered or not.
#[test]
fn a_released_exchange_reads_again_a_will_refused_for_payload_bytes() {
    let mut owner = world();
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::PayloadBytes),
    );
    let packet_id = InboundPacketId::new(7).unwrap();
    let packet = |ingress_order, packet| Input::Packet {
        connection: CONN,
        ingress_order,
        packet,
    };
    let published = applied(
        &mut owner,
        packet(
            1,
            InboundPacket::Publish {
                expiry: None,
                properties: None,
                qos: Qos::ExactlyOnce,
                retain: false,
                dup: false,
                packet_id: Some(packet_id),
                topic: bytes(b"atelier/order"),
                payload: bytes(b"open"),
            },
        ),
    );
    commit(&mut owner, &published, |recipe| {
        let admission = recipe.admission().expect("an admission");
        CommitFacts::PublicationAdmitted {
            publication: admission.publication,
            exchange: admission.source.exchange,
        }
    });
    assert!(!owner.will_discovery_owed(), "the exchange is still there");
    let released = applied(&mut owner, packet(2, InboundPacket::Pubrel { packet_id }));
    commit(&mut owner, &released, |recipe| {
        let Recipe::ReleaseInbound(release) = recipe else {
            panic!("not a release: {recipe:?}");
        };
        CommitFacts::InboundReleased {
            exchange: release.exchange,
        }
    });
    admitted_at_once(&mut owner, "an exchange returned its topic");
}

/// A retained Will published clears or replaces a retained value too: one
/// read after a Will refused for the retained inventory publishes another.
#[test]
fn a_published_retained_will_reads_again_a_will_refused_for_the_retained_inventory() {
    let mut owner = world();
    refused_then_published(&mut owner, |other| other.spec.payload = bytes(b""));
    admitted_at_once(&mut owner, "a retained Will cleared its topic");
}

/// A Will that is not retained and has no receiver leaves nothing stored: its
/// own bytes come back.
#[test]
fn a_will_published_to_nobody_reads_again_a_will_refused_for_payload_bytes() {
    let mut owner = world();
    refused_then_published(&mut owner, |other| other.spec.retain = false);
    admitted_at_once(&mut owner, "a Will left the store");
}

/// The store keeps the topic where a replay by pages has come. The last page
/// returns it, and so does the end of the subscription.
#[test]
fn a_replay_that_ends_reads_again_a_will_refused_for_payload_bytes() {
    for unsubscribes in [false, true] {
        let mut owner = world();
        // A page is asked for at an instant.
        let now = MessageTime { logical: 1 };
        applied(&mut owner, Input::MessageClock { now });
        subscribed(&mut owner, true);
        let reason = RejectReason::CapacityExceeded(Resource::PayloadBytes);
        let _ = refused(&mut owner, reason);
        if unsubscribes {
            subscribed(&mut owner, false);
        } else {
            last_page(&mut owner);
        }
        admitted_at_once(&mut owner, "a replay ended");
    }
}

/// `subscriber` takes the subscription `old/#`, whose retained messages come
/// in pages, or leaves it.
fn subscribed(owner: &mut Owner, takes: bool) {
    let packet_id = InboundPacketId::new(3).unwrap();
    let filter = bytes(b"old/#");
    let packet = if takes {
        InboundPacket::Subscribe {
            packet_id,
            filters: FilterList::copy_from(&[SubscriptionFilter {
                filter,
                qos: Qos::AtLeastOnce,
                options: SubscriptionOptions::default(),
                identifier: None,
            }])
            .unwrap(),
            denied: 0,
        }
    } else {
        InboundPacket::Unsubscribe {
            packet_id,
            filters: FilterList::copy_from(&[filter]).unwrap(),
        }
    };
    let effects = applied(
        owner,
        Input::Packet {
            connection: CONN,
            ingress_order: 1,
            packet,
        },
    );
    commit(owner, &effects, |_| CommitFacts::SubscriptionsChanged {
        session: TARGET,
        route_revision: Revision::new(if takes { 2 } else { 3 }),
        replays: takes.then_some(mqttiumd_contract::outcome::OpenedReplays {
            cutoff: Revision::new(5),
            changes: 1,
        }),
    });
}

/// The only page of the replay is asked, and served.
fn last_page(owner: &mut Owner) {
    for _ in 0..4 {
        let effects = applied(owner, Input::WorkAvailable { session: TARGET });
        match effects.first() {
            Some((effect, Effect::LoadWork { .. })) => {
                let nothing = Input::WorkPage {
                    effect: *effect,
                    session: TARGET,
                    items: BoundedVec::from_slice(&[], 0).unwrap(),
                    next: None,
                    left_out: 0,
                    frontier: Some(Revision::new(5)),
                    read_rev: Revision::new(99),
                };
                applied(owner, nothing);
            }
            Some((_, Effect::Persist { .. })) => {
                let served = CommitFacts::ReplayPageServed {
                    session: TARGET,
                    served: 0,
                    replayed: 0,
                    exhausted: true,
                };
                return commit(owner, &effects, |_| served);
            }
            other => assert!(other.is_none(), "{other:?}"),
        }
    }
    panic!("no page of the replay is asked");
}

/// Will 9 is refused, for the references of the messages; the next one, as
/// `change` makes it, is published, and the inventory is read to its end.
fn refused_then_published(owner: &mut Owner, change: impl FnOnce(&mut WillIntent)) {
    let (effect, operation, _) = admission(&read(owner, &[will(9)]));
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                RejectReason::CapacityExceeded(Resource::References),
            )),
        },
    );
    let mut other = will(12);
    other.client_id = bytes(b"another");
    change(&mut other);
    let (effect, operation, facts) = admission(&read(owner, &[other]));
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        },
    );
    // The cursor finds nothing after it.
    assert!(read(owner, &[]).is_empty());
}

#[test]
fn a_receipt_collection_reads_again_a_will_deferred_for_the_receipt_window() {
    let mut owner = world();
    let _ = deferred_for_receipts(&mut owner, usize::MAX);
    collect(&mut owner);
    admitted_at_once(&mut owner, "a collection emptied the receipt window");
}

/// Whether the delivery queued to `subscriber` is claimed, or waits for a
/// receipt.
fn claimed(owner: &mut Owner) -> bool {
    match owner.step(Input::WorkAvailable { session: TARGET }, WHOLE) {
        StepOutcome::NeedCapacity { need, .. } if need.resource == Resource::ReceiptSlots => false,
        StepOutcome::Applied { .. } => taken(owner)
            .iter()
            .any(|(_, effect)| matches!(effect, Effect::Persist { .. })),
        other => panic!("{other:?}"),
    }
}

/// A Will put off for want of a receipt gets the next one: the commands
/// that go on with the work of the other clients take one each and never
/// stop, and leave it that one.
#[test]
fn a_will_put_off_for_a_receipt_gets_the_next_one() {
    let mut owner = world();
    let _ = deferred_for_receipts(&mut owner, 1);
    queued(&mut owner);
    collect(&mut owner);
    assert!(!claimed(&mut owner), "a delivery took the receipt");
    assert!(
        owner.will_read_at_once(),
        "the Will has nothing to wait for"
    );
    admission(&read(&mut owner, &[will(9)]));
}

/// Two Wills find no receipt, and clients go on leaving: the first one takes
/// the receipt that a collection returns, whenever it comes. Neither a newer
/// Will takes it, nor one of a client that connected earlier.
#[test]
fn a_will_put_off_for_a_receipt_goes_before_those_that_follow() {
    for late in [will(12), will(5)] {
        let mut owner = world();
        let _ = deferred_for_receipts(&mut owner, 1);
        let mut pending = alloc::vec![will(9), will(10)];
        // The pass goes on, if it does, before the receipt is back.
        let read_on = asked(&mut owner);
        pending.push(late);
        pending.sort_by_key(|intent| intent.id);
        owner.wills.rescan = true;
        collect(&mut owner);
        let read_on = read_on.or_else(|| asked(&mut owner));
        let (effect, after) = read_on.expect("the Wills are read again");
        let first = pending.iter().find(|intent| Some(intent.id) > after);
        let first = first.expect("a Will after the place read from");
        let page = Input::WillPage {
            effect,
            next: Some(first.id),
            items: BoundedVec::from_slice(core::slice::from_ref(first), 1).expect("one"),
            next_due: None,
        };
        let (.., facts) = admission(&applied(&mut owner, page));
        assert!(
            matches!(facts, CommitFacts::WillPublished { will: gone, .. } if gone == will(9).id),
            "another Will took the receipt: {facts:?}"
        );
    }
}

/// The read of the inventory the owner asks for, if any, and its place.
fn asked(owner: &mut Owner) -> Option<(EffectId, Option<OperationId>)> {
    let effects = applied(owner, Input::DiscoverWills);
    effects.iter().find_map(|(effect, value)| match value {
        Effect::LoadWills { after, .. } => Some((*effect, *after)),
        _ => None,
    })
}

/// While no receipt comes back, the Will that waits is read at its retry
/// deadline only, and put off again.
#[test]
fn a_will_that_waits_for_a_receipt_is_read_at_its_deadline_only() {
    let mut owner = world();
    let token = deferred_for_receipts(&mut owner, 0);
    owner.wills.rescan = true;
    assert!(asked(&mut owner).is_none(), "a read for nothing");
    let deadline = Input::Deadline {
        token,
        now: LogicalTime::new(10_000),
    };
    applied(&mut owner, deadline);
    assert!(armed(&read(&mut owner, &[will(9)])).is_some());
    assert!(asked(&mut owner).is_none(), "a read for nothing");
}

/// Once the inventory no longer holds the Will, that receipt is for all.
#[test]
fn a_receipt_is_kept_for_a_will_that_still_waits_only() {
    let mut owner = world();
    let _ = deferred_for_receipts(&mut owner, 1);
    queued(&mut owner);
    collect(&mut owner);
    assert!(read(&mut owner, &[]).is_empty());
    assert!(claimed(&mut owner), "a receipt is kept for no Will");
}

#[test]
fn a_receipt_collection_reads_again_a_will_refused_for_receipt_slots() {
    let mut owner = world();
    register(&mut owner);
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::ReceiptSlots),
    );
    collect(&mut owner);
    admitted_at_once(&mut owner, "a collection returned receipt slots");
}

/// A Will is refused, then the room it lacks comes back. The two reach the
/// owner by two lanes: the release may come first, while no Will waits for it
/// yet. It is not lost. One seen before the Will went to the store changes
/// nothing.
#[test]
fn a_release_that_comes_before_the_refusal_reads_the_will_again() {
    type Release = fn(&mut Owner);
    for (resource, release) in [
        (Resource::References, deliver as Release),
        (Resource::PayloadBytes, deliver),
        (Resource::ReceiptSlots, collect),
    ] {
        let mut owner = world();
        register(&mut owner);
        let (effect, operation, _) = admission(&read(&mut owner, &[will(9)]));
        release(&mut owner);
        let reason = RejectReason::CapacityExceeded(resource);
        refuse(&mut owner, effect, operation, reason);
        assert!(read(&mut owner, &[]).is_empty(), "the rest of the pass");
        admitted_at_once(&mut owner, "its room came back before the refusal");

        let mut owner = world();
        register(&mut owner);
        release(&mut owner);
        refused(&mut owner, reason);
    }
}

/// The hot path: with no Will deferred, a healthy QoS 1 delivery, a
/// retained clear and a collection of receipts owe no read: an idle or
/// busy owner reads no inventory.
#[test]
fn releases_owe_no_read_without_a_deferred_will() {
    let mut owner = world();
    idle(&mut owner);
    register(&mut owner);
    deliver(&mut owner);
    assert!(
        !owner.will_discovery_owed(),
        "a delivery read the inventory"
    );
    clear_retained(&mut owner, Qos::AtMostOnce, 1);
    clear_retained(&mut owner, Qos::AtLeastOnce, 2);
    assert!(!owner.will_discovery_owed(), "a retained clear read it");
    collect(&mut owner);
    assert!(!owner.will_discovery_owed(), "a collection read it");
}

/// Healthy QoS 1 deliveries one after the other, with no Will deferred:
/// none owes a read. Run alone, the test counts the instructions of a
/// healthy delivery with and without the wake-ups.
#[test]
fn healthy_deliveries_owe_no_read() {
    let mut owner = world();
    idle(&mut owner);
    for _ in 0..256 {
        deliver(&mut owner);
        assert!(!owner.will_discovery_owed());
    }
}

/// A release of another capacity than the one a Will waits for owes no
/// read.
#[test]
fn a_release_of_another_capacity_owes_no_read() {
    let mut owner = world();
    register(&mut owner);
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::References),
    );
    collect(&mut owner);
    assert!(
        !owner.will_discovery_owed(),
        "a collection read a Will waiting for references"
    );
    let mut owner = world();
    register(&mut owner);
    refused(
        &mut owner,
        RejectReason::CapacityExceeded(Resource::ReceiptSlots),
    );
    deliver(&mut owner);
    clear_retained(&mut owner, Qos::AtMostOnce, 1);
    clear_retained(&mut owner, Qos::AtLeastOnce, 2);
    assert!(
        !owner.will_discovery_owed(),
        "a delivery or a retained clear read a Will waiting for receipts"
    );
}

/// A fenced Will keeps its delay: no release makes it owed before its
/// retry deadline, which does.
#[test]
fn a_fenced_will_keeps_its_delay_whatever_is_released() {
    let mut owner = world();
    register(&mut owner);
    let (effect, operation, _) = admission(&read(&mut owner, &[will(9)]));
    applied(
        &mut owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        },
    );
    let (_, deadline) = owner.will_dispatch().expect("undecided");
    let resolve = applied(
        &mut owner,
        Input::Deadline {
            token: deadline,
            now: LogicalTime::new(100),
        },
    )
    .iter()
    .find_map(|(effect, value)| matches!(value, Effect::ResolveAndFence { .. }).then_some(*effect))
    .expect("the undecided Will is resolved");
    let fenced = applied(
        &mut owner,
        Input::StoreResult {
            effect: resolve,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
        },
    );
    let retry = armed(&fenced).expect("the fenced Will has its retry deadline");
    settle(&mut owner);
    deliver(&mut owner);
    clear_retained(&mut owner, Qos::AtMostOnce, 1);
    collect(&mut owner);
    assert!(
        !owner.will_discovery_owed(),
        "a fenced Will was read before its delay"
    );
    applied(
        &mut owner,
        Input::Deadline {
            token: retry,
            now: LogicalTime::new(200),
        },
    );
    admitted_at_once(&mut owner, "its retry deadline passed");
}
