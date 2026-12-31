//! The answer of a receipt collection, which releases the receipt window,
//! needs no place of the effect box for its disposition: the collector's
//! answer emits nothing, and the effect-slot margin kept for maintenance
//! does not apply to it. It is applied with every slot of the box taken.
//! Apart from `tests.rs`, whose text between its tests is bound into the
//! digest of a conformance witness it holds.

use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use alloc::vec::Vec;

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

/// An owner whose effect box has the fewest slots it may have with receipt
/// maintenance (`MAX_TRANSITION_SLOTS` and the two kept for maintenance),
/// the session lifecycle on, session 1 recovered and connected on `CONN`.
fn small_box() -> Owner {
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
            NonZeroUsize::new(MAX_TRANSITION_SLOTS + 2).unwrap(),
            bound(64),
        )
        .expect("first box");
    let config = OwnerConfig {
        max_sessions: bound(4),
        max_routes: bound(4),
        max_exchanges: bound(8),
        max_deliveries: bound(8),
        session_qos2_exchanges: bound(8),
        account: AccountId::new(1),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(1024 * 1024),
        resolution_delay: LogicalDuration::new(10_000),
        retained_operations: bound(16),
        remembered_connections: bound(8),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    owner.enable_session_lifecycle();
    let facts = alloc::vec![
        RecoveredFact::Epoch { incarnation, epoch },
        RecoveredFact::Limits {
            max_targets_per_admission: routing::DEFAULT_TARGETS as u32,
            max_topic_bytes: 64,
            max_payload_bytes: PayloadBytes::new(32_768),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(1),
        },
        RecoveredFact::Session {
            session: SessionId::new(1),
            client_id: bytes(b"1"),
            revision: Revision::new(1),
            expiry: crate::contract::session::SessionExpiry::Never,
            opened_by: None,
            detached: None,
            owner: None,
        },
    ];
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
            maximum_packet_size: 65_536,
        },
    );
    owner
}

fn pingreq(order: u64) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: order,
        packet: InboundPacket::Pingreq,
    }
}

/// The collection is asked for and dispatched; then the box is filled to
/// its last slot with PINGRESPs nobody takes (the margin set aside, as
/// only the test can). The collector's answer is applied all the same,
/// leaving the box as full as it was, and the collection is complete.
#[test]
fn the_collectors_answer_needs_no_slot_of_the_box() {
    let mut owner = small_box();
    owner.receipts.enabled = true;
    let effects = applied(&mut owner, Input::MaintainReceipts);
    let (effect, collection) = effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::CollectReceipts { collection } => Some((*effect, *collection)),
            _ => None,
        })
        .expect("the collection");
    assert!(owner.outbox().is_empty());
    // With maintenance on, a PINGREQ leaves the margin free.
    let mut order = 0;
    loop {
        order += 1;
        match owner.step_checked(pingreq(order), WHOLE) {
            StepOutcome::Applied { .. } => {}
            StepOutcome::NeedCapacity { need, .. } => {
                assert_eq!(need.resource, Resource::EffectSlots);
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(owner.outbox().free_slots(), 2, "the maintenance margin");
    // The test takes the margin too.
    owner.receipts.enabled = false;
    while owner.outbox().free_slots() > 0 {
        order += 1;
        assert!(matches!(
            owner.step_checked(pingreq(order), WHOLE),
            StepOutcome::Applied { .. }
        ));
    }
    owner.receipts.enabled = true;
    let queued = owner.outbox().len();
    let outcome = owner.step_checked(
        Input::ReceiptsCollected {
            effect,
            collection,
            reply: crate::contract::receipts::ReceiptCollectionReply::Applied {
                closure: collection.closure,
                removed: 0,
                retained: 0,
                more: false,
            },
        },
        WHOLE,
    );
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "the collector's answer with no free slot: {outcome:?}"
    );
    assert!(owner.collection_ready());
    assert_eq!(owner.outbox().len(), queued, "the answer emitted an effect");
    assert_eq!(owner.outbox().free_slots(), 0);
    // Nor do the deliveries that the store removed: whoever gives them keeps
    // none for later.
    let removed = crate::contract::message_expiry::ExpiredDelivery {
        delivery: DeliveryId {
            publication: PublicationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(2),
                LogicalOwnerId::new(0),
                PublicationSeq::new(1),
            ),
            index: 0,
        },
        target: SessionId::new(1),
        payload_len: 0,
        qos: Qos::AtLeastOnce,
    };
    let deliveries = BoundedVec::from_slice(&[removed], 1).unwrap();
    let outcome = owner.step_checked(Input::MessagesExpired { deliveries }, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "the store's removals with no free slot: {outcome:?}"
    );
    assert_eq!(owner.outbox().len(), queued);
}
