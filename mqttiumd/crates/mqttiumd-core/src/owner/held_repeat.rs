//! Which exchanges a PUBREL is owed to (`Owner::awaits_release`): one that
//! awaits its PUBREL, and one whose PUBREC, sent once, is held again
//! behind the answer of an earlier publication (a held repeat: the client
//! may already hold the first PUBREC). Not one whose first answer is not
//! out yet (its admission unanswered), one already released, nor an
//! unknown identifier. The public phase (`Owner::exchange`) reads a held
//! repeat and a held first answer alike (`AnswerHeld`).

use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, InboundPhase, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::receipts::ReceiptCollectionReply;
use alloc::vec::Vec;

const CONN: u64 = 1;
const SESSION: SessionId = SessionId::new(1);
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

fn id(raw: u16) -> InboundPacketId {
    InboundPacketId::new(raw).expect("non-zero")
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

/// An owner whose session 1 is recovered with two QoS 2 exchanges
/// awaiting their PUBREL (identifiers 1 and 2), connected again on `CONN`
/// with receipt collection on.
fn resumed() -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let epoch = RunEpoch::new(2);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([9; 16]));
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
        max_sessions: bound(4),
        max_routes: bound(4),
        max_exchanges: bound(16),
        max_deliveries: bound(16),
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
    let mut facts = alloc::vec![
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
            session: SESSION,
            client_id: bytes(b"1"),
            revision: Revision::new(1),
            expiry: crate::contract::session::SessionExpiry::Never,
            opened_by: None,
            detached: None,
            owner: None,
        },
    ];
    facts.extend((1..=2).map(|raw| RecoveredFact::InboundExchange {
        exchange: ExchangeId {
            session: SESSION,
            generation: ExchangeGeneration::new(u64::from(raw)),
        },
        packet_id: id(raw),
        publication: PublicationId::new(
            incarnation,
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            PublicationSeq::new(u64::from(raw)),
        ),
        phase: InboundPhase::AwaitPubrel,
        // That of the message of `publish`.
        digest: MessageDigest::new(b"p1/example", b"payload", false, None),
    }));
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
    let effects = applied(&mut owner, Input::MaintainReceipts);
    let (effect, collection) = effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::CollectReceipts { collection } => Some((*effect, *collection)),
            _ => None,
        })
        .expect("the collection");
    applied(
        &mut owner,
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
    owner
}

fn publish(raw: u16, order: u64) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: order,
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"p1/example"),
            qos: Qos::ExactlyOnce,
            retain: false,
            dup: false,
            packet_id: Some(id(raw)),
            payload: bytes(b"payload"),
        },
    }
}

fn phase(owner: &Owner, raw: u16) -> Option<ExchangePhase> {
    owner.exchange(SESSION, id(raw)).map(|(_, phase)| phase)
}

#[test]
fn a_held_repeat_pubrec_awaits_its_release_and_a_first_answer_not_out_does_not() {
    let mut owner = resumed();
    // A new publication, 9: its admission is submitted and not answered.
    applied(&mut owner, publish(9, 1));
    assert_eq!(phase(&owner, 9), Some(ExchangePhase::AdmissionPending));
    // The PUBLISH of 1 again: its PUBREC, sent before, is held behind the
    // answer of 9 (a held repeat).
    applied(&mut owner, publish(1, 2));
    assert_eq!(phase(&owner, 1), Some(ExchangePhase::AnswerHeld));
    assert!(owner.awaits_release(SESSION, id(1)), "a held repeat");
    assert!(owner.awaits_release(SESSION, id(2)), "awaiting its PUBREL");
    assert!(
        !owner.awaits_release(SESSION, id(9)),
        "a first answer not out"
    );
    assert!(!owner.awaits_release(SESSION, id(10)), "no exchange");
    // Released: no PUBREL is owed to it any more.
    applied(
        &mut owner,
        Input::Packet {
            connection: ConnectionGeneration::new(CONN),
            ingress_order: 3,
            packet: InboundPacket::Pubrel { packet_id: id(2) },
        },
    );
    assert!(matches!(
        phase(&owner, 2),
        Some(ExchangePhase::ReleasePending | ExchangePhase::ReleaseRequested)
    ));
    assert!(!owner.awaits_release(SESSION, id(2)), "released");
}
