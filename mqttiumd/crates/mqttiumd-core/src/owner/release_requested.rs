//! A PUBREL of a known exchange whose release cannot be submitted for a
//! temporary lack (the room for the answer of its `Persist`, `ReplyRoom`;
//! effect slots; receipts; alone or together) is recorded on its exchange
//! (`SlotState::ReleaseRequested`): nothing is issued for it, the client
//! no longer owes the exchange, and a wake submits the ordinary release
//! once what it lacked is back (rule `inbound_qos2.await_pubrel.pubrel.request`
//! of the transition contract). A refused work grant still hands the PUBREL
//! back, and a PUBREL for an unknown identifier stays an ordinary response,
//! which the box may refuse.
//! Apart from `tests.rs`, whose text between its tests is bound into the
//! digest of a conformance witness it holds.

use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, InboundPhase, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::receipts::{ReceiptCollection, ReceiptCollectionReply};
use alloc::vec::Vec;

pub(super) const CONN: u64 = 1;
pub(super) const SESSION: SessionId = SessionId::new(1);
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

pub(super) fn id(raw: u16) -> InboundPacketId {
    InboundPacketId::new(raw).expect("non-zero")
}

/// Steps `input`, which must be applied, and takes what it emitted.
pub(super) fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    taken(owner)
}

pub(super) fn taken(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

/// An owner whose box has `slots` places, its session 1 recovered with
/// eight QoS 2 exchanges awaiting their PUBREL (identifiers 1 to 8, its
/// bound), and connected again on `CONN`.
pub(super) fn resumed(slots: usize) -> Owner {
    resumed_with(slots, 8)
}

/// `resumed` with `recovered` exchanges awaiting their PUBREL (identifiers
/// 1 to `recovered`).
pub(super) fn resumed_with(slots: usize, recovered: u16) -> Owner {
    let (mut owner, (effect, collection)) = unregistered_with(slots, recovered);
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
    assert!(owner.collection_ready());
    owner
}

/// `resumed`, its first receipt collection asked for and not answered:
/// no receipt can be taken until it is (`ReceiptSlots`). The effect and
/// the collection to answer.
pub(super) fn unregistered(slots: usize) -> (Owner, (EffectId, ReceiptCollection)) {
    unregistered_with(slots, 8)
}

fn unregistered_with(slots: usize, recovered: u16) -> (Owner, (EffectId, ReceiptCollection)) {
    let mut owner = recovered_with(slots, recovered);
    // Receipt collection on, as the product runs it: the first collection
    // registers the empty prefix.
    let effects = applied(&mut owner, Input::MaintainReceipts);
    let pending = effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::CollectReceipts { collection } => Some((*effect, *collection)),
            _ => None,
        })
        .expect("the collection");
    assert!(!owner.collection_ready());
    (owner, pending)
}

/// An owner whose box has `slots` places, its session 1 recovered with
/// `recovered` QoS 2 exchanges awaiting their PUBREL and connected again on
/// `CONN`, receipt collection never asked for (the S0 profile).
pub(super) fn recovered_with(slots: usize, recovered: u16) -> Owner {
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
            NonZeroUsize::new(slots).unwrap(),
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
    facts.extend((1..=recovered).map(|raw| RecoveredFact::InboundExchange {
        exchange: exchange(raw),
        packet_id: id(raw),
        publication: PublicationId::new(
            incarnation,
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            PublicationSeq::new(u64::from(raw)),
        ),
        phase: InboundPhase::AwaitPubrel,
        digest: digest(),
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
    owner
}

pub(super) fn exchange(raw: u16) -> ExchangeId {
    ExchangeId {
        session: SESSION,
        generation: ExchangeGeneration::new(u64::from(raw)),
    }
}

pub(super) fn pubrel(raw: u16, order: u64) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: order,
        packet: InboundPacket::Pubrel { packet_id: id(raw) },
    }
}

pub(super) fn publish(raw: u16, order: u64) -> Input {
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

/// What the message of `publish` says.
pub(super) fn digest() -> MessageDigest {
    MessageDigest::new(b"p1/example", b"payload", false, None)
}

pub(super) fn pingreq(order: u64) -> Input {
    Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: order,
        packet: InboundPacket::Pingreq,
    }
}

pub(super) fn phase(owner: &Owner, raw: u16) -> Option<ExchangePhase> {
    owner.exchange(SESSION, id(raw)).map(|(_, phase)| phase)
}

/// The kinds of what `effects` holds, a frame by its packet.
pub(super) fn kinds(effects: &[(EffectId, Effect)]) -> Vec<&'static str> {
    effects
        .iter()
        .map(|(_, effect)| match effect {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(_) => "ReleaseInbound",
                _ => "Persist",
            },
            Effect::ArmDeadline { .. } => "ArmDeadline",
            Effect::Continue { .. } => "Continue",
            Effect::CloseConnection { .. } => "CloseConnection",
            Effect::EmitFrame { frame, .. } => match frame {
                OutboundFrame::Pubcomp { .. } => "PUBCOMP",
                OutboundFrame::Pubrec { .. } => "PUBREC",
                OutboundFrame::Pingresp => "PINGRESP",
                _ => "frame",
            },
            Effect::CollectReceipts { .. } => "CollectReceipts",
            _ => "other",
        })
        .collect()
}

/// The release a wake submits: `MaintainReceipts` asks for the wake, whose
/// continuation, stepped, submits the release. Its `Persist`.
pub(super) fn wake(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    assert!(owner.release_wake_owed());
    let effects = applied(owner, Input::MaintainReceipts);
    let continuation = effects
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        })
        .expect("a wake");
    assert!(!owner.release_wake_owed(), "one wake is outstanding");
    applied(
        owner,
        Input::Continue {
            continuation,
            budget: WorkUnits::new(64),
        },
    )
}

/// Commits the release among `effects`, the `Persist` of `raw`'s exchange.
pub(super) fn commit(
    owner: &mut Owner,
    effects: &[(EffectId, Effect)],
    raw: u16,
) -> Vec<(EffectId, Effect)> {
    let (effect, operation) = effects
        .iter()
        .find_map(|(effect, taken)| match taken {
            Effect::Persist { command } => match command.recipe.get() {
                Recipe::ReleaseInbound(release) if release.packet_id == id(raw) => {
                    Some((*effect, release.operation))
                }
                _ => None,
            },
            _ => None,
        })
        .expect("the release's Persist");
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::InboundReleased {
                exchange: exchange(raw),
            })),
        },
    )
}

/// With no room for the answer of its `Persist`, a PUBREL records its
/// request on its exchange and issues nothing: no operation, no receipt,
/// no effect, no PUBCOMP. A repeated PUBREL is absorbed. Once the room is
/// back, one wake submits the ordinary release, and the PUBCOMP follows
/// its commit only.
#[test]
fn a_pubrel_without_room_is_recorded_and_submitted_by_a_wake() {
    let mut owner = resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    let operations = owner.counters.operation;
    let effects = owner.counters.effect;
    let receipts = owner.receipt_status();
    assert!(applied(&mut owner, pubrel(3, 1)).is_empty());
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleaseRequested));
    assert_eq!(owner.counters.operation, operations, "no operation issued");
    assert_eq!(owner.counters.effect, effects, "no effect issued");
    assert_eq!(owner.receipt_status(), receipts, "no receipt charged");
    assert_eq!(owner.releases_requested(), 1);
    assert!(owner.releases_unresolved(SESSION));
    assert!(owner.requested_releases_consistent());
    // Repeated: absorbed, one request.
    assert!(applied(&mut owner, pubrel(3, 2)).is_empty());
    assert_eq!(owner.releases_requested(), 1);
    // A wake while the room is still missing: its continuation is handed
    // back, the request kept, and no second wake is asked for.
    let asked = applied(&mut owner, Input::MaintainReceipts);
    let continuation = asked
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        })
        .expect("a wake");
    let resumed_wake = Input::Continue {
        continuation,
        budget: WorkUnits::new(64),
    };
    let refused = owner.step_checked(resumed_wake, WHOLE);
    let StepOutcome::NeedCapacity { need, .. } = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(need.resource, Resource::ResultSlots);
    assert!(!owner.release_wake_owed(), "the wake waits for its room");
    let mut draft = owner.new_draft();
    assert!(
        owner.plan_release_wake(&mut draft).unwrap().is_none(),
        "a second wake"
    );
    owner.return_scratch_effects(draft.effects);
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleaseRequested));
    // The room is back: the wake, stepped again, submits the release.
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    let submitted = applied(
        &mut owner,
        Input::Continue {
            continuation,
            budget: WorkUnits::new(64),
        },
    );
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleasePending));
    assert_eq!(owner.releases_requested(), 0);
    assert!(!owner.release_wake_owed());
    assert!(owner.releases_unresolved(SESSION));
    // A PUBREL repeated meanwhile is absorbed: no second release.
    assert!(applied(&mut owner, pubrel(3, 3)).is_empty());
    assert_eq!(kinds(&commit(&mut owner, &submitted, 3)), ["PUBCOMP"]);
    assert_eq!(phase(&owner, 3), None);
    assert!(!owner.releases_unresolved(SESSION));
}

/// Short of effect slots, a PUBREL of a known exchange is recorded as it is
/// without room for its answer (`inbound_qos2.await_pubrel.pubrel.request`),
/// whether or not its release also lacks that room: nothing is emitted. A
/// PUBREL for an unknown identifier is an ordinary response: handed back,
/// never recorded, nine times over. Once the box is emptied the unknown ones
/// are answered with Packet Identifier not found, and a wake submits the
/// known one.
#[test]
fn a_pubrel_short_of_effect_slots_is_recorded_and_an_unknown_one_waits() {
    for room in [ReplyRoom::UNBOUNDED, ReplyRoom { free: 0 }] {
        let mut owner = resumed(MAX_TRANSITION_SLOTS + 2);
        // Fill the box with PINGRESPs nobody takes.
        let mut order = 0;
        loop {
            order += 1;
            match owner.step_checked(pingreq(order), WHOLE) {
                StepOutcome::Applied { .. } => {}
                StepOutcome::NeedCapacity { .. } => break,
                other => panic!("{other:?}"),
            }
        }
        let queued = owner.outbox().len();
        owner.set_reply_room(room);
        let outcome = owner.step_checked(pubrel(5, order + 1), WHOLE);
        assert!(
            matches!(outcome, StepOutcome::Applied { .. }),
            "{room:?}: {outcome:?}"
        );
        assert_eq!(owner.outbox().len(), queued, "{room:?}: nothing emitted");
        assert_eq!(phase(&owner, 5), Some(ExchangePhase::ReleaseRequested));
        for raw in 20..29 {
            let outcome = owner.step_checked(pubrel(raw, order + 2), WHOLE);
            assert!(
                matches!(outcome, StepOutcome::NeedCapacity { .. }),
                "{raw}: {outcome:?}"
            );
            assert_eq!(owner.exchange(SESSION, id(raw)), None, "{raw}");
        }
        assert_eq!(owner.releases_requested(), 1, "no slot for an unknown one");
        assert!(owner.requested_releases_consistent());
        let pingresps = taken(&mut owner);
        assert!(kinds(&pingresps).iter().all(|kind| *kind == "PINGRESP"));
        for raw in 20..29 {
            let answered = applied(&mut owner, pubrel(raw, order + 3));
            assert!(
                matches!(
                    answered.as_slice(),
                    [(
                        _,
                        Effect::EmitFrame {
                            frame: OutboundFrame::Pubcomp {
                                reason: AckReason::PacketIdentifierNotFound,
                                ..
                            },
                            ..
                        }
                    )]
                ),
                "{raw}: {answered:?}"
            );
        }
        owner.set_reply_room(ReplyRoom::UNBOUNDED);
        let submitted = wake(&mut owner);
        assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
        assert_eq!(kinds(&commit(&mut owner, &submitted, 5)), ["PUBCOMP"]);
        assert_eq!(owner.releases_requested(), 0);
    }
}

/// Record 0061: at its bound of exchanges, a session whose exchanges all
/// await their PUBREL has its connection closed by a new publication; one
/// whose PUBREL was recorded is no longer owed by the client: the
/// publication waits for the release instead, and is admitted once the
/// release committed. A PUBLISH of the recorded identifier is the protocol
/// error it is while the release is pending.
#[test]
fn a_recorded_release_is_not_owed_by_the_client() {
    let mut owner = resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel(8, 1)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    let waiting = owner.step_checked(publish(9, 2), WHOLE);
    let StepOutcome::NeedCapacity { need, .. } = waiting else {
        panic!("the publication was not refused for its slot: {waiting:?}");
    };
    assert_eq!(need.resource, Resource::ExchangeSlots);
    let submitted = wake(&mut owner);
    assert_eq!(kinds(&commit(&mut owner, &submitted, 8)), ["PUBCOMP"]);
    assert_eq!(
        kinds(&applied(&mut owner, publish(9, 2))),
        ["Persist", "ArmDeadline"]
    );

    let mut owner = resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(&mut owner, pubrel(8, 1)).is_empty());
    assert_eq!(
        kinds(&applied(&mut owner, publish(8, 2))),
        ["CloseConnection"]
    );
}

/// Several recorded releases are submitted one per wake, in turn from the
/// last one served: each is served within one round, whatever its slot.
#[test]
fn recorded_releases_are_served_in_turn() {
    let mut owner = resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    for (order, raw) in [6, 2, 4].into_iter().enumerate() {
        assert!(applied(&mut owner, pubrel(raw, order as u64)).is_empty());
    }
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    let mut served = Vec::new();
    while owner.releases_requested() > 0 {
        let submitted = wake(&mut owner);
        let raw = submitted
            .iter()
            .find_map(|(_, effect)| match effect {
                Effect::Persist { command } => match command.recipe.get() {
                    Recipe::ReleaseInbound(release) => Some(release.packet_id.get()),
                    _ => None,
                },
                _ => None,
            })
            .expect("a release");
        served.push(raw);
        // Another PUBREL recorded meanwhile takes its turn after those
        // further on.
        if raw == 2 {
            owner.set_reply_room(ReplyRoom { free: 0 });
            assert!(applied(&mut owner, pubrel(1, 9)).is_empty());
            owner.set_reply_room(ReplyRoom::UNBOUNDED);
        }
    }
    assert_eq!(served.len(), 4);
    let first = served[0];
    assert!([1, 2, 4, 6].contains(&first));
    let mut sorted = served.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, [1, 2, 4, 6], "each served once: {served:?}");
    // Served from the cursor on: never twice before the others.
    assert_eq!(
        served[..3].iter().filter(|raw| **raw == 1).count(),
        0,
        "{served:?}"
    );
    assert!(owner.requested_releases_consistent());
}

// The rule `inbound_qos2.await_pubrel.pubrel.request`, case by case. The
// release of the fixture publishes two effects (its `Persist` and its
// deadline) and, receipts kept, its step leaves two places of the box free
// besides: it needs four.

/// What the release of the fixture needs free in the box.
const RELEASE_NEEDS: usize = 4;

/// Holds all but `free` places of the box, as effects an adapter has not
/// taken would: the reservation to give back.
pub(super) fn squeeze(
    owner: &mut Owner,
    free: usize,
) -> crate::contract::effects::EffectReservation {
    let hold = NonZeroUsize::new(owner.outbox.free_slots() - free).expect("room to hold");
    let key = owner.outbox.reserve(hold).expect("free");
    assert_eq!(owner.outbox.free_slots(), free);
    key
}

/// The step of `input`, a PUBREL of `raw`'s exchange, records its release
/// and nothing else can be observed: no operation, effect, deadline or
/// continuation drawn, no receipt charged, nothing put in the box or taken
/// from it.
pub(super) fn recorded(owner: &mut Owner, input: Input, raw: u16) {
    let counters = owner.counters;
    let receipts = owner.receipt_status();
    let queued = owner.outbox().len();
    let free = owner.outbox().free_slots();
    let outcome = owner.step_checked(input, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    assert_eq!(phase(owner, raw), Some(ExchangePhase::ReleaseRequested));
    assert_eq!(owner.counters, counters, "no identity drawn");
    assert_eq!(owner.receipt_status(), receipts, "no receipt charged");
    assert_eq!(owner.outbox().len(), queued, "nothing emitted");
    assert_eq!(owner.outbox().free_slots(), free, "nothing reserved");
    assert!(owner.release_wake_owed());
    assert!(owner.requested_releases_consistent());
}

/// The wake submits the recorded release of `raw` once, by the ordinary
/// path, and its commit alone answers PUBCOMP.
pub(super) fn submitted_once(owner: &mut Owner, raw: u16) {
    let submitted = wake(owner);
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(phase(owner, raw), Some(ExchangePhase::ReleasePending));
    assert_eq!(owner.releases_requested(), 0);
    assert!(!owner.release_wake_owed());
    assert_eq!(kinds(&commit(owner, &submitted, raw)), ["PUBCOMP"]);
    assert_eq!(phase(owner, raw), None);
    assert!(!owner.releases_unresolved(SESSION));
}

/// Effect slots alone: one short of what the release needs, and every
/// smaller count down to none. With exactly enough, the release is
/// submitted in the same step.
#[test]
fn rule_pubrel_request_effect_slots_short() {
    for free in 0..RELEASE_NEEDS {
        let mut owner = resumed(64);
        let key = squeeze(&mut owner, free);
        recorded(&mut owner, pubrel(3, 1), 3);
        assert_eq!(owner.outbox.release(key), Ok(64 - free));
        submitted_once(&mut owner, 3);
    }
    let mut owner = resumed(64);
    let key = squeeze(&mut owner, RELEASE_NEEDS);
    let effects = applied(&mut owner, pubrel(3, 1));
    assert_eq!(kinds(&effects), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleasePending));
    assert_eq!(owner.outbox.release(key), Ok(64 - RELEASE_NEEDS));
}

/// The room for the answer of its `Persist` alone.
#[test]
fn rule_pubrel_request_reply_room_short() {
    let mut owner = resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    recorded(&mut owner, pubrel(3, 1), 3);
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    submitted_once(&mut owner, 3);
}

/// Receipts alone: none can be taken until the first collection is
/// answered. A wake before that hands its continuation back, the request
/// kept; after it, the same continuation submits the release.
#[test]
fn rule_pubrel_request_receipts_short() {
    let (mut owner, (effect, collection)) = unregistered(64);
    recorded(&mut owner, pubrel(3, 1), 3);
    let asked = applied(&mut owner, Input::MaintainReceipts);
    let continuation = asked
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        })
        .expect("a wake");
    let refused = owner.step_checked(
        Input::Continue {
            continuation,
            budget: WorkUnits::new(64),
        },
        WHOLE,
    );
    let StepOutcome::NeedCapacity { need, .. } = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(need.resource, Resource::ReceiptSlots);
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleaseRequested));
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
    let submitted = applied(
        &mut owner,
        Input::Continue {
            continuation,
            budget: WorkUnits::new(64),
        },
    );
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(kinds(&commit(&mut owner, &submitted, 3)), ["PUBCOMP"]);
}

/// Several lacks together: reply room and effect slots; receipts and effect
/// slots; all three.
#[test]
fn rule_pubrel_request_several_short() {
    let mut owner = resumed(64);
    owner.set_reply_room(ReplyRoom { free: 0 });
    let key = squeeze(&mut owner, 1);
    recorded(&mut owner, pubrel(3, 1), 3);
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    assert_eq!(owner.outbox.release(key), Ok(63));
    submitted_once(&mut owner, 3);

    for room in [ReplyRoom::UNBOUNDED, ReplyRoom { free: 0 }] {
        let (mut owner, (effect, collection)) = unregistered(64);
        owner.set_reply_room(room);
        let key = squeeze(&mut owner, 1);
        recorded(&mut owner, pubrel(3, 1), 3);
        owner.set_reply_room(ReplyRoom::UNBOUNDED);
        assert_eq!(owner.outbox.release(key), Ok(63));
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
        submitted_once(&mut owner, 3);
    }
}

/// A repeated PUBREL adds nothing, whether what the release lacked is
/// still missing or back: only the wake submits it, once.
#[test]
fn rule_pubrel_request_repeated() {
    let mut owner = resumed(64);
    let key = squeeze(&mut owner, 1);
    recorded(&mut owner, pubrel(3, 1), 3);
    recorded(&mut owner, pubrel(3, 2), 3);
    assert_eq!(owner.outbox.release(key), Ok(63));
    recorded(&mut owner, pubrel(3, 3), 3);
    assert_eq!(owner.releases_requested(), 1);
    submitted_once(&mut owner, 3);
}

/// A refused work grant hands the PUBREL back whole, before anything is
/// planned: the exchange still awaits it.
#[test]
fn rule_pubrel_request_not_for_a_refused_work_grant() {
    let mut owner = resumed(64);
    let key = squeeze(&mut owner, 1);
    let counters = owner.counters;
    let outcome = owner.step_checked(
        pubrel(3, 1),
        TurnGrant {
            work_limit: WorkUnits::ZERO,
        },
    );
    let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(need.resource, Resource::Work);
    assert_eq!(input, pubrel(3, 1));
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::AwaitPubrel));
    assert_eq!(owner.counters, counters);
    assert_eq!(owner.releases_requested(), 0);
    assert_eq!(owner.outbox.release(key), Ok(63));
}

/// Wake to submission: the submission of the recorded release is an
/// ordinary command submission (`command.prepared.submit.defer`). A wake
/// that still finds the box short is handed back with nothing emitted, the
/// request kept; once the slots are back, the same wake submits the release.
#[test]
fn rule_pubrel_request_wake_waits_then_submits() {
    let mut owner = resumed(64);
    let key = squeeze(&mut owner, 1);
    recorded(&mut owner, pubrel(3, 1), 3);
    let asked = applied(&mut owner, Input::MaintainReceipts);
    let continuation = asked
        .iter()
        .find_map(|(_, effect)| match effect {
            Effect::Continue { continuation } => Some(*continuation),
            _ => None,
        })
        .expect("a wake");
    let counters = owner.counters;
    let wake = || Input::Continue {
        continuation,
        budget: WorkUnits::new(64),
    };
    let refused = owner.step_checked(wake(), WHOLE);
    let StepOutcome::NeedCapacity { need, .. } = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(need.resource, Resource::EffectSlots);
    assert_eq!(owner.counters, counters, "nothing drawn");
    assert_eq!(phase(&owner, 3), Some(ExchangePhase::ReleaseRequested));
    assert!(!owner.release_wake_owed(), "the wake outstanding is kept");
    assert_eq!(owner.outbox.release(key), Ok(63));
    let submitted = applied(&mut owner, wake());
    assert_eq!(kinds(&submitted), ["ReleaseInbound", "ArmDeadline"]);
    assert_eq!(kinds(&commit(&mut owner, &submitted, 3)), ["PUBCOMP"]);
}
