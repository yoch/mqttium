//! The work of a connection's close does not grow with the exchanges of
//! other sessions. Apart from `tests.rs`, whose text between its tests is
//! bound into the digest of a conformance witness it holds.

use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, InboundPhase, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::work::{Work, WorkObserver};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

const EPOCH: u64 = 2;
const CONN: u64 = 10;
const OTHERS: u16 = 30_000;
const WHOLE: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(u64::MAX),
};

/// The work an owner reported since it was watched, by kind.
#[derive(Debug, Default)]
pub(super) struct Counts([AtomicUsize; 4]);

impl Counts {
    /// Makes `owner` report its work to the counts it returns.
    pub(super) fn watch(owner: &mut Owner) -> Arc<Self> {
        let counts = Arc::new(Self::default());
        owner.work = alloc::boxed::Box::new(Arc::clone(&counts));
        counts
    }

    const fn at(work: Work) -> usize {
        match work {
            Work::ClosedSlot => 0,
            Work::RouteInspected => 1,
            Work::RouteMoved => 2,
            Work::ReadyRowExamined => 3,
        }
    }

    /// The units of `work` counted since the last call, which starts the
    /// count again.
    pub(super) fn take(&self, work: Work) -> usize {
        self.0[Self::at(work)].swap(0, Ordering::Relaxed)
    }
}

impl WorkObserver for Arc<Counts> {
    fn note(&self, work: Work, amount: usize) {
        self.0[Counts::at(work)].fetch_add(amount, Ordering::Relaxed);
    }
}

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

/// An owner that recovered three sessions and `OTHERS` exchanges of the
/// third, awaiting their PUBREL.
fn crowded() -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([3; 16]));
    let command = opening.submit(RunEpoch::new(EPOCH - 1)).expect("first");
    let reply = OpeningReply {
        command,
        outcome: OpeningOutcome::Committed(EpochOpened {
            incarnation,
            epoch: RunEpoch::new(EPOCH),
        }),
    };
    assert!(opening.observe(reply).is_ok());
    let grant = opening.hand_over().expect("committed");
    let mut authority = OwnerAuthority::from_grant(grant, bound(1)).expect("small");
    let outbox = authority
        .create_outbox(
            LogicalOwnerId::new(4),
            NonZeroUsize::new(8).unwrap(),
            bound(2),
        )
        .expect("first box");
    let config = OwnerConfig {
        max_sessions: bound(3),
        max_routes: bound(2),
        max_exchanges: bound(u32::from(OTHERS) + 4),
        max_deliveries: bound(u32::from(OTHERS) + 4),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(9),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(64),
        resolution_delay: LogicalDuration::new(5),
        retained_operations: bound(4),
        remembered_connections: bound(4),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    let session = |id: u64, client_id: &[u8]| RecoveredFact::Session {
        session: SessionId::new(id),
        client_id: bytes(client_id),
        revision: Revision::new(id + 10),
        expiry: crate::contract::session::SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    };
    let mut facts = alloc::vec![
        RecoveredFact::Epoch {
            incarnation,
            epoch: RunEpoch::new(EPOCH),
        },
        RecoveredFact::Limits {
            max_targets_per_admission: 2,
            max_topic_bytes: 16,
            max_payload_bytes: PayloadBytes::new(8),
        },
        RecoveredFact::RouteTable {
            revision: Revision::new(3),
        },
        session(1, b"producer"),
        session(2, b"b"),
        session(3, b"c"),
    ];
    facts.extend((1..=OTHERS).map(|raw| RecoveredFact::InboundExchange {
        exchange: ExchangeId {
            session: SessionId::new(3),
            generation: ExchangeGeneration::new(u64::from(raw)),
        },
        packet_id: InboundPacketId::new(raw).expect("non-zero"),
        publication: PublicationId::new(
            incarnation,
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            PublicationSeq::new(u64::from(raw)),
        ),
        phase: InboundPhase::AwaitPubrel,
        digest: crate::contract::message_digest::MessageDigest::from_be_bytes([0; 8]),
    }));
    let page = Input::Recovery {
        facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
        last: true,
    };
    assert!(applied(&mut owner, page).is_empty());
    owner.lifecycle_enabled = true;
    owner
}

/// The producer, connected on `CONN`, publishes QoS 1 `raw`, retained; its
/// admission commits and its PUBACK is published, not written.
fn ack_pending(owner: &mut Owner, raw: u16) {
    let publish = Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: u64::from(raw),
        packet: InboundPacket::Publish {
            expiry: None,
            properties: None,
            topic: bytes(b"p1/example"),
            qos: Qos::AtLeastOnce,
            retain: true,
            dup: false,
            packet_id: Some(InboundPacketId::new(raw).expect("non-zero")),
            payload: bytes(b"same"),
        },
    };
    let effects = applied(owner, publish);
    let Some((effect, Effect::Persist { command })) = effects.first() else {
        panic!("a command: {effects:?}")
    };
    let admit = (command.recipe.get().admission()).expect("an admission");
    let committed = Input::StoreResult {
        effect: *effect,
        operation: command.recipe.operation(),
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::PublicationAdmitted {
            publication: admit.publication,
            exchange: admit.source.exchange,
        })),
    };
    let effects = applied(owner, committed);
    assert!(
        matches!(
            effects.as_slice(),
            [(
                _,
                Effect::EmitFrame {
                    frame: OutboundFrame::Puback { .. },
                    ..
                }
            )]
        ),
        "{effects:?}"
    );
}

/// The slots examined by the close of `connection`.
fn close(owner: &mut Owner, counts: &Counts, connection: u64) -> usize {
    let _ = counts.take(Work::ClosedSlot);
    let _ = applied(
        owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(connection),
        },
    );
    counts.take(Work::ClosedSlot)
}

/// 30 000 exchanges of another session, recovered awaiting their PUBREL,
/// are not examined when a connection that never sent CONNECT closes, nor
/// when the producer's connection closes with two PUBACKs pending: that
/// close examines its own two exchanges and ends them.
#[test]
fn closing_a_connection_examines_only_its_own_exchanges() {
    let mut owner = crowded();
    let counts = Counts::watch(&mut owner);
    let connect = Input::Packet {
        connection: ConnectionGeneration::new(CONN),
        ingress_order: 0,
        packet: InboundPacket::ConnectResume {
            client_id: bytes(b"producer"),
        },
    };
    assert!(matches!(
        applied(&mut owner, connect).as_slice(),
        [(
            _,
            Effect::EmitFrame {
                frame: OutboundFrame::Connack { .. },
                ..
            }
        )]
    ));
    ack_pending(&mut owner, 7);
    ack_pending(&mut owner, 8);
    assert_eq!(owner.slots.len(), usize::from(OTHERS) + 2);

    let stranger = close(&mut owner, &counts, CONN + 7);
    assert_eq!(owner.slots.len(), usize::from(OTHERS) + 2);
    let own = close(&mut owner, &counts, CONN);
    assert_eq!(owner.slots.len(), usize::from(OTHERS), "the PUBACKs ended");
    assert_eq!(
        (stranger, own),
        (0, 2),
        "a close examines the exchanges of its own connection only"
    );
}

/// The three PUBACKs that wait to be written on the connection of a session
/// are what the loss of that connection examines and ends, whether it closes
/// or another connection takes the session over. The close of the first one
/// then finds nothing.
#[test]
fn a_close_ends_the_slots_its_connection_closes() {
    let resume = |connection: u64| Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 0,
        packet: InboundPacket::ConnectResume {
            client_id: bytes(b"producer"),
        },
    };
    let pending = || {
        let mut owner = crowded();
        let _ = applied(&mut owner, resume(CONN));
        for raw in [7, 8, 9] {
            ack_pending(&mut owner, raw);
        }
        let on = Some(ConnectionGeneration::new(CONN));
        let ending = |(_, slot): &(usize, &Slot)| slot.closed_by() == on;
        assert_eq!(owner.slots.iter().filter(ending).count(), 3);
        owner
    };

    let mut owner = pending();
    let counts = Counts::watch(&mut owner);
    assert_eq!(close(&mut owner, &counts, CONN), 3);
    assert_eq!(owner.slots.len(), usize::from(OTHERS), "the PUBACKs ended");

    let mut owner = pending();
    let counts = Counts::watch(&mut owner);
    let _ = applied(&mut owner, resume(CONN + 1));
    assert_eq!(
        owner.session_for_connection(ConnectionGeneration::new(CONN + 1)),
        Some(SessionId::new(1)),
        "the newer connection took the session over"
    );
    assert_eq!(counts.take(Work::ClosedSlot), 3);
    assert_eq!(owner.slots.len(), usize::from(OTHERS), "the PUBACKs ended");
    assert_eq!(close(&mut owner, &counts, CONN), 0);
    assert_eq!(close(&mut owner, &counts, CONN + 1), 0);
}

/// Removing a session moves the last row of the table into its place: the
/// session moved keeps its binding, and none of its exchanges is examined.
/// The third session, bound with its 30 000 exchanges awaiting their
/// PUBREL, moves into the place of the first, removed.
#[test]
fn removing_a_session_examines_no_exchange_of_the_session_moved_into_its_place() {
    let mut owner = crowded();
    let reader = ConnectionGeneration::new(CONN + 3);
    let _ = applied(
        &mut owner,
        Input::Packet {
            connection: reader,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"c"),
            },
        },
    );
    assert_eq!(
        owner.session_for_connection(reader),
        Some(SessionId::new(3))
    );
    let counts = Counts::watch(&mut owner);
    let removed = owner.remove_session_at(0).expect("the first session");
    assert_eq!(removed.id, SessionId::new(1));
    assert_eq!(
        counts.take(Work::ClosedSlot),
        0,
        "the exchanges of the session moved were examined"
    );
    assert_eq!(
        owner.session_for_connection(reader),
        Some(SessionId::new(3))
    );
    assert_eq!(owner.session_by_id.get(&SessionId::new(3)), Some(&0));
    assert_eq!(owner.session_by_client.get(&bytes(b"c")), Some(&0));
    assert_eq!(owner.slots.len(), usize::from(OTHERS));
}

/// A connection bound to a session whose exchanges await their PUBREL, with
/// no PUBACK pending, neither binds nor closes by examining them: the third
/// session of `crowded()`, its 30 000 exchanges recovered, is resumed on a
/// connection that then closes. The close ends none of them.
#[test]
fn binding_and_closing_a_session_with_no_puback_pending_examine_none_of_its_exchanges() {
    let mut owner = crowded();
    let counts = Counts::watch(&mut owner);
    let reader = ConnectionGeneration::new(CONN + 3);
    let _ = applied(
        &mut owner,
        Input::Packet {
            connection: reader,
            ingress_order: 0,
            packet: InboundPacket::ConnectResume {
                client_id: bytes(b"c"),
            },
        },
    );
    assert_eq!(
        owner.session_for_connection(reader),
        Some(SessionId::new(3))
    );
    let bind = counts.take(Work::ClosedSlot);
    let closed = close(&mut owner, &counts, CONN + 3);
    assert_eq!(
        owner.slots.len(),
        usize::from(OTHERS),
        "the close ended none"
    );
    assert_eq!(
        (bind, closed),
        (0, 0),
        "slots examined by the bind and the close"
    );
}

/// A session ends with exchanges that wait for their PUBREL, and one whose
/// release has no answer yet: with the last of them, nothing is left of the
/// session.
#[test]
fn a_session_that_ends_with_open_exchanges_leaves_nothing() {
    let mut owner = crowded();
    let connection = ConnectionGeneration::new(CONN + 3);
    let from_client = |ingress_order, packet| Input::Packet {
        connection,
        ingress_order,
        packet,
    };
    let client_id = bytes(b"c");
    let connect = from_client(0, InboundPacket::ConnectResume { client_id });
    let _ = applied(&mut owner, connect);
    let packet_id = InboundPacketId::new(1).expect("non-zero");
    let effects = applied(
        &mut owner,
        from_client(1, InboundPacket::Pubrel { packet_id }),
    );
    let Some((effect, Effect::Persist { command })) = effects.first() else {
        panic!("a command: {effects:?}")
    };
    let Recipe::ReleaseInbound(release) = command.recipe.get() else {
        panic!("a release")
    };
    let session = SessionId::new(3);
    owner.retire_session(session).expect("held");
    assert_eq!(owner.slots.len(), 1, "the release has no answer");
    let committed = Input::StoreResult {
        effect: *effect,
        operation: release.operation,
        reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::InboundReleased {
            exchange: release.exchange,
        })),
    };
    let _ = applied(&mut owner, committed);
    assert!(owner.slots.is_empty());
    assert!(owner.slots_by_session.is_empty(), "its set stays for ever");

    // Without that release they all go with the session.
    let mut owner = crowded();
    owner.retire_session(session).expect("held");
    assert!(owner.slots.is_empty());
    assert!(owner.slots_by_session.is_empty(), "its set stays for ever");
}
