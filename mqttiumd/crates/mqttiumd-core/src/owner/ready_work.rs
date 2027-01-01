//! The held QoS 0 messages a close drops are found
//! at the cost of the closing connection's own: the deliveries held for
//! other connections are not examined. Apart from `tests.rs`, whose text
//! between its tests is bound into the digest of a conformance witness it
//! holds.

use super::close_work::Counts;
use super::deliveries::{Delivery, Phase};
use super::*;
use crate::contract::command::StartupNonce;
use crate::contract::effects::{EffectSink, OwnerAuthority, SubmitResult};
use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
use crate::contract::pubsub::WorkCursor;
use crate::work::Work;
use alloc::vec::Vec;

const EPOCH: u64 = 2;
/// The held deliveries of another connection.
const OTHERS: u32 = 10_000;
/// The connection they are held for, of session 2.
const CROWDED: u64 = 20;
/// The connection of session 3, which holds two.
const OWN: u64 = 30;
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

fn drain(owner: &mut Owner) -> Vec<(EffectId, Effect)> {
    let mut sink = Taking(Vec::new());
    let _ = owner.dispatch(&mut sink);
    sink.0.into_iter().map(OwnedEffect::into_parts).collect()
}

fn applied(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
    let outcome = owner.step_checked(input, WHOLE);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    drain(owner)
}

/// The identity of the `n`-th held delivery: publications in the reverse
/// order of `n`, so that the order of the slab is not the order of the
/// identities.
fn delivery_id(n: u32) -> DeliveryId {
    DeliveryId {
        publication: PublicationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(4),
            PublicationSeq::new(u64::from(u32::MAX - n)),
        ),
        index: 0,
    }
}

fn operation(n: u32) -> OperationId {
    OperationId::new(
        StoreIncarnation::new(1),
        RunEpoch::new(EPOCH),
        LogicalOwnerId::new(4),
        OperationSeq::new(u64::from(n) + 1),
    )
}

/// Holds the `n`-th QoS 0 delivery, consumed, for `generation` of
/// `session`, as a later one waits behind an earlier one still in flight.
fn hold(owner: &mut Owner, n: u32, session: u64, generation: u64) {
    let mut held = Delivery::metadata(
        WorkCursor::unordered(delivery_id(n)),
        SessionId::new(session),
        Revision::new(1),
        Qos::AtMostOnce,
        None,
    );
    let effect = EffectId {
        epoch: RunEpoch::new(EPOCH),
        owner: LogicalOwnerId::new(4),
        sequence: EffectSeq::new(u64::from(n) + 1),
    };
    let finished = Finished::new(
        operation(n),
        Answers::new(effect),
        CommandPhase::Consumed,
        None,
    );
    held.phase = Phase::Qos0Ready(
        alloc::boxed::Box::new(finished),
        ConnectionKey {
            session: SessionId::new(session),
            generation: ConnectionGeneration::new(generation),
        },
    );
    owner.pubsub.deliveries.push(held).expect("room");
}

/// An owner that recovered sessions 1 to 3, with `OTHERS` QoS 0
/// deliveries held for connection `CROWDED` of session 2 and two for
/// connection `OWN` of session 3, interleaved in the slab.
fn crowded() -> Owner {
    let incarnation = StoreIncarnation::new(1);
    let mut opening = EpochOpening::new(incarnation, StartupNonce::new([5; 16]));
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
            NonZeroUsize::new(64).unwrap(),
            bound(8),
        )
        .expect("first box");
    let config = OwnerConfig {
        max_sessions: bound(8),
        max_routes: bound(2),
        max_exchanges: bound(OTHERS + 8),
        max_deliveries: bound(OTHERS + 8),
        session_qos2_exchanges: NonZeroU32::MAX,
        account: AccountId::new(9),
        outgoing_bytes: 1 << 26,
        payload_bytes: PayloadBytes::new(64),
        resolution_delay: LogicalDuration::new(5),
        retained_operations: bound(64),
        remembered_connections: bound(8),
        filter_key: FilterKey::new([7; 16]),
    };
    let mut owner = Owner::new(config, outbox).expect("large enough");
    let session = |id: u64| RecoveredFact::Session {
        session: SessionId::new(id),
        client_id: bytes(&[b'c', b'0' + id as u8]),
        revision: Revision::new(1),
        expiry: crate::contract::session::SessionExpiry::Never,
        opened_by: None,
        detached: None,
        owner: None,
    };
    let facts = alloc::vec![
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
        session(1),
        session(2),
        session(3),
    ];
    let page = Input::Recovery {
        facts: BoundedVec::from_slice(&facts, facts.len()).expect("fits"),
        last: true,
    };
    assert!(applied(&mut owner, page).is_empty());
    for n in 0..OTHERS {
        hold(&mut owner, n, 2, CROWDED);
        if n == OTHERS / 3 || n == 2 * OTHERS / 3 {
            hold(&mut owner, OTHERS + n, 3, OWN);
        }
    }
    owner
}

/// What a close loses, as `Qos0Dropped` tells it: the first delivery, the
/// session that loses them, and how many there are.
type Told = (DeliveryId, Option<SessionId>, u32);

/// The coordinator closes `connection`, and the continuation that this starts
/// tells what is lost: one record at most.
fn told(owner: &mut Owner, connection: u64) -> Option<Told> {
    let connection = ConnectionGeneration::new(connection);
    let closed = applied(owner, Input::ConnectionClosed { connection });
    let continuation = match closed.as_slice() {
        [] => return None,
        [(_, Effect::Continue { continuation })] => *continuation,
        other => panic!("{other:?}"),
    };
    let told = applied(
        owner,
        Input::Continue {
            continuation,
            budget: WorkUnits::new(1 << 16),
        },
    );
    let [(_, dropped)] = told.as_slice() else {
        panic!("{told:?}");
    };
    let Effect::Qos0Dropped {
        origin: crate::contract::pubsub::Qos0Origin::Consumed { delivery, .. },
        target,
        receivers,
        reason: crate::contract::pubsub::Qos0DropReason::ConnectionClosed,
    } = dropped
    else {
        panic!("{dropped:?}");
    };
    Some((*delivery, *target, *receivers))
}

/// How many messages the close of `connection` loses, and the held deliveries
/// it examined.
fn close(owner: &mut Owner, counts: &Counts, connection: u64) -> (u32, usize) {
    let _ = counts.take(Work::ReadyRowExamined);
    let lost = told(owner, connection).map_or(0, |(_, _, count)| count);
    (lost, counts.take(Work::ReadyRowExamined))
}

/// 10 000 QoS 0 deliveries held for another connection are not examined
/// when a connection that holds none closes, nor when one that holds two
/// closes: that close examines its two when it removes them.
#[test]
fn a_close_examines_only_the_held_qos0_deliveries_of_its_connection() {
    let mut owner = crowded();
    let counts = Counts::watch(&mut owner);
    let all = OTHERS as usize + 2;
    assert_eq!(owner.pubsub.deliveries.len(), all);

    let stranger = close(&mut owner, &counts, OWN + 7);
    assert_eq!(owner.pubsub.deliveries.len(), all);
    let own = close(&mut owner, &counts, OWN);
    assert_eq!(owner.pubsub.deliveries.len(), OTHERS as usize);
    assert_eq!(
        (stranger, own),
        ((0, 0), (2, 2)),
        "a close examines the held deliveries of its own connection only"
    );
}

/// However many messages are held for a connection, its close is one step like
/// any other. It loses them all, and one record says so: the oldest of them,
/// and how many.
#[test]
fn a_close_loses_all_the_messages_held_for_its_connection() {
    let mut owner = crowded();
    let first = delivery_id(OTHERS - 1);
    assert_eq!(
        told(&mut owner, CROWDED),
        Some((first, Some(SessionId::new(2)), OTHERS))
    );
    assert_eq!(owner.pubsub.deliveries.len(), 2);
    let first = delivery_id(OTHERS + 2 * OTHERS / 3);
    assert_eq!(
        told(&mut owner, OWN),
        Some((first, Some(SessionId::new(3)), 2))
    );
    assert_eq!(owner.pubsub.deliveries.len(), 0);
    assert_eq!(told(&mut owner, OWN + 1), None);
}

/// On random tables of held and queued deliveries of four sessions over
/// four connections, some held rows released again, those that a close drains
/// are the ones a scan of the whole table finds, in the order of their
/// identities.
#[test]
fn the_held_qos0_deliveries_found_are_those_of_a_whole_scan() {
    let mut seed = 0x9e37_79b9_u32;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed
    };
    let unobserved = crate::work::Unobserved;
    for _ in 0..64 {
        let mut owner = crowded();
        let held: Vec<usize> = owner
            .pubsub
            .deliveries
            .iter()
            .map(|(index, _)| index)
            .collect();
        for index in held {
            owner.pubsub.deliveries.remove(index);
        }
        for n in 0..next() % 48 {
            let session = u64::from(next() % 4 + 1);
            let generation = 40 + u64::from(next() % 4);
            if next() % 4 == 0 {
                let queued = Delivery::metadata(
                    WorkCursor::unordered(delivery_id(n)),
                    SessionId::new(session),
                    Revision::new(1),
                    Qos::AtMostOnce,
                    None,
                );
                owner.pubsub.deliveries.push(queued).expect("room");
            } else {
                hold(&mut owner, n, session, generation);
            }
        }
        let deliveries = &mut owner.pubsub.deliveries;
        // Some held rows go back to the queue, as a released row does.
        let released: Vec<usize> = deliveries
            .iter()
            .filter(|(index, _)| index % 5 == 0)
            .map(|(index, _)| index)
            .collect();
        for index in released {
            deliveries.mutate(index, |d| d.phase = Phase::Queued);
        }
        for generation in [41, 43, 40, 42, 44].map(ConnectionGeneration::new) {
            let mut expected: Vec<(DeliveryId, SessionId)> = deliveries
                .iter()
                .filter(|(_, d)| matches!(d.phase, Phase::Qos0Ready(_, key) if key.generation == generation))
                .map(|(_, d)| (d.id, d.target))
                .collect();
            expected.sort();
            assert_eq!(deliveries.holds_qos0(generation), !expected.is_empty());
            let drained: Vec<(DeliveryId, SessionId)> = deliveries
                .close_generation(generation, &unobserved)
                .into_iter()
                .map(|(delivery, _, target, _)| (delivery, target))
                .collect();
            assert_eq!(drained, expected);
            assert!(!deliveries.holds_qos0(generation));
        }
    }
}
