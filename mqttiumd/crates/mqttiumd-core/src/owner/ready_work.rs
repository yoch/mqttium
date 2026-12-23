//! The held QoS 0 messages a close or a shard transition drops are found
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

/// The `Qos0Dropped` effects of `effects`: the delivery and target.
fn drops(effects: &[(EffectId, Effect)]) -> Vec<(DeliveryId, Option<SessionId>)> {
    effects
        .iter()
        .filter_map(|(_, effect)| match effect {
            Effect::Qos0Dropped {
                origin: crate::contract::pubsub::Qos0Origin::Consumed { delivery, .. },
                target,
                reason: crate::contract::pubsub::Qos0DropReason::ConnectionClosed,
                ..
            } => Some((*delivery, *target)),
            _ => None,
        })
        .collect()
}

/// What the coordinator's close of `connection` dropped, and the held
/// deliveries it examined.
fn close(owner: &mut Owner, counts: &Counts, connection: u64) -> (usize, usize) {
    let _ = counts.take(Work::ReadyRowExamined);
    let effects = applied(
        owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(connection),
        },
    );
    (drops(&effects).len(), counts.take(Work::ReadyRowExamined))
}

/// 10 000 QoS 0 deliveries held for another connection are not examined
/// when a connection that holds none closes, nor when one that holds two
/// closes: that close examines its two when it plans their drops and
/// again when it removes them, and drops them in the order of their
/// identities.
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
        ((0, 0), (2, 4)),
        "a close examines the held deliveries of its own connection only"
    );
}

/// The drops of a close come in the order of the identities of the held
/// deliveries, whatever their order in the slab.
#[test]
fn a_close_drops_its_held_qos0_deliveries_in_the_order_of_their_identities() {
    let mut owner = crowded();
    let effects = applied(
        &mut owner,
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(OWN),
        },
    );
    let target = Some(SessionId::new(3));
    assert_eq!(
        drops(&effects),
        alloc::vec![
            (delivery_id(OTHERS + 2 * OTHERS / 3), target),
            (delivery_id(OTHERS + OTHERS / 3), target),
        ]
    );
}

/// A shard detach, attach or retire that ends no held QoS 0 delivery
/// examines none of the 10 000 held for another connection: neither when
/// it checks the room for their drops nor when it ends its connection.
#[test]
fn a_shard_transition_examines_only_the_held_qos0_deliveries_it_ends() {
    let mut owner = crowded();
    let counts = Counts::watch(&mut owner);
    let session = SessionId::new(5);
    owner
        .shard_attach_session(
            session,
            crate::owner::Reader::anonymous(b"reader"),
            Revision::new(1),
            ConnectionGeneration::new(50),
            8,
            65536,
        )
        .expect("attached");
    let attach = counts.take(Work::ReadyRowExamined);
    owner
        .shard_attach_session(
            session,
            crate::owner::Reader::anonymous(b"reader"),
            Revision::new(1),
            ConnectionGeneration::new(51),
            8,
            65536,
        )
        .expect("moved");
    let reattach = counts.take(Work::ReadyRowExamined);
    owner
        .shard_detach_session(session, ConnectionGeneration::new(51))
        .expect("detached");
    let detach = counts.take(Work::ReadyRowExamined);
    owner
        .shard_attach_session(
            session,
            crate::owner::Reader::anonymous(b"reader"),
            Revision::new(2),
            ConnectionGeneration::new(52),
            8,
            65536,
        )
        .expect("replaced");
    let replace = counts.take(Work::ReadyRowExamined);
    owner.shard_retire_session(session).expect("retired");
    let retire = counts.take(Work::ReadyRowExamined);
    assert_eq!(owner.pubsub.deliveries.len(), OTHERS as usize + 2);
    assert!(drops(&drain(&mut owner)).is_empty());
    assert_eq!(
        [attach, reattach, detach, replace, retire],
        [0; 5],
        "attach, reattach, detach, replace, retire"
    );
}

/// A shard detach of the connection that holds two drops them, in the
/// order of their identities, and examines them once to count the room
/// and once to end them.
#[test]
fn a_shard_detach_drops_the_held_qos0_deliveries_of_its_connection() {
    let mut owner = crowded();
    let counts = Counts::watch(&mut owner);
    let session = SessionId::new(3);
    owner
        .shard_detach_session(session, ConnectionGeneration::new(OWN))
        .expect("detached");
    let examined = counts.take(Work::ReadyRowExamined);
    let target = Some(session);
    assert_eq!(
        drops(&drain(&mut owner)),
        alloc::vec![
            (delivery_id(OTHERS + 2 * OTHERS / 3), target),
            (delivery_id(OTHERS + OTHERS / 3), target),
        ]
    );
    assert_eq!(owner.pubsub.deliveries.len(), OTHERS as usize);
    assert_eq!(examined, 4, "two to count the room, two to end them");
}

/// On random tables of held and queued deliveries of four sessions over
/// four connections, some held rows released again, the drops a shard
/// transition counts and the deliveries a close drains are those a scan
/// of the whole table finds, in the order of their identities.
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
        let held_for = |deliveries: &super::deliveries::Deliveries,
                        session: Option<SessionId>,
                        generation: Option<ConnectionGeneration>| {
            let mut found: Vec<(DeliveryId, SessionId)> = deliveries
                .iter()
                .map(|(_, d)| d)
                .filter_map(|d| match &d.phase {
                    Phase::Qos0Ready(_, key)
                        if session == Some(d.target) || generation == Some(key.generation) =>
                    {
                        Some((d.id, d.target))
                    }
                    _ => None,
                })
                .collect();
            found.sort();
            found
        };
        for _ in 0..4 {
            let session = Some(SessionId::new(u64::from(next() % 5 + 1)));
            let generation = Some(ConnectionGeneration::new(40 + u64::from(next() % 5)));
            for (session, generation) in [
                (session, generation),
                (session, None),
                (None, generation),
                (None, None),
            ] {
                assert_eq!(
                    deliveries.qos0_ready_drops(session, generation, &unobserved),
                    held_for(deliveries, session, generation).len()
                );
            }
        }
        for generation in [41, 43, 40, 42, 44].map(ConnectionGeneration::new) {
            let expected = held_for(deliveries, None, Some(generation));
            let planned: Vec<(DeliveryId, SessionId)> = deliveries
                .qos0_ready_for_generation(generation, &unobserved)
                .map(|(delivery, target, _)| (delivery, target))
                .collect();
            let drained: Vec<(DeliveryId, SessionId)> = deliveries
                .close_generation(generation, &unobserved)
                .into_iter()
                .map(|(delivery, target, _)| (delivery, target))
                .collect();
            assert_eq!(planned, expected);
            assert_eq!(drained, expected);
        }
        assert!(!deliveries.has_qos0_ready());
    }
}
