//! What the loss of its connection does to each exchange of a session: an
//! answer that only that connection could get ends there, in the order of the
//! slots, and nothing else moves. Fixtures from `release_requested.rs`.

use super::deliveries::{Delivery, Phase};
use super::release_overtaken::{ended, revoke};
use super::release_requested::{
    CONN, SESSION, WHOLE, applied, bytes, commit, kinds, publish, pubrel, resumed_with,
};
use super::*;
use crate::contract::ids::LogicalTime;
use crate::contract::session::{SessionCancellations, SessionChange, SessionExpiry};
use alloc::vec::Vec;

const NEXT: u64 = CONN + 1;

/// `recovered` exchanges that wait for their PUBREL, on `CONN`.
fn connected(recovered: u16) -> Owner {
    let mut owner = resumed_with(64, recovered);
    owner.enable_session_lifecycle();
    owner
}

/// The state of each exchange, by its Packet Identifier. `in memory` where the
/// store has nothing of it.
fn states(owner: &Owner) -> Vec<(u16, &'static str)> {
    let mut states: Vec<_> = (owner.slots.values())
        .map(|slot| {
            let state = match &slot.state {
                SlotState::AdmissionPending(..) => "admission",
                SlotState::AwaitPubrel if slot.in_memory => "awaits PUBREL, in memory",
                SlotState::AwaitPubrel => "awaits PUBREL",
                SlotState::ReleaseRequested => "requested",
                SlotState::ReleasePending(held) if held.phase == CommandPhase::RejectedCertain => {
                    "fenced"
                }
                SlotState::ReleasePending(_) => "release",
                SlotState::ReleaseRetry(_) => "retry",
                SlotState::AckPending { .. } => "PUBACK",
                SlotState::AnswerHeld { .. } => "held",
            };
            (slot.packet_id.get(), state)
        })
        .collect();
    states.sort_unstable();
    states
}

fn on(connection: u64, mut input: Input) -> Input {
    let Input::Packet { connection: on, .. } = &mut input else {
        panic!("a packet")
    };
    *on = ConnectionGeneration::new(connection);
    input
}

fn connect(connection: u64) -> Input {
    let client_id = bytes(b"1");
    let packet = InboundPacket::ConnectResume { client_id };
    Input::Packet {
        connection: ConnectionGeneration::new(connection),
        ingress_order: 0,
        packet,
    }
}

fn opens(connection: u64) -> Input {
    Input::OpenSession {
        connection: ConnectionGeneration::new(connection),
        client_id: bytes(b"1"),
        clean_start: false,
        expiry: SessionExpiry::Never,
    }
}

fn closed(connection: u64) -> Input {
    Input::ConnectionClosed {
        connection: ConnectionGeneration::new(connection),
    }
}

/// A PUBLISH at QoS 1. Without RETAIN nobody gets it, and the store is told
/// nothing of it.
fn at_least_once(raw: u16, order: u64, retained: bool) -> Input {
    let mut input = publish(raw, order);
    let Input::Packet {
        packet: InboundPacket::Publish { qos, retain, .. },
        ..
    } = &mut input
    else {
        panic!("a PUBLISH")
    };
    (*qos, *retain) = (Qos::AtLeastOnce, retained);
    input
}

type Effects = Vec<(EffectId, Effect)>;

/// The command among `effects`, and what its commit establishes if it admits a
/// message.
fn command(effects: &Effects) -> (EffectId, OperationId, Option<CommitFacts>) {
    let command = effects.iter().find_map(|(effect, asked)| match asked {
        Effect::Persist { command } => Some((*effect, command.recipe.get())),
        _ => None,
    });
    let (effect, recipe) = command.unwrap_or_else(|| panic!("a command: {effects:?}"));
    let facts = recipe
        .admission()
        .map(|admit| CommitFacts::PublicationAdmitted {
            publication: admit.publication,
            exchange: admit.source.exchange,
        });
    (effect, recipe.operation(), facts)
}

/// The store says `outcome` of the command among `effects`.
fn said(owner: &mut Owner, effects: &Effects, outcome: StoreOutcome) -> Effects {
    let (effect, operation, _) = command(effects);
    let reply = StoreReply::Outcome(outcome);
    applied(
        owner,
        Input::StoreResult {
            effect,
            operation,
            reply,
        },
    )
}

/// The store has the message of the command among `effects`.
fn stored(owner: &mut Owner, effects: &Effects) -> Effects {
    let (_, _, facts) = command(effects);
    let facts = facts.expect("an admission");
    said(owner, effects, StoreOutcome::Committed(facts))
}

const FENCED: StoreOutcome = StoreOutcome::RejectedCertain(RejectReason::Fenced);

/// The deadline armed by `effects` passes.
fn passes(owner: &mut Owner, effects: &Effects) -> Effects {
    let token = effects.iter().find_map(|(_, effect)| match effect {
        Effect::ArmDeadline { token, .. } => Some(*token),
        _ => None,
    });
    let input = Input::Deadline {
        token: token.expect("a deadline"),
        now: LogicalTime::new(100),
    };
    applied(owner, input)
}

/// The store refuses the release of `raw`, asked for at `order`, and there is
/// no receipt left to make it again.
fn waits_for_its_retry(owner: &mut Owner, raw: u16, order: u64) {
    use crate::contract::receipts::RECEIPT_WINDOW;
    let release = applied(owner, pubrel(raw, order));
    let kept = said(owner, &release, FENCED);
    owner.receipts.test_fill_window(usize::MAX);
    owner.counters.operation = Some(OperationSeq::new(RECEIPT_WINDOW as u64 + 1));
    assert!(passes(owner, &kept).is_empty());
}

/// The store has collected the oldest receipts.
fn collected(owner: &mut Owner) {
    use crate::contract::receipts::{MAX_COLLECTION_ROWS, RECEIPT_WINDOW, ReceiptCollectionReply};
    let asked = applied(owner, Input::MaintainReceipts);
    let [(effect, Effect::CollectReceipts { collection }), ..] = asked[..] else {
        panic!("a collection: {asked:?}")
    };
    let reply = ReceiptCollectionReply::Applied {
        closure: collection.closure,
        removed: MAX_COLLECTION_ROWS,
        retained: RECEIPT_WINDOW as u64 - u64::from(MAX_COLLECTION_ROWS),
        more: false,
    };
    let _ = applied(
        owner,
        Input::ReceiptsCollected {
            effect,
            collection,
            reply,
        },
    );
}

/// A session with an exchange in each state. With `retry`, no command finds a
/// receipt any more.
pub(super) fn each_state(retry: bool) -> Owner {
    let mut held = connected(6);
    let owner = &mut held;
    owner.session_qos2_exchanges = 16;
    // Two PUBACKs on their way.
    let first = applied(owner, at_least_once(7, 1, true));
    assert_eq!(kinds(&stored(owner, &first)), ["frame"]);
    assert_eq!(
        kinds(&applied(owner, at_least_once(8, 2, false))),
        ["frame"]
    );
    // The answers to those that follow wait for the answer to this one.
    assert_eq!(kinds(&applied(owner, publish(9, 3)))[0], "Persist");
    let accepted = applied(owner, publish(10, 4));
    assert!(stored(owner, &accepted).is_empty());
    let over = applied(owner, publish(11, 5));
    assert!(said(owner, &over, FENCED).is_empty());
    let retained = applied(owner, at_least_once(12, 6, true));
    assert!(stored(owner, &retained).is_empty());
    assert!(applied(owner, at_least_once(13, 7, false)).is_empty());
    owner.sessions.as_mut_slice()[0].in_memory = true;
    assert!(applied(owner, publish(14, 8)).is_empty());
    owner.sessions.as_mut_slice()[0].in_memory = false;
    assert!(applied(owner, publish(6, 9)).is_empty());
    // The releases.
    let _ = applied(owner, pubrel(1, 10));
    let release = applied(owner, pubrel(2, 11));
    let _ = said(owner, &release, FENCED);
    owner.set_reply_room(ReplyRoom { free: 0 });
    assert!(applied(owner, pubrel(4, 12)).is_empty());
    owner.set_reply_room(ReplyRoom::UNBOUNDED);
    if retry {
        waits_for_its_retry(owner, 3, 13);
    }
    assert_eq!(
        states(owner),
        [
            (1, "release"),
            (2, "fenced"),
            (3, if retry { "retry" } else { "awaits PUBREL" }),
            (4, "requested"),
            (5, "awaits PUBREL"),
            (6, "held"),
            (7, "PUBACK"),
            (8, "PUBACK"),
            (9, "admission"),
            (10, "held"),
            (11, "held"),
            (12, "held"),
            (13, "held"),
            (14, "held"),
        ]
    );
    held
}

/// However the session loses its connection, a PUBACK that is not written, or
/// that is held, goes, and so does a refusal that is held; a PUBREC that is
/// held counts as sent. The commands with the store, the releases that are
/// owed and the exchanges that the client owes stay as they were.
#[test]
fn a_lost_connection_ends_its_answers_and_leaves_the_rest() {
    let ways = [
        ("the transport ends", closed(CONN), true),
        ("another connection resumes", connect(NEXT), true),
        ("a protocol error", connect(CONN), true),
        ("an open takes it over", opens(NEXT), false),
    ];
    for (way, input, retry) in ways {
        let mut owner = each_state(retry);
        let _ = applied(&mut owner, input);
        assert_ne!(owner.connection_of(SESSION).map(|on| on.get()), Some(CONN));
        assert_eq!(
            states(&owner),
            [
                (1, "release"),
                (2, "fenced"),
                (3, if retry { "retry" } else { "awaits PUBREL" }),
                (4, "requested"),
                (5, "awaits PUBREL"),
                (6, "awaits PUBREL"),
                (9, "admission"),
                (10, "awaits PUBREL"),
                (14, "awaits PUBREL, in memory"),
            ],
            "{way}"
        );
        assert_eq!(owner.slots.leases.held(), owner.slots.len(), "{way}");
    }
}

/// The exchanges end before the deliveries of the connection, in the order of
/// their slots: of what ended, the latest operations are remembered.
#[test]
fn the_exchanges_of_a_lost_connection_end_before_its_deliveries() {
    let ways = [
        ("closed", closed(CONN)),
        ("resumed", connect(NEXT)),
        ("taken over", opens(NEXT)),
    ];
    for (way, input) in ways {
        let mut owner = connected(1);
        let mut admissions = Vec::new();
        for raw in [7, 8] {
            let asked = applied(&mut owner, at_least_once(raw, u64::from(raw), true));
            let _ = stored(&mut owner, &asked);
            admissions.push(command(&asked).1);
        }
        let consumed = hold_qos0(&mut owner);
        let _ = applied(&mut owner, input);
        let finished: Vec<_> = owner.finished.iter().map(|done| done.operation).collect();
        assert_eq!(
            finished,
            [admissions[0], admissions[1], consumed],
            "{way}: the order of what ended"
        );
    }
}

/// A message at QoS 0 that waits behind another one for the connection `CONN`,
/// its consumption known. Returns that operation.
fn hold_qos0(owner: &mut Owner) -> OperationId {
    let sequence = 1_000;
    let operation = OperationId::new(
        owner.incarnation,
        owner.epoch,
        owner.id,
        OperationSeq::new(sequence),
    );
    let delivery = DeliveryId {
        publication: PublicationId::new(
            owner.incarnation,
            RunEpoch::new(1),
            owner.id,
            PublicationSeq::new(sequence),
        ),
        index: 0,
    };
    let mut held = Delivery::metadata(
        crate::contract::pubsub::WorkCursor::unordered(delivery),
        SESSION,
        Revision::new(1),
        Qos::AtMostOnce,
        None,
    );
    let answers = Answers::new(EffectId {
        epoch: owner.epoch,
        owner: owner.id,
        sequence: EffectSeq::new(sequence),
    });
    let finished = Finished::new(operation, answers, CommandPhase::Consumed, None);
    let to = ConnectionKey {
        session: SESSION,
        generation: ConnectionGeneration::new(CONN),
    };
    held.phase = Phase::Qos0Ready(alloc::boxed::Box::new(finished), to);
    owner.pubsub.deliveries.push(held).expect("room");
    operation
}

/// A session resumed in the store on one connection, while another one was
/// bound to it here and had a PUBACK to write: the session goes to the first,
/// the PUBACK of the second goes with its connection, and the close of either
/// leaves nothing of it.
#[test]
fn a_session_replaced_under_another_connection_keeps_none_of_its_answers() {
    let (opened, bound) = (CONN + 1, CONN + 2);
    let mut owner = connected(0);
    let _ = applied(&mut owner, closed(CONN));
    let asked = applied(&mut owner, opens(opened));
    let _ = applied(&mut owner, connect(bound));
    let answer = applied(&mut owner, on(bound, at_least_once(7, 1, false)));
    assert_eq!(kinds(&answer), ["frame"]);
    assert_eq!(states(&owner), [(7, "PUBACK")]);

    let resumed = CommitFacts::SessionLifecycle(SessionChange::Opened {
        session: SESSION,
        revision: Revision::new(1),
        session_present: true,
        expiry: SessionExpiry::Never,
        retired: None,
        route_revision: Revision::new(1),
        cancelled: SessionCancellations::default(),
    });
    let _ = said(&mut owner, &asked, StoreOutcome::Committed(resumed));
    let current = ConnectionGeneration::new(opened);
    assert_eq!(owner.connection_of(SESSION), Some(current));
    // The next one takes the identifier, and answers for itself.
    let again = applied(&mut owner, on(opened, at_least_once(7, 1, false)));
    assert_eq!(kinds(&again), ["frame"]);

    let _ = applied(&mut owner, closed(bound));
    assert_eq!(owner.connection_of(SESSION), Some(current));
    assert_eq!(states(&owner), [(7, "PUBACK")], "that of the other one");
    let _ = applied(&mut owner, closed(opened));
    assert_eq!(states(&owner), []);
    assert_eq!(owner.slots.leases.held(), 0);
}

/// The connection a session is bound to again, and the move of a session to
/// another row of the table, end nothing: the receipt of the PUBACK does.
#[test]
fn a_binding_that_stays_keeps_its_answers() {
    let mut owner = connected(0);
    let mut first = owner.sessions.as_slice()[0].clone();
    let answer = applied(&mut owner, at_least_once(7, 1, false));
    let before = states(&owner);
    let same = owner.connection_of(SESSION);
    owner.set_session_connection(0, same).expect("held");
    assert_eq!(states(&owner), before);
    owner.assert_exchange_indexes();
    let held = owner.sessions.as_slice()[0].clone();
    owner.replace_session(0, held).expect("held");
    assert_eq!(states(&owner), before);
    owner.assert_exchange_indexes();

    // Another session is first in the table, and leaves it.
    first.id = SessionId::new(2);
    first.client_id = bytes(b"2");
    first.connection = None;
    owner.push_session(first).expect("room");
    owner.sessions.as_mut_slice().swap(0, 1);
    owner.moved_session(0);
    owner.moved_session(1);
    owner.remove_session_at(0).expect("held");
    assert_eq!(states(&owner), before);
    owner.assert_exchange_indexes();

    let [(effect, Effect::EmitFrame { connection, .. })] = answer[..] else {
        panic!("{answer:?}")
    };
    let written = Input::FrameResult {
        effect,
        connection,
        progress: FrameProgress::Written {
            confirmed: 4,
            total: 4,
        },
    };
    let _ = applied(&mut owner, written);
    assert_eq!(states(&owner), []);
}

/// A row that cannot end stops the owner: those behind it are not touched, and
/// the session keeps its connection.
#[test]
fn a_fault_leaves_the_exchanges_not_reached_and_the_binding() {
    for input in [opens(NEXT), connect(NEXT), closed(CONN)] {
        let mut owner = connected(0);
        for raw in [7, 8, 9] {
            let _ = applied(&mut owner, at_least_once(raw, u64::from(raw), false));
        }
        let lease = owner.slots[1].lease;
        assert_eq!(
            owner.slots.leases.release(lease),
            Ok(ReleaseOutcome::Released)
        );
        let outcome = owner.step_checked(input, WHOLE);
        assert_eq!(outcome, StepOutcome::Fatal(CoreFault::StalePlan));
        assert_eq!(states(&owner), [(8, "PUBACK"), (9, "PUBACK")]);
        let bound = Some(ConnectionGeneration::new(CONN));
        assert_eq!(owner.connection_of(SESSION), bound);
        owner.assert_exchange_indexes();
    }
}

/// The store answers once the client is on another connection: no PUBACK is
/// written nor held there, though an earlier message of it has no answer.
#[test]
fn a_late_commit_makes_no_answer_for_the_next_connection() {
    let mut owner = connected(0);
    let first = applied(&mut owner, at_least_once(7, 1, true));
    let second = applied(&mut owner, publish(8, 2));
    let third = applied(&mut owner, publish(9, 3));
    let _ = applied(&mut owner, connect(NEXT));
    let earlier = applied(&mut owner, on(NEXT, publish(10, 1)));
    assert_eq!(kinds(&earlier)[0], "Persist");

    assert!(stored(&mut owner, &first).is_empty());
    assert!(stored(&mut owner, &second).is_empty());
    assert!(said(&mut owner, &third, FENCED).is_empty());
    assert_eq!(states(&owner), [(8, "awaits PUBREL"), (10, "admission")]);
}

/// The PUBREL of a release that waits for its retry comes again on the next
/// connection: nothing leaves, and the PUBCOMP goes there once the release is
/// made again and committed. If it does not come, there is no PUBCOMP.
#[test]
fn a_release_made_again_answers_the_last_connection_that_asked() {
    for asked in [true, false] {
        let mut owner = connected(1);
        waits_for_its_retry(&mut owner, 1, 1);
        let _ = applied(&mut owner, connect(NEXT));
        if asked {
            assert!(applied(&mut owner, on(NEXT, pubrel(1, 1))).is_empty());
        }
        assert_eq!(states(&owner), [(1, "retry")]);

        collected(&mut owner);
        let wake = applied(&mut owner, Input::MaintainReceipts);
        let [(_, Effect::Continue { continuation }), ..] = wake[..] else {
            panic!("a wake: {wake:?}")
        };
        let budget = WorkUnits::new(64);
        let again = applied(
            &mut owner,
            Input::Continue {
                continuation,
                budget,
            },
        );
        assert_eq!(states(&owner), [(1, "release")]);
        let answers: Vec<_> = commit(&mut owner, &again, 1)
            .into_iter()
            .map(|(_, effect)| match effect {
                Effect::EmitFrame {
                    connection,
                    frame: OutboundFrame::Pubcomp { reason, .. },
                    ..
                } => (connection.generation.get(), reason),
                other => panic!("{other:?}"),
            })
            .collect();
        let expected = [(NEXT, AckReason::Success)];
        assert_eq!(answers, expected[..usize::from(asked)]);
        assert_eq!(states(&owner), []);
        assert_eq!(owner.slots.leases.held(), 0);
    }
}

/// The end of its session ends a release that waits for its retry: nothing of
/// it is with the store. A late answer to the refused one is not heard.
#[test]
fn a_release_that_waits_for_its_retry_goes_with_its_session() {
    let mut owner = connected(2);
    waits_for_its_retry(&mut owner, 1, 1);
    let refused = owner.slots.values().find_map(|slot| match &slot.state {
        SlotState::ReleaseRetry(refused) => Some((refused.answers.persist, refused.operation)),
        _ => None,
    });
    let (effect, operation) = refused.expect("a release refused");
    collected(&mut owner);
    let _ = applied(&mut owner, closed(CONN));
    let end = applied(&mut owner, revoke());
    assert_eq!(states(&owner), [(1, "retry"), (2, "awaits PUBREL")]);
    let _ = said(&mut owner, &end, ended());
    assert_eq!(owner.held_session(SESSION), None);
    assert_eq!(states(&owner), []);
    assert_eq!(owner.slots.leases.held(), 0);
    let reply = StoreReply::Outcome(FENCED);
    let late = Input::StoreResult {
        effect,
        operation,
        reply,
    };
    assert!(applied(&mut owner, late).is_empty());
}

/// A client that sends a message again while the answer to it is held, and
/// nothing precedes that answer any more: the copy makes it leave.
#[test]
fn a_copy_of_a_message_whose_answer_was_held_gets_that_answer() {
    for (once, frame) in [(true, "frame"), (false, "PUBREC")] {
        for refused in [false, true] {
            let mut owner = connected(0);
            let message = |raw, order| {
                if once {
                    at_least_once(raw, order, true)
                } else {
                    publish(raw, order)
                }
            };
            let sent = [1, 2, 3].map(|raw| applied(&mut owner, message(raw, u64::from(raw))));
            let last = if refused {
                said(&mut owner, &sent[2], FENCED)
            } else {
                stored(&mut owner, &sent[2])
            };
            assert!(last.is_empty());
            assert!(stored(&mut owner, &sent[1]).is_empty());
            // The first answer, and the second with it. The third waits for the
            // receipt of a frame.
            assert_eq!(kinds(&stored(&mut owner, &sent[0])), [frame, frame]);
            assert_eq!(states(&owner)[2], (3, "held"));
            assert_eq!(kinds(&applied(&mut owner, message(3, 4))), [frame]);
            let left = match (once, refused) {
                (true, _) => Some(&(3, "PUBACK")),
                (false, false) => Some(&(3, "awaits PUBREL")),
                (false, true) => None,
            };
            assert_eq!(states(&owner).get(2), left);
        }
    }
}
