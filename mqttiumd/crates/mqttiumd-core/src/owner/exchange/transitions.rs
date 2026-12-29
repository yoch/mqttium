//! Each event on an exchange in each state: where it has no meaning, it is a
//! fault and the row stays as it was.

use super::super::lost_bindings::each_state;
use super::*;
use alloc::boxed::Box;
use alloc::vec::Vec;

/// What an event does, by the Packet Identifiers of `each_state`: 1 a release
/// with the store, 2 refused and kept, 3 to make again, 4 requested; 5 awaits
/// its PUBREL, 6 so and its PUBREC waits to leave again; 7 a PUBACK to write,
/// 8 so and in memory; 9 an admission; 10 its PUBREC held, 11 a refusal, 12 a
/// PUBACK, 13 a PUBACK in memory, 14 a PUBREC in memory. And 15 an admission at
/// QoS 1.
struct Expected {
    event: Box<dyn Fn() -> Event>,
    stays: &'static [u16],
    ends: &'static [u16],
}

fn expect(
    event: impl Fn() -> Event + 'static,
    stays: &'static [u16],
    ends: &'static [u16],
) -> Expected {
    Expected {
        event: Box::new(event),
        stays,
        ends,
    }
}

#[test]
fn an_event_changes_only_an_exchange_in_a_state_that_has_it() {
    let owner = each_state(true);
    let mut rows: Vec<Slot> = owner.slots.values().cloned().collect();
    rows.sort_unstable_by_key(|slot| slot.packet_id);
    let mut once = rows[8].clone();
    once.qos = Qos::AtLeastOnce;
    once.packet_id = InboundPacketId::new(15).expect("not zero");
    rows.push(once);

    let command = rows[8].in_flight().expect("an admission").clone();
    let effect = command.answers.persist;
    let result = Finished::new(
        command.operation,
        command.answers.clone(),
        CommandPhase::Consumed,
        None,
    );
    let refusal = Box::new(result.clone());
    let origin = (ConnectionGeneration::new(1_000), 1_000);
    let connection = ConnectionKey {
        session: rows[0].session,
        generation: origin.0,
    };
    let packet_id = rows[0].packet_id;
    let reason = AckReason::Success;
    let frame = OutboundFrame::Pubrec { packet_id, reason };
    let deadline = DeadlineToken::new(1_000);
    let last = result.clone();
    let results = [result.clone(), result.clone(), result];

    let [committed, acked, held] = results;
    let cases = [
        expect(|| Event::Replaced, &[15], &[]),
        expect(
            move || Event::PublishAgain(origin),
            &[5, 6, 9, 10, 11, 12, 13, 14, 15],
            &[],
        ),
        expect(move || Event::RepeatHeld { frame, origin }, &[5], &[]),
        expect(move || Event::Committed(committed.clone()), &[9], &[]),
        expect(
            move || Event::AckReady {
                result: acked.clone(),
                effect,
                connection,
            },
            &[15],
            &[],
        ),
        expect(
            move || Event::AnswerHeld {
                result: held.clone(),
                frame,
            },
            &[9, 15],
            &[],
        ),
        expect(
            move || Event::AnswerLeaves(Next::Ack { effect, connection }),
            &[12, 13],
            &[],
        ),
        expect(|| Event::AnswerLeaves(Next::AwaitPubrel), &[6, 10, 14], &[]),
        expect(|| Event::AnswerLeaves(Next::End), &[], &[11]),
        expect(
            || Event::StillUnknown {
                phase: CommandPhase::Indeterminate,
                resolution: None,
                armed: None,
            },
            &[1, 9, 15],
            &[],
        ),
        expect(
            move || Event::ReleaseRequested {
                pubrel: Some(origin),
            },
            &[5, 6],
            &[],
        ),
        expect(
            move || Event::ReleaseSubmitted {
                in_flight: command.clone(),
                pubrel: None,
            },
            &[2, 3, 4, 5, 6],
            &[],
        ),
        expect(move || Event::PubrelAgain(origin), &[1, 2, 3, 4], &[]),
        expect(move || Event::ReleaseKept(deadline), &[1], &[]),
        expect(move || Event::ReleaseDeferred(refusal.clone()), &[2], &[]),
        expect(|| Event::Ended, &[], &[1, 7, 9, 15]),
        expect(|| Event::EndedInMemory, &[], &[8]),
        expect(|| Event::ConnectionLost, &[6, 10, 14], &[7, 8, 11, 12, 13]),
        expect(
            || Event::SessionEnded,
            &[1, 2, 9, 15],
            &[3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 14],
        ),
    ];
    for Expected { event, stays, ends } in cases {
        for row in &rows {
            let raw = row.packet_id.get();
            let mut slot = row.clone();
            let after = slot.on(event());
            let on = (raw, event());
            match after {
                Ok(After::Ends) => {
                    assert!(ends.contains(&raw), "{on:?}");
                    assert_eq!(slot, *row, "{on:?}: the row as it was");
                }
                Ok(After::Stays | After::Lighter) => assert!(stays.contains(&raw), "{on:?}"),
                Err(fault) => {
                    assert_eq!(fault, CoreFault::StalePlan);
                    assert!(!stays.contains(&raw) && !ends.contains(&raw), "{on:?}");
                    assert_eq!(slot, *row, "{on:?}: nothing is written");
                }
            }
        }
    }
    // Its session has ended: nothing is answered, and only the end of its command
    // ends it. A refused release is owed no more.
    for row in [&rows[1], &rows[8], &rows[14]] {
        let mut retired = row.clone();
        assert_eq!(retired.on(Event::SessionEnded), Ok(After::Stays));
        let events = [
            Event::Committed(last.clone()),
            Event::AckReady {
                result: last.clone(),
                effect,
                connection,
            },
            Event::AnswerHeld {
                result: last.clone(),
                frame,
            },
            Event::ReleaseDeferred(Box::new(last.clone())),
        ];
        for event in events {
            let before = retired.clone();
            assert_eq!(retired.on(event), Err(CoreFault::StalePlan));
            assert_eq!(retired, before, "nothing is written");
        }
        assert_eq!(retired.on(Event::Ended), Ok(After::Ends));
    }
}
