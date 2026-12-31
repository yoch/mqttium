//! A PUBREL at the seal of its connection, behind a deferred copy of its
//! PUBLISH: whether the copy suppresses it depends on whether the client
//! can have seen a PUBREC of the exchange. A held repeat (its PUBREC sent
//! once, the repetition held behind an earlier unanswered publication)
//! leaves the PUBREL valid: its release commits before the close. A first
//! answer not yet out makes the PUBREL one the client could not send: it
//! is suppressed, and the exchange stays awaiting its PUBREL.
use super::business_room::{Mode, round};
use super::ends_take_their_turn::at_its_limit;
use super::release_close::{detached, inspect, releases_committed, until_gone, with_store};
use super::release_path::at_pubrec;
use super::*;
use mqttiumd_contract::effects::InboundPhase;

/// The core refuses every PUBLISH of 7 or 9 for want of result slots.
fn refuse_the_copies(input: &Input) -> bool {
    matches!(
        input,
        Input::Packet {
            packet: InboundPacket::Publish { packet_id: Some(id), .. },
            ..
        } if matches!(id.get(), 7 | 9)
    )
}

/// Exchange 7 of A is at PUBREC. Every effect is held in the owner's box,
/// and A sends a QoS 1 PUBLISH of 3, whose admission stays unanswered.
/// `repeat`: A sends the PUBLISH of 7 again, whose PUBREC is held behind
/// 3 (a held repeat); the identifier is 7. Otherwise A sends a new QoS 2
/// PUBLISH of 9, whose first PUBREC is not out; the identifier is 9.
/// Then another copy of the PUBLISH of that identifier, which the core
/// refuses (deferred), the PUBREL of it behind it (deferred), and A's
/// transport is lost: at its limit (`EndWait`), the seal discards the copy.
/// Once the box is let go
/// and A's close has detached its session: in the repeat case the release
/// of 7 committed before the detach; otherwise nothing was released and
/// exchange 9 awaits its PUBREL.
fn a_release_behind_a_discarded_copy_at_the_seal(mode: Mode, repeat: bool) {
    with_store(mode, 128, |runtime, directory| {
        let label = format!("{mode:?}, repeat {repeat}");
        let (a, _client, session) =
            at_pubrec(runtime, mode, b"held-repeat", SessionExpiry::After(3600));
        runtime.test_controls.hold_effects = true;
        runtime.packet(a, 0x33, publish_body(3)).unwrap();
        let id = if repeat { 7 } else { 9 };
        runtime.packet(a, 0x34, publish_body(id)).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        let packet_id = InboundPacketId::new(id).unwrap();
        let expected = if repeat {
            mqttiumd_core::owner::ExchangePhase::AnswerHeld
        } else {
            mqttiumd_core::owner::ExchangePhase::AdmissionPending
        };
        assert_eq!(
            runtime
                .owner
                .exchange(session, packet_id)
                .map(|(_, phase)| phase),
            Some(expected),
            "{label}: {}",
            runtime.rest_report()
        );
        runtime.test_controls.force_result_slots = Some(refuse_the_copies);
        runtime.packet(a, 0x3c, publish_body(id)).unwrap();
        runtime.packet(a, 0x62, vec![0, id as u8]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            runtime
                .deferred_inputs
                .iter()
                .filter(|input| input_connection(input) == Some(a))
                .count(),
            2,
            "{label}: the copy and the PUBREL wait; {}",
            runtime.rest_report()
        );
        runtime.close(a, "transport_error").unwrap();
        at_its_limit(runtime, a);
        until_gone(runtime, a, "sealed at its limit");
        runtime.test_controls.hold_effects = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        // The detach goes to the writer's control lane, served first: the
        // admission of 9 may commit after it.
        let settled = |directory: &Path| {
            detached(directory, session)
                && (repeat
                    || inspect(directory)
                        .inbound
                        .contains_key(&(session, packet_id)))
        };
        while !settled(directory) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        let report = runtime.rest_report();
        runtime.test_controls.force_result_slots = None;
        assert!(detached(directory, session), "{label}: no detach; {report}");
        let record = inspect(directory)
            .inbound
            .get(&(session, packet_id))
            .cloned();
        if repeat {
            assert_eq!(
                record, None,
                "{label}: the valid release of the held repeat was suppressed; {report}"
            );
            assert_eq!(releases_committed(directory), 1, "{label}");
        } else {
            assert!(
                record.is_some_and(|record| record.phase == InboundPhase::AwaitPubrel),
                "{label}: exchange 9 does not await its PUBREL; {report}"
            );
            assert_eq!(releases_committed(directory), 0, "{label}");
        }
    });
}

#[test]
fn direct_a_held_repeat_keeps_its_release_at_the_seal() {
    a_release_behind_a_discarded_copy_at_the_seal(Mode::Direct, true);
}

#[test]
fn threaded_a_held_repeat_keeps_its_release_at_the_seal() {
    a_release_behind_a_discarded_copy_at_the_seal(Mode::Threaded, true);
}

#[test]
fn direct_a_first_answer_not_out_suppresses_its_release_at_the_seal() {
    a_release_behind_a_discarded_copy_at_the_seal(Mode::Direct, false);
}

#[test]
fn threaded_a_first_answer_not_out_suppresses_its_release_at_the_seal() {
    a_release_behind_a_discarded_copy_at_the_seal(Mode::Threaded, false);
}
