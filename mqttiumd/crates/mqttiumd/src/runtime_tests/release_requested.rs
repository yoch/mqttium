//! A PUBREL the owner has applied is recorded on its exchange, whatever
//! room its release finds: nothing the runtime holds stands for it. These
//! cases are the orderings the runtime's own holding of a PUBREL got wrong:
//! a publication judged against a release the client already sent, the
//! order of a PUBREL and a PUBLISH of one identifier, the bound of the
//! PUBRELs that answer no exchange, a takeover's barrier sent, consumed or
//! timed before the incumbent's release is resolved.
use super::business_room::{Mode, round, with_exchanges};
use super::release_path::{
    at_pubrec, has, hold_the_last_reply_place, release_the_room,
    release_the_room_holding_the_release, serve_frames,
};
use super::*;

/// No reply room is left to business answers: the last place is held.
fn no_reply_room(runtime: &mut Runtime<'_>, mode: Mode) {
    runtime.set_in_flight_limit(WRITER_INPUTS - 1);
    assert_eq!(
        runtime.reply_room(),
        0,
        "{mode:?}: {}",
        runtime.rest_report()
    );
}

fn closed(frames: &[(u8, Vec<u8>)]) -> bool {
    frames.iter().any(|(kind, _)| *kind == 0xe0)
}

/// Major (resumed session): a session resumes with as many exchanges at
/// PUBREC as it may have. Its PUBREL finds no room for its answer, then a
/// fresh QoS 2 PUBLISH arrives on the new connection. The client supplied
/// the release: the publication must wait for it, not close the
/// connection for want of a PUBREL. Returning only the room completes the
/// release and admits the publication. Both writers.
fn a_recorded_release_is_not_awaited_from_a_resumed_client(mode: Mode) {
    with_exchanges(mode, 128, |runtime| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (first, mut first_client) =
            super::settled_wait::connected(runtime, b"window-held", SessionExpiry::Never);
        for id in 1..=LAST {
            runtime.packet(first, 0x34, publish_body(id)).unwrap();
        }
        let frames = serve_frames(
            runtime,
            &mut [&mut first_client],
            Duration::from_secs(5),
            |frames| (1..=LAST).all(|id| has(&frames[0], 0x50, id)),
        );
        assert!(
            (1..=LAST).all(|id| has(&frames[0], 0x50, id)),
            "{mode:?}: {frames:?}"
        );
        // The session resumes on a fresh connection.
        let (second, mut client) =
            super::settled_wait::connected(runtime, b"window-held", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        runtime.packet(second, 0x62, vec![0, 1]).unwrap();
        runtime.packet(second, 0x34, publish_body(OVER)).unwrap();
        let early = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_millis(300),
            |frames| closed(&frames[0]),
        );
        assert!(
            !closed(&early[0]) && runtime.peers.contains_key(&second),
            "{mode:?}: the client was closed for a PUBREL it sent: {early:?}"
        );
        release_the_room(runtime);
        let frames = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_secs(5),
            |frames| has(&frames[0], 0x70, 1) && has(&frames[0], 0x50, OVER),
        );
        // The served rounds are partial passes: the deadlines a pass would
        // settle at its end are settled before the report reads them.
        runtime.settle_peer_deadlines(Instant::now());
        let report = format!("{mode:?}: {frames:?}; {}", runtime.rest_report());
        assert!(has(&frames[0], 0x70, 1), "PUBCOMP: {report}");
        assert!(has(&frames[0], 0x50, OVER), "PUBREC: {report}");
        assert!(!closed(&frames[0]), "{report}");
        assert!(runtime.peers.contains_key(&second), "{report}");
    });
}

#[test]
fn direct_a_recorded_release_is_not_awaited_from_a_resumed_client() {
    a_recorded_release_is_not_awaited_from_a_resumed_client(Mode::Direct);
}

#[test]
fn threaded_a_recorded_release_is_not_awaited_from_a_resumed_client() {
    a_recorded_release_is_not_awaited_from_a_resumed_client(Mode::Threaded);
}

/// Has another client's QoS 1 publication stored: its answer is a release
/// that takes the deferred packets up again.
fn store_an_answer(runtime: &mut Runtime<'_>, client_id: &[u8]) -> TcpStream {
    let (poker, poker_client) = connected(runtime, client_id);
    runtime
        .packet(poker, 0x32, vec![0, 1, b'p', 0, 1, 0, b'v'])
        .unwrap();
    poker_client
}

/// Major (unknown identifiers): PUBRELs for nine distinct identifiers the
/// session holds no exchange for, while the core cannot take them (output
/// held). Each is an ordinary response obligation: none is counted
/// against an exchange, they wait in their connection's order, and a
/// publication of the connection sent behind them waits behind them. Once
/// output is free, each is answered with Packet Identifier not found, in
/// order, then the publication's PUBACK, the connection open. Both writers.
fn nine_unknown_pubrels_wait_as_ordinary_responses(mode: Mode) {
    with_exchanges(mode, 128, |runtime| {
        let (unknown, mut client) = connected(runtime, b"nine-unknown");
        runtime.force_result_slots = Some(|input: &Input| {
            matches!(
                input,
                Input::Packet {
                    packet: InboundPacket::Pubrel { .. },
                    ..
                }
            )
        });
        for id in 20..29u8 {
            runtime.packet(unknown, 0x62, vec![0, id]).unwrap();
        }
        runtime
            .packet(unknown, 0x32, vec![0, 1, b'u', 0, 40, 0, b'v'])
            .unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            runtime.deferred_inputs.len(),
            10,
            "{mode:?}: {}",
            runtime.rest_report()
        );
        runtime.force_result_slots = None;
        let _poker = store_an_answer(runtime, b"nine-poker");
        let frames = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_secs(5),
            |frames| has(&frames[0], 0x40, 40),
        );
        let report = || format!("{mode:?}: {frames:?}; {}", runtime.rest_report());
        let answers: Vec<(u8, Vec<u8>)> = frames[0]
            .iter()
            .filter(|(kind, _)| matches!(kind, 0x70 | 0x40))
            .cloned()
            .collect();
        let mut expected: Vec<(u8, Vec<u8>)> =
            (20..29u8).map(|id| (0x70, vec![0, id, 0x92])).collect();
        // No subscriber matches the publication: its PUBACK says so (0x10).
        expected.push((0x40, vec![0, 40, 0x10]));
        // Each answer decoded whole: the identifier and, for a PUBCOMP,
        // the reason Packet Identifier not found (0x92), which a success
        // would omit.
        assert_eq!(answers, expected, "{}", report());
        assert!(runtime.peers.contains_key(&unknown), "{}", report());
        assert!(runtime.deferred_inputs.is_empty(), "{}", report());
    });
}

#[test]
fn direct_nine_unknown_pubrels_wait_as_ordinary_responses() {
    nine_unknown_pubrels_wait_as_ordinary_responses(Mode::Direct);
}

#[test]
fn threaded_nine_unknown_pubrels_wait_as_ordinary_responses() {
    nine_unknown_pubrels_wait_as_ordinary_responses(Mode::Threaded);
}

/// Major (same identifier, PUBLISH first): the exchange is at PUBREC; the
/// client sends its PUBLISH again, which the core cannot take yet, then
/// its PUBREL. The PUBREL must not pass that PUBLISH: the PUBREC is sent
/// again, then the release completes, the connection open. Both writers.
fn a_pubrel_waits_for_an_earlier_publish_of_its_identifier(mode: Mode) {
    with_exchanges(mode, 128, |runtime| {
        let (releaser, mut client, _) = at_pubrec(
            runtime,
            mode,
            b"same-id-publish-first",
            SessionExpiry::Never,
        );
        runtime.force_result_slots = Some(|input: &Input| {
            matches!(
                input,
                Input::Packet {
                    packet: InboundPacket::Publish { packet_id: Some(id), .. },
                    ..
                } if id.get() == 7
            )
        });
        runtime.packet(releaser, 0x3c, publish_body(7)).unwrap();
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        runtime.force_result_slots = None;
        let _poker = store_an_answer(runtime, b"same-id-poker");
        let frames = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_secs(5),
            |frames| has(&frames[0], 0x70, 7) || closed(&frames[0]),
        );
        let report = || format!("{mode:?}: {frames:?}; {}", runtime.rest_report());
        let pubrec = frames[0]
            .iter()
            .position(|(kind, body)| *kind == 0x50 && body.get(..2) == Some(&[0, 7][..]));
        let pubcomp = frames[0]
            .iter()
            .position(|(kind, body)| *kind == 0x70 && body.get(..2) == Some(&[0, 7][..]));
        assert!(
            pubrec.is_some() && pubcomp.is_some() && pubrec < pubcomp,
            "the PUBREC sent again, then the PUBCOMP: {}",
            report()
        );
        assert!(!closed(&frames[0]), "{}", report());
        assert!(runtime.peers.contains_key(&releaser), "{}", report());
    });
}

#[test]
fn direct_a_pubrel_waits_for_an_earlier_publish_of_its_identifier() {
    a_pubrel_waits_for_an_earlier_publish_of_its_identifier(Mode::Direct);
}

#[test]
fn threaded_a_pubrel_waits_for_an_earlier_publish_of_its_identifier() {
    a_pubrel_waits_for_an_earlier_publish_of_its_identifier(Mode::Threaded);
}

/// Major (same identifier, PUBREL first): the PUBREL finds no room for its
/// answer, then the client sends a PUBLISH of the same identifier. The
/// client released the exchange: the PUBLISH is judged after the PUBREL,
/// a protocol error, never answered with the PUBREC of an exchange still
/// awaiting its PUBREL. Both writers.
fn a_publish_after_its_pubrel_is_judged_after_it(mode: Mode) {
    with_exchanges(mode, 128, |runtime| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, mut client, _) =
            at_pubrec(runtime, mode, b"same-id-pubrel-first", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        runtime.packet(releaser, 0x3c, publish_body(7)).unwrap();
        let frames = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_millis(500),
            |frames| closed(&frames[0]),
        );
        let report = || format!("{mode:?}: {frames:?}; {}", runtime.rest_report());
        assert!(!has(&frames[0], 0x50, 7), "PUBREC sent again: {}", report());
        assert!(
            closed(&frames[0]) || !runtime.peers.contains_key(&releaser),
            "no protocol error: {}",
            report()
        );
    });
}

#[test]
fn direct_a_publish_after_its_pubrel_is_judged_after_it() {
    a_publish_after_its_pubrel_is_judged_after_it(Mode::Direct);
}

#[test]
fn threaded_a_publish_after_its_pubrel_is_judged_after_it() {
    a_publish_after_its_pubrel_is_judged_after_it(Mode::Threaded);
}

/// The CONNACK among `frames`, if any.
fn connack(frames: &[(u8, Vec<u8>)]) -> Option<Vec<u8>> {
    frames
        .iter()
        .find(|(kind, _)| *kind == 0x20)
        .map(|(_, body)| body.clone())
}

/// Major (takeover of an MQTT 3.1.1 incumbent): the incumbent's PUBREL is
/// decoded and queued, not yet applied, when a CONNECT of the same client
/// takes the session over and the incumbent's transport closes at once.
/// The PUBREL finds no room for its answer. The successor's open must wait
/// for the release's disposition: no CONNACK while its answer is held, and
/// at the CONNACK the exchange is released in the store.
#[test]
fn a_queued_pubrel_of_a_legacy_incumbent_is_resolved_before_the_takeover() {
    with_runtime(128, |runtime, directory| {
        let mode = Mode::Threaded;
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (incumbent, mut incumbent_client) = peer(runtime);
        runtime
            .connect(
                incumbent,
                codec::Connect {
                    version: codec::Version::V311,
                    expiry: SessionExpiry::Never,
                    ..connect_packet(b"legacy-taken-over")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut incumbent_client).0, 0x20);
        let session = runtime.sessions[b"legacy-taken-over".as_slice()].id;
        runtime
            .packet(incumbent, 0x34, vec![0, 1, b't', 0, 7, b'v'])
            .unwrap();
        let frames = serve_frames(
            runtime,
            &mut [&mut incumbent_client],
            Duration::from_secs(5),
            |frames| has(&frames[0], 0x50, 7),
        );
        assert!(has(&frames[0], 0x50, 7), "no PUBREC: {frames:?}");
        no_reply_room(runtime, mode);
        // Decoded and queued; the takeover comes before any pass.
        runtime.packet(incumbent, 0x62, vec![0, 7]).unwrap();
        let (successor, mut successor_client) = peer(runtime);
        runtime
            .connect(
                successor,
                codec::Connect {
                    version: codec::Version::V311,
                    expiry: SessionExpiry::Never,
                    ..connect_packet(b"legacy-taken-over")
                },
            )
            .unwrap();
        let early = serve_frames(
            runtime,
            &mut [&mut successor_client],
            Duration::from_millis(500),
            |frames| connack(&frames[0]).is_some(),
        );
        assert!(
            connack(&early[0]).is_none(),
            "the successor opened while the incumbent's PUBREL waited: {early:?}; {}",
            runtime.rest_report()
        );
        assert!(
            !runtime.peers.contains_key(&incumbent),
            "the incumbent closed"
        );
        release_the_room_holding_the_release(runtime);
        let held = serve_frames(
            runtime,
            &mut [&mut successor_client],
            Duration::from_millis(300),
            |frames| connack(&frames[0]).is_some(),
        );
        assert!(
            connack(&held[0]).is_none(),
            "the successor opened before the release's answer was applied"
        );
        release_the_room(runtime);
        let frames = serve_frames(
            runtime,
            &mut [&mut successor_client],
            Duration::from_secs(5),
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]),
            Some(vec![1, 0]),
            "the session is resumed: {frames:?}; {}",
            runtime.rest_report()
        );
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(
            state
                .inbound
                .get(&(session, InboundPacketId::new(7).unwrap())),
            None,
            "the takeover opened with the exchange at AwaitPubrel"
        );
    });
}

/// Major (barrier deadline): the incumbent is gone and its release's
/// answer is held. Its successor's barrier waits for it, and so does its
/// deadline: the barrier's retry is never due meanwhile, so the coordinator
/// sleeps rather than find an expired barrier retry pass after pass. Then the answer is applied and the successor
/// opens.
#[test]
fn a_takeover_waiting_for_a_release_sleeps_until_its_answer() {
    with_runtime(128, |runtime, _| {
        let mode = Mode::Threaded;
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, _releaser_client, _) =
            at_pubrec(runtime, mode, b"sleeping-takeover", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        let (successor, mut successor_client) = peer(runtime);
        runtime
            .connect(successor, connect_packet(b"sleeping-takeover"))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.peers.contains_key(&releaser) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.peers.contains_key(&releaser),
            "the old transport closed"
        );
        release_the_room_holding_the_release(runtime);
        let (mut samples, mut due) = (0, 0);
        let until = Instant::now() + Duration::from_millis(300);
        while Instant::now() < until {
            round(runtime, Instant::now());
            let now = Instant::now();
            samples += 1;
            due += usize::from(
                runtime
                    .deadline_of(super::super::wait_bound::DeadlineSource::WillBarrier, now)
                    .is_some_and(|at| at <= now),
            );
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            samples > 0 && due == 0,
            "the barrier's retry was due {due} times in {samples} while the release's answer was held; {}",
            runtime.rest_report()
        );
        release_the_room(runtime);
        let frames = serve_frames(
            runtime,
            &mut [&mut successor_client],
            Duration::from_secs(5),
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "{frames:?}; {}",
            runtime.rest_report()
        );
    });
}
