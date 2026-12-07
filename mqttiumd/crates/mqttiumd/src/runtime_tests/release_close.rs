//! The close of a connection whose client supplied a release (its PUBREL)
//! the broker still owes: whatever the owner or the lanes did to that
//! connection on the way (a protocol close that unbinds it, a packet of
//! it refused after its transport is gone, a takeover whose barrier was
//! sent before the incumbent existed), its session's close and the open of
//! a successor wait for the release, and nothing of the closed connection
//! waits for ever.
use super::business_room::{Mode, round};
use super::release_path::{
    at_pubrec, has, hold_the_last_reply_place, release_the_room, serve_frames, serve_for,
};
use super::*;
use mqttiumd_contract::effects::InboundPhase;

/// The requested releases of the owner: PUBRELs it recorded and has not
/// submitted.
pub(super) fn requested(runtime: &Runtime<'_>) -> usize {
    runtime.owner.releases_requested()
}

/// Runs `test` on `mode`'s writer over a durable store with `max_exchanges`
/// exchange slots, with the directory of that store (`store.sqlite`).
pub(super) fn with_store(
    mode: Mode,
    max_exchanges: u32,
    test: impl FnOnce(&mut Runtime<'_>, &Path),
) {
    match mode {
        Mode::Direct => super::settled_wait::with_settling_store_in(
            Limits::BOUNDED,
            crate::writer::StorageMode::Durable,
            max_exchanges,
            |runtime, _, directory| test(runtime, directory),
        ),
        Mode::Threaded => with_runtime(max_exchanges, test),
    }
}

pub(super) fn inspect(directory: &Path) -> mqttiumd_store_api::DurableState {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap()
}

/// The durable inbound record of `session`'s exchange 7.
pub(super) fn record(
    directory: &Path,
    session: SessionId,
) -> Option<mqttiumd_store_api::InboundRecord> {
    inspect(directory)
        .inbound
        .get(&(session, InboundPacketId::new(7).unwrap()))
        .cloned()
}

pub(super) fn at_await_pubrel(directory: &Path, session: SessionId) -> bool {
    record(directory, session).is_some_and(|record| record.phase == InboundPhase::AwaitPubrel)
}

/// Whether the store has committed the detach of `session`.
pub(super) fn detached(directory: &Path, session: SessionId) -> bool {
    inspect(directory)
        .sessions
        .get(&session)
        .is_some_and(|record| record.detached.is_some())
}

/// The inbound releases the store committed.
pub(super) fn releases_committed(directory: &Path) -> usize {
    inspect(directory)
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::InboundReleased { .. })
            )
        })
        .count()
}

/// No reply room is left to business answers: the last place is held.
pub(super) fn no_reply_room(runtime: &mut Runtime<'_>, mode: Mode) {
    runtime.limits.in_flight = WRITER_INPUTS - 1;
    assert_eq!(
        runtime.reply_room(),
        0,
        "{mode:?}: {}",
        runtime.rest_report()
    );
}

pub(super) fn connack(frames: &[(u8, Vec<u8>)]) -> Option<Vec<u8>> {
    frames
        .iter()
        .find(|(kind, _)| *kind == 0x20)
        .map(|(_, body)| body.clone())
}

/// Serves the runtime until `generation`'s peer is gone.
pub(super) fn until_gone(runtime: &mut Runtime<'_>, generation: ConnectionGeneration, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while runtime.peers.contains_key(&generation) && Instant::now() < deadline {
        round(runtime, Instant::now());
        thread::sleep(Duration::from_millis(1));
    }
    assert!(!runtime.peers.contains_key(&generation), "{what}");
}

/// A protocol close does not settle a requested release: the PUBREL of
/// exchange 7 is recorded for want of reply room, then a PUBLISH of 7
/// arrives, a protocol error after the client's PUBREL, which closes the
/// connection and unbinds it from its session in the owner. The session
/// ends with its connection (expiry zero). While the room is held, past
/// the transport's closure, the session is not ended in the store; once
/// the room is returned, the release commits, then the session ends.
fn a_protocol_close_waits_for_a_requested_release(mode: Mode) {
    with_store(mode, 128, |runtime, directory| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, mut client, session) = at_pubrec(
            runtime,
            mode,
            b"protocol-close",
            SessionExpiry::OnDisconnect,
        );
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        runtime.packet(releaser, 0x3c, publish_body(7)).unwrap();
        until_gone(runtime, releaser, "the protocol error closed the transport");
        let frames = super::page_admission::received(&mut client);
        assert!(!has(&frames, 0x50, 7), "{mode:?}: PUBREC sent again");
        serve_for(runtime, Duration::from_millis(300));
        assert_eq!(requested(runtime), 1, "{mode:?}: {}", runtime.rest_report());
        assert!(
            inspect(directory).sessions.contains_key(&session),
            "{mode:?}: the session ended before its requested release was submitted"
        );
        release_the_room(runtime);
        let deadline = Instant::now() + Duration::from_secs(5);
        while inspect(directory).sessions.contains_key(&session) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !inspect(directory).sessions.contains_key(&session),
            "{mode:?}: the session never ended; {}",
            runtime.rest_report()
        );
        assert_eq!(
            releases_committed(directory),
            1,
            "{mode:?}: the session ended without its release"
        );
    });
}

#[test]
fn direct_a_protocol_close_waits_for_a_requested_release() {
    a_protocol_close_waits_for_a_requested_release(Mode::Direct);
}

#[test]
fn threaded_a_protocol_close_waits_for_a_requested_release() {
    a_protocol_close_waits_for_a_requested_release(Mode::Threaded);
}

/// A packet refused after its connection's transport is gone does not
/// hold the close: one exchange slot, which A's exchange 7 holds at
/// PUBREC. A QoS 1 PUBLISH of A is queued, then A's transport is lost
/// before it is stepped: the close's purge of deferred packets cannot see
/// it, and the owner refuses it for the slot. It is disposed of as the
/// close disposes of A's deferred packets: nothing of A stays deferred,
/// and A's client, connecting again, has its CONNACK with Session Present
/// and completes exchange 7 with its PUBREL.
fn a_packet_refused_after_the_close_does_not_hold_it(mode: Mode) {
    with_store(mode, 1, |runtime, directory| {
        let (old, _client, session) =
            at_pubrec(runtime, mode, b"refused-late", SessionExpiry::Never);
        runtime.packet(old, 0x32, publish_body(3)).unwrap();
        runtime.close(old, "transport_error").unwrap();
        until_gone(runtime, old, "the transport closed");
        serve_for(runtime, Duration::from_millis(100));
        assert!(
            !runtime
                .deferred_inputs
                .iter()
                .any(|input| input_connection(input) == Some(old)),
            "{mode:?}: a packet of the closed connection waits; {}",
            runtime.rest_report()
        );
        let (successor, mut client) = peer(runtime);
        runtime
            .connect(successor, connect_packet(b"refused-late"))
            .unwrap();
        let frames = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_secs(5),
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "{mode:?}: {frames:?}; {}",
            runtime.rest_report()
        );
        runtime.packet(successor, 0x62, vec![0, 7]).unwrap();
        let frames = serve_frames(
            runtime,
            &mut [&mut client],
            Duration::from_secs(5),
            |frames| has(&frames[0], 0x70, 7),
        );
        assert!(has(&frames[0], 0x70, 7), "{mode:?}: {frames:?}");
        assert_eq!(record(directory, session), None, "{mode:?}");
    });
}

#[test]
fn direct_a_packet_refused_after_the_close_does_not_hold_it() {
    a_packet_refused_after_the_close_does_not_hold_it(Mode::Direct);
}

#[test]
fn threaded_a_packet_refused_after_the_close_does_not_hold_it() {
    a_packet_refused_after_the_close_does_not_hold_it(Mode::Threaded);
}

/// A barrier sent before its incumbent existed: A and B connect with one
/// Client Identifier at once, both barriers are sent, and B's answer is
/// held. A opens, its exchange 7 reaches PUBREC, its PUBREL is recorded
/// for want of reply room, and its transport is lost. B's answer is then
/// applied: B's open is not submitted while A's release is requested;
/// once the room returns, B has its CONNACK with Session Present and the
/// exchange is released in the store.
#[test]
fn a_barrier_sent_before_its_incumbent_opened_waits_for_its_release() {
    with_store(Mode::Threaded, 128, |runtime, directory| {
        let _clients = hold_the_last_reply_place(runtime, Mode::Threaded);
        let (a, mut a_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        runtime.hold_barrier_of = Some(b);
        runtime.connect(a, connect_packet(b"overlap")).unwrap();
        runtime.connect(b, connect_packet(b"overlap")).unwrap();
        let mut a_frames = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !(connack(&a_frames).is_some() && runtime.held_barrier.is_some())
            && Instant::now() < deadline
        {
            round(runtime, Instant::now());
            a_frames.extend(super::page_admission::received(&mut a_client));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(connack(&a_frames).is_some(), "A opened: {a_frames:?}");
        assert!(runtime.held_barrier.is_some(), "B's barrier answer held");
        let session = runtime.sessions[b"overlap".as_slice()].id;
        runtime.packet(a, 0x34, publish_body(7)).unwrap();
        let frames = serve_frames(
            runtime,
            &mut [&mut a_client],
            Duration::from_secs(5),
            |frames| has(&frames[0], 0x50, 7),
        );
        assert!(has(&frames[0], 0x50, 7), "no PUBREC: {frames:?}");
        no_reply_room(runtime, Mode::Threaded);
        runtime.packet(a, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 1, "{}", runtime.rest_report());
        runtime.close(a, "transport_error").unwrap();
        until_gone(runtime, a, "A's transport closed");
        let held = runtime.held_barrier.take().unwrap();
        runtime.apply_control_response(held).unwrap();
        let mut b_frames = Vec::new();
        let until = Instant::now() + Duration::from_millis(300);
        let mut submitted = false;
        while Instant::now() < until {
            round(runtime, Instant::now());
            submitted |= runtime
                .session_requests
                .values()
                .any(|request| request.connection == b);
            b_frames.extend(super::page_admission::received(&mut b_client));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !submitted && connack(&b_frames).is_none(),
            "B's open was submitted while A's release was requested: {b_frames:?}; {}",
            runtime.rest_report()
        );
        release_the_room(runtime);
        let frames = serve_frames(
            runtime,
            &mut [&mut b_client],
            Duration::from_secs(5),
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "{frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(record(directory, session), None);
    });
}
