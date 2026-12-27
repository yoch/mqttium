//! The close of a connection whose client supplied a release (its PUBREL)
//! the broker still owes: whatever the owner or the lanes did to that
//! connection on the way (a protocol close that unbinds it, a packet of
//! it refused after its transport is gone, a takeover whose barrier was
//! sent before the incumbent existed), its session's close and the open of
//! a successor wait for the release, and nothing of the closed connection
//! waits for ever.
use super::business_room::{Mode, round};
use super::ends_take_their_turn::at_its_limit;
use super::release_path::{
    at_pubrec, has, hold_the_last_reply_place, kept_session, release_the_room, serve_for,
    serve_frames,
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
    runtime.set_in_flight_limit(WRITER_INPUTS - 1);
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
/// was kept, and ends with this connection (expiry zero). While the room is held, past
/// the transport's closure, the session is not ended in the store; once
/// the room is returned, the release commits, then the session ends.
fn a_protocol_close_waits_for_a_requested_release(mode: Mode) {
    with_store(mode, 128, |runtime, directory| {
        kept_session(runtime, b"protocol-close");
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

/// A packet refused after its connection's transport is gone holds the
/// close for the limit of an end (`EndWait`) and no longer: one exchange
/// slot, which A's exchange 7 holds at PUBREC. A QoS 1 PUBLISH of A is
/// queued, then A's transport is lost before it is stepped, and the owner
/// refuses it for the slot. At the limit it is given up: nothing of A stays
/// deferred, and A's client, connecting again, has its CONNACK with Session
/// Present and completes exchange 7 with its PUBREL.
fn a_packet_refused_after_the_close_does_not_hold_it(mode: Mode) {
    with_store(mode, 1, |runtime, directory| {
        let (old, _client, session) =
            at_pubrec(runtime, mode, b"refused-late", SessionExpiry::Never);
        runtime.packet(old, 0x32, publish_body(3)).unwrap();
        runtime.close(old, "transport_error").unwrap();
        at_its_limit(runtime, old);
        until_gone(runtime, old, "closed at its limit");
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

/// A barrier sent before its incumbent existed can no longer be: A and
/// B connect with one Client Identifier at once, B's barrier answer to
/// be held. B's barrier is not sent while A's open is outstanding (A's
/// CONNECT precedes B's). A opens; B then takes it over: A reads its
/// CONNACK, then DISCONNECT 0x8E, and its transport is gone before B's
/// barrier is sent. Once B's answer is applied, B has its CONNACK with
/// Session Present. This is the rule of the pump; the check at the
/// answer is `a_barrier_answered_while_its_incumbent_is_open_defers_its_open`.
#[test]
fn a_barrier_is_not_sent_before_an_earlier_open_and_its_takeover_end() {
    with_store(Mode::Threaded, 128, |runtime, _directory| {
        let (a, mut a_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        runtime.hold_barrier_of = Some(b);
        let mut connect = connect_packet(b"overlap");
        connect.expiry = SessionExpiry::Never;
        runtime.connect(a, connect.clone()).unwrap();
        runtime.connect(b, connect).unwrap();
        let mut a_frames = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.held_barrier.is_none() && Instant::now() < deadline {
            let opening = runtime
                .session_requests
                .values()
                .any(|request| request.connection == a);
            let sent = runtime
                .will_connects
                .get(&b)
                .is_none_or(|pending| pending.awaiting);
            assert!(
                !(opening && sent),
                "B's barrier was sent while A's open was outstanding: {a_frames:?}; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            a_frames.extend(super::page_admission::received(&mut a_client));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.held_barrier.is_some(), "B's barrier never went");
        assert!(
            connack(&a_frames).is_some() && !runtime.peers.contains_key(&a),
            "A opened and was gone before B's barrier: {a_frames:?}"
        );
        a_frames.extend(super::page_admission::received(&mut a_client));
        assert!(
            a_frames
                .iter()
                .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
            "A was not taken over: {a_frames:?}"
        );
        let held = runtime.held_barrier.take().unwrap();
        runtime.apply_control_response(held).unwrap();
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
    });
}

/// The answer of a Will barrier is consumed only while nothing blocks its
/// takeover (`takeover_blocked_by`, checked again at the answer). No order
/// of CONNECTs lets a barrier go and its takeover become blocked before
/// its answer any more: the CONNECT order (`SessionRequests`) keeps every
/// later CONNECT of the identifier behind an open outstanding, and a
/// settled close stays settled. So the state is built by hand: A is open
/// on the session; B's CONNECT for the same identifier is recorded as if
/// its barrier had gone before A's open committed. B's answer then defers
/// B: no open is begun while A is open. The pump closes A for B (A reads
/// DISCONNECT 0x8E), and B opens with Session Present once A is gone.
#[test]
fn a_barrier_answered_while_its_incumbent_is_open_defers_its_open() {
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = connected(runtime, b"answer-check");
        let (b, mut b_client) = peer(runtime);
        let connect = connect_packet(b"answer-check");
        if let Some(peer) = runtime.peers.get_mut(&b) {
            peer.version = Some(connect.version);
            peer.pending = true;
            peer.connect_expiry = connect.expiry;
        }
        runtime
            .queue(Input::ConnectionSettings {
                connection: b,
                receive_maximum: connect.receive_maximum,
                maximum_packet_size: connect.max_packet_size,
            })
            .unwrap();
        runtime.next_session_request += 1;
        runtime.session_requests.insert(
            runtime.next_session_request,
            PendingSession {
                client_id: connect.client_id.clone(),
                connection: b,
                operation: None,
                close_intent: None,
            },
        );
        runtime.will_connects.insert(
            b,
            PendingWillConnect {
                connect,
                awaiting: true,
                answered: false,
                reported_pending: false,
                retry_at: None,
            },
        );
        runtime
            .apply_control_response(ControlResponse::WillBarrier {
                connection: b,
                result: Ok(false),
            })
            .unwrap();
        assert!(
            runtime
                .will_connects
                .get(&b)
                .is_some_and(|pending| !pending.awaiting),
            "B's open was begun while A was open; {}",
            runtime.rest_report()
        );
        assert!(runtime.peers.contains_key(&a), "A was closed by the answer");
        let frames = serve_frames(
            runtime,
            &mut [&mut b_client, &mut a_client],
            Duration::from_secs(5),
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "{frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            frames[1]
                .iter()
                .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
            "A was not taken over: {frames:?}"
        );
        assert!(!runtime.peers.contains_key(&a), "A still open");
    });
}
