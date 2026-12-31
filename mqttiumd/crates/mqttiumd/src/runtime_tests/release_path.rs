//! The release of an inbound QoS 2 exchange (a PUBREL) that finds no room
//! for its answer waits on a path of its own: no deferred publication
//! stops it, and it is applied, in its connection's order, before the
//! close of that connection, a DISCONNECT's or a takeover's, reaches the
//! session.
use super::business_room::{Mode, round, with_exchanges};
use super::*;

/// Runs `test` on `mode`'s writer over a durable store, with the directory
/// of that store (`store.sqlite`), which the test inspects.
fn with_inspected_store(mode: Mode, test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    match mode {
        Mode::Direct => super::settled_wait::with_settling_store_in(
            Limits::BOUNDED,
            crate::stored_memory::StorageMode::Durable,
            128,
            |runtime, _, directory| test(runtime, directory),
        ),
        Mode::Threaded => with_runtime(128, test),
    }
}

/// Serves the runtime until `done` holds for the frames each client read,
/// or `within` elapsed; returns those frames.
pub(super) fn serve_frames(
    runtime: &mut Runtime<'_>,
    clients: &mut [&mut TcpStream],
    within: Duration,
    done: impl Fn(&[Vec<(u8, Vec<u8>)>]) -> bool,
) -> Vec<Vec<(u8, Vec<u8>)>> {
    let mut frames = vec![Vec::new(); clients.len()];
    let deadline = Instant::now() + within;
    while !done(&frames) && Instant::now() < deadline {
        round(runtime, Instant::now());
        for (client, seen) in clients.iter_mut().zip(frames.iter_mut()) {
            seen.extend(super::page_admission::received(client));
        }
        thread::sleep(Duration::from_millis(1));
    }
    frames
}

pub(super) fn has(frames: &[(u8, Vec<u8>)], kind: u8, id: u16) -> bool {
    frames
        .iter()
        .any(|(first, body)| *first == kind && body.get(..2) == Some(&id.to_be_bytes()[..]))
}

/// Major: a deferred publication must not block the PUBREL that frees its
/// slot. One exchange slot, and the reply room of business answers is
/// brought to one place, which the answer of a delivery's claim, held back
/// by the test, occupies. A releaser's exchange holds the slot at PUBREC; a
/// second client's QoS 2 PUBLISH waits for that slot; then the releaser's
/// PUBREL finds no room for its answer. Only the room is released (the
/// held answer is put back): the PUBCOMP and the waiting publication's
/// PUBREC must arrive before either connection closes, well within the
/// capacity wait (`CAPACITY_WAIT`) that would close the waiting publisher.
/// Brings the reply room of business answers to one place and has
/// the answer of a delivery's claim, held back by the test, take it: a subscriber
/// of `r` and a publisher, whose publications are acknowledged.
pub(super) fn hold_the_last_reply_place(
    runtime: &mut Runtime<'_>,
    mode: Mode,
) -> (TcpStream, TcpStream) {
    let (reader, mut subscriber) = super::page_admission::subscriber(
        runtime,
        b"room-subscriber",
        1,
        SessionExpiry::Never,
        b'r',
    );
    let (publisher, mut publisher_client) = connected(runtime, b"room-publisher");
    let clients = [&mut subscriber, &mut publisher_client];
    hold_the_answer_of_a_claim(runtime, reader, publisher, clients, b'r');
    assert_eq!(runtime.test_controls.held_results.len(), 1, "{mode:?}");
    (subscriber, publisher_client)
}

/// Leaves one place of reply room to business answers, which the answer held
/// back takes. Those of the set-up are applied first: a client is answered
/// before the end of the connection it took over is.
pub(super) fn no_reply_room(runtime: &mut Runtime<'_>, mode: Mode) {
    until(runtime, |r| {
        let answers = r.reservations(Reserved::Reply);
        answers.iter().all(|held| held.queued + held.held == 1)
    });
    runtime.set_in_flight_limit(WRITER_INPUTS - 1);
    let room = runtime.reply_room();
    assert_eq!(room, 0, "{mode:?}: {}", runtime.rest_report());
}

/// Has one more answer of a delivery's claim held back. The claim must be apart
/// from its publication, whose PUBACK must leave: so a first message fills the
/// window of `reader`, which is of one, and the second expires. That one is
/// claimed once it has its place, by a command of its own. Both have the topic
/// `topic`; `clients` are the sockets of the reader and of `publisher`.
pub(super) fn hold_the_answer_of_a_claim(
    runtime: &mut Runtime<'_>,
    reader: ConnectionGeneration,
    publisher: ConnectionGeneration,
    mut clients: [&mut TcpStream; 2],
    topic: u8,
) {
    let fills = vec![0, 1, topic, 0, 1, 0, b'v'];
    let expires = vec![0, 1, topic, 0, 2, 5, 0x02, 0, 0, 0, 60, b'v'];
    runtime.packet(publisher, 0x32, fills).unwrap();
    runtime.packet(publisher, 0x32, expires).unwrap();
    let frames = serve_frames(runtime, &mut clients, PATIENCE, |frames| {
        !frames[0].is_empty() && has(&frames[1], 0x40, 2)
    });
    assert!(has(&frames[1], 0x40, 2), "no PUBACK");
    let held = runtime.test_controls.held_results.len();
    runtime.test_controls.hold_delivery_claimed = true;
    let received = frames[0][0].1[3..5].to_vec();
    runtime.packet(reader, 0x40, received).unwrap();
    // Set-up waits, for durable commits: the harness's patience.
    let deadline = Instant::now() + PATIENCE;
    while runtime.test_controls.held_results.len() == held && Instant::now() < deadline {
        round(runtime, Instant::now());
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        runtime.test_controls.held_results.len(),
        held + 1,
        "no answer held"
    );
}

/// A session of `client_id` that is kept, and nobody connected on it. One that
/// resumes it has its messages in the store, though its session ends with it.
pub(super) fn kept_session(runtime: &mut Runtime<'_>, client_id: &[u8]) {
    let (generation, _client) =
        super::settled_wait::connected(runtime, client_id, SessionExpiry::Never);
    runtime.close(generation, "test_close").unwrap();
    until(runtime, |r| !r.peers.contains_key(&generation));
}

/// A client whose session expires as `expiry` says, and whose QoS 2
/// exchange 7 reaches PUBREC.
pub(super) fn at_pubrec(
    runtime: &mut Runtime<'_>,
    mode: Mode,
    client_id: &[u8],
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream, SessionId) {
    let (releaser, mut releaser_client) =
        super::settled_wait::connected(runtime, client_id, expiry);
    let session = runtime.sessions[client_id].id;
    runtime.packet(releaser, 0x34, publish_body(7)).unwrap();
    let frames = serve_frames(runtime, &mut [&mut releaser_client], PATIENCE, |frames| {
        has(&frames[0], 0x50, 7)
    });
    assert!(has(&frames[0], 0x50, 7), "{mode:?}: no PUBREC");
    (releaser, releaser_client, session)
}

/// Puts back the answer the test held: its disposition returns the room.
pub(super) fn release_the_room(runtime: &mut Runtime<'_>) {
    for held in std::mem::take(&mut runtime.test_controls.held_results) {
        runtime.queue(held).unwrap();
    }
}

/// Releases the room while the answer of the release it lets the waiting
/// PUBREL start is held back (`hold_inbound_released`), as a writer whose
/// ordinary lane has not answered it yet holds it, and serves the runtime
/// until that answer is held: the release has committed, its answer not
/// applied.
pub(super) fn release_the_room_holding_the_release(runtime: &mut Runtime<'_>) {
    runtime.test_controls.hold_inbound_released = true;
    release_the_room(runtime);
    let deadline = Instant::now() + Duration::from_secs(5);
    while runtime.test_controls.hold_inbound_released && Instant::now() < deadline {
        round(runtime, Instant::now());
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !runtime.test_controls.hold_inbound_released,
        "the release never committed; {}",
        runtime.rest_report()
    );
}

/// Serves the runtime for `within`.
pub(super) fn serve_for(runtime: &mut Runtime<'_>, within: Duration) {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        round(runtime, Instant::now());
        thread::sleep(Duration::from_millis(1));
    }
}

fn a_pubrel_without_reply_room_passes_a_publication_waiting_for_its_slot(mode: Mode) {
    with_exchanges(mode, 1, |runtime| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        // The releaser's exchange takes the one slot and reaches PUBREC.
        let (releaser, mut releaser_client, releaser_session) =
            at_pubrec(runtime, mode, b"slot-releaser", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        let (waiter, mut waiter_client) = connected(runtime, b"slot-waiter");
        runtime.packet(waiter, 0x34, publish_body(8)).unwrap();
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            runtime
                .owner
                .exchange(releaser_session, InboundPacketId::new(7).unwrap())
                .map(|(_, phase)| phase),
            Some(ExchangePhase::ReleaseRequested),
            "{mode:?}: the PUBREL waits for room"
        );
        // Only the room is released.
        release_the_room(runtime);
        let frames = serve_frames(
            runtime,
            &mut [&mut releaser_client, &mut waiter_client],
            Duration::from_secs(3),
            |frames| has(&frames[0], 0x70, 7) && has(&frames[1], 0x50, 8),
        );
        let report = format!(
            "{mode:?}: releaser {:?}, waiter {:?}; peers: releaser {}, waiter {}; {} deferred; {}",
            frames[0],
            frames[1],
            runtime.peers.contains_key(&releaser),
            runtime.peers.contains_key(&waiter),
            runtime.deferred_inputs.len(),
            runtime.rest_report()
        );
        assert!(has(&frames[0], 0x70, 7), "PUBCOMP: {report}");
        assert!(has(&frames[1], 0x50, 8), "PUBREC: {report}");
        assert!(runtime.peers.contains_key(&releaser), "{report}");
        assert!(runtime.peers.contains_key(&waiter), "{report}");
    });
}

#[test]
fn direct_a_pubrel_without_reply_room_passes_a_publication_waiting_for_its_slot() {
    a_pubrel_without_reply_room_passes_a_publication_waiting_for_its_slot(Mode::Direct);
}

#[test]
fn threaded_a_pubrel_without_reply_room_passes_a_publication_waiting_for_its_slot() {
    a_pubrel_without_reply_room_passes_a_publication_waiting_for_its_slot(Mode::Threaded);
}

/// The durable inbound record of `session`'s exchange 7, read from the
/// store, once `ready` holds for the store's state.
pub(super) fn durable_exchange_once(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    session: SessionId,
    ready: impl Fn(&mqttiumd_store_api::DurableState) -> bool,
) -> Option<mqttiumd_store_api::InboundRecord> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        round(runtime, Instant::now());
        let state =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        if ready(&state) || Instant::now() >= deadline {
            assert!(
                ready(&state),
                "the store never got there; {}",
                runtime.rest_report()
            );
            return state
                .inbound
                .get(&(session, InboundPacketId::new(7).unwrap()))
                .cloned();
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// Major: a decoded PUBREL must not disappear before the session's
/// detach. A releaser whose session expires an hour after its connection
/// ends, its exchange is at PUBREC, the last reply
/// place is held, then the releaser sends PUBREL and a normal DISCONNECT:
/// the PUBREL finds no room for its answer. The transport closes; only
/// then is the room released. When the store has committed the detach,
/// the exchange must be released there (no inbound record left at
/// AwaitPubrel), the client never having sent its PUBREL again. And the
/// detach waits for the release's answer, not only its emission: with that
/// answer held back after its commit, the detach is not committed.
fn a_pubrel_waiting_for_reply_room_is_released_before_the_disconnect_detaches(mode: Mode) {
    with_inspected_store(mode, |runtime, directory| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, _releaser_client, session) =
            at_pubrec(runtime, mode, b"disconnecting", SessionExpiry::After(3600));
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        runtime.packet(releaser, 0xe0, Vec::new()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.peers.contains_key(&releaser) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.peers.contains_key(&releaser),
            "the transport closed"
        );
        // The control lane is served while the release's answer is not:
        // the detach must wait for that answer.
        release_the_room_holding_the_release(runtime);
        serve_for(runtime, Duration::from_millis(300));
        let state =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            state.sessions[&session].detached.is_none(),
            "the detach committed before the release's answer was applied"
        );
        release_the_room(runtime);
        let record = durable_exchange_once(runtime, directory, session, |state| {
            state
                .sessions
                .get(&session)
                .is_some_and(|record| record.detached.is_some())
        });
        assert_eq!(
            record, None,
            "the detach committed with the exchange at AwaitPubrel"
        );
    });
}

#[test]
fn direct_a_pubrel_waiting_for_reply_room_is_released_before_the_disconnect_detaches() {
    a_pubrel_waiting_for_reply_room_is_released_before_the_disconnect_detaches(Mode::Direct);
}

#[test]
fn threaded_a_pubrel_waiting_for_reply_room_is_released_before_the_disconnect_detaches() {
    a_pubrel_waiting_for_reply_room_is_released_before_the_disconnect_detaches(Mode::Threaded);
}

/// Major: the same with a takeover. The PUBREL waits for room, then the
/// client connects again on a new socket: the old transport closes, and
/// only then is the room released. When the new connection has its
/// CONNACK, the exchange must be released in the store, the client never
/// having sent its PUBREL again. With the release's answer held back after
/// its commit, the new connection has no CONNACK.
fn a_pubrel_waiting_for_reply_room_is_released_before_the_takeover(mode: Mode) {
    with_inspected_store(mode, |runtime, directory| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, _releaser_client, session) =
            at_pubrec(runtime, mode, b"taken-over", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        let (successor, mut successor_client) = peer(runtime);
        runtime
            .connect(successor, connect_packet(b"taken-over"))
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
        // The control lane is served while the release's answer is not:
        // the takeover must wait for that answer.
        release_the_room_holding_the_release(runtime);
        let early = serve_frames(
            runtime,
            &mut [&mut successor_client],
            Duration::from_millis(300),
            |frames| frames[0].iter().any(|(kind, _)| *kind == 0x20),
        );
        assert!(
            !early[0].iter().any(|(kind, _)| *kind == 0x20),
            "the takeover completed before the release's answer was applied"
        );
        release_the_room(runtime);
        let frames = serve_frames(
            runtime,
            &mut [&mut successor_client],
            Duration::from_secs(5),
            |frames| frames[0].iter().any(|(kind, _)| *kind == 0x20),
        );
        let connack = frames[0].iter().find(|(kind, _)| *kind == 0x20);
        assert_eq!(
            connack.map(|(_, body)| body[..2].to_vec()),
            Some(vec![1, 0]),
            "the session is resumed: {frames:?}; {}",
            runtime.rest_report()
        );
        let state =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(
            state
                .inbound
                .get(&(session, InboundPacketId::new(7).unwrap())),
            None,
            "the takeover committed with the exchange at AwaitPubrel"
        );
    });
}

#[test]
fn direct_a_pubrel_waiting_for_reply_room_is_released_before_the_takeover() {
    a_pubrel_waiting_for_reply_room_is_released_before_the_takeover(Mode::Direct);
}

#[test]
fn threaded_a_pubrel_waiting_for_reply_room_is_released_before_the_takeover() {
    a_pubrel_waiting_for_reply_room_is_released_before_the_takeover(Mode::Threaded);
}

/// A PUBREL repeated while the first waits for room is absorbed, as the
/// core absorbs one while its release is pending: one waits, and one
/// PUBCOMP answers both. Both writers.
fn a_repeated_pubrel_waiting_for_room_is_absorbed(mode: Mode) {
    with_exchanges(mode, 128, |runtime| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, mut releaser_client, session) =
            at_pubrec(runtime, mode, b"repeating", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            runtime.owner.releases_requested(),
            1,
            "{mode:?}: {}",
            runtime.rest_report()
        );
        release_the_room(runtime);
        let mut frames = serve_frames(
            runtime,
            &mut [&mut releaser_client],
            Duration::from_secs(3),
            |frames| has(&frames[0], 0x70, 7),
        );
        frames.extend(serve_frames(
            runtime,
            &mut [&mut releaser_client],
            Duration::from_millis(200),
            |_| false,
        ));
        let pubcomps = frames
            .iter()
            .flatten()
            .filter(|(kind, _)| *kind == 0x70)
            .count();
        assert_eq!(
            pubcomps,
            1,
            "{mode:?}: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(
            runtime
                .owner
                .exchange(session, InboundPacketId::new(7).unwrap()),
            None,
            "{mode:?}"
        );
    });
}

#[test]
fn direct_a_repeated_pubrel_waiting_for_room_is_absorbed() {
    a_repeated_pubrel_waiting_for_room_is_absorbed(Mode::Direct);
}

#[test]
fn threaded_a_repeated_pubrel_waiting_for_room_is_absorbed() {
    a_repeated_pubrel_waiting_for_room_is_absorbed(Mode::Threaded);
}

/// The two-client sequence with effect capacity withheld instead of reply
/// room. One exchange slot. A releaser's exchange holds it at PUBREC; a
/// second client's QoS 2 PUBLISH waits for that slot at the head of the
/// deferred packets; the writer takes no effect, and a third client's
/// PINGREQs fill the box until the release, which publishes one effect
/// more than a PINGREQ, no longer fits while a PINGREQ still does: no
/// packet waits for effect slots. Then the releaser's PUBREL arrives: its
/// request is the only waiter for effect slots. The writer takes every
/// held effect but one out of sight, with no frame report, and one
/// dispatch hands the last one on: that alone must submit the release.
/// Then the effects flow: the PUBCOMP and the waiting publication's PUBREC
/// must arrive, and neither connection may close. An input that releases
/// a held resource must not wait behind one that acquires it.
fn a_pubrel_without_effect_slots_passes_a_publication_waiting_for_its_slot(mode: Mode) {
    with_exchanges(mode, 1, |runtime| {
        let (releaser, mut releaser_client, releaser_session) =
            at_pubrec(runtime, mode, b"effect-releaser", SessionExpiry::Never);
        let (filler, _filler_client) = connected(runtime, b"effect-filler");
        let (waiter, mut waiter_client) = connected(runtime, b"effect-waiter");
        runtime.packet(waiter, 0x34, publish_body(8)).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            runtime.deferred_inputs.len(),
            1,
            "{mode:?}: the publication waits for the slot; {}",
            runtime.rest_report()
        );
        runtime.test_controls.hold_effects = true;
        // A PINGREQ publishes one effect and leaves the places receipt
        // maintenance keeps, if any: with one place more than those left it
        // still fits, the release, which publishes two, no longer does.
        let kept = if runtime.owner.receipt_status().is_some() {
            2
        } else {
            0
        };
        let mut pings = 0;
        while runtime.owner.outbox().free_slots() > 1 + kept
            && runtime.deferred_inputs.len() == 1
            && pings < 1024
        {
            runtime.packet(filler, 0xc0, Vec::new()).unwrap();
            round(runtime, Instant::now());
            pings += 1;
        }
        assert_eq!(
            (
                runtime.owner.outbox().free_slots(),
                runtime.deferred_inputs.len()
            ),
            (1 + kept, 1),
            "{mode:?}: the box filled with no PINGREQ waiting; {}",
            runtime.rest_report()
        );
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        let phase = runtime
            .owner
            .exchange(releaser_session, InboundPacketId::new(7).unwrap())
            .map(|(_, phase)| phase);
        assert_eq!(
            runtime.deferred_inputs.len(),
            1,
            "{mode:?}: only the publication waits, for its slot; {}",
            runtime.rest_report()
        );
        // The writer takes all held effects but one, and reports none.
        struct TakeAllBut(usize);
        impl EffectSink for TakeAllBut {
            fn offer<'o>(
                &mut self,
                offer: mqttiumd_contract::effects::EffectOffer<'o>,
            ) -> mqttiumd_contract::effects::SubmitDecision<'o> {
                if self.0 == 0 {
                    return offer.refuse(SubmitBlock::QueueFull);
                }
                self.0 -= 1;
                offer.submit_with(|effect: OwnedEffect| {
                    assert!(
                        matches!(
                            effect.effect(),
                            Effect::EmitFrame {
                                frame: OutboundFrame::Pingresp,
                                ..
                            }
                        ),
                        "{effect:?}"
                    );
                    SubmitResult::Accepted
                })
            }
        }
        let held = runtime.owner.outbox().len();
        let _ = runtime.owner.dispatch(&mut TakeAllBut(held - 1));
        assert_eq!(runtime.owner.outbox().len(), 1, "{mode:?}");
        // One effect is handed on, with no frame report: the release must
        // be submitted.
        runtime.test_controls.hold_effects = false;
        runtime.dispatch().unwrap();
        for _ in 0..4 {
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
        }
        let submitted = runtime
            .owner
            .exchange(releaser_session, InboundPacketId::new(7).unwrap())
            .map(|(_, phase)| phase);
        assert_ne!(
            submitted,
            Some(ExchangePhase::ReleaseRequested),
            "{mode:?}: one effect returned did not submit the release; {}",
            runtime.rest_report()
        );
        let frames = serve_frames(
            runtime,
            &mut [&mut releaser_client, &mut waiter_client],
            Duration::from_secs(3),
            |frames| has(&frames[0], 0x70, 7) && has(&frames[1], 0x50, 8),
        );
        let report = format!(
            "{mode:?}: phase at the PUBREL {phase:?}; releaser {:?}, waiter {:?}; peers: releaser {}, waiter {}; {} deferred; {}",
            frames[0],
            frames[1],
            runtime.peers.contains_key(&releaser),
            runtime.peers.contains_key(&waiter),
            runtime.deferred_inputs.len(),
            runtime.rest_report()
        );
        assert!(has(&frames[0], 0x70, 7), "PUBCOMP: {report}");
        assert!(has(&frames[1], 0x50, 8), "PUBREC: {report}");
        assert!(runtime.peers.contains_key(&releaser), "{report}");
        assert!(runtime.peers.contains_key(&waiter), "{report}");
        assert_eq!(
            phase,
            Some(ExchangePhase::ReleaseRequested),
            "the PUBREL was not consumed: {report}"
        );
    });
}

#[test]
fn direct_a_pubrel_without_effect_slots_passes_a_publication_waiting_for_its_slot() {
    a_pubrel_without_effect_slots_passes_a_publication_waiting_for_its_slot(Mode::Direct);
}

#[test]
fn threaded_a_pubrel_without_effect_slots_passes_a_publication_waiting_for_its_slot() {
    a_pubrel_without_effect_slots_passes_a_publication_waiting_for_its_slot(Mode::Threaded);
}
