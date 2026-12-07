//! The release of an inbound QoS 2 exchange (a PUBREL) that finds no room
//! for its answer waits on a path of its own: no deferred publication
//! stops it, and it is applied, in its connection's order, before the
//! close of that connection, a DISCONNECT's or a takeover's, reaches the
//! session.
use super::business_room::{Mode, round, with_exchanges};
use super::*;

/// Serves the runtime until `done` holds for the frames each client read,
/// or `within` elapsed; returns those frames.
fn serve_frames(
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

fn has(frames: &[(u8, Vec<u8>)], kind: u8, id: u8) -> bool {
    frames
        .iter()
        .any(|(first, body)| *first == kind && body.get(..2) == Some(&[0, id][..]))
}

/// Major: a deferred publication must not block the PUBREL that frees its
/// slot. One exchange slot, and the reply room of business answers is
/// brought to one place, which a delivery's start answer the test holds
/// back occupies. A releaser's exchange holds the slot at PUBREC; a
/// second client's QoS 2 PUBLISH waits for that slot; then the releaser's
/// PUBREL finds no room for its answer. Only the room is released (the
/// held answer is put back): the PUBCOMP and the waiting publication's
/// PUBREC must arrive before either connection closes, well within the
/// capacity wait (`CAPACITY_WAIT`) that would close the waiting publisher.
/// Brings the reply room of business answers to one place and has a
/// delivery's start answer, held back by the test, take it: a subscriber
/// of `r` and a publisher, whose expiring publication is acknowledged.
fn hold_the_last_reply_place(runtime: &mut Runtime<'_>, mode: Mode) -> (TcpStream, TcpStream) {
    let (_, subscriber) =
        super::page_admission::subscriber(runtime, b"room-subscriber", 8, SessionExpiry::Never, b'r');
    let (publisher, mut publisher_client) = connected(runtime, b"room-publisher");
    // A publication that expires: its delivery's start is stored, and the
    // answer of that command is held back.
    runtime.hold_delivery_started = true;
    runtime
        .packet(
            publisher,
            0x32,
            vec![0, 1, b'r', 0, 1, 5, 0x02, 0, 0, 0, 60, b'v'],
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut frames = Vec::new();
    while !(has(&frames, 0x40, 1) && !runtime.held_results.is_empty()) && Instant::now() < deadline
    {
        round(runtime, Instant::now());
        frames.extend(super::page_admission::received(&mut publisher_client));
        thread::sleep(Duration::from_millis(1));
    }
    assert!(has(&frames, 0x40, 1), "{mode:?}: no PUBACK");
    assert_eq!(runtime.held_results.len(), 1, "{mode:?}: no answer held");
    (subscriber, publisher_client)
}

/// A client whose session expires as `expiry` says, and whose QoS 2
/// exchange 7 reaches PUBREC.
fn at_pubrec(
    runtime: &mut Runtime<'_>,
    mode: Mode,
    client_id: &[u8],
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream, SessionId) {
    let (releaser, mut releaser_client) = super::settled_wait::connected(runtime, client_id, expiry);
    let session = runtime.sessions[client_id].id;
    runtime.packet(releaser, 0x34, publish_body(7)).unwrap();
    let frames = serve_frames(
        runtime,
        &mut [&mut releaser_client],
        Duration::from_secs(5),
        |frames| has(&frames[0], 0x50, 7),
    );
    assert!(has(&frames[0], 0x50, 7), "{mode:?}: no PUBREC");
    (releaser, releaser_client, session)
}

/// Puts back the answer the test held: its disposition returns the room.
fn release_the_room(runtime: &mut Runtime<'_>) {
    for held in std::mem::take(&mut runtime.held_results) {
        runtime.queue(held).unwrap();
    }
}

fn a_pubrel_without_reply_room_passes_a_publication_waiting_for_its_slot(mode: Mode) {
    with_exchanges(mode, 1, |runtime| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        // The releaser's exchange takes the one slot and reaches PUBREC.
        let (releaser, mut releaser_client, releaser_session) =
            at_pubrec(runtime, mode, b"slot-releaser", SessionExpiry::Never);
        // One place of reply room is left, which the held answer takes.
        runtime.limits.in_flight = WRITER_INPUTS - 1;
        assert_eq!(runtime.reply_room(), 0, "{mode:?}: {}", runtime.rest_report());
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
            Some(ExchangePhase::AwaitPubrel),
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
