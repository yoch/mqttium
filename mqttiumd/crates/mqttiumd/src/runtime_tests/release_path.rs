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
            crate::writer::StorageMode::Durable,
            128,
            |runtime, _, directory| test(runtime, directory),
        ),
        Mode::Threaded => with_runtime(128, test),
    }
}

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
    let (_, subscriber) = super::page_admission::subscriber(
        runtime,
        b"room-subscriber",
        8,
        SessionExpiry::Never,
        b'r',
    );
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
    let (releaser, mut releaser_client) =
        super::settled_wait::connected(runtime, client_id, expiry);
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

/// Releases the room while the answer of the release it lets the waiting
/// PUBREL start is held back (`hold_inbound_released`), as a writer whose
/// ordinary lane has not answered it yet holds it, and serves the runtime
/// until that answer is held: the release has committed, its answer not
/// applied.
fn release_the_room_holding_the_release(runtime: &mut Runtime<'_>) {
    runtime.hold_inbound_released = true;
    release_the_room(runtime);
    let deadline = Instant::now() + Duration::from_secs(5);
    while runtime.hold_inbound_released && Instant::now() < deadline {
        round(runtime, Instant::now());
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !runtime.hold_inbound_released,
        "the release never committed; {}",
        runtime.rest_report()
    );
}

/// Serves the runtime for `within`.
fn serve_for(runtime: &mut Runtime<'_>, within: Duration) {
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
        // One place of reply room is left, which the held answer takes.
        runtime.limits.in_flight = WRITER_INPUTS - 1;
        assert_eq!(
            runtime.reply_room(),
            0,
            "{mode:?}: {}",
            runtime.rest_report()
        );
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

/// The durable inbound record of `session`'s exchange 7, read from the
/// store, once `ready` holds for the store's state.
fn durable_exchange_once(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    session: SessionId,
    ready: impl Fn(&mqttiumd_store_api::DurableState) -> bool,
) -> Option<mqttiumd_store_api::InboundRecord> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        round(runtime, Instant::now());
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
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
        runtime.limits.in_flight = WRITER_INPUTS - 1;
        assert_eq!(runtime.reply_room(), 0, "{}", runtime.rest_report());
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
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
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
        runtime.limits.in_flight = WRITER_INPUTS - 1;
        assert_eq!(runtime.reply_room(), 0, "{}", runtime.rest_report());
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
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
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
        runtime.limits.in_flight = WRITER_INPUTS - 1;
        assert_eq!(
            runtime.reply_room(),
            0,
            "{mode:?}: {}",
            runtime.rest_report()
        );
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            runtime.deferred_releases.len(),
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

/// The PUBREL of `releaser`'s exchange 7 stepped on the owner as the
/// runtime steps it (its release noted for the connection's close), its
/// release then fenced by a real resolution that reaches the store first
/// (`fenced_release`). Returns the instant the fence's answer was applied
/// and the deadline it armed: the owner's retry, one resolution delay later.
fn fenced_pubrel(runtime: &mut Runtime<'_>, releaser: ConnectionGeneration) -> (Instant, Instant) {
    let packet_id = InboundPacketId::new(7).unwrap();
    let source = runtime.peers.get_mut(&releaser).unwrap();
    source.ingress += 1;
    let mut input = Input::Packet {
        connection: releaser,
        ingress_order: source.ingress,
        packet: InboundPacket::Pubrel { packet_id },
    };
    let deadline = Instant::now() + PATIENCE;
    loop {
        match runtime.owner.step(
            input,
            TurnGrant {
                work_limit: WorkUnits::new(65536),
            },
        ) {
            StepOutcome::Applied { .. } => break,
            StepOutcome::NeedCapacity { input: back, .. } if Instant::now() < deadline => {
                input = back;
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            outcome => panic!("{outcome:?}"),
        }
    }
    runtime.note_release(releaser, packet_id);
    let before: Vec<_> = runtime.timers.keys().copied().collect();
    let fenced_at = Instant::now();
    super::fenced_release::fence_pending_release(runtime);
    let applied_at = Instant::now();
    assert!(
        super::fenced_release::pending_release(runtime).is_none(),
        "the fenced release is issued again at once"
    );
    let retries: Vec<Instant> = runtime
        .timers
        .iter()
        .filter(|(token, _)| !before.contains(token))
        .map(|(_, due)| *due)
        .collect();
    let Some(retry) = retries.iter().max().copied() else {
        panic!("the fence armed no deadline");
    };
    // One resolution delay (the owner's, ten seconds) after the fence.
    assert!(
        retry >= fenced_at + Duration::from_secs(9)
            && retry <= applied_at + Duration::from_millis(10_050),
        "the retry is due {:?} after the fence",
        retry.saturating_duration_since(fenced_at)
    );
    (applied_at, retry)
}

/// Serves the runtime with its deadlines due at `now` for `within` of
/// real time, or until `done` holds; whether it held.
fn serve_at(
    runtime: &mut Runtime<'_>,
    now: Instant,
    within: Duration,
    done: impl Fn(&mut Runtime<'_>) -> bool,
) -> bool {
    let deadline = Instant::now() + within;
    loop {
        round(runtime, now);
        if done(runtime) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// Whether the store has committed the detach of `session`.
fn detached(directory: &Path, session: SessionId) -> bool {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .sessions
        .get(&session)
        .is_some_and(|record| record.detached.is_some())
}

/// The release a PUBREL started, fenced by the store, makes the close of
/// its connection wait for the owner's retry: a releaser whose session
/// expires an hour after its connection ends has its exchange at PUBREC;
/// its PUBREL's release is fenced, then it sends a normal DISCONNECT. The
/// deadlines are scripted: until the retry's deadline (one resolution
/// delay after the fence's answer was applied) nothing commits the
/// detach, however long the runtime is served; at that deadline the
/// release is issued again, commits, and the detach follows with the
/// exchange released in the store. The close's wait is therefore bounded
/// by one resolution delay after the fence, plus the retry's commit.
#[test]
fn a_disconnect_behind_a_release_the_store_fenced_waits_one_resolution_delay() {
    with_runtime(128, |runtime, directory| {
        let (releaser, _releaser_client, session) = at_pubrec(
            runtime,
            Mode::Threaded,
            b"fenced-disconnect",
            SessionExpiry::After(3600),
        );
        let (_, retry) = fenced_pubrel(runtime, releaser);
        runtime.packet(releaser, 0xe0, Vec::new()).unwrap();
        // Served with the clock short of the retry: the close waits.
        let before = retry - Duration::from_millis(1);
        let early = serve_at(runtime, before, Duration::from_millis(300), |_| {
            detached(directory, session)
        });
        assert!(
            !early,
            "the detach committed before the fenced release was retried"
        );
        assert!(
            runtime.release_outstanding(releaser),
            "the close no longer waits; {}",
            runtime.rest_report()
        );
        // At the retry's deadline: the release, then the detach.
        let done = serve_at(runtime, retry, Duration::from_secs(5), |_| {
            detached(directory, session)
        });
        assert!(
            done,
            "the detach did not follow the retry; {}",
            runtime.rest_report()
        );
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(
            state
                .inbound
                .get(&(session, InboundPacketId::new(7).unwrap())),
            None,
            "the detach committed with the exchange at AwaitPubrel"
        );
    });
}

/// The same with a takeover: the client connects again on a new socket
/// once its release is fenced. Its old transport closes, but the new
/// connection has no CONNACK while the clock is short of the retry's
/// deadline; at that deadline the release commits, then the session is
/// resumed (CONNACK with Session Present) with the exchange released in
/// the store.
#[test]
fn a_takeover_behind_a_release_the_store_fenced_waits_one_resolution_delay() {
    with_runtime(128, |runtime, directory| {
        let (releaser, _releaser_client, session) = at_pubrec(
            runtime,
            Mode::Threaded,
            b"fenced-takeover",
            SessionExpiry::Never,
        );
        let (_, retry) = fenced_pubrel(runtime, releaser);
        let (successor, mut successor_client) = peer(runtime);
        runtime
            .connect(successor, connect_packet(b"fenced-takeover"))
            .unwrap();
        let before = retry - Duration::from_millis(1);
        let closed = serve_at(runtime, before, Duration::from_secs(5), |r| {
            !r.peers.contains_key(&releaser)
        });
        assert!(closed, "the old transport closed");
        let mut frames = Vec::new();
        serve_at(runtime, before, Duration::from_millis(300), |_| false);
        frames.extend(super::page_admission::received(&mut successor_client));
        assert!(
            !frames.iter().any(|(kind, _)| *kind == 0x20),
            "the takeover completed before the fenced release was retried: {frames:?}"
        );
        assert!(
            runtime.release_outstanding(releaser),
            "the takeover no longer waits; {}",
            runtime.rest_report()
        );
        let frames = serve_frames_at(
            runtime,
            retry,
            &mut successor_client,
            Duration::from_secs(5),
        );
        let connack = frames.iter().find(|(kind, _)| *kind == 0x20);
        assert_eq!(
            connack.map(|(_, body)| body[..2].to_vec()),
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
            "the takeover committed with the exchange at AwaitPubrel"
        );
    });
}

/// The frames `client` reads while the runtime is served with its
/// deadlines due at `now`, until a CONNACK or `within` elapsed.
fn serve_frames_at(
    runtime: &mut Runtime<'_>,
    now: Instant,
    client: &mut TcpStream,
    within: Duration,
) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    let deadline = Instant::now() + within;
    while !frames.iter().any(|(kind, _): &(u8, Vec<u8>)| *kind == 0x20)
        && Instant::now() < deadline
    {
        round(runtime, now);
        frames.extend(super::page_admission::received(client));
        thread::sleep(Duration::from_millis(1));
    }
    frames
}
