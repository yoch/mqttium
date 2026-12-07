//! A release the client supplied (its PUBREL) and the broker still owes,
//! held at each of its stages: requested and not yet submitted, committed
//! with its answer not yet applied, fenced by the store and issued again.
//! Whatever closes its connection meanwhile (a DISCONNECT, a takeover, a
//! lost transport followed by a new CONNECT, the process shutdown, a
//! restart), the close and the successor's open wait for the release's
//! disposition, and the durable state and the successor's wire show it.
//! Both writers wherever the scenario does not script the store itself.
use super::business_room::{Mode, round, with_exchanges};
use super::release_path::{
    at_pubrec, has, hold_the_last_reply_place, release_the_room,
    release_the_room_holding_the_release, serve_for, serve_frames,
};
use super::*;
use mqttiumd_contract::effects::InboundPhase;
use mqttiumd_contract::outcome::RejectReason;

/// The requested releases of the owner: PUBRELs it recorded and has not
/// submitted.
fn requested(runtime: &Runtime<'_>) -> usize {
    runtime.owner.releases_requested()
}

/// Runs `test` on `mode`'s writer over a durable store with `max_exchanges`
/// exchange slots, with the directory of that store (`store.sqlite`).
fn with_store(mode: Mode, max_exchanges: u32, test: impl FnOnce(&mut Runtime<'_>, &Path)) {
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

fn inspect(directory: &Path) -> mqttiumd_store_api::DurableState {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap()
}

/// The durable inbound record of `session`'s exchange 7.
fn record(directory: &Path, session: SessionId) -> Option<mqttiumd_store_api::InboundRecord> {
    inspect(directory)
        .inbound
        .get(&(session, InboundPacketId::new(7).unwrap()))
        .cloned()
}

fn at_await_pubrel(directory: &Path, session: SessionId) -> bool {
    record(directory, session).is_some_and(|record| record.phase == InboundPhase::AwaitPubrel)
}

/// Whether the store has committed the detach of `session`.
fn detached(directory: &Path, session: SessionId) -> bool {
    inspect(directory)
        .sessions
        .get(&session)
        .is_some_and(|record| record.detached.is_some())
}

/// No reply room is left to business answers: the last place is held.
fn no_reply_room(runtime: &mut Runtime<'_>, mode: Mode) {
    runtime.limits.in_flight = WRITER_INPUTS - 1;
    assert_eq!(
        runtime.reply_room(),
        0,
        "{mode:?}: {}",
        runtime.rest_report()
    );
}

fn connack(frames: &[(u8, Vec<u8>)]) -> Option<Vec<u8>> {
    frames
        .iter()
        .find(|(kind, _)| *kind == 0x20)
        .map(|(_, body)| body.clone())
}

/// Serves the runtime until `generation`'s peer is gone.
fn until_gone(runtime: &mut Runtime<'_>, generation: ConnectionGeneration, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while runtime.peers.contains_key(&generation) && Instant::now() < deadline {
        round(runtime, Instant::now());
        thread::sleep(Duration::from_millis(1));
    }
    assert!(!runtime.peers.contains_key(&generation), "{what}");
}

/// Whether the close condition of `generation` holds.
fn settled(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime.generation_settled(generation)
}

/// What closes the releasing connection.
#[derive(Clone, Copy, Debug)]
enum Close {
    /// A normal DISCONNECT; the session expires an hour later.
    Disconnect,
    /// A CONNECT of the same client on a new socket while the releasing
    /// connection is open.
    Takeover,
    /// The releasing transport is lost, then the client connects again.
    LostThenReconnect,
}

/// While the release is held, served for 300 ms: the releasing
/// connection's close condition does not hold, the session is not
/// detached, the successor (if any) has no CONNACK, the Will barrier's
/// retry is never due, and the coordinator reaches a wait of positive
/// duration (it sleeps; it does not spin).
fn while_held(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    session: SessionId,
    releaser: ConnectionGeneration,
    successor: Option<&mut TcpStream>,
    label: &str,
) {
    let mut frames = Vec::new();
    let mut barrier_due = 0;
    let until = Instant::now() + Duration::from_millis(300);
    let mut successor = successor;
    while Instant::now() < until {
        round(runtime, Instant::now());
        let now = Instant::now();
        barrier_due += usize::from(
            runtime
                .scalar_due_of(super::super::scalar_deadlines::Scalar::WillBarrier, now)
                .is_some_and(|at| at <= now),
        );
        if let Some(client) = successor.as_deref_mut() {
            frames.extend(super::page_admission::received(client));
        }
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        !settled(runtime, releaser),
        "{label}: the close condition holds; {}",
        runtime.rest_report()
    );
    assert!(
        !detached(directory, session),
        "{label}: the detach committed"
    );
    assert!(
        connack(&frames).is_none(),
        "{label}: the successor opened: {frames:?}"
    );
    assert_eq!(barrier_due, 0, "{label}: the barrier's retry was due");
    super::settled_wait::passes_until_wait(runtime);
}

/// A releaser's exchange 7 at PUBREC, its PUBREL recorded for want of
/// reply room, then its connection closed by `close`. Held before
/// submission: the durable exchange stays at AwaitPubrel and nothing
/// closes. Held after its commit, the answer not applied: the exchange is
/// released in the store, and still nothing closes. Once the answer is
/// applied: the detach commits, or the successor has its CONNACK with
/// Session Present, the exchange released; on the successor's wire no
/// frame of the exchange follows, and a PUBREL it sends again is answered
/// by a PUBCOMP with Packet Identifier not found.
fn a_held_release_holds_the_close(mode: Mode, close: Close) {
    with_store(mode, 128, |runtime, directory| {
        let label = format!("{mode:?}, {close:?}");
        let _clients = hold_the_last_reply_place(runtime, mode);
        let expiry = match close {
            Close::Disconnect => SessionExpiry::After(3600),
            Close::Takeover | Close::LostThenReconnect => SessionExpiry::Never,
        };
        let (releaser, _releaser_client, session) = at_pubrec(runtime, mode, b"held-close", expiry);
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        let mut successor = None;
        match close {
            Close::Disconnect => {
                runtime.packet(releaser, 0xe0, Vec::new()).unwrap();
                until_gone(runtime, releaser, "the transport closed");
            }
            Close::Takeover => {
                let (generation, client) = peer(runtime);
                runtime
                    .connect(generation, connect_packet(b"held-close"))
                    .unwrap();
                successor = Some((generation, client));
                until_gone(runtime, releaser, "the old transport closed");
            }
            Close::LostThenReconnect => {
                runtime.close(releaser, "transport_error").unwrap();
                until_gone(runtime, releaser, "the transport closed");
                serve_for(runtime, Duration::from_millis(50));
                let (generation, client) = peer(runtime);
                runtime
                    .connect(generation, connect_packet(b"held-close"))
                    .unwrap();
                successor = Some((generation, client));
            }
        }
        // Requested, not submitted.
        assert!(
            at_await_pubrel(directory, session),
            "{label}: {:?}",
            record(directory, session)
        );
        while_held(
            runtime,
            directory,
            session,
            releaser,
            successor.as_mut().map(|(_, client)| client),
            &format!("{label}, requested"),
        );
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        assert!(at_await_pubrel(directory, session), "{label}");
        // Committed, its answer held.
        release_the_room_holding_the_release(runtime);
        assert_eq!(
            record(directory, session),
            None,
            "{label}: the release committed"
        );
        while_held(
            runtime,
            directory,
            session,
            releaser,
            successor.as_mut().map(|(_, client)| client),
            &format!("{label}, committed"),
        );
        release_the_room(runtime);
        match successor {
            None => {
                let deadline = Instant::now() + Duration::from_secs(5);
                while !detached(directory, session) && Instant::now() < deadline {
                    round(runtime, Instant::now());
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    detached(directory, session),
                    "{label}: no detach; {}",
                    runtime.rest_report()
                );
                assert_eq!(record(directory, session), None, "{label}");
            }
            Some((generation, mut client)) => {
                let frames = serve_frames(
                    runtime,
                    &mut [&mut client],
                    Duration::from_secs(5),
                    |frames| connack(&frames[0]).is_some(),
                );
                assert_eq!(
                    connack(&frames[0]).map(|body| body[..2].to_vec()),
                    Some(vec![1, 0]),
                    "{label}: the session is resumed: {frames:?}; {}",
                    runtime.rest_report()
                );
                assert_eq!(record(directory, session), None, "{label}");
                let after = serve_frames(
                    runtime,
                    &mut [&mut client],
                    Duration::from_millis(200),
                    |_| false,
                );
                assert!(
                    !after[0]
                        .iter()
                        .any(|(_, body)| body.get(..2) == Some(&[0, 7][..])),
                    "{label}: a frame of the released exchange: {after:?}"
                );
                runtime.packet(generation, 0x62, vec![0, 7]).unwrap();
                let answer = serve_frames(
                    runtime,
                    &mut [&mut client],
                    Duration::from_secs(5),
                    |frames| has(&frames[0], 0x70, 7),
                );
                let pubcomp = answer[0]
                    .iter()
                    .find(|(kind, _)| *kind == 0x70)
                    .map(|(_, body)| body.clone());
                assert_eq!(pubcomp, Some(vec![0, 7, 0x92]), "{label}: {answer:?}");
            }
        }
    });
}

#[test]
fn direct_a_held_release_holds_the_disconnect() {
    a_held_release_holds_the_close(Mode::Direct, Close::Disconnect);
}

#[test]
fn threaded_a_held_release_holds_the_disconnect() {
    a_held_release_holds_the_close(Mode::Threaded, Close::Disconnect);
}

#[test]
fn direct_a_held_release_holds_the_takeover() {
    a_held_release_holds_the_close(Mode::Direct, Close::Takeover);
}

#[test]
fn threaded_a_held_release_holds_the_takeover() {
    a_held_release_holds_the_close(Mode::Threaded, Close::Takeover);
}

#[test]
fn direct_a_held_release_holds_a_reconnect_after_a_lost_transport() {
    a_held_release_holds_the_close(Mode::Direct, Close::LostThenReconnect);
}

#[test]
fn threaded_a_held_release_holds_a_reconnect_after_a_lost_transport() {
    a_held_release_holds_the_close(Mode::Threaded, Close::LostThenReconnect);
}

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

/// The release command the owner's box holds, not yet dispatched.
fn pending_release(runtime: &Runtime<'_>) -> Option<(EffectId, OperationId)> {
    runtime
        .owner
        .outbox()
        .pending()
        .find_map(|pending| match pending.effect() {
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::ReleaseInbound(_)) =>
            {
                Some((pending.id(), command.recipe.operation()))
            }
            _ => None,
        })
}

/// A real resolution reaches the threaded writer before the release's
/// `Persist`: its durable fence proves that the release never executed.
/// Its answer is applied.
fn fence_pending_release(runtime: &mut Runtime<'_>) {
    let (effect, operation) = pending_release(runtime).expect("a release waits in the box");
    runtime
        .writer
        .threaded_mut()
        .control_sender
        .send(ControlRequest::Lifecycle(
            OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
            crate::writer::ReplyPermit::none(),
        ))
        .unwrap();
    let ControlResponse::Lifecycle { reply, .. } = next_control_reply(runtime) else {
        panic!("actual writer fence result")
    };
    assert_eq!(
        reply,
        StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
    );
    runtime
        .queue(Input::StoreResult {
            effect,
            operation,
            reply,
        })
        .unwrap();
    runtime
        .drain_inputs()
        .expect("a fenced release stops nothing");
}

/// The PUBREL of `releaser`'s exchange 7 stepped on the owner, its release
/// then fenced by a real resolution that reaches the store first. Returns
/// the deadline the fence armed: the owner's retry, one resolution delay
/// (ten seconds) after the fence.
fn fenced_pubrel(runtime: &mut Runtime<'_>, releaser: ConnectionGeneration) -> Instant {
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
        match runtime.owner.step(input, TURN) {
            StepOutcome::Applied { .. } => break,
            StepOutcome::NeedCapacity { input: back, .. } if Instant::now() < deadline => {
                input = back;
                pump(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            outcome => panic!("{outcome:?}"),
        }
    }
    let before: Vec<_> = runtime.timers.keys().copied().collect();
    let fenced_at = Instant::now();
    fence_pending_release(runtime);
    let applied_at = Instant::now();
    assert!(
        pending_release(runtime).is_none(),
        "the fenced release is issued again at once"
    );
    let retry = runtime
        .timers
        .iter()
        .filter(|(token, _)| !before.contains(token))
        .map(|(_, due)| *due)
        .max()
        .expect("the fence armed no deadline");
    assert!(
        retry >= fenced_at + Duration::from_secs(9)
            && retry <= applied_at + Duration::from_millis(10_050),
        "the retry is due {:?} after the fence",
        retry.saturating_duration_since(fenced_at)
    );
    retry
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

/// A release fenced by the store makes the close of its connection wait
/// for the owner's retry. The deadlines are scripted (threaded writer,
/// the fence a real resolution): short of the retry's deadline nothing
/// closes, however long the runtime is served, and the exchange stays at
/// AwaitPubrel in the store; at that deadline the release is issued
/// again, commits, and the close follows with the exchange released. A
/// DISCONNECT, then a takeover (the successor's CONNACK with Session
/// Present, nothing of the exchange on its wire).
fn a_close_behind_a_fenced_release_waits_for_its_reissue(close: Close) {
    with_runtime(128, |runtime, directory| {
        let expiry = match close {
            Close::Disconnect => SessionExpiry::After(3600),
            _ => SessionExpiry::Never,
        };
        let (releaser, _releaser_client, session) =
            at_pubrec(runtime, Mode::Threaded, b"fenced-close", expiry);
        let retry = fenced_pubrel(runtime, releaser);
        let before = retry - Duration::from_millis(1);
        let mut successor = None;
        match close {
            Close::Disconnect => runtime.packet(releaser, 0xe0, Vec::new()).unwrap(),
            _ => {
                let (generation, client) = peer(runtime);
                runtime
                    .connect(generation, connect_packet(b"fenced-close"))
                    .unwrap();
                successor = Some((generation, client));
            }
        }
        let gone = serve_at(runtime, before, Duration::from_secs(5), |r| {
            !r.peers.contains_key(&releaser)
        });
        assert!(gone, "{close:?}: the transport closed");
        let early = serve_at(runtime, before, Duration::from_millis(300), |_| false);
        assert!(!early);
        assert!(!detached(directory, session), "{close:?}: detached early");
        assert!(
            !settled(runtime, releaser),
            "{close:?}: the close no longer waits; {}",
            runtime.rest_report()
        );
        assert!(at_await_pubrel(directory, session), "{close:?}");
        if let Some((_, client)) = successor.as_mut() {
            let frames = super::page_admission::received(client);
            assert!(
                connack(&frames).is_none(),
                "{close:?}: the takeover completed before the reissue: {frames:?}"
            );
        }
        match successor {
            None => {
                let done = serve_at(runtime, retry, Duration::from_secs(5), |_| {
                    detached(directory, session)
                });
                assert!(
                    done,
                    "{close:?}: no detach after the retry; {}",
                    runtime.rest_report()
                );
            }
            Some((_, mut client)) => {
                let mut frames = Vec::new();
                let deadline = Instant::now() + Duration::from_secs(5);
                while connack(&frames).is_none() && Instant::now() < deadline {
                    round(runtime, retry);
                    frames.extend(super::page_admission::received(&mut client));
                    thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(
                    connack(&frames).map(|body| body[..2].to_vec()),
                    Some(vec![1, 0]),
                    "{close:?}: {frames:?}; {}",
                    runtime.rest_report()
                );
                serve_at(runtime, retry, Duration::from_millis(200), |_| false);
                frames.extend(super::page_admission::received(&mut client));
                assert!(
                    !frames
                        .iter()
                        .any(|(_, body)| body.get(..2) == Some(&[0, 7][..])),
                    "{close:?}: a frame of the released exchange: {frames:?}"
                );
            }
        }
        assert_eq!(record(directory, session), None, "{close:?}");
    });
}

#[test]
fn a_disconnect_behind_a_fenced_release_waits_for_its_reissue() {
    a_close_behind_a_fenced_release_waits_for_its_reissue(Close::Disconnect);
}

#[test]
fn a_takeover_behind_a_fenced_release_waits_for_its_reissue() {
    a_close_behind_a_fenced_release_waits_for_its_reissue(Close::Takeover);
}

/// The process shuts down while a PUBREL is recorded, not submitted.
/// Within its deadline (the room returned as shutdown starts): the release
/// commits, then the detach, and shutdown completes. Past its deadline
/// (the room never returned): shutdown reports `shutdown_incomplete` no
/// earlier than its budget, the exchange at AwaitPubrel and the session
/// not detached in the store, no PUBCOMP sent.
fn shutdown_with_a_requested_release(mode: Mode, room_returned: bool) {
    with_store(mode, 128, |runtime, directory| {
        let label = format!("{mode:?}, room returned {room_returned}");
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (releaser, mut client, session) =
            at_pubrec(runtime, mode, b"shutdown-held", SessionExpiry::After(3600));
        no_reply_room(runtime, mode);
        runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        if room_returned {
            release_the_room(runtime);
            let stopped = runtime.shutdown_sessions(Duration::from_secs(10));
            assert!(stopped.is_ok(), "{label}: shutdown {stopped:?}");
            assert_eq!(requested(runtime), 0, "{label}");
            assert_eq!(record(directory, session), None, "{label}");
            assert!(detached(directory, session), "{label}");
        } else {
            let budget = Duration::from_millis(500);
            let started = Instant::now();
            let stopped = runtime.shutdown_sessions(budget);
            assert!(
                format!("{stopped:?}").contains("shutdown_incomplete"),
                "{label}: shutdown {stopped:?}"
            );
            assert!(started.elapsed() >= budget, "{label}");
            assert_eq!(requested(runtime), 1, "{label}");
            assert!(at_await_pubrel(directory, session), "{label}");
            assert!(!detached(directory, session), "{label}");
            let frames = super::page_admission::received(&mut client);
            assert!(!has(&frames, 0x70, 7), "{label}: PUBCOMP sent: {frames:?}");
        }
    });
}

#[test]
fn direct_shutdown_completes_once_a_requested_release_commits() {
    shutdown_with_a_requested_release(Mode::Direct, true);
}

#[test]
fn threaded_shutdown_completes_once_a_requested_release_commits() {
    shutdown_with_a_requested_release(Mode::Threaded, true);
}

#[test]
fn direct_shutdown_past_its_deadline_leaves_a_requested_release_owed() {
    shutdown_with_a_requested_release(Mode::Direct, false);
}

#[test]
fn threaded_shutdown_past_its_deadline_leaves_a_requested_release_owed() {
    shutdown_with_a_requested_release(Mode::Threaded, false);
}

/// The broker stops (no shutdown) while a PUBREL is held, then restarts
/// on the same store. Before the commit (the request recorded): the
/// exchange is recovered at AwaitPubrel, and the resumed client's
/// repeated PUBREL completes it (PUBCOMP Success, the exchange released).
/// After the commit (its answer held): the exchange is released, and the
/// repeated PUBREL is answered with Packet Identifier not found.
fn a_restart_with_a_held_release(committed: bool) {
    let directory = Directory::new();
    let clock = || TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap()));
    let mut session = None;
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            let _clients = hold_the_last_reply_place(runtime, Mode::Threaded);
            let (releaser, _client, id) =
                at_pubrec(runtime, Mode::Threaded, b"restarted", SessionExpiry::Never);
            session = Some(id);
            no_reply_room(runtime, Mode::Threaded);
            runtime.packet(releaser, 0x62, vec![0, 7]).unwrap();
            for _ in 0..8 {
                round(runtime, Instant::now());
            }
            assert_eq!(requested(runtime), 1, "{}", runtime.rest_report());
            if committed {
                release_the_room_holding_the_release(runtime);
                assert_eq!(record(directory, id), None);
            } else {
                serve_for(runtime, Duration::from_millis(100));
                assert!(at_await_pubrel(directory, id));
            }
        },
    );
    let session = session.unwrap();
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            assert_eq!(
                runtime
                    .owner
                    .exchange(session, InboundPacketId::new(7).unwrap())
                    .map(|(_, phase)| phase),
                (!committed).then_some(ExchangePhase::AwaitPubrel),
                "committed {committed}"
            );
            assert_eq!(at_await_pubrel(directory, session), !committed);
            let (generation, mut client) = peer(runtime);
            runtime
                .connect(generation, connect_packet(b"restarted"))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            let (kind, body) = read_frame(&mut client);
            assert_eq!((kind, body[0]), (0x20, 1), "resumed: {body:?}");
            runtime.packet(generation, 0x62, vec![0, 7]).unwrap();
            let frames = serve_frames(
                runtime,
                &mut [&mut client],
                Duration::from_secs(5),
                |frames| has(&frames[0], 0x70, 7),
            );
            let pubcomp = frames[0]
                .iter()
                .find(|(kind, _)| *kind == 0x70)
                .map(|(_, body)| body.clone());
            let success = pubcomp
                .as_deref()
                .is_some_and(|body| body == [0, 7] || body.get(2) == Some(&0));
            if committed {
                assert_eq!(pubcomp, Some(vec![0, 7, 0x92]), "{frames:?}");
            } else {
                assert!(success, "PUBCOMP Success: {frames:?}");
            }
            assert_eq!(record(directory, session), None);
            assert_eq!(
                runtime
                    .owner
                    .exchange(session, InboundPacketId::new(7).unwrap()),
                None
            );
        },
    );
}

#[test]
fn a_restart_before_the_commit_recovers_the_exchange_awaiting_its_pubrel() {
    a_restart_with_a_held_release(false);
}

#[test]
fn a_restart_after_the_commit_recovers_the_exchange_released() {
    a_restart_with_a_held_release(true);
}

/// Three sessions' PUBRELs are recorded for want of reply room, and a
/// fourth client's three QoS 1 publications wait for the same room. One
/// place is returned: it serves, in turn, the three releases and the
/// three publications, none starved, no connection closed.
fn returned_room_serves_releases_and_ordinary_work(mode: Mode) {
    with_exchanges(mode, 128, |runtime| {
        let _clients = hold_the_last_reply_place(runtime, mode);
        let mut releasers = Vec::new();
        for name in [&b"fair-a"[..], b"fair-b", b"fair-c"] {
            releasers.push(at_pubrec(runtime, mode, name, SessionExpiry::Never));
        }
        let (publisher, mut publisher_client) = connected(runtime, b"fair-publisher");
        no_reply_room(runtime, mode);
        for (generation, _, _) in &releasers {
            runtime.packet(*generation, 0x62, vec![0, 7]).unwrap();
        }
        for id in 1..=3u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'o', 0, id, 0, b'v'])
                .unwrap();
        }
        for _ in 0..8 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 3, "{mode:?}: {}", runtime.rest_report());
        release_the_room(runtime);
        let [(_, a, _), (_, b, _), (_, c, _)] = &mut releasers[..] else {
            unreachable!()
        };
        let frames = serve_frames(
            runtime,
            &mut [a, b, c, &mut publisher_client],
            Duration::from_secs(5),
            |frames| {
                (0..3).all(|index| has(&frames[index], 0x70, 7))
                    && (1..=3).all(|id| has(&frames[3], 0x40, id))
            },
        );
        let report = || format!("{mode:?}: {frames:?}; {}", runtime.rest_report());
        for (index, seen) in frames[..3].iter().enumerate() {
            assert!(has(seen, 0x70, 7), "release {index}: {}", report());
        }
        for id in 1..=3 {
            assert!(has(&frames[3], 0x40, id), "PUBACK {id}: {}", report());
        }
        assert!(
            frames.iter().flatten().all(|(kind, _)| *kind != 0xe0),
            "{}",
            report()
        );
        for (generation, _, _) in &releasers {
            assert!(runtime.peers.contains_key(generation), "{}", report());
        }
        assert!(runtime.peers.contains_key(&publisher), "{}", report());
    });
}

#[test]
fn direct_returned_room_serves_releases_and_ordinary_work() {
    returned_room_serves_releases_and_ordinary_work(Mode::Direct);
}

#[test]
fn threaded_returned_room_serves_releases_and_ordinary_work() {
    returned_room_serves_releases_and_ordinary_work(Mode::Threaded);
}

/// Same identifier through the close: the exchange is at PUBREC; the
/// client sends its PUBLISH again, which the core cannot take (it waits,
/// deferred, for as long as the test runs), then its PUBREL, which waits
/// behind it, then a normal DISCONNECT. The close discards the deferred
/// PUBLISH of the closed connection: the PUBREL, its predecessor gone,
/// must still be applied, the release committed before the detach (no
/// record left at AwaitPubrel). Alone, then behind another client's
/// publication waiting for the one exchange slot the release frees: that
/// publication is then admitted (its PUBREC), its client still connected.
fn a_release_behind_its_discarded_publish_completes_at_the_close(
    mode: Mode,
    behind_a_waiter: bool,
) {
    let slots = if behind_a_waiter { 1 } else { 128 };
    with_store(mode, slots, |runtime, directory| {
        let label = format!("{mode:?}, behind a waiter {behind_a_waiter}");
        let (releaser, _client, session) =
            at_pubrec(runtime, mode, b"same-id-close", SessionExpiry::After(3600));
        let mut waiter = None;
        if behind_a_waiter {
            let (generation, client) = connected(runtime, b"same-id-waiter");
            runtime.packet(generation, 0x34, publish_body(8)).unwrap();
            for _ in 0..4 {
                round(runtime, Instant::now());
            }
            assert_eq!(
                runtime.deferred_inputs.len(),
                1,
                "{label}: {}",
                runtime.rest_report()
            );
            waiter = Some((generation, client));
        }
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
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        runtime.packet(releaser, 0xe0, Vec::new()).unwrap();
        until_gone(runtime, releaser, "the transport closed");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !detached(directory, session) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        let report = runtime.rest_report();
        runtime.force_result_slots = None;
        assert!(detached(directory, session), "{label}: no detach; {report}");
        assert_eq!(
            record(directory, session),
            None,
            "{label}: detached with the exchange at AwaitPubrel"
        );
        if let Some((generation, mut client)) = waiter {
            let frames = serve_frames(
                runtime,
                &mut [&mut client],
                Duration::from_secs(5),
                |frames| has(&frames[0], 0x50, 8),
            );
            assert!(has(&frames[0], 0x50, 8), "{label}: {frames:?}");
            assert!(runtime.peers.contains_key(&generation), "{label}");
        }
    });
}

#[test]
fn direct_a_release_behind_its_discarded_publish_completes_at_the_close() {
    a_release_behind_its_discarded_publish_completes_at_the_close(Mode::Direct, false);
}

#[test]
fn threaded_a_release_behind_its_discarded_publish_completes_at_the_close() {
    a_release_behind_its_discarded_publish_completes_at_the_close(Mode::Threaded, false);
}
