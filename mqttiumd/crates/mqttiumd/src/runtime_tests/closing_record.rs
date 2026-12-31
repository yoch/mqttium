//! The closing record of a connection generation: from the loss of its
//! transport to its logical retirement, the generation keeps the session
//! it was opened on and stays its Client Identifier's incumbent, whatever
//! the owner did to its binding; nothing of it waits deferred; and a
//! successor of the same Client Identifier opens only once its release is
//! resolved.
use super::business_room::{Mode, round};
use super::ends_take_their_turn::at_its_limit;
use super::release_close::{
    connack, detached, inspect, record, releases_committed, requested, until_gone, with_store,
};
use super::release_path::{
    at_pubrec, hold_the_last_reply_place, no_reply_room, release_the_room, serve_for, serve_frames,
};
use super::*;

/// The end of its client's input is taken with the clock read then. The clock
/// fails before the decision to close: nothing more is asked of it, and the end
/// keeps its facts. A decision with its own facts still fails with the clock.
#[test]
fn an_end_already_read_asks_nothing_more_of_the_clock() {
    use crate::session_time::{TimeError, testing::FakeClock};
    let sample = |tick| SessionClockReading {
        domain: [91; 32],
        tick,
        civil: 0,
    };
    let clock = Arc::new(FakeClock::new(sample(100)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let mut clients = Vec::new();
        for id in [&b"half-closed"[..], b"open"] {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(id)
            };
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            clients.push((generation, client));
        }
        let (half_closed, open) = (clients[0].0, clients[1].0);
        let end = CloseFacts::now("peer_closed", &runtime.clock).unwrap();
        let peer = runtime.peers.get_mut(&half_closed).unwrap();
        peer.cold_mut().input_end = Some(end);
        clock.fail(TimeError::ClockUnavailable);
        let mut latch = |of| runtime.latch_close_facts(of, "transport_closed", None);
        let facts = latch(half_closed).map_err(|error| error.code);
        let failed = latch(open).err().map(|error| error.code);
        clock.set(sample(200));
        assert_eq!(
            facts.map(|facts| facts.map(|facts| (facts.code, facts.observed_at))),
            Ok(Some((end.code, end.observed_at)))
        );
        assert_eq!(failed, Some("session_clock_unavailable"));
    });
}

/// Where the incumbent is when its successor connects.
#[derive(Clone, Copy, Debug)]
enum Incumbent {
    /// Still in the peer table, already unbound from its session by the
    /// owner's protocol close, whose close effect is not yet dispatched.
    Unbound,
    /// Its transport closed, its close not yet settled.
    Sealed,
}

/// Whether `generation` has an input in a lane or deferred.
fn holds_inputs(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .inputs
        .all()
        .chain(runtime.ack_inputs.iter())
        .chain(runtime.deferred_inputs.iter())
        .any(|input| input_connection(input) == Some(generation))
}

/// Serves the runtime for 300 ms while the incumbent's release is held:
/// the successor's Will barrier is never sent and its retry never due,
/// the successor has no CONNACK, the incumbent's session is neither
/// detached nor ended, and the coordinator reaches a wait.
fn successor_held(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    session: SessionId,
    successor: ConnectionGeneration,
    client: &mut TcpStream,
    label: &str,
) {
    let mut frames = Vec::new();
    let mut barrier_sent = false;
    let mut barrier_due = 0;
    let until = Instant::now() + Duration::from_millis(300);
    while Instant::now() < until {
        round(runtime, Instant::now());
        barrier_sent |= runtime
            .will_connects
            .get(&successor)
            .is_none_or(|pending| pending.awaiting);
        let now = Instant::now();
        barrier_due += usize::from(
            runtime
                .deadline_of(super::super::wait_bound::DeadlineSource::WillBarrier, now)
                .is_some_and(|at| at <= now),
        );
        frames.extend(super::page_admission::received(client));
        thread::sleep(Duration::from_millis(1));
    }
    let report = runtime.rest_report();
    assert!(
        !barrier_sent,
        "{label}: the successor's barrier was sent; {report}"
    );
    assert!(
        connack(&frames).is_none(),
        "{label}: the successor opened: {frames:?}; {report}"
    );
    assert_eq!(barrier_due, 0, "{label}: the barrier's retry was due");
    assert!(
        inspect(directory).sessions.contains_key(&session) && !detached(directory, session),
        "{label}: the incumbent's session was closed before its release; {report}"
    );
    assert_eq!(requested(runtime), 1, "{label}: {report}");
    super::settled_wait::passes_until_wait(runtime);
}

/// Structural witness 1, part A: a protocol close unbinds the incumbent
/// from its session in the owner before its transport is gone. A's
/// exchange 7 is at PUBREC; its PUBREL is recorded for want of reply
/// room; its PUBLISH of 7 then is a protocol error, which unbinds A. B
/// connects with A's Client Identifier while A is unbound but still in
/// the peer table (`Unbound`), or after A's transport closed (`Sealed`).
/// While the room is held, B's barrier is neither sent nor due, B has no
/// CONNACK and A's session is not detached. Once the room returns, the
/// release commits, then B opens the session with Session Present.
fn a_successor_waits_for_an_unbound_incumbent(mode: Mode, incumbent: Incumbent) {
    with_store(mode, 128, |runtime, directory| {
        let label = format!("{mode:?}, {incumbent:?}");
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (a, _a_client, session) =
            at_pubrec(runtime, mode, b"unbound-incumbent", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        runtime.packet(a, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        match incumbent {
            Incumbent::Unbound => {
                // The protocol error is applied; its close effect stays in
                // the core's box: A is unbound, its transport open.
                runtime.test_controls.hold_effects = true;
                runtime.packet(a, 0x3c, publish_body(7)).unwrap();
                runtime.drain_inputs().unwrap();
                assert_eq!(
                    runtime.owner.connection_of(session),
                    None,
                    "{label}: the protocol error unbinds A; {}",
                    runtime.rest_report()
                );
                assert!(runtime.peers.contains_key(&a), "{label}: A is gone");
            }
            Incumbent::Sealed => {
                runtime.packet(a, 0x3c, publish_body(7)).unwrap();
                until_gone(runtime, a, "the protocol error closed the transport");
                assert_eq!(runtime.owner.connection_of(session), None, "{label}");
            }
        }
        let (b, mut b_client) = peer(runtime);
        runtime
            .connect(b, connect_packet(b"unbound-incumbent"))
            .unwrap();
        runtime.test_controls.hold_effects = false;
        successor_held(runtime, directory, session, b, &mut b_client, &label);
        assert!(!runtime.peers.contains_key(&a), "{label}: A still open");
        release_the_room(runtime);
        // A wait, not a window: the release's commit, then B's open, two
        // durable commits a loaded disk stretches past seconds.
        let frames = serve_frames(runtime, &mut [&mut b_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "{label}: B resumes the session: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(record(directory, session), None, "{label}");
        assert_eq!(releases_committed(directory), 1, "{label}");
    });
}

#[test]
fn direct_a_successor_waits_for_an_incumbent_unbound_before_its_close() {
    a_successor_waits_for_an_unbound_incumbent(Mode::Direct, Incumbent::Unbound);
}

#[test]
fn threaded_a_successor_waits_for_an_incumbent_unbound_before_its_close() {
    a_successor_waits_for_an_unbound_incumbent(Mode::Threaded, Incumbent::Unbound);
}

#[test]
fn direct_a_successor_waits_for_an_unbound_incumbent_whose_transport_closed() {
    a_successor_waits_for_an_unbound_incumbent(Mode::Direct, Incumbent::Sealed);
}

#[test]
fn threaded_a_successor_waits_for_an_unbound_incumbent_whose_transport_closed() {
    a_successor_waits_for_an_unbound_incumbent(Mode::Threaded, Incumbent::Sealed);
}

/// Structural witness 2: a sealed generation never has a deferred input.
/// One exchange slot, which A's exchange 7 holds at PUBREC; no reply room.
/// A's queued inputs, not yet stepped when its transport is lost:
///
/// - `fresh`: a new QoS 2 PUBLISH of 2 (it needs the slot), the PUBREL of
///   2 behind it, then the PUBREL of 7;
/// - mirror: the PUBLISH of 7 again (a duplicate of the exchange at
///   PUBREC, which the core is made to refuse), then the PUBREL of 7.
///
/// After the close, nothing of A waits in a lane or deferred; the PUBREL
/// of 7 is recorded (the duplicate PUBLISH does not suppress it), exchange
/// 2 never exists, and B, connecting with A's Client Identifier, opens
/// with Session Present once the room returns, the release committed.
fn a_sealed_generation_never_defers(mode: Mode, fresh: bool) {
    with_store(mode, 1, |runtime, directory| {
        let label = format!("{mode:?}, fresh {fresh}");
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (a, _a_client, session) =
            at_pubrec(runtime, mode, b"sealed-cutoff", SessionExpiry::Never);
        no_reply_room(runtime, mode);
        if fresh {
            runtime.packet(a, 0x34, publish_body(2)).unwrap();
            runtime.packet(a, 0x62, vec![0, 2]).unwrap();
        } else {
            runtime.test_controls.force_result_slots = Some(|input: &Input| {
                matches!(
                    input,
                    Input::Packet {
                        packet: InboundPacket::Publish { packet_id: Some(id), .. },
                        ..
                    } if id.get() == 7
                )
            });
            runtime.packet(a, 0x3c, publish_body(7)).unwrap();
        }
        runtime.packet(a, 0x62, vec![0, 7]).unwrap();
        runtime.close(a, "transport_error").unwrap();
        at_its_limit(runtime, a);
        until_gone(runtime, a, "sealed at its limit");
        serve_for(runtime, Duration::from_millis(100));
        let report = runtime.rest_report();
        assert!(
            !holds_inputs(runtime, a),
            "{label}: an input of the sealed generation waits; {report}"
        );
        assert_eq!(requested(runtime), 1, "{label}: {report}");
        runtime.test_controls.force_result_slots = None;
        let (b, mut b_client) = peer(runtime);
        runtime
            .connect(b, connect_packet(b"sealed-cutoff"))
            .unwrap();
        successor_held(runtime, directory, session, b, &mut b_client, &label);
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
            "{label}: B resumes the session: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(record(directory, session), None, "{label}");
        assert!(
            !inspect(directory)
                .inbound
                .contains_key(&(session, InboundPacketId::new(2).unwrap())),
            "{label}: exchange 2 exists"
        );
        assert_eq!(
            runtime
                .owner
                .exchange(session, InboundPacketId::new(2).unwrap()),
            None,
            "{label}"
        );
        assert_eq!(releases_committed(directory), 1, "{label}");
    });
}

#[test]
fn direct_a_sealed_generation_never_defers_a_fresh_publication() {
    a_sealed_generation_never_defers(Mode::Direct, true);
}

#[test]
fn threaded_a_sealed_generation_never_defers_a_fresh_publication() {
    a_sealed_generation_never_defers(Mode::Threaded, true);
}

#[test]
fn direct_a_sealed_generation_never_defers_a_duplicate_publication() {
    a_sealed_generation_never_defers(Mode::Direct, false);
}

#[test]
fn threaded_a_sealed_generation_never_defers_a_duplicate_publication() {
    a_sealed_generation_never_defers(Mode::Threaded, false);
}

/// Two overlapping CONNECTs of one Client Identifier, the first's open
/// withheld (its Will barrier's answer held): the second waits behind it
/// with its barrier unsent, the coordinator sleeping until the second's
/// CONNECT deadline (no pass again and again), and the second, for which
/// nothing was done but wait, is answered Server busy and closed at the
/// first instant past that deadline.
#[test]
fn a_successor_behind_a_withheld_open_is_answered_busy_at_its_connect_deadline() {
    with_runtime(128, |runtime, _| {
        let _uncapped = super::scalar_waits::Uncapped::on();
        let _skips = super::scalar_waits::SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        super::scalar_waits::rest(runtime, &clock);
        let (a, _a_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(a);
        // No Keep Alive: the peers are made without a packet, and the
        // Keep Alive runs from the last packet received (or, with none,
        // from the runtime's start), which this test does not set.
        let connect = || codec::Connect {
            keep_alive: 0,
            ..connect_packet(b"withheld-open")
        };
        runtime.connect(a, connect()).unwrap();
        runtime.connect(b, connect()).unwrap();
        let patience = Instant::now() + PATIENCE;
        while runtime.test_controls.held_barrier.is_none() {
            assert!(Instant::now() < patience, "A's barrier was never answered");
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let due = runtime.peers[&b].connect_since(runtime.started) + CONNECT_DEADLINE;
        clock.advance(due - Duration::from_millis(1) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        let now = clock.now();
        assert!(
            runtime.peers.contains_key(&b),
            "B closed before its deadline"
        );
        assert!(
            runtime
                .will_connects
                .get(&b)
                .is_some_and(|pending| !pending.awaiting),
            "B's barrier was sent over A's outstanding open"
        );
        let until = super::scalar_waits::wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until > now && until <= due + Duration::from_millis(1)),
            "B's wait does not end at its deadline: {until:?}, now {now:?}, due {due:?}"
        );
        clock.advance(due - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime.peers.contains_key(&b),
            "B closed at, not past, its deadline"
        );
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime
                .peers
                .get(&b)
                .is_none_or(|peer| peer.closing().is_some()),
            "B is open past its deadline"
        );
        assert!(
            !runtime.will_connects.contains_key(&b),
            "B's waiter outlived its busy answer"
        );
        let patience = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&b) {
            assert!(Instant::now() < patience, "B was not closed");
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        b_client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut read = Vec::new();
        std::io::Read::read_to_end(&mut b_client, &mut read).unwrap();
        assert_eq!(read, [0x20, 3, 0, 0x89, 0], "B's answer, then the end");
    });
}

/// Three overlapping CONNECTs of one Client Identifier, A, B and C in
/// that order: each waits for every earlier one whose open is
/// outstanding, so they open in their order, each taking the one before
/// over: A and B read their CONNACK then DISCONNECT 0x8E, and no barrier
/// is sent while an earlier connection's open is outstanding, no CONNACK
/// while an earlier connection is open. C stays connected.
#[test]
fn three_overlapping_connects_of_one_client_open_in_their_order() {
    with_runtime(128, |runtime, _| {
        let mut clients: Vec<_> = (0..3).map(|_| peer(runtime)).collect();
        let generations: Vec<_> = clients.iter().map(|(generation, _)| *generation).collect();
        for generation in &generations {
            runtime
                .connect(*generation, connect_packet(b"three-overlap"))
                .unwrap();
        }
        let mut frames = vec![Vec::new(); 3];
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            for later in 1..3 {
                let sent = runtime
                    .will_connects
                    .get(&generations[later])
                    .is_none_or(|pending| pending.awaiting);
                let earlier_opening = runtime
                    .session_requests
                    .values()
                    .any(|request| generations[..later].contains(&request.connection));
                assert!(
                    !(sent && earlier_opening),
                    "connection {later}'s barrier was sent over an earlier open; {}",
                    runtime.rest_report()
                );
            }
            round(runtime, Instant::now());
            for (index, (_, client)) in clients.iter_mut().enumerate() {
                let new = super::page_admission::received(client);
                if connack(&new).is_some() {
                    assert!(
                        generations[..index]
                            .iter()
                            .all(|earlier| !runtime.peers.contains_key(earlier)),
                        "connection {index} opened while an earlier one was open"
                    );
                }
                frames[index].extend(new);
            }
            if connack(&frames[2]).is_some() || Instant::now() >= deadline {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..20 {
            round(runtime, Instant::now());
            for (index, (_, client)) in clients.iter_mut().enumerate() {
                frames[index].extend(super::page_admission::received(client));
            }
            thread::sleep(Duration::from_millis(1));
        }
        for (index, seen) in frames.iter().enumerate() {
            assert!(connack(seen).is_some(), "connection {index}: {frames:?}");
        }
        for (index, seen) in frames[..2].iter().enumerate() {
            assert!(
                seen.iter()
                    .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
                "connection {index} was not taken over: {frames:?}"
            );
        }
        assert!(
            runtime
                .peers
                .get(&generations[2])
                .is_some_and(|peer| peer.connected),
            "C was not left connected"
        );
    });
}
