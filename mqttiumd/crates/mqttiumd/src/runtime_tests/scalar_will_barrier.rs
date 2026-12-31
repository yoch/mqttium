//! A Will CONNECT's existence barrier waits for the close of the connection it
//! takes over, or for a place in the writer's control lane: never for the
//! tick, and never pass after pass.
use super::scalar_waits::*;
use super::*;

/// A connection with a Will whose barrier has to go, taking over `previous`
/// (the incumbent of its session, whose Client Identifier it then has).
pub(super) fn pending_barrier(
    runtime: &mut Runtime<'_>,
    client: &[u8],
    previous: Option<ConnectionGeneration>,
) -> (ConnectionGeneration, TcpStream) {
    let client = if previous.is_some() {
        &b"barrier-incumbent"[..]
    } else {
        client
    };
    let (generation, socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
            payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
            properties: Default::default(),
        }),
        ..connect_packet(client)
    };
    runtime.peers.get_mut(&generation).unwrap().pending = true;
    runtime.waits_for_will_for_test(generation, connect, Step::Asks);
    (generation, socket)
}

/// An established connection with no Keep Alive: an incumbent no
/// deadline closes.
pub(super) fn established(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(b"barrier-incumbent")
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// Whether the barrier of `generation` was sent.
fn sent(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .will_connects
        .get(generation)
        .is_none_or(|pending| pending.is_asked())
}

/// A barrier that nothing blocks makes the wait zero: the next pass sends it.
#[test]
fn a_will_barrier_that_nothing_blocks_goes_on_the_next_pass() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let (generation, _socket) = pending_barrier(runtime, b"barrier-free", None);
        let now = clock.now();
        assert_eq!(wait_after(runtime, now), Some(Some(now)));
        runtime.turn_at(now).unwrap();
        assert!(sent(runtime, generation), "not sent on the next pass");
        runtime.forget_will_waiters_for_test();
    });
}

/// While the connection that it takes over is open, a barrier makes no wait
/// zero; the close of that connection lets it go on the next pass.
#[test]
fn a_will_barrier_goes_when_its_incumbent_closes() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (incumbent, _incumbent_socket) = established(runtime);
        // The pass closes the incumbent with a DISCONNECT, and its close
        // ends once the transport has written it: a reactor thread awake
        // during the pass (one serving other connections) could write it
        // and let the close end in that same pass, after which the barrier
        // is due and the wait rightly zero. The incumbent's output is held
        // so that it stays open and closing, the state the wait is asked
        // in, until the test closes it.
        runtime.peers[&incumbent].io.hold_output(true);
        rest(runtime, &clock);
        let (generation, _socket) = pending_barrier(runtime, b"barrier-late", Some(incumbent));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!sent(runtime, generation), "sent over an open incumbent");
        assert!(
            runtime
                .peers
                .get(&incumbent)
                .is_some_and(|peer| peer.closing().is_some() && peer.retire_code().is_none()),
            "the pass left the incumbent open and closing"
        );
        let now = clock.now();
        let until = wait_after(runtime, now);
        assert!(
            !matches!(until, Some(Some(until)) if until <= now),
            "a barrier behind an open incumbent makes the wait zero: {until:?}, from {:?}",
            until
                .flatten()
                .map(|until| runtime.wait_sources(now, until))
        );
        runtime.peers[&incumbent].io.hold_output(false);
        runtime.close(incumbent, "test_close").unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !sent(runtime, generation) {
            assert!(Instant::now() < deadline, "the barrier never went");
            let before = runtime.progress;
            runtime.turn_at(clock.now()).unwrap();
            let end = runtime.after_pass(runtime.progress == before, true, clock.now());
            if !sent(runtime, generation) {
                assert!(
                    end.wait_until()
                        .is_none_or(|until| until.is_some_and(|until| until <= clock.now())),
                    "after its incumbent closed, the due barrier waits: {end:?}"
                );
            }
            thread::sleep(Duration::from_millis(1));
        }
        runtime.forget_will_waiters_for_test();
    });
}

/// A due barrier finds the writer's control lane full: the wait after the
/// pass is not zero (no pass again and again for an instant past), and
/// the one place the writer frees signals the coordinator, whose next pass
/// sends the barrier.
#[test]
fn a_due_will_barrier_refused_by_a_full_lane_waits_for_its_place() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let lane = HeldControlLane::full(runtime);
        let (generation, _socket) = pending_barrier(runtime, b"barrier-full", None);
        let _ = runtime.wake.take();
        let _ = signals(runtime);
        runtime.turn_at(clock.now()).unwrap();
        assert!(!sent(runtime, generation), "a full lane took the barrier");
        let now = clock.now();
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(until) if until.is_none_or(|until| until > now)),
            "a barrier refused by a full lane makes the wait zero: {until:?}"
        );
        let (signalled, other) = signals(runtime);
        assert!(
            signalled.is_empty(),
            "signalled with no place freed: {signalled:?} (other threads: {other:?})"
        );
        assert!(matches!(lane.rx.try_recv(), Ok(ControlRequest::Barrier)));
        let (signalled, other) = signals(runtime);
        assert!(
            !signalled.is_empty() && runtime.wake.is_pending(),
            "the place freed did not signal the coordinator (other threads: {other:?})"
        );
        runtime.turn_at(clock.now()).unwrap();
        assert!(sent(runtime, generation), "not sent once a place was freed");
        assert!(
            matches!(lane.rx.try_recv(), Ok(ControlRequest::WillBarrier { connection, .. }) if connection == generation)
        );
        lane.release(runtime);
        runtime.forget_will_waiters_for_test();
    });
}
