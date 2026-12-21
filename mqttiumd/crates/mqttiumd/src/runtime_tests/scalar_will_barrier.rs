//! A Will CONNECT's existence barrier waits for its retry at the instant
//! of the retry, for the close of the connection it takes over, or for a
//! place in the writer's control lane: never for the tick, and never
//! again and again for an instant already past.
use super::scalar_waits::*;
use super::*;

/// A connection with a Will whose barrier waits for its retry at
/// `retry_at`, taking over `previous` (the incumbent of its session,
/// whose Client Identifier it then has).
pub(super) fn pending_barrier(
    runtime: &mut Runtime<'_>,
    client: &[u8],
    retry_at: Instant,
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
        }),
        ..connect_packet(client)
    };
    runtime.peers.get_mut(&generation).unwrap().pending = true;
    runtime.will_connects.insert(
        generation,
        PendingWillConnect {
            connect,
            awaiting: false,
            reported_pending: true,
            retry_at,
        },
    );
    (generation, socket)
}

/// An established connection with no Keep Alive: an incumbent no
/// deadline closes.
fn established(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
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
        .get(&generation)
        .is_none_or(|pending| pending.awaiting)
}

/// A barrier blocked until 100 ms from now ends the wait at its retry,
/// not at the tick; it is sent at that instant, not a nanosecond before.
#[test]
fn a_blocked_will_barrier_ends_the_wait_at_its_retry() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let retry_at = clock.now() + Duration::from_millis(100);
        let (generation, _socket) = pending_barrier(runtime, b"barrier-retry", retry_at, None);
        let now = clock.now();
        assert!(
            !ticked(runtime, now, "will_barrier"),
            "the barrier's retry still needs the tick: {:?}",
            runtime.tick_obligations(now)
        );
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until > now && until <= retry_at),
            "the wait ends at {until:?}, not at the barrier's retry"
        );
        clock.advance(retry_at - Duration::from_nanos(1) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(!sent(runtime, generation), "sent before its retry");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(sent(runtime, generation), "not sent at its retry");
        runtime.will_connects.clear();
    });
}

/// The retry of a barrier passes while the connection it takes over is
/// open: no wait ends at that past instant again and again; the close of
/// that connection lets the barrier go on the next pass.
#[test]
fn a_will_barrier_whose_retry_passed_goes_when_its_incumbent_closes() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (incumbent, _incumbent_socket) = established(runtime);
        // The retry closes the incumbent with a DISCONNECT, and its close
        // ends once the transport has written it: a reactor thread awake
        // during the pass (one serving other connections) could write it
        // and let the close end in that same pass, after which the barrier
        // is due and the wait rightly zero. The incumbent's output is held
        // so that it stays open and closing, the state the wait is asked
        // in, until the test closes it.
        runtime.peers[&incumbent].io.hold_output(true);
        rest(runtime, &clock);
        let retry_at = clock.now() + Duration::from_millis(100);
        let (generation, _socket) =
            pending_barrier(runtime, b"barrier-late", retry_at, Some(incumbent));
        clock.advance(Duration::from_millis(150));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!sent(runtime, generation), "sent over an open incumbent");
        assert!(
            runtime
                .peers
                .get(&incumbent)
                .is_some_and(|peer| peer.closing().is_some() && peer.retire_code().is_none()),
            "the retry left the incumbent open and closing"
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
        runtime.will_connects.clear();
    });
}

/// The incumbent closes before the retry: the wait ends at the retry,
/// and the barrier goes then.
#[test]
fn a_will_barrier_whose_incumbent_closed_goes_at_its_retry() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (incumbent, _incumbent_socket) = established(runtime);
        rest(runtime, &clock);
        let retry_at = clock.now() + Duration::from_millis(100);
        let (generation, _socket) =
            pending_barrier(runtime, b"barrier-early", retry_at, Some(incumbent));
        runtime.close(incumbent, "test_close").unwrap();
        let mut end;
        let deadline = Instant::now() + PATIENCE;
        loop {
            let before = runtime.progress;
            runtime.turn_at(clock.now()).unwrap();
            end = runtime.after_pass(runtime.progress == before, true, clock.now());
            if end.wait_until().is_some() {
                break;
            }
            assert!(Instant::now() < deadline, "the coordinator never waits");
        }
        assert!(!sent(runtime, generation), "sent before its retry");
        assert!(
            matches!(end.wait_until(), Some(Some(until)) if until > clock.now() && until <= retry_at),
            "the wait ends at {:?}, not at the barrier's retry",
            end.wait_until()
        );
        clock.advance(retry_at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(sent(runtime, generation), "not sent at its retry");
        runtime.will_connects.clear();
    });
}

/// A due barrier finds the writer's control lane full: the wait after the
/// pass is not zero (no pass again and again for an instant past), and
/// the one place the writer frees signals the coordinator, whose next pass
/// sends the barrier.
///
/// The signals are told apart by the thread that raised them (the test's
/// thread runs the coordinator and frees the place): a thread of the
/// runtime may signal the coordinator meanwhile for work of its own, such
/// as the store writer's answer to a command of the set-up, which a loaded
/// machine delays past the rest.
#[test]
fn a_due_will_barrier_refused_by_a_full_lane_waits_for_its_place() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let lane = HeldControlLane::full(runtime);
        let (generation, _socket) = pending_barrier(runtime, b"barrier-full", clock.now(), None);
        let _ = runtime.wake.take();
        let _ = runtime.wake.take_sets_for_test();
        runtime.turn_at(clock.now()).unwrap();
        assert!(!sent(runtime, generation), "a full lane took the barrier");
        let now = clock.now();
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(until) if until.is_none_or(|until| until > now)),
            "a barrier refused by a full lane makes the wait zero: {until:?}"
        );
        let coordinator = thread::current().name().map(str::to_owned);
        let own = |sets: Vec<crate::wake::WakeSet>| -> (Vec<String>, Vec<String>) {
            let (own, other): (Vec<_>, Vec<_>) =
                sets.into_iter().partition(|set| set.thread == coordinator);
            let text =
                |sets: Vec<crate::wake::WakeSet>| sets.iter().map(ToString::to_string).collect();
            (text(own), text(other))
        };
        let (signalled, other) = own(runtime.wake.take_sets_for_test());
        assert!(
            signalled.is_empty(),
            "signalled with no place freed: {signalled:?} (other threads: {other:?})"
        );
        assert!(matches!(lane.rx.try_recv(), Ok(ControlRequest::Barrier)));
        let (signalled, other) = own(runtime.wake.take_sets_for_test());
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
        runtime.will_connects.clear();
    });
}
