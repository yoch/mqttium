//! The coordinator's message-expiry sweep is waited for at its instant
//! while something can expire, not at all while nothing can, and a sweep
//! refused by a full writer lane waits for a place, not for an instant
//! already past. A page the store refuses with nothing written waits for
//! its pause.
use super::scalar_waits::*;
use super::settled_wait::{START, with_settling_store_in};
use super::*;
use crate::session_time::testing::FakeClock;

/// A retained publication on `t` that expires one second after `observed`.
const EXPIRING_RETAINED: [u8; 10] = [0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'];

/// The clock reading of the session clock of these tests.
fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [0x4d; 32],
        tick,
        civil: 0,
    }
}

/// A publisher with no Keep Alive, connected.
fn publisher(runtime: &mut Runtime<'_>, client: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(client)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// With nothing that can expire, the coordinator rests; a retained value
/// with a Message Expiry Interval arms the sweep, the wait ends at its
/// instant and not at the tick; once the value expired and was removed,
/// the coordinator rests again. Durable store, injected session clock.
#[test]
fn a_durable_store_arms_the_sweep_only_while_something_can_expire() {
    let session_clock = Arc::new(FakeClock::new(sample(100)));
    let tick = std::cell::Cell::new(100u64);
    let advance = |by: u64| {
        tick.set(tick.get() + by);
        session_clock.set(sample(tick.get()));
    };
    with_runtime_clock(128, session_clock.clone(), |runtime, directory| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = publisher(runtime, b"expiry-durable");
        advance(1_000_000);
        rest(runtime, &clock);
        runtime
            .packet(generation, 0x31, EXPIRING_RETAINED.to_vec())
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert!(
            !runtime.writer.skip_empty_message_expiry_sweep(),
            "the store holds a publication that can expire"
        );
        let now = clock.now();
        assert!(
            !ticked(runtime, now, "message_expiry"),
            "the sweep still needs the tick: {:?}",
            runtime.tick_obligations(now)
        );
        let due = runtime.message_expiry_scan + Duration::from_millis(100);
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until <= due.max(now)),
            "the wait ends at {until:?}, not at the sweep"
        );
        advance(2_000_000_000);
        let path = directory.join("store.sqlite");
        let retained = || {
            mqttiumd_store_volatile::LogStore::inspect(&path)
                .unwrap()
                .retained
                .len()
        };
        let deadline = Instant::now() + PATIENCE;
        while retained() != 0 {
            assert!(Instant::now() < deadline, "the value outlived its expiry");
            clock.advance(Duration::from_millis(100));
            advance(100_000_000);
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        rest(runtime, &clock);
    });
}

/// The log store arms the sweep for its first expiring publication too.
#[test]
fn a_log_store_arms_the_sweep_for_its_first_expiring_publication() {
    with_runtime_layout(128, TestWriter::Log, Hooks::default(), |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = publisher(runtime, b"expiry-log");
        rest(runtime, &clock);
        runtime
            .packet(generation, 0x31, EXPIRING_RETAINED.to_vec())
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        let now = clock.now();
        assert!(
            !ticked(runtime, now, "message_expiry"),
            "the sweep still needs the tick: {:?}",
            runtime.tick_obligations(now)
        );
        let due = runtime.message_expiry_scan + Duration::from_millis(100);
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until <= due.max(now)),
            "the wait ends at {until:?}, not at the sweep"
        );
    });
}

/// A continuation of a sweep, then a retry of a page whose answer was
/// unknown, each refused once by a full writer lane: the pass that
/// refused it neither runs again at once nor waits zero, and the one
/// place the writer frees is the signal after which the next pass sends
/// it, unchanged.
#[test]
fn a_refused_continuation_or_retry_waits_for_one_place_of_the_lane() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let observed = runtime
            .message_expiry_observation
            .expect("a sweep was decided");
        let after = ExpiryCursor::AfterPublication(mqttiumd_contract::ids::PublicationId::new(
            runtime.incarnation,
            runtime.epoch,
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::PublicationSeq::new(1),
        ));
        for retry in [false, true] {
            let lane = HeldControlLane::full(runtime);
            if retry {
                runtime.message_expiry_request = Some((observed, Some(after)));
                runtime.message_expiry_retry = true;
            } else {
                runtime.message_expiry_after = Some(after);
                runtime.message_expiry_observation = Some(observed);
            }
            runtime.message_scan_left = true;
            let _ = runtime.wake.take();
            let _ = signals(runtime);
            assert_eq!(
                runtime.after_pass(true, true, clock.now()),
                PassEnd::Again(Runnable::ScanLeft)
            );
            runtime.turn_at(clock.now()).unwrap();
            let now = clock.now();
            let end = runtime.after_pass(true, true, now);
            assert!(
                matches!(end.wait_until(), Some(until) if until.is_none_or(|until| until > now)),
                "retry={retry}: a sweep refused by a full lane runs again at once: {end:?}"
            );
            let (signalled, other) = signals(runtime);
            assert!(
                signalled.is_empty(),
                "retry={retry}: signalled with no place freed: {signalled:?} (other threads: {other:?})"
            );
            assert!(matches!(lane.rx.try_recv(), Ok(ControlRequest::Barrier)));
            let (signalled, other) = signals(runtime);
            assert!(
                !signalled.is_empty() && runtime.wake.is_pending(),
                "retry={retry}: the place freed did not signal the coordinator (other threads: {other:?})"
            );
            runtime.turn_at(clock.now()).unwrap();
            assert!(
                matches!(
                    lane.rx.try_recv(),
                    Ok(ControlRequest::MessageExpiry { now, after: Some(sent), .. })
                        if now == observed && sent == after
                ),
                "retry={retry}: the refused sweep was not sent once a place was freed"
            );
            assert_eq!(
                runtime.message_expiry_request,
                Some((observed, Some(after)))
            );
            assert!(!runtime.message_expiry_retry);
            lane.release(runtime);
            runtime.message_expiry_request = None;
            runtime.message_expiry_after = None;
            runtime.message_expiry_retry_attempts = 0;
        }
    });
}

/// A sweep the durable store refuses with nothing written: the run goes
/// on and sends the same page again after its pause, as often as it is
/// refused, beyond the retries of a lost answer; once the store writes
/// again the expired value is removed.
#[test]
fn a_sweep_the_durable_store_refuses_unwritten_is_sent_again_until_it_writes() {
    with_settling_store_in(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Durable,
        128,
        |runtime, session_clock, directory| {
            let clock = crate::mono::Frozen::at(Instant::now());
            let (generation, _socket) = publisher(runtime, b"expiry-refused");
            runtime
                .packet(generation, 0x31, EXPIRING_RETAINED.to_vec())
                .unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
            let retained = || {
                mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite"))
                    .unwrap()
                    .retained
                    .len()
            };
            assert_eq!(retained(), 1);
            session_clock.set(SessionClockReading {
                tick: START.tick + 2_000_000_000,
                ..START
            });
            let turns = |runtime: &mut Runtime<'_>, count: usize| {
                let mut pauses = std::collections::BTreeSet::new();
                for _ in 0..count {
                    clock.advance(Duration::from_millis(10));
                    runtime
                        .turn_at(clock.now())
                        .expect("the run goes on after a sweep refused unwritten");
                    pauses.extend(runtime.message_expiry_deferred.get());
                }
                pauses.len()
            };
            runtime.writer.direct_mut().refuse_writes(true);
            let pauses = turns(runtime, 100);
            assert!(
                (usize::from(MESSAGE_EXPIRY_RETRIES) + 1..=10).contains(&pauses),
                "one second holds {pauses} pauses"
            );
            assert_eq!(retained(), 1);
            runtime.writer.direct_mut().refuse_writes(false);
            turns(runtime, 20);
            assert_eq!(retained(), 0);
            assert!(runtime.message_expiry_request.is_none());
        },
    );
}
