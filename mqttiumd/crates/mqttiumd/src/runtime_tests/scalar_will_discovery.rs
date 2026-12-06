//! A Will discovery owed by the coordinator ends its wait at the instant
//! its throttle allows it, without the tick.
use super::scalar_waits::*;
use super::*;

/// Whether a Will discovery is queued.
fn queued(runtime: &Runtime<'_>) -> bool {
    runtime
        .control_inputs
        .iter()
        .chain(runtime.inputs.iter())
        .any(|input| matches!(input, Input::DiscoverWills))
}

/// A session that closes leaves a Will inventory read owed; the last read
/// was 40 ms ago, so the wait ends 100 ms after it, not at the tick, and
/// the read is queued at that instant, not a nanosecond before. Once read,
/// nothing is owed and the coordinator rests.
#[test]
fn an_owed_will_discovery_ends_the_wait_at_its_throttle() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
            }),
            ..connect_packet(b"discovery-owed")
        };
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        rest(runtime, &clock);
        assert!(!runtime.owner.will_discovery_owed());
        runtime.last_will_scan = clock.now() - Duration::from_millis(40);
        runtime.close(generation, "test_close").unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.owner.will_discovery_owed() {
            assert!(Instant::now() < deadline, "no Will discovery owed");
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(!queued(runtime), "queued before its throttle");
        let now = clock.now();
        let due = runtime.last_will_scan + Duration::from_millis(100);
        assert!(
            !ticked(runtime, now, "will_discovery"),
            "the Will discovery still needs the tick: {:?}",
            runtime.tick_obligations(now)
        );
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until > now && until <= due),
            "the wait ends at {until:?}, not at the discovery's throttle"
        );
        clock.advance(due - Duration::from_nanos(1) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(!queued(runtime), "queued a nanosecond before its throttle");
        clock.advance(Duration::from_nanos(1));
        runtime.discover_work_at(clock.now());
        assert!(queued(runtime), "not queued at its throttle");
        rest(runtime, &clock);
        assert!(!runtime.owner.will_discovery_owed());
    });
}
