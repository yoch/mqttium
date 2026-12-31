//! What an idle broker reads from its store. With one connected client,
//! no traffic and no Will owed, the Will inventory has nothing to give:
//! reading it is CPU and store I/O for nothing. Measured over virtual
//! time on the real writer and durable store.
use super::*;

/// The Will inventory reads dispatched over `seconds` of virtual time,
/// passes 20 ms apart (the idle tick).
fn will_reads_over(runtime: &mut Runtime<'_>, seconds: u64) -> usize {
    let clock = crate::mono::Frozen::at(Instant::now());
    let mut reads = std::collections::BTreeSet::new();
    for _ in 0..seconds * 50 {
        clock.advance(Duration::from_millis(20));
        runtime.turn_at(clock.now()).unwrap();
        if let Some(read) = runtime.will_reads {
            reads.insert(read);
        }
        // The writer's answer, if any, is collected by the next pass.
        thread::sleep(Duration::from_micros(200));
    }
    reads.len()
}

#[test]
fn an_idle_broker_with_no_will_owed_reads_no_will_inventory() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"idle-client");
        connect.keep_alive = 0;
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        // The inventory read the start owes, done.
        until(runtime, |r| {
            r.will_reads.is_none()
                && !r.owner.will_discovery_owed()
                && !r
                    .control_inputs
                    .iter()
                    .any(|input| matches!(input, Input::DiscoverWills))
        });
        let reads = will_reads_over(runtime, 10);
        assert_eq!(
            reads, 0,
            "{reads} Will inventory reads in 10 s of idle time with no Will owed"
        );
        assert!(runtime.peers[&generation].connected, "the client stays");
    });
}

/// The message-expiry sweeps an idle coordinator submits over `seconds` of
/// virtual time, passes 20 ms apart, deciding as the product decides
/// whether an empty sweep is skipped.
fn message_expiry_sweeps_over(runtime: &mut Runtime<'_>, seconds: u64) -> usize {
    message_expiry_sweeps_stepping(runtime, seconds, || {})
}

/// `message_expiry_sweeps_over`, calling `step` before each pass: a test
/// moves its message clock there, so that no pass reuses an observation.
fn message_expiry_sweeps_stepping(
    runtime: &mut Runtime<'_>,
    seconds: u64,
    mut step: impl FnMut(),
) -> usize {
    // Virtual time continues from the last sweep an earlier call recorded.
    let clock = crate::mono::Frozen::at(Instant::now().max(runtime.message_sweep.last));
    // A request still unanswered when the window opens was asked before
    // it: only the requests its passes ask are counted.
    let mut sweeps: Vec<_> = runtime.message_sweep.request().into_iter().collect();
    let asked_before = sweeps.len();
    for _ in 0..seconds * 50 {
        clock.advance(Duration::from_millis(20));
        step();
        runtime.turn_at(clock.now()).unwrap();
        if let Some(sweep) = runtime.message_sweep.request()
            && !sweeps.contains(&sweep)
        {
            sweeps.push(sweep);
        }
        // The writer's answer, if any, is collected by the next pass.
        thread::sleep(Duration::from_micros(200));
    }
    sweeps.len() - asked_before
}

/// An idle broker whose store holds no publication with a Message Expiry
/// Interval sweeps nothing, once its first pass over the store is done.
fn idle_broker_sweeps_no_message_expiry(runtime: &mut Runtime<'_>) {
    idle_broker_sweeps_no_message_expiry_stepping(runtime, || {});
}

fn idle_broker_sweeps_no_message_expiry_stepping(
    runtime: &mut Runtime<'_>,
    mut step: impl FnMut(),
) {
    SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(true));
    // The opening pass may visit every stored publication once.
    message_expiry_sweeps_stepping(runtime, 1, &mut step);
    let sweeps = message_expiry_sweeps_stepping(runtime, 10, &mut step);
    SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(false));
    assert_eq!(
        sweeps, 0,
        "{sweeps} message-expiry sweeps in 10 s of idle time with nothing that can expire"
    );
}

#[test]
fn an_idle_log_broker_with_nothing_to_expire_sweeps_no_message_expiry() {
    with_runtime_layout(128, TestWriter::Log, Hooks::default(), |runtime, _| {
        idle_broker_sweeps_no_message_expiry(runtime);
    });
}

#[test]
fn an_idle_durable_broker_with_nothing_to_expire_sweeps_no_message_expiry() {
    with_runtime(128, |runtime, _| {
        idle_broker_sweeps_no_message_expiry(runtime)
    });
}

/// A sweep asked before a window opens and still unanswered when it
/// opens (a writer slow to answer) was not asked in that window: the
/// window counts only the sweeps the passes it runs ask.
#[test]
fn a_sweep_asked_before_a_window_is_not_counted_in_it() {
    with_runtime(128, |runtime, _| {
        idle_broker_sweeps_no_message_expiry(runtime);
        // A request the writer has not answered yet: this one never is.
        let asked = (runtime.message_now().unwrap(), None);
        runtime.message_sweep.page = message_sweep::Page::Asked {
            page: asked,
            unknown: 0,
        };
        let sweeps = message_expiry_sweeps_over(runtime, 1);
        runtime.message_sweep.page = message_sweep::Page::Rest;
        assert_eq!(
            sweeps, 0,
            "a sweep asked before the window counted as asked in it"
        );
    });
}

#[test]
fn the_first_expiring_publication_after_an_idle_interval_is_swept_at_its_time() {
    use crate::session_time::testing::FakeClock;
    let sample = |tick| SessionClockReading {
        domain: [83; 32],
        tick,
        civil: 0,
    };
    let session_clock = Arc::new(FakeClock::new(sample(100)));
    // The message clock moves with the virtual one while the broker idles:
    // a frozen observation would skip every sweep before the store is asked.
    let tick = std::cell::Cell::new(100u64);
    let advance = |by: u64| {
        tick.set(tick.get() + by);
        session_clock.set(sample(tick.get()));
    };
    with_runtime_clock(128, session_clock.clone(), |runtime, directory| {
        let (publisher, mut socket) = peer(runtime);
        let mut connect = connect_packet(b"idle-expiry");
        connect.keep_alive = 0;
        runtime.connect(publisher, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut socket).0, 0x20);
        idle_broker_sweeps_no_message_expiry_stepping(runtime, || advance(20_000_000));
        // A retained value that expires after one second.
        runtime
            .packet(publisher, 0x31, vec![0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        let path = directory.join("store.sqlite");
        let retained = || {
            mqttiumd_store_volatile::LogStore::inspect(&path)
                .unwrap()
                .retained
                .len()
        };
        assert_eq!(retained(), 1);
        assert!(
            !runtime.writer.skip_empty_message_expiry_sweep(),
            "the store holds a publication that can expire"
        );
        advance(1_000_000_000);
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(true));
        let sweeps = message_expiry_sweeps_over(runtime, 1);
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(false));
        assert!(sweeps > 0, "the expiring publication was never swept");
        // The sweep was asked in time; its removal is committed by the
        // writer's thread, on a disk that may stall, so it is awaited.
        let asked = Instant::now();
        while retained() != 0 && asked.elapsed() < Duration::from_secs(10) {
            SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(true));
            message_expiry_sweeps_over(runtime, 1);
            SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(false));
        }
        assert_eq!(retained(), 0, "the retained value outlived its expiry");
        idle_broker_sweeps_no_message_expiry_stepping(runtime, || advance(20_000_000));
    });
}
