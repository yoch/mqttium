//! What an idle broker reads from its store. With one connected client,
//! no traffic and no Will owed, the Will inventory has nothing to give:
//! reading it is CPU and store I/O for nothing. Measured over virtual
//! time on the real writer and SQLite store.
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
    let clock = crate::mono::Frozen::at(Instant::now());
    let mut sweeps = Vec::new();
    for _ in 0..seconds * 50 {
        clock.advance(Duration::from_millis(20));
        runtime.turn_at(clock.now()).unwrap();
        if let Some(sweep) = runtime.message_expiry_request
            && !sweeps.contains(&sweep)
        {
            sweeps.push(sweep);
        }
        // The writer's answer, if any, is collected by the next pass.
        thread::sleep(Duration::from_micros(200));
    }
    sweeps.len()
}

/// An idle broker whose store holds no publication with a Message Expiry
/// Interval sweeps nothing, once its first pass over the store is done.
fn idle_broker_sweeps_no_message_expiry(runtime: &mut Runtime<'_>) {
    SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(true));
    // The opening pass may visit every stored publication once.
    message_expiry_sweeps_over(runtime, 1);
    let sweeps = message_expiry_sweeps_over(runtime, 10);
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
