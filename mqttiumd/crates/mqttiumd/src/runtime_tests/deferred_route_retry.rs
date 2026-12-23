//! A PUBLISH, SUBSCRIBE or UNSUBSCRIBE deferred by a live lifecycle is
//! admitted only once no lifecycle flight is live (record 0069, section
//! 3): its retry is granted by the answer that can empty the lifecycle,
//! not by every answer while other flights are still live.
use super::*;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [71; 32],
        tick,
        civil: 0,
    }
}

/// One group: every effect admitted is handed on, the answers of every
/// lifecycle command in flight are read, and one drain applies them.
/// Whether a lifecycle operation was live, hence committed.
fn group(runtime: &mut Runtime<'_>) -> bool {
    let committed = runtime.owner.lifecycle_count() > 0;
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.connections().unwrap();
        runtime.dispatch().unwrap();
        runtime.writer_results().unwrap();
        if runtime.lifecycle_inflight.is_empty() && runtime.owner.outbox_is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a lifecycle answer did not come: in flight {} outbox {}",
            runtime.lifecycle_inflight.len(),
            runtime.owner.outbox().len()
        );
        thread::sleep(Duration::from_millis(1));
    }
    runtime.drain_inputs().unwrap();
    committed
}

/// A CONNECT without Keep Alive: a slow run does not close the clients
/// that never ping.
fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

/// One session of one second's expiry, detached by its transport's loss,
/// then due: its expiry is queued.
fn one_due_expiry(runtime: &mut Runtime<'_>, clock: &FakeClock) {
    let (generation, mut client) = peer(runtime);
    let mut connect = quiet_connect(b"due");
    connect.expiry = SessionExpiry::After(1);
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    read_frame(&mut client);
    runtime.close(generation, "test_lost").unwrap();
    until(runtime, |r| {
        !r.owner.session_status().lifecycle_pending
            && r.closing_facts() == 0
            && r.lifecycle_inflight.is_empty()
    });
    clock.set(sample(1_000_000_000));
    while runtime.lifecycle.expiries_waiting() == 0 {
        runtime.expire_sessions().unwrap();
    }
}

/// Property: a PUBLISH deferred behind a live lifecycle is admitted no
/// later than before its retries waited for an empty lifecycle: in the
/// drain that applies the answer emptying it or the next, by the
/// writer's timing, no group committing in between, and never refused
/// again meanwhile. One due expiry is live when it is deferred.
#[test]
fn a_deferred_publication_is_admitted_as_soon_as_before_once_the_lifecycle_empties() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        one_due_expiry(runtime, &clock);
        runtime.hold_effects = true;
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 1);
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.deferred_inputs.len(),
            1,
            "the PUBLISH was not deferred"
        );
        runtime.hold_effects = false;
        DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
        assert!(group(runtime), "the expiry was not committed");
        assert_eq!(runtime.owner.lifecycle_count(), 0);
        // The drains after the one that emptied the lifecycle before the
        // PUBLISH is admitted.
        let mut drains = 0;
        while !runtime.deferred_inputs.is_empty() {
            drains += 1;
            assert!(drains < 100, "the PUBLISH was never admitted");
            group(runtime);
        }
        assert!(
            drains <= 1,
            "{drains} drains after the one that emptied the lifecycle"
        );
        assert_eq!(DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get), 0);
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
    });
}
