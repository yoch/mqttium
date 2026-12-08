//! Lifecycle operations of distinct sessions share the live flights and a
//! store group (ADR 0069, section 3): a mass expiry leaves places to an
//! unrelated CONNECT and drains for a PUBLISH that waits for it. Replays of
//! `models/lifecycle-batch/MLifecycleBatch.tla`, progress configurations.
use super::*;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [53; 32],
        tick,
    }
}

/// `count` sessions of one second's expiry, each detached by its
/// transport's loss, then due and queued for expiry.
fn queue_due_expiries(runtime: &mut Runtime<'_>, clock: &FakeClock, count: usize) {
    for n in 0..count {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(format!("due-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(1);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_inputs.is_empty()
                && r.lifecycle_inflight.is_empty()
        });
    }
    clock.set(sample(1_000_000_000));
    while runtime.expiry_inputs.len() < count {
        runtime.expire_sessions().unwrap();
    }
    assert_eq!(runtime.expiry_inputs.len(), count);
}

/// `progress-released`: due expiries are queued and an unrelated client
/// connects. One pass takes expiries up to the places left by those kept
/// for opens, and the open beside them: one store group. One operation at
/// a time, the open would wait for every expiry.
#[test]
fn an_unrelated_open_joins_the_groups_of_queued_expiries() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let places = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
        let reserve = mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE;
        queue_due_expiries(runtime, &clock, places);
        let (newcomer, mut client) = peer(runtime);
        runtime
            .connect(newcomer, connect_packet(b"newcomer"))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.will_connects.is_empty() && Instant::now() < deadline {
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.will_connects.is_empty());
        runtime.drain_inputs().unwrap();
        assert!(
            runtime
                .owner
                .lifecycle_op_for_connection(newcomer)
                .is_some(),
            "the open did not join the expiries: {} in flight",
            runtime.owner.lifecycle_count()
        );
        assert_eq!(runtime.owner.lifecycle_count(), places - reserve + 1);
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.expiry_inputs.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        assert_eq!(runtime.sessions.len(), 1);
    });
}

/// `progress-batched-publication-starved`: a PUBLISH that finds the
/// lifecycle live is deferred; while it waits nothing joins the lifecycle,
/// which drains, and the PUBLISH is admitted before the rest of the
/// expiries. The largest group in flight is recorded with and without the
/// deferred PUBLISH.
#[test]
fn a_publication_held_during_a_mass_expiry_is_admitted_once_the_lifecycle_drains() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut client) = connected(runtime, b"publisher");
        let places = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
        queue_due_expiries(runtime, &clock, 2 * places);
        runtime.drain_inputs().unwrap();
        let first_group = runtime.owner.lifecycle_count();
        assert!(first_group > 1, "the expiries are not batched");
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            !runtime.deferred_inputs.is_empty(),
            "the PUBLISH was not held by the live lifecycle"
        );
        let mut held_group = runtime.owner.lifecycle_count();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.deferred_inputs.is_empty() && Instant::now() < deadline {
            pump(runtime);
            held_group = held_group.max(runtime.owner.lifecycle_count());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.deferred_inputs.is_empty(), "the PUBLISH starved");
        // Admitted while expiries remain: the lifecycle drained for it.
        assert!(
            runtime.sessions.len() > 1,
            "the PUBLISH waited for the whole expiry"
        );
        assert!(held_group <= first_group);
        until(runtime, |r| {
            r.expiry_inputs.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        assert_eq!(served_frame(runtime, &mut client).0, 0x40);
        assert_eq!(runtime.sessions.len(), 1);
        println!("group sizes: first {first_group}, while a PUBLISH was held {held_group}");
    });
}
