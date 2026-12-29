//! The oracle of the scalar instants (`Runtime::check_scalar_deadlines`)
//! catches each defect planted once per obligation: an instant missing
//! from the wait, and an instant computed whether or not the obligation is
//! owed, which makes an idle broker wait zero.
use super::scalar_waits::*;
use super::*;
use crate::runtime::scalar_deadlines::{PLANTED, Planted};
use crate::runtime::wait_bound::DeadlineSource;

/// The message `after_pass` at `now` panics with while `planted` is
/// planted; the same pass passes the oracle once it is removed.
fn caught(runtime: &Runtime<'_>, now: Instant, planted: Planted) -> String {
    PLANTED.with(|p| p.set(planted));
    let message = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.after_pass(true, true, now);
    }))
    .err()
    .map(|payload| {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default()
    });
    PLANTED.with(|p| p.set(Planted::None));
    runtime.after_pass(true, true, now);
    message.unwrap_or_else(|| panic!("{planted:?} passed the oracle"))
}

#[track_caller]
fn missing(runtime: &Runtime<'_>, now: Instant, kind: DeadlineSource) {
    let message = caught(runtime, now, Planted::Missing(kind));
    assert!(
        message.contains(&format!("owes {kind:?}")),
        "{kind:?} missing was caught for another reason: {message}"
    );
}

#[track_caller]
fn unguarded(runtime: &Runtime<'_>, now: Instant, kind: DeadlineSource) {
    let message = caught(runtime, now, Planted::Unguarded(kind));
    assert!(
        message.contains("would wait zero"),
        "{kind:?} unguarded was caught for another reason: {message}"
    );
}

/// Throttled receipt maintenance owed 5 ms after the last flush; then
/// none owed, the last flush long past.
#[test]
fn the_oracle_catches_each_defect_of_receipt_maintenance() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        unguarded(runtime, now, DeadlineSource::Maintenance);
        THROTTLES_MAINTENANCE_IN_TESTS.with(|t| t.set(true));
        runtime.maintenance_needed = true;
        runtime.last_maintenance_flush = now - Duration::from_millis(5);
        missing(runtime, now, DeadlineSource::Maintenance);
        let until = wait_after(runtime, now);
        assert_eq!(
            until,
            Some(Some(runtime.last_maintenance_flush + IDLE_TICK)),
            "throttled maintenance is not waited for at its instant"
        );
        clock.advance(Duration::from_millis(15) - Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(runtime.maintenance_needed, "flushed before its instant");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!runtime.maintenance_needed, "not flushed at its instant");
        THROTTLES_MAINTENANCE_IN_TESTS.with(|t| t.set(false));
        rest(runtime, &clock);
    });
}

/// A Will discovery owed after a session closed, throttled; then none
/// owed, the last read long past.
#[test]
fn the_oracle_catches_each_defect_of_the_will_discovery() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
                properties: Default::default(),
            }),
            ..connect_packet(b"oracle-discovery")
        };
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        rest(runtime, &clock);
        let now = clock.now();
        unguarded(runtime, now, DeadlineSource::WillDiscovery);
        runtime.last_will_scan = now - Duration::from_millis(40);
        runtime.close(generation, "test_close").unwrap();
        owe_will_discovery(runtime, &clock);
        missing(runtime, now, DeadlineSource::WillDiscovery);
        rest(runtime, &clock);
    });
}

/// A barrier blocked until 100 ms from now; then one sent long ago, which
/// is no longer owed.
#[test]
fn the_oracle_catches_each_defect_of_the_will_barriers() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        let pending = |awaiting, retry_at| PendingWillConnect {
            connect: connect_packet(b"oracle-barrier"),
            awaiting,
            answered: false,
            reported_pending: true,
            retry_at: Some(retry_at),
        };
        let generation = ConnectionGeneration::new(1_000_000);
        runtime
            .will_connects
            .insert(generation, pending(false, now + Duration::from_millis(100)));
        missing(runtime, now, DeadlineSource::WillBarrier);
        runtime
            .will_connects
            .insert(generation, pending(true, now - Duration::from_secs(1)));
        unguarded(runtime, now, DeadlineSource::WillBarrier);
        runtime.will_connects.clear();
    });
}

/// A dirty direct store owes its snapshot an interval after the last; a
/// clean one long after its last owes none.
#[test]
fn the_oracle_catches_each_defect_of_the_direct_snapshot() {
    super::scalar_snapshot::with_snapshotting_runtime(|runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        clock.advance(Duration::from_secs(2));
        unguarded(runtime, clock.now(), DeadlineSource::DirectSnapshot);
        runtime.turn_at(clock.now()).unwrap();
        let _client = super::scalar_snapshot::open_persistent(runtime, b"oracle-snapshot");
        missing(runtime, clock.now(), DeadlineSource::DirectSnapshot);
    });
}

/// A sweep owed 100 ms after the last where the build sweeps empty stores;
/// then, where it skips them, none owed by an empty store.
#[test]
fn the_oracle_catches_each_defect_of_the_message_expiry_sweep() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        clock.advance(Duration::from_millis(200));
        unguarded(runtime, clock.now(), DeadlineSource::MessageExpiry);
        drop(skips);
        missing(runtime, clock.now(), DeadlineSource::MessageExpiry);
    });
}

/// A barrier retry owed in 80 ms is left out of the wait while throttled
/// receipt maintenance is owed in 20 ms: the wait, which ends at the
/// earlier instant, satisfies every bound on the aggregate. The oracle
/// compares each obligation with its own instant and catches it.
#[test]
fn the_oracle_catches_an_omission_hidden_behind_an_earlier_obligation() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        THROTTLES_MAINTENANCE_IN_TESTS.with(|t| t.set(true));
        runtime.maintenance_needed = true;
        runtime.last_maintenance_flush = now;
        let generation = ConnectionGeneration::new(1_000_000);
        runtime.will_connects.insert(
            generation,
            PendingWillConnect {
                connect: connect_packet(b"oracle-hidden-barrier"),
                awaiting: false,
                answered: false,
                reported_pending: true,
                retry_at: Some(now + Duration::from_millis(80)),
            },
        );
        assert_eq!(
            wait_after(runtime, now),
            Some(Some(now + IDLE_TICK)),
            "the wait does not end at the maintenance"
        );
        missing(runtime, now, DeadlineSource::WillBarrier);
        runtime.will_connects.clear();
        runtime.maintenance_needed = false;
        THROTTLES_MAINTENANCE_IN_TESTS.with(|t| t.set(false));
    });
}

/// An answer of the store, prepaid by its permit, for an operation no
/// longer known.
fn prepaid_answer() -> Input {
    Input::StoreResult {
        effect: EffectId {
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(0),
            sequence: mqttiumd_contract::ids::EffectSeq::new(u64::MAX),
        },
        operation: OperationId::new(
            mqttiumd_contract::ids::StoreIncarnation::new(u64::MAX),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::OperationSeq::new(u64::MAX),
        ),
        reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
    }
}

/// A control lane of `CONTROL_QUEUE` untried inputs, one of them an answer
/// of the store, which holds the room its permit reserved: the other
/// controls leave one place, so receipt maintenance and the Will
/// discovery are each owed, and the oracle, counting the same room, agrees
/// with the wait.
#[test]
fn the_oracle_leaves_prepaid_answers_out_of_the_control_room() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
                properties: Default::default(),
            }),
            ..connect_packet(b"oracle-prepaid")
        };
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        rest(runtime, &clock);
        let now = clock.now();
        // Receipt maintenance owed, beside untried Will discoveries.
        runtime.maintenance_needed = true;
        for _ in 1..crate::writer::CONTROL_QUEUE {
            runtime.control_inputs.push_back(Input::DiscoverWills);
        }
        runtime.control_inputs.push_back(prepaid_answer());
        let maintenance = runtime.control_room() == 1 && runtime.maintenance_due(now).is_some();
        let maintenance_checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.idle_until(now);
        }));
        runtime.control_inputs.clear();
        runtime.maintenance_needed = false;
        // The Will discovery owed, beside untried maintenance inputs.
        runtime.last_will_scan = now - Duration::from_millis(40);
        runtime.close(generation, "test_close").unwrap();
        owe_will_discovery(runtime, &clock);
        runtime.maintenance_needed = false;
        for _ in 1..crate::writer::CONTROL_QUEUE {
            runtime.control_inputs.push_back(Input::MaintainReceipts);
        }
        runtime.control_inputs.push_back(prepaid_answer());
        let discovery = runtime.control_room() == 1 && runtime.owner.will_discovery_owed();
        let discovery_checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.idle_until(now);
        }));
        runtime.control_inputs.clear();
        assert!(maintenance, "the mixed lane owes no maintenance");
        assert!(
            maintenance_checked.is_ok(),
            "the oracle omits the maintenance the mixed lane admits"
        );
        assert!(discovery, "the mixed lane owes no Will discovery");
        assert!(
            discovery_checked.is_ok(),
            "the oracle omits the Will discovery the mixed lane admits"
        );
    });
}
