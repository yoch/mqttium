//! The oracle of a wait's bound (`Runtime::check_wait_bound`) catches a
//! source that brought its instant forward while the wait kept an older
//! one: for each source, a defect planted in the wait reads it as it was
//! at the first wait after the plant (`wait_bound::Planted::Stale`), an
//! act then brings it forward, and the next wait is refused as late. For
//! the kept part, a maintenance owed while the wait kept the part as if
//! none were (`Planted::OwedKept`); a sweep input written without
//! discarding the part is `scalar_bound`'s case.
use super::scalar_snapshot::{open_persistent, with_snapshotting_runtime};
use super::scalar_waits::*;
use super::*;
use crate::runtime::wait_bound::{PLANTED, Planted, Source};

/// The defect planted, for this thread until dropped.
struct Plant;

impl Plant {
    fn on(defect: Planted) -> Self {
        PLANTED.with(|planted| planted.set(defect));
        Self
    }
}

impl Drop for Plant {
    fn drop(&mut self) {
        PLANTED.with(|planted| planted.set(Planted::None));
    }
}

/// The message of the panic `act` ends in, if any.
fn panic_of(act: impl FnOnce()) -> Option<String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(act))
        .err()
        .map(|payload| {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default()
        })
}

/// At rest on `clock` (nothing bounds the wait), plants `defect`, takes
/// one wait (which reads the planted source as it is then), runs `act`,
/// and requires the next wait to be refused as late.
#[track_caller]
fn caught(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    defect: Planted,
    act: impl FnOnce(&mut Runtime<'_>, Instant),
) {
    rest(runtime, clock);
    let now = clock.now();
    let _plant = Plant::on(defect);
    runtime.scalars_moved();
    assert_eq!(runtime.wait_bound(now), None, "not at rest");
    let message = panic_of(|| {
        act(runtime, now);
        runtime.wait_bound(now);
    })
    .unwrap_or_else(|| panic!("{defect:?}: the late bound passed the oracle"));
    assert!(
        message.contains("the stored wait bound is late"),
        "{defect:?}: caught for another reason: {message}"
    );
}

#[test]
fn a_core_timer_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(runtime, &clock, Planted::Stale(Source::Timers), |r, now| {
            r.timers.insert(
                mqttiumd_contract::ids::DeadlineToken::new(u64::MAX),
                now + Duration::from_millis(5),
            );
        });
    });
}

#[test]
fn a_connection_deadline_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(runtime, &clock, Planted::Stale(Source::Peers), |r, _| {
            let (generation, socket) = peer(r);
            std::mem::forget(socket);
            let peer = r.peers.get_mut(&generation).unwrap();
            r.peer_deadlines
                .arm(generation, peer, r.started, r.credit_progress);
            assert!(r.peer_deadlines.earliest().is_some(), "no deadline armed");
        });
    });
}

#[test]
fn a_counters_summary_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(Source::Counters),
            |r, now| {
                r.counters_due = Some(now + Duration::from_millis(5));
            },
        );
    });
}

#[test]
fn a_parked_page_expiry_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(Source::ParkedPage),
            |r, now| {
                r.parked_page_due = Some(now + Duration::from_millis(5));
            },
        );
    });
}

#[test]
fn a_session_deadline_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(runtime, &clock, Planted::Stale(Source::Sessions), |r, _| {
            // A detached session's timer owes the clock checkpoint.
            r.expiry_timers.insert(
                SessionId::new(7),
                ExpiryTimer {
                    guard: SessionGuard {
                        session: SessionId::new(7),
                        opened_by: None,
                    },
                    detached: SessionDetachment {
                        operation: OperationId::new(
                            StoreIncarnation::new(1),
                            RunEpoch::new(1),
                            LogicalOwnerId::new(0),
                            OperationSeq::new(7),
                        ),
                        deadline: None,
                    },
                    queued: false,
                },
            );
        });
    });
}

#[test]
fn the_tick_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(runtime, &clock, Planted::Stale(Source::Tick), |_, _| {
            // The tick bounds every wait again (`_uncapped` restores the
            // test's setting).
            UNCAPPED_IDLE.with(|uncapped| uncapped.set(false));
        });
    });
}

#[test]
fn a_will_discovery_read_stale_is_caught() {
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
            ..connect_packet(b"oracle-discovery")
        };
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        caught(
            runtime,
            &clock,
            Planted::Stale(Source::WillDiscovery),
            |r, now| {
                r.last_will_scan = now - Duration::from_millis(40);
                r.close(generation, "test_close").unwrap();
                owe_will_discovery(r, &clock);
            },
        );
    });
}

#[test]
fn a_direct_snapshot_read_stale_is_caught() {
    with_snapshotting_runtime(|runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(runtime, &clock, Planted::Stale(Source::Snapshot), |r, _| {
            let (_, socket) = open_persistent(r, b"oracle-snapshot");
            std::mem::forget(socket);
        });
    });
}

#[test]
fn a_skipped_sweep_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(Source::SkippedSweep),
            |r, _| {
                // The last observation of the message clock is forgotten:
                // the next sweep is not skipped.
                r.message_expiry_observation = None;
            },
        );
    });
}

#[test]
fn a_maintenance_owed_while_the_part_is_kept_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(runtime, &clock, Planted::OwedKept, |r, _| {
            r.maintenance_needed = true;
        });
    });
}
