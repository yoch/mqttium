//! The oracle of a wait's bound (`Runtime::check_wait_bound`) catches a
//! source that brought its instant forward while the wait kept an older
//! one: for each source, a defect planted in the wait reads it as it was
//! at the first wait after the plant (`wait_bound::Planted::Stale`), an
//! act then brings it forward, and the next wait is refused as late. For
//! the kept part and the maintenance read beside it, a maintenance owed
//! that the wait does not read (`Planted::OwedKept`); a sweep input
//! written without discarding the part is `scalar_bound`'s case, and a
//! Will barrier installed while the part kept is empty. The scalar part is also
//! compared on its own: an earlier tick hides a stale scalar instant from
//! the whole bound. An earlier bound is refused too: a removed core timer
//! kept as their earliest.
use super::scalar_snapshot::{open_persistent, with_snapshotting_runtime};
use super::scalar_waits::*;
use super::scalar_will_barrier::pending_barrier;
use super::*;
use crate::runtime::wait_bound::{DeadlineSource, PLANTED, Planted};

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

thread_local! {
    /// The witnesses plant the omission of their source
    /// (`Planted::Missing`) in place of its stale reading.
    static OMITTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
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
    // The omission of the source in place of its stale reading.
    let defect = match defect {
        Planted::Stale(source) if OMITTED.with(std::cell::Cell::get) => Planted::Missing(source),
        defect => defect,
    };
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

/// The store deferred the first page of the purge of `event` until `at`.
fn defer_the_purge(event: &mut reload::Event, at: Instant) {
    let mut from = wait_bound::OwedInstant::NONE;
    from.set(Some(at));
    event.walk = reload::Walk::Owed(None, from);
}

#[test]
fn a_core_timer_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::CoreTimers),
            |r, now| {
                r.timers.insert(
                    mqttiumd_contract::ids::DeadlineToken::new(u64::MAX),
                    now + Duration::from_millis(5),
                );
            },
        );
    });
}

#[test]
fn a_connection_deadline_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let mut socket = None;
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::PeerDeadlines),
            |r, _| {
                let (generation, client) = peer(r);
                socket = Some(client);
                let peer = r.peers.get_mut(&generation).unwrap();
                r.peer_deadlines
                    .arm(generation, peer, r.started, r.progress_at);
                assert!(r.peer_deadlines.earliest().is_some(), "no deadline armed");
            },
        );
        drop(socket);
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
            Planted::Stale(DeadlineSource::CountersSummary),
            |r, now| {
                r.counters_due.set(Some(now + Duration::from_millis(5)));
            },
        );
    });
}

#[test]
fn a_word_to_the_watchdog_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::Watchdog),
            |r, now| {
                r.alive_due.set(Some(now + Duration::from_millis(5)));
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
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::SessionExpiry),
            |r, _| {
                // A detached session's timer owes the clock checkpoint.
                r.session_deadlines.hold(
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
            },
        );
    });
}

#[test]
fn the_tick_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::Tick),
            |_, _| {
                // The tick bounds every wait again (`_uncapped` restores the
                // test's setting).
                UNCAPPED_IDLE.with(|uncapped| uncapped.set(false));
            },
        );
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
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::WillDiscovery),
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
        let mut socket = None;
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::DirectSnapshot),
            |r, _| {
                socket = Some(open_persistent(r, b"oracle-snapshot").1);
            },
        );
        drop(socket);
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
            Planted::Stale(DeadlineSource::MessageExpiry),
            |r, _| {
                // The last observation of the message clock is forgotten:
                // the next sweep is not skipped.
                r.message_sweep.seen = None;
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

#[test]
fn a_will_barrier_owed_while_the_empty_part_is_kept_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let mut socket = None;
        caught(runtime, &clock, Planted::OwedKept, |r, now| {
            let (_, client) =
                pending_barrier(r, b"oracle-barrier", now + Duration::from_millis(5), None);
            socket = Some(client);
        });
        drop(socket);
    });
}

/// With the tick bounding the wait 20 ms from now, a scalar instant 50 ms
/// from now read stale leaves the whole bound the same instant: the
/// scalar part's own comparison refuses it.
#[test]
fn a_scalar_instant_read_stale_behind_the_tick_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        // The tick bounds every wait again (`_uncapped` restores the
        // test's setting).
        UNCAPPED_IDLE.with(|uncapped| uncapped.set(false));
        let _plant = Plant::on(Planted::Stale(DeadlineSource::PolicyReload));
        runtime.scalars_moved();
        assert_eq!(runtime.wait_bound(now), now.checked_add(IDLE_TICK));
        let message = panic_of(|| {
            runtime.reload_begin_rules(super::reconcile_schedules::narrowing_rules());
            let event = runtime.reload.event.as_deref_mut().expect("an event");
            defer_the_purge(event, now + Duration::from_millis(50));
            assert_eq!(runtime.wait_bound(now), now.checked_add(IDLE_TICK));
        })
        .expect("the stale scalar instant passed the oracle");
        assert!(
            message.contains("the stored scalar bound"),
            "caught for another reason: {message}"
        );
    });
}

/// A removed core timer kept as their earliest instant makes the wait end
/// at it with nothing due: the bound is refused as early.
#[test]
fn a_removed_timer_kept_as_the_earliest_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        let _plant = Plant::on(Planted::RemovedTimerKept);
        let token = mqttiumd_contract::ids::DeadlineToken::new(u64::MAX);
        let at = now + Duration::from_millis(5);
        runtime.timers.insert(token, at);
        assert_eq!(runtime.wait_bound(now), Some(at));
        let message = panic_of(|| {
            runtime.timers.remove(token, at);
            runtime.wait_bound(now);
        })
        .expect("the early bound passed the oracle");
        assert!(
            message.contains("the stored wait bound is early"),
            "caught for another reason: {message}"
        );
    });
}

#[test]
fn a_dropped_copies_record_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::QueueDropped),
            |r, now| {
                let journal = &mut r.queue_dropped;
                let held = journal.pending.get_or_insert_default(SessionId::new(7));
                *held = (
                    Some(now + Duration::from_millis(5) - QUEUE_DROPPED_INTERVAL),
                    1,
                );
                journal.due.set(journal.due_recomputed());
            },
        );
    });
}

#[test]
fn a_maintenance_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::Maintenance),
            |r, _| {
                r.maintenance_needed = true;
            },
        );
    });
}

#[test]
fn a_will_barrier_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let mut socket = None;
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::WillBarrier),
            |r, now| {
                let (_, client) =
                    pending_barrier(r, b"stale-barrier", now + Duration::from_millis(5), None);
                socket = Some(client);
            },
        );
        drop(socket);
    });
}

#[test]
fn a_deferred_reload_page_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::PolicyReload),
            |r, now| {
                r.reload_begin_rules(super::reconcile_schedules::narrowing_rules());
                let event = r.reload.event.as_deref_mut().expect("an event");
                defer_the_purge(event, now + Duration::from_millis(5));
            },
        );
    });
}

#[test]
fn a_look_for_room_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::PageRoom),
            |r, now| {
                r.stored_reads.line.wait(SessionId::new(1), None);
                r.stored_reads.line.refused(None, 1);
                r.room.look_at(now + Duration::from_millis(5));
            },
        );
    });
}

#[test]
fn a_reading_of_the_broker_topics_read_stale_is_caught() {
    with_runtime(128, |runtime, _| {
        let (reader, mut socket) = super::qos0_order::client(runtime, b"reader", 8);
        let mut subscribe = vec![0, 1, 0, 0, 6];
        subscribe.extend_from_slice(b"$SYS/x\0");
        runtime.packet(reader, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        caught(
            runtime,
            &clock,
            Planted::Stale(DeadlineSource::SysTopics),
            |r, now| {
                r.sys = super::sys_tree::SysTree::new(10, now + Duration::from_millis(5));
            },
        );
    });
}

/// The witness, for `source`, that the oracle of the bound catches a
/// stale reading of it: every source has one (no wildcard).
pub(super) fn stale_witness(source: DeadlineSource) -> fn() {
    match source {
        DeadlineSource::CoreTimers => a_core_timer_read_stale_is_caught,
        DeadlineSource::PeerDeadlines => a_connection_deadline_read_stale_is_caught,
        DeadlineSource::CountersSummary => a_counters_summary_read_stale_is_caught,
        DeadlineSource::Watchdog => a_word_to_the_watchdog_read_stale_is_caught,
        DeadlineSource::QueueDropped => a_dropped_copies_record_read_stale_is_caught,
        DeadlineSource::SessionExpiry => a_session_deadline_read_stale_is_caught,
        DeadlineSource::Tick => the_tick_read_stale_is_caught,
        DeadlineSource::PageRoom => a_look_for_room_read_stale_is_caught,
        DeadlineSource::SysTopics => a_reading_of_the_broker_topics_read_stale_is_caught,
        DeadlineSource::Maintenance => a_maintenance_read_stale_is_caught,
        DeadlineSource::WillDiscovery => a_will_discovery_read_stale_is_caught,
        DeadlineSource::WillBarrier => a_will_barrier_read_stale_is_caught,
        DeadlineSource::DirectSnapshot => a_direct_snapshot_read_stale_is_caught,
        DeadlineSource::MessageExpiry => a_skipped_sweep_read_stale_is_caught,
        DeadlineSource::PolicyReload => a_deferred_reload_page_read_stale_is_caught,
    }
}

/// The witness, for `source`, that the oracle of the bound catches its
/// omission from the wait (`Planted::Missing`): the stale witness's act,
/// with the source never read.
pub(super) fn omission_witness(source: DeadlineSource) {
    struct Omitted;
    impl Drop for Omitted {
        fn drop(&mut self) {
            OMITTED.with(|omitted| omitted.set(false));
        }
    }
    OMITTED.with(|omitted| omitted.set(true));
    let _omitted = Omitted;
    stale_witness(source)();
}
