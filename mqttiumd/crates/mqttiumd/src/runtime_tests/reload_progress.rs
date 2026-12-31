//! A policy reload goes on to its end in a quiet broker: no step of the
//! event waits for a stimulus that nothing announces, and its purged
//! deliveries never take the place of the message-expiry sweep's answer.
//! Each case serves the run as the served loop does, with no periodic
//! pass (the waits are those the coordinator computes), unless it drives
//! the steps one by one to fix an order.

use super::peer_deadlines::Uncapped;
use super::reconcile_schedules::{
    ALICE, BOB, alice, configure, narrowing_rules, obligations, queued_for_offline, records,
    turns_until, until_reconciled, write_config_of,
};
use super::scalar_waits::SkipsEmptySweeps;
use super::settled_wait::{quiesce, with_settling_store_in};
use super::*;
use crate::session_time::testing::FakeClock;

/// How long a quiet run may take to finish a reload: the 50 ms pause of a
/// deferred page and a few passes.
const QUIET: Duration = Duration::from_secs(2);

/// Serves the run as the served loop does, without its periodic pass and
/// with the product's skip of an empty message-expiry sweep: each pass
/// ends in another pass or in the wait it computes, which only a signal
/// or its own instant ends. True once `done` holds, false when `within`
/// passed first.
fn served_until(
    runtime: &mut Runtime<'_>,
    within: Duration,
    done: impl Fn(&Runtime<'_>) -> bool,
) -> bool {
    let _uncapped = Uncapped::on();
    let _skips = SkipsEmptySweeps::on();
    let deadline = Instant::now() + within;
    loop {
        if done(runtime) {
            return true;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let end = runtime.after_pass(runtime.progress == before, true, now);
        if let Some(until) = end.wait_until() {
            runtime
                .wake
                .wait_until(Some(until.map_or(deadline, |until| until.min(deadline))));
        }
    }
}

/// A run on the direct (volatile) store, the one with which a productive
/// pass may wait at once, with its directory.
fn with_direct_runtime(test: impl FnOnce(&mut Runtime<'_>, &Path)) {
    with_settling_store_in(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Volatile {
            snapshot_interval: None,
        },
        128,
        |runtime, _, directory| test(runtime, directory),
    );
}

/// The store defers the first page of the purge: in a run with nothing
/// else to do, the page is sent again after its pause and the event ends,
/// on the direct store and with the threaded writer.
#[test]
fn a_deferred_page_is_sent_again_in_a_quiet_run() {
    fn case(runtime: &mut Runtime<'_>, layout: &str) {
        runtime.reload.test_deferrals = 1;
        runtime.reload_begin_rules(narrowing_rules());
        assert!(
            served_until(runtime, QUIET, |r| r.reload.event.is_none()),
            "{layout}: the event stalled: {:?}",
            runtime.reload_pages()
        );
    }
    with_direct_runtime(|runtime, _| {
        quiesce(runtime);
        case(runtime, "direct store");
    });
    with_runtime(128, |runtime, _| case(runtime, "threaded writer"));
}

/// While a deferred page waits for its pause, the wait the coordinator
/// computes ends no later than the instant the page is sent again (the
/// oracle of the wait's bound requires the same instant from every
/// source).
#[test]
fn the_wait_ends_when_a_deferred_page_is_due() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        runtime.reload.test_deferrals = 1;
        runtime.reload_begin_rules(narrowing_rules());
        until_reconciled(runtime, |r| r.reload_pages().is_some_and(|p| p.3));
        let now = Instant::now();
        // Nothing else bounds the wait meanwhile.
        runtime.message_sweep.last = now + Duration::from_secs(60);
        runtime.scalars_moved();
        let until = runtime.wait_until(now);
        assert!(
            until.is_some_and(|until| until <= now + Duration::from_millis(50)),
            "the wait ends in {:?} with a page due within 50 ms",
            until.map(|until| until.saturating_duration_since(now))
        );
    });
}

/// A second SIGHUP read while the first event's page is out: when that
/// page is answered the first event ends and the second begins in the
/// same pass, and with no further traffic the second also ends.
#[test]
fn a_second_sighup_taken_at_the_end_of_the_first_event_completes() {
    with_direct_runtime(|runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        quiesce(runtime);
        write_config_of(directory, &[ALICE], Some("topic read a\n"));
        runtime.reload.request.raise();
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(
            runtime.reload_pages().map(|p| p.0),
            Some(true),
            "the first event's page is not out"
        );
        write_config_of(directory, &[ALICE], Some("topic read b\n"));
        runtime.reload.request.raise();
        assert!(
            served_until(runtime, QUIET, |_| {
                records(directory, "policy_reload_completed").len() == 2
            }),
            "the second event did not end: {:?}, completed {:?}",
            runtime.reload_pages(),
            records(directory, "policy_reload_completed")
        );
    });
}

/// A reload removes a user who holds an offline session: the event ends
/// once that session is revoked, though the revocation commits in the
/// drain of a pass, after the event's step of that pass ran.
#[test]
fn a_reload_ends_after_revoking_the_session_of_a_removed_user() {
    with_direct_runtime(|runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let (generation, mut client) = peer(runtime);
        {
            let peer = runtime.peers.get_mut(&generation).unwrap();
            peer.version = Some(codec::Version::V5);
            peer.auth =
                crate::security::PeerAuth::User(SharedBytes::copy_from(b"alice", 64).unwrap());
        }
        runtime
            .connect_admitted(generation, alice(b"alice-c", codec::Version::V5))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime.close(generation, "test_offline").unwrap();
        until(runtime, |r| {
            r.owner
                .session_owners()
                .any(|(_, owner, bound)| !bound && owner.is_some_and(|o| o.as_slice() == b"alice"))
        });
        quiesce(runtime);
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        assert!(
            served_until(runtime, QUIET, |_| {
                records(directory, "policy_reload_completed").len() == 1
            }),
            "the event did not end: {:?}, sessions {:?}",
            runtime.reload_pages(),
            runtime.owner.session_owners().count()
        );
        assert!(
            runtime
                .owner
                .session_owners()
                .all(|(_, owner, _)| owner.is_none_or(|o| o.as_slice() != b"alice")),
            "a session of the removed user is left"
        );
    });
}

/// A QoS 1 publication of `t` with a Message Expiry Interval of 1 s.
fn expiring(packet_id: u16) -> Vec<u8> {
    let [high, low] = packet_id.to_be_bytes();
    vec![0, 1, b't', high, low, 5, 0x02, 0, 0, 0, 1, b'x']
}

/// An offline subscriber holds five queued copies, two of which expire.
/// A message-expiry sweep removes expired ones; before its answer is
/// read, the reload's purge removes the others and its removals reach the
/// coordinator first, their input not yet taken. Each batch is applied
/// once (the subscriber's queue count ends at zero), the sweep's answer
/// is not discarded, and a later sweep is sent.
#[test]
fn a_purge_page_read_before_a_sweeps_answer_loses_neither() {
    let reading = |tick| SessionClockReading {
        domain: [0x5f; 32],
        tick,
        civil: 0,
    };
    const START: u64 = 1_000_000_000_000;
    let clock = Arc::new(FakeClock::new(reading(START)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (session, (source, mut publisher)) = queued_for_offline(runtime, 3);
        for id in 4..=5 {
            runtime.packet(source, 0x32, expiring(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        assert_eq!(runtime.owner.queued_count(session), Some(5));
        clock.set(reading(START + 2_000_000_000));
        runtime.message_sweep.last = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        let first = runtime.message_sweep.request().expect("a sweep");
        let sweep = next_control_reply(runtime);
        let removed = match &sweep {
            ControlResponse::MessageExpiry { result: Ok(s), .. } => Some(s.removed.len()),
            _ => None,
        };
        assert!(
            removed.is_some_and(|removed| removed > 0),
            "the sweep removed no expired copy"
        );
        runtime.reload_begin_rules(narrowing_rules());
        let deadline = Instant::now() + PATIENCE;
        // Until the purge's page is answered and its removals offered.
        while runtime.reload_pages().is_some_and(|p| p.2 == 0) {
            assert!(Instant::now() < deadline, "{:?}", runtime.reload_pages());
            runtime.writer_results().unwrap();
            runtime.reload_progress(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        runtime.reload_progress(Instant::now()).unwrap();
        // The sweep's answer, before any drain took the purge's removals.
        runtime.apply_control_response(sweep).unwrap();
        assert_eq!(
            records(directory, "message_expiry_result_ignored"),
            Vec::<String>::new(),
            "the sweep's answer was discarded"
        );
        until_reconciled(runtime, |r| {
            r.reload.event.is_none() && r.message_sweep.removed.is_none()
        });
        // The sweep goes on to its end.
        turns_until(runtime, Instant::now, |r| {
            r.message_sweep.request().is_none()
                && r.message_sweep.cursor().is_none()
                && r.message_sweep.removed.is_none()
                && r.inputs.is_empty()
        });
        assert_eq!(obligations(directory), 0);
        assert_eq!(
            runtime.owner.queued_count(session),
            Some(0),
            "a batch of removals was not applied"
        );
        clock.set(reading(START + 3_000_000_000));
        runtime.message_sweep.last = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        assert!(
            runtime
                .message_sweep
                .request()
                .is_some_and(|request| request != first),
            "no later sweep was sent"
        );
    });
}

/// The directives each `restart_required` record names, by generation.
fn restarts(directory: &Path) -> Vec<(u64, Vec<String>)> {
    super::reconcile_schedules::journal_of(directory, "restart_required")
        .iter()
        .map(|record| {
            let details = &record["details"];
            (
                details["generation"].as_u64().unwrap(),
                details["directives"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| name.as_str().unwrap().to_owned())
                    .collect(),
            )
        })
        .collect()
}

/// A setting a reload cannot apply is compared with the value the running
/// broker uses, not with the last file read: `max_keepalive` 60 at
/// start-up, then 30, 30 again and 60. Each file of 30 names it; the file
/// of 60 names nothing.
#[test]
fn a_setting_that_needs_a_restart_is_compared_with_the_running_value() {
    with_runtime(128, |runtime, directory| {
        let conf = directory.join("mosquitto.conf");
        let write = |keepalive: u16| {
            std::fs::write(
                &conf,
                format!(
                    "listener 1883 127.0.0.1\nallow_anonymous true\nmax_keepalive {keepalive}\n"
                ),
            )
            .unwrap();
        };
        write(60);
        configure(runtime, &conf);
        for (reload, keepalive) in [30, 30, 60].into_iter().enumerate() {
            write(keepalive);
            runtime.reload.request.raise();
            turns_until(runtime, Instant::now, |_| {
                records(directory, "policy_reload_completed").len() == reload + 1
            });
        }
        let named = vec!["max_keepalive".to_owned()];
        assert_eq!(restarts(directory), vec![(1, named.clone()), (2, named)]);
    });
}

/// The message-expiry sweep's answer is lost after its page committed
/// (the writer's seam that drops a successful answer; the store itself
/// answers an uncertain commit with a failure). Under a queue bound the
/// same page sent again finds nothing, and the copies it removed would
/// stay counted: the lost answer stops the run instead. Without a bound
/// the page is sent again (the cases of the retry).
#[cfg(feature = "test-hooks")]
#[test]
fn a_lost_sweep_answer_under_a_queue_bound_stops_the_run() {
    let reading = |tick| SessionClockReading {
        domain: [0x60; 32],
        tick,
        civil: 0,
    };
    const START: u64 = 1_000_000_000_000;
    let clock = Arc::new(FakeClock::new(reading(START)));
    let controls = Directory::new();
    let hooks = Hooks {
        directory: Some(controls.0.clone()),
        pause: vec![],
    };
    with_runtime_clock_hooks(128, clock.clone(), hooks, |runtime, directory| {
        let (session, (source, mut publisher)) = queued_for_offline(runtime, 0);
        runtime.packet(source, 0x32, expiring(1)).unwrap();
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        assert_eq!(runtime.owner.queued_count(session), Some(1));
        clock.set(reading(START + 2_000_000_000));
        std::fs::write(controls.0.join("drop-next-message-expire-result"), b"drop").unwrap();
        runtime.message_sweep.last = Instant::now() - Duration::from_millis(101);
        runtime.expire_messages().unwrap();
        let unknown = next_control_reply(runtime);
        assert!(matches!(
            unknown,
            ControlResponse::MessageExpiryUnknown { .. }
        ));
        assert_eq!(obligations(directory), 0, "the page did not commit");
        match runtime.apply_control_response(unknown) {
            Err(failure) => assert_eq!(failure.code, "message_expiry_result_unknown"),
            Ok(()) => {
                // The page is sent again and finds nothing.
                runtime.expire_messages().unwrap();
                let reply = next_control_reply(runtime);
                runtime.apply_control_response(reply).unwrap();
                until(runtime, |r| {
                    r.inputs.is_empty() && r.message_sweep.removed.is_none()
                });
                assert_eq!(
                    runtime.owner.queued_count(session),
                    Some(0),
                    "a copy the store removed is still counted"
                );
            }
        }
    });
}
