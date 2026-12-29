//! The deterministic schedules of a policy reload (the reconcile event):
//! where a publication is judged, what an event purges and what it leaves
//! to finish. Each drives the event step by step (`reload_progress`) with
//! the store and the core of a real run.

use super::*;

/// Anonymous clients may publish on `t` and read only `nothing/#`: a
/// subscriber of `t` that could read it under `AllowAll` can no longer.
pub(super) fn narrowing_rules() -> Arc<crate::auth::acl::AclPolicy> {
    Arc::new(crate::auth::acl::AclPolicy::new(
        crate::auth::acl::AclRules::parse(b"topic write t\ntopic read nothing/#\n").unwrap(),
    ))
}

/// One step of the run and one of the event, until `condition`.
#[track_caller]
pub(super) fn until_reconciled(
    runtime: &mut Runtime<'_>,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) && Instant::now() < deadline {
        pump(runtime);
        runtime.reload_progress(Instant::now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(condition(runtime), "the event did not progress");
}

fn stored(directory: &Path) -> mqttiumd_store_api::DurableState {
    mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap()
}

pub(super) fn obligations(directory: &Path) -> usize {
    stored(directory).obligations.len()
}

/// Schedule 1: a publication whose receivers were chosen before the swap
/// (old policy) commits before the event's purge, which then removes its
/// delivery to the narrowed subscriber; a publication after the swap never
/// selects that subscriber. The purged delivery releases its place in the
/// subscriber's queue count.
#[test]
fn reconcile_selection_before_swap_commits_before_purge() {
    with_runtime(128, |runtime, directory| {
        // The per-session count is kept only under a bound.
        runtime.owner.set_queue_limit(1000);
        // An offline subscriber of `t`, anonymous.
        let (subscriber, mut sub) = connected(runtime, b"narrowed");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        runtime.close(subscriber, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        let session = runtime
            .owner
            .session_owners()
            .next()
            .map(|(guard, _, _)| guard.session)
            .unwrap();
        let (source, mut publisher) = connected(runtime, b"publisher");
        // Chosen under the old policy: its admission is drafted, then the
        // event begins before it is answered.
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.owner.queued_count(session),
            Some(1),
            "the selection took no place in the subscriber's queue count"
        );
        runtime.reload_begin_rules(narrowing_rules());
        until_reconciled(runtime, |r| r.reload.event.is_none());
        let (first, body) = read_frame(&mut publisher);
        assert_eq!(
            (first, body.get(2)),
            (0x40, None),
            "the old publication was refused"
        );
        assert_eq!(
            obligations(directory),
            0,
            "the narrowed delivery was not purged"
        );
        until(runtime, |r| r.owner.queued_count(session).unwrap_or(0) == 0);
        // After the swap: the subscriber is not selected.
        runtime.packet(source, 0x32, publish_body(2)).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x40);
        assert_eq!(
            obligations(directory),
            0,
            "a new publication selected a narrowed reader"
        );
        let journal = super::journal_file_text(directory.join("events.jsonl"));
        assert!(
            journal
                .lines()
                .any(|l| l.contains("policy_reload_completed")
                    && l.contains("\"purged_obligations\":1")),
            "{journal}"
        );
    });
}

/// Schedule 3: while an event is under way, a CONNECT of a principal it
/// touches waits; a Will publication is not planned; at its end both go on.
/// A held CONNECT answered at its deadline is answered busy (Server busy,
/// 0x89), not closed silently.
#[test]
fn reconcile_control_lane_gating_and_busy_timeout() {
    with_runtime(128, |runtime, _directory| {
        // The event is not driven yet: it stays under way.
        runtime.reload_begin_rules(narrowing_rules());
        assert!(!runtime.owner.will_discovery_startable());
        let (held, mut client) = peer(runtime);
        runtime.connect(held, connect_packet(b"held")).unwrap();
        pump(runtime);
        assert!(
            runtime.reload_holds(held),
            "the CONNECT of a touched principal went on"
        );
        assert!(
            runtime.session_requests.is_empty(),
            "its session was opened"
        );
        // Its deadline: answered busy.
        let at = runtime.peers[&held]
            .connect_at(runtime.started, runtime.limits.settings.bounds.connect)
            .expect("a CONNECT deadline");
        runtime.peer_deadline_check(held, at, false, true).unwrap();
        assert!(
            !runtime.reload_holds(held),
            "the hold outlived its deadline"
        );
        let (first, body) = read_frame(&mut client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0x89)));
        // A second CONNECT, held, goes on once the event ends.
        let (later, mut other) = peer(runtime);
        runtime.connect(later, connect_packet(b"later")).unwrap();
        assert!(runtime.reload_holds(later));
        until_reconciled(runtime, |r| r.reload.event.is_none());
        until(runtime, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut other);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)));
        assert!(!runtime.reload_holds(later));
    });
}

/// Schedule 2, and the rule on claimed rows: a subscriber whose outgoing
/// window (2) is full, with more deliveries behind than may be claimed
/// ahead of it (8), is narrowed. Those claimed for sending are delivered
/// and finish when acknowledged; the others are purged, released from the
/// session's queue count, and never sent.
#[test]
fn reconcile_claimed_finishes_unclaimed_purged() {
    with_runtime(128, |runtime, directory| {
        let (subscriber, mut sub) = peer(runtime);
        runtime
            .connect(
                subscriber,
                codec::Connect {
                    receive_maximum: 2,
                    ..connect_packet(b"narrowed")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        let session = runtime
            .owner
            .session_owners()
            .next()
            .map(|(guard, _, _)| guard.session)
            .unwrap();
        let (source, mut publisher) = connected(runtime, b"publisher");
        // Together, so that some are claimed while the window is full.
        for id in 1..=14 {
            runtime.packet(source, 0x32, publish_body(id)).unwrap();
        }
        for _ in 1..=14 {
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        let receive = |runtime: &mut Runtime<'_>, sub: &mut TcpStream| {
            let (first, body) = served_frame(runtime, sub);
            assert_eq!(first, 0x32);
            [0x40, 2, body[3], body[4]]
        };
        // Two sent (the window), the others waiting.
        let mut answers = VecDeque::new();
        for _ in 0..2 {
            answers.push_back(receive(runtime, &mut sub));
        }
        assert_eq!(obligations(directory), 14);
        let claimed = stored(directory).outbound;
        runtime.reload_begin_rules(narrowing_rules());
        until_reconciled(runtime, |r| r.reload.event.is_none());
        // One more may have been claimed before the purge read it.
        let left = stored(directory);
        assert!(
            claimed.keys().all(|id| left.obligations.contains_key(id)),
            "a claimed delivery was purged"
        );
        assert!(
            left.obligations.keys().eq(left.outbound.keys()),
            "an unclaimed delivery was kept"
        );
        assert!((2..=10).contains(&left.obligations.len()));
        // The claimed ones finish, each sent when the window has its place.
        for _ in 2..left.obligations.len() {
            sub.write_all(&answers.pop_front().unwrap()).unwrap();
            answers.push_back(receive(runtime, &mut sub));
        }
        for answer in answers {
            sub.write_all(&answer).unwrap();
        }
        until(runtime, |_| obligations(directory) == 0);
        until(runtime, |r| r.owner.queued_count(session).unwrap_or(0) == 0);
        // Nothing else is sent.
        sub.set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        let mut byte = [0u8; 1];
        pump(runtime);
        assert!(
            !matches!(sub.read(&mut byte), Ok(n) if n > 0),
            "a purged delivery was sent"
        );
    });
}

/// No frame reaches `client` while the run is served for `wait`.
fn silent_for(runtime: &mut Runtime<'_>, client: &mut TcpStream, wait: Duration) -> bool {
    let deadline = Instant::now() + wait;
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut byte = [0u8; 1];
    let silent = loop {
        match client.peek(&mut byte) {
            Ok(_) => break false,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("the connection failed: {error}"),
        }
        if Instant::now() >= deadline {
            break true;
        }
        pump(runtime);
        let _ = runtime.reload_progress(Instant::now());
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    silent
}

/// Access rules of one text.
fn rules(text: &[u8]) -> Arc<crate::auth::acl::AclPolicy> {
    Arc::new(crate::auth::acl::AclPolicy::new(
        crate::auth::acl::AclRules::parse(text).unwrap(),
    ))
}

/// The journal's records of `kind`.
pub(super) fn records(directory: &Path, kind: &str) -> Vec<String> {
    let pattern = format!("\"kind\":\"{kind}\"");
    super::journal_text(directory)
        .lines()
        .filter(|line| line.contains(&pattern))
        .map(str::to_owned)
        .collect()
}

/// A new anonymous connection subscribes to `t` at QoS 1; returns it once
/// its SUBACK is read.
fn subscribed(runtime: &mut Runtime<'_>, client_id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = connected(runtime, client_id);
    runtime
        .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
    let (first, body) = served_frame(runtime, &mut client);
    assert_eq!((first, body.last()), (0x90, Some(&1)), "SUBACK");
    (generation, client)
}

/// Schedule 4: a retained QoS 1 write and a SUBSCRIBE that opens a replay,
/// both drafted under the old policy, commit before the event's purge. The
/// replay goes on under the new policy, which gives it nothing. After the
/// event a SUBSCRIBE of the narrowed reader replays nothing (it may not
/// read), and a reader that may read is not served a retained value whose
/// producer may no longer write it (`check_retain_source`).
#[test]
fn reconcile_retained_in_flight_ordering() {
    with_runtime(128, |runtime, directory| {
        let (source, mut publisher) = connected(runtime, b"publisher");
        let (reader, mut sub) = connected(runtime, b"narrowed");
        // The retained write and the SUBSCRIBE, drafted under the old
        // policy; the event begins before either is answered.
        runtime.packet(source, 0x33, publish_body(1)).unwrap();
        runtime
            .packet(reader, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        runtime.drain_inputs().unwrap();
        runtime.reload_begin_rules(narrowing_rules());
        until_reconciled(runtime, |r| r.reload.event.is_none());
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        let (first, body) = served_frame(runtime, &mut sub);
        assert_eq!((first, body.last()), (0x90, Some(&1)), "SUBACK");
        let store =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            store.retained.contains_key(b"t".as_slice()),
            "the old retained write did not commit"
        );
        assert!(store.obligations.is_empty(), "a replayed copy was kept");
        assert!(
            silent_for(runtime, &mut sub, Duration::from_millis(300)),
            "the old replay was served under the new policy"
        );
        let store =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(store.replay_streams.is_empty(), "the old replay goes on");
        // After the event: the narrowed reader is replayed nothing.
        let (_, mut late) = subscribed(runtime, b"late");
        assert!(
            silent_for(runtime, &mut late, Duration::from_millis(300)),
            "a narrowed reader was replayed a retained value"
        );
        // A reader that may read, a producer that may write: served.
        runtime.reload_begin_rules(rules(b"topic readwrite t\n"));
        until_reconciled(runtime, |r| r.reload.event.is_none());
        let (_, mut allowed) = subscribed(runtime, b"allowed");
        let (first, _) = served_frame(runtime, &mut allowed);
        assert_eq!(first & 0xf0, 0x30, "a permitted replay was not served");
        // The producer (anonymous) may no longer write `t`: the retained
        // value is not served to a reader that may read it.
        runtime.reload_begin_rules(rules(b"topic read t\n"));
        until_reconciled(runtime, |r| r.reload.event.is_none());
        let (_, mut source_checked) = subscribed(runtime, b"source");
        assert!(
            silent_for(runtime, &mut source_checked, Duration::from_millis(300)),
            "a retained value its producer may no longer write was served"
        );
    });
}

/// An offline anonymous subscriber of `t` (QoS 1) with `copies` QoS 1
/// publications queued for it by an anonymous publisher, still connected.
/// Returns the subscriber's session and the publisher.
pub(super) fn queued_for_offline(
    runtime: &mut Runtime<'_>,
    copies: u16,
) -> (
    mqttiumd_contract::ids::SessionId,
    (ConnectionGeneration, TcpStream),
) {
    // The per-session count is kept only under a bound.
    runtime.owner.set_queue_limit(1000);
    let (subscriber, mut sub) = connected(runtime, b"narrowed");
    runtime
        .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
    assert_eq!(read_frame(&mut sub).0, 0x90);
    runtime.close(subscriber, "test_offline").unwrap();
    runtime.drain_inputs().unwrap();
    let session = runtime
        .owner
        .session_owners()
        .next()
        .map(|(guard, _, _)| guard.session)
        .unwrap();
    let (source, mut publisher) = connected(runtime, b"publisher");
    for id in 1..=copies {
        runtime.packet(source, 0x32, publish_body(id)).unwrap();
        until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
    }
    (session, (source, publisher))
}

/// Schedule 5: pages of the purge the store defers. The new policy stays
/// in force during the stall (a publication does not select the narrowed
/// reader), the same page is sent again after its pause as often as it is
/// deferred and the stall is journalled once, a CONNECT of the narrowed
/// principal held meanwhile is answered busy at its deadline; the event
/// ends with exactly the queued copies purged, each once, and the
/// session's queue count released.
#[test]
fn reconcile_stalled_retry_idempotent() {
    with_runtime(128, |runtime, directory| {
        let (session, (source, mut publisher)) = queued_for_offline(runtime, 5);
        assert_eq!(obligations(directory), 5);
        assert_eq!(runtime.owner.queued_count(session), Some(5));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.reload.test_page_rows = Some(2);
        runtime.reload_begin_rules(narrowing_rules());
        // The first page (two copies) is applied; the second is not sent.
        let deadline = Instant::now() + PATIENCE;
        while runtime.reload_pages() != Some((false, true, 2, false)) {
            assert!(Instant::now() < deadline, "{:?}", runtime.reload_pages());
            pump(runtime);
            if runtime.reload_pages() == Some((false, true, 2, false)) {
                break;
            }
            runtime.reload_progress(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(obligations(directory), 3);
        // The next two pages sent are deferred by the store.
        runtime.reload.test_deferrals = 2;
        let mut published = false;
        let deadline = Instant::now() + PATIENCE;
        loop {
            assert!(Instant::now() < deadline, "{:?}", runtime.reload_pages());
            pump(runtime);
            if runtime.reload_pages().map(|p| p.2) != Some(2) {
                break;
            }
            runtime.reload_progress(clock.now()).unwrap();
            if !published && records(directory, "policy_reload_deferred").len() == 1 {
                // During the stall: the new policy is in force.
                runtime.packet(source, 0x32, publish_body(6)).unwrap();
                until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
                assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
                assert_eq!(
                    obligations(directory),
                    3,
                    "a stalled event let the narrowed reader be selected"
                );
                published = true;
            }
            // Not before the pause: a deferred page waits its 50 ms.
            if runtime.reload_pages() == Some((false, true, 2, true)) {
                runtime.reload_progress(clock.now()).unwrap();
                assert_eq!(
                    runtime.reload_pages(),
                    Some((false, true, 2, true)),
                    "a deferred page was sent again before its pause"
                );
                clock.advance(Duration::from_millis(50));
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(published);
        assert_eq!(runtime.reload.test_deferrals, 0, "both were deferred");
        let deferred = records(directory, "policy_reload_deferred");
        assert_eq!(deferred.len(), 1, "one record per stall: {deferred:?}");
        assert!(
            deferred.iter().all(|r| r.contains("\"resumed\":true")),
            "a deferred page was not resumed from its cursor: {deferred:?}"
        );
        assert_eq!(runtime.reload_pages().map(|p| p.2), Some(4));
        assert_eq!(obligations(directory), 1);
        // A long stall: a CONNECT of the narrowed principal is held, and
        // answered busy at its deadline.
        runtime.reload.test_deferrals = u32::MAX;
        let (held, mut client) = accepted_peer(runtime);
        runtime.connect(held, connect_packet(b"held")).unwrap();
        assert!(runtime.reload_holds(held));
        let taken = runtime.peers[&held].connect_since(runtime.started);
        for _ in 0..3 {
            runtime.turn_at(clock.now()).unwrap();
        }
        clock.advance(taken + CONNECT_DEADLINE - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(runtime.reload_holds(held), "answered before its deadline");
        clock.advance(Duration::from_millis(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!runtime.reload_holds(held));
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0x89)),
            "not answered busy"
        );
        assert!(runtime.reload.event.is_some(), "the stalled event ended");
        // The store answers again: the event ends.
        runtime.reload.test_deferrals = 0;
        let deadline = Instant::now() + PATIENCE;
        while runtime.reload.event.is_some() {
            assert!(Instant::now() < deadline, "{:?}", runtime.reload_pages());
            pump(runtime);
            clock.advance(Duration::from_millis(50));
            runtime.reload_progress(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(obligations(directory), 0);
        assert_eq!(
            records(directory, "policy_reload_deferred").len(),
            2,
            "a page answered ends a stall: the next one is journalled"
        );
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"purged_obligations\":5"),
            "{completed:?}"
        );
        until(runtime, |r| r.owner.queued_count(session).unwrap_or(0) == 0);
    });
}

/// Schedule 5, its other half: only a page the store could not decide
/// (`Unavailable`) is sent again. Any other answer of the store to a page
/// is the run's failure (the fatal stop), not a retry.
#[test]
fn reconcile_store_fault_other_than_unavailable_is_fatal() {
    use mqttiumd_store_api::ReadError;
    for fault in [
        ReadError::InvalidData,
        ReadError::LimitExceeded,
        ReadError::Io,
        ReadError::AllocationFailed,
    ] {
        with_runtime(128, |runtime, directory| {
            queued_for_offline(runtime, 1);
            runtime.reload_begin_rules(narrowing_rules());
            let generation = runtime.reload.generation.wrapping_add(1);
            runtime.reload_progress(Instant::now()).unwrap();
            assert_eq!(
                runtime.reload_pages().map(|p| p.0),
                Some(true),
                "the first page was not sent"
            );
            let failure = runtime
                .reconcile_page_done(generation, Err(fault))
                .expect_err("a store fault was taken as a deferral");
            assert_eq!(
                (failure.code, failure.read.map(|(error, _)| error)),
                ("durable_read", Some(fault))
            );
            assert!(records(directory, "policy_reload_deferred").is_empty());
        });
    }
}

/// Listeners that offer credentials, anonymous access allowed, no
/// password file: a claimed user name is the principal.
pub(super) fn claimed_names() -> crate::auth::gate::AuthState {
    crate::auth::gate::AuthState::new(
        vec![crate::auth::gate::ListenerAuth {
            offered: true,
            allow_anonymous: true,
            passwords: None,
        }],
        CONNECT_DEADLINE,
    )
}

/// A CONNECT of `client` that claims the user name `user`.
pub(super) fn connect_as(client: &[u8], user: &str) -> codec::Connect {
    codec::Connect {
        credentials: codec::Credentials {
            user_name: Some(user.into()),
            password: None,
            flagged: true,
        },
        ..connect_packet(client)
    }
}

/// The start-up pass on the run's store under `rules`, driven to its end
/// as the start of a run drives it; returns its journal record.
fn startup_pass(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    rules: mqttiumd_contract::access::SharedAccess,
) -> String {
    runtime.access = rules;
    runtime.reload_startup_begin().unwrap();
    until_reconciled(runtime, |r| r.reload.event.is_none());
    records(directory, "policy_startup_pass")
        .pop()
        .expect("a start-up pass record")
}

/// Schedule 6: a run stops in the middle of an event, one page of its
/// purge committed. The next start's total pass, under the rules in
/// force, purges every remaining unclaimed copy the reader may no longer
/// read, keeps each copy already claimed for sending, and ends the session
/// of an owner no listener admits. A second start's pass changes nothing.
#[test]
fn reconcile_crash_mid_event_startup_total() {
    let directory = Directory::new();
    let run = |test: &mut dyn FnMut(&mut Runtime<'_>, &Path)| {
        with_runtime_at(
            &directory.0,
            128,
            128,
            TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap())),
            Hooks::default(),
            |runtime, directory| test(runtime, directory),
        );
    };
    let mut purged_before = 0;
    let mut kept = Vec::new();
    run(&mut |runtime, directory| {
        runtime.auth = claimed_names();
        // A user's detached session.
        let (gone, mut socket) = peer(runtime);
        runtime
            .connect(gone, connect_as(b"gone-client", "gone"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut socket).0, 0x20);
        runtime.close(gone, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        // A connected reader with a window of one: the first copy is claimed,
        // and any other that is read with it.
        let (claimed, mut reader) = peer(runtime);
        runtime
            .connect(
                claimed,
                codec::Connect {
                    receive_maximum: 1,
                    ..connect_packet(b"claimed")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut reader).0, 0x20);
        runtime
            .packet(claimed, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut reader).0, 0x90);
        // An offline reader with five copies queued.
        queued_for_offline(runtime, 5);
        assert_eq!(served_frame(runtime, &mut reader).0 & 0xf0, 0x30);
        assert_eq!(obligations(directory), 10);
        // The event begins; one page commits; the run stops there.
        runtime.reload.test_page_rows = Some(2);
        runtime.reload_begin_rules(narrowing_rules());
        let deadline = Instant::now() + PATIENCE;
        let first_page = |r: &Runtime<'_>| {
            r.reload_pages()
                .filter(|&(out, cursor, _, _)| !out && cursor)
                .map(|p| p.2)
        };
        while first_page(runtime).is_none() {
            assert!(Instant::now() < deadline, "{:?}", runtime.reload_pages());
            pump(runtime);
            if first_page(runtime).is_some() {
                break;
            }
            runtime.reload_progress(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        purged_before = first_page(runtime).unwrap();
        assert!(purged_before > 0, "the first page purged nothing");
        assert_eq!(obligations(directory) as u64, 10 - purged_before);
        assert!(records(directory, "policy_reload_completed").is_empty());
    });
    run(&mut |runtime, directory| {
        assert_eq!(runtime.owner.session_owners().count(), 4);
        kept = stored(directory).outbound.into_keys().collect();
        assert!(!kept.is_empty(), "no copy was claimed");
        let pass = startup_pass(runtime, directory, narrowing_rules());
        assert!(pass.contains("\"closed_sessions\":1"), "{pass}");
        let purged = 10 - purged_before - kept.len() as u64;
        assert!(
            pass.contains(&format!("\"purged_obligations\":{purged}")),
            "{purged}: {pass}"
        );
        let left: Vec<_> = stored(directory).obligations.into_keys().collect();
        assert_eq!(left, kept, "not the claimed copies alone were kept");
        assert!(
            runtime
                .owner
                .session_owners()
                .all(|(_, owner, _)| owner.is_none()),
            "the session of an owner no listener admits survived"
        );
    });
    run(&mut |runtime, directory| {
        let pass = startup_pass(runtime, directory, narrowing_rules());
        assert!(
            pass.contains("\"closed_sessions\":0") && pass.contains("\"purged_obligations\":0"),
            "a second pass changed something: {pass}"
        );
        assert_eq!(obligations(directory), kept.len());
        assert_eq!(runtime.owner.session_owners().count(), 3);
    });
}

/// A password-file line in the format of `mosquitto_passwd` (`$7$`): the
/// made-up user `alice`, password `alice-pw`. It has 1,000 iterations, not
/// the 20,000 of that program: a check has the time of its CONNECT on the
/// real clock, also where the clock of the test stands still.
pub(super) const ALICE: &str = "alice:$7$1000$Oifmzs3wOfsje4ifDGqqMqvKt08nzIlJGNuhfrNdgMHMynERxI3VTW7iWQnQBDbuVdRAa+2iugKTZQAs/WXXSg==$eLCUsow3AjwDO73uOGYJ3G0Y5LqQVuY73TkYur/6YgQq3aB7/5egi8CvSIs0Uk1uzQTitegVGWxbQzHMnTIwmg==";

/// The configuration file of a run that reloads: one listener, anonymous
/// access off, `alice` in the password file, and `acl` (access rules) as
/// its `acl_file` when given. Returns the file.
fn write_config(directory: &Path, acl: Option<&str>) -> PathBuf {
    write_config_of(directory, &[ALICE], acl)
}

/// `write_config` with the password-file `lines`.
pub(super) fn write_config_of(directory: &Path, lines: &[&str], acl: Option<&str>) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let passwd = directory.join("passwd");
    std::fs::write(&passwd, lines.join("\n") + "\n").unwrap();
    std::fs::set_permissions(&passwd, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mut text = format!(
        "listener 1883 127.0.0.1\nallow_anonymous false\npassword_file {}\n",
        passwd.display()
    );
    if let Some(rules) = acl {
        let path = directory.join("acl");
        std::fs::write(&path, rules).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        text.push_str(&format!("acl_file {}\n", path.display()));
    }
    let conf = directory.join("mosquitto.conf");
    std::fs::write(&conf, text).unwrap();
    conf
}

/// Gives the run the configuration of `conf` as the one in force, and the
/// file a SIGHUP reads again, in the turn that takes it.
pub(super) fn configure(runtime: &mut Runtime<'_>, conf: &Path) {
    let (report, parsed) = crate::config::check_file(conf).unwrap();
    let parsed = parsed.unwrap_or_else(|| panic!("{:?}", report.errors));
    runtime.auth = crate::auth::gate::AuthState::new(parsed.auth.clone(), CONNECT_DEADLINE);
    runtime.reload.source = Some(crate::runtime::reload::Source {
        path: conf.to_owned(),
        loaded: parsed,
        ports: Vec::new(),
    });
    runtime.reload.no_thread = true;
}

/// `alice`'s CONNECT of `client`, with her password, at `version`.
pub(super) fn alice(client: &[u8], version: codec::Version) -> codec::Connect {
    codec::Connect {
        version,
        credentials: codec::Credentials {
            user_name: Some("alice".into()),
            password: Some(zeroize::Zeroizing::new(b"alice-pw".to_vec()).into()),
            flagged: true,
        },
        ..connect_packet(client)
    }
}

/// Full turns of the run at `now()` until `condition`.
#[track_caller]
pub(super) fn turns_until(
    runtime: &mut Runtime<'_>,
    now: impl Fn() -> Instant,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(Instant::now() < deadline, "the run did not progress");
        runtime.turn_at(now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// A password check in flight when SIGHUP arrives: its verdict, judged
/// under the table the reload replaced, is checked again under the new
/// one; the CONNECT of the user the reload narrows is then held by the
/// event, and goes on at its end (CONNACK accepted) — or, the event
/// stalled, is answered busy at its CONNECT deadline (MQTT 5 0x89, MQTT
/// 3.1.1 return code 3), never closed silently.
#[test]
fn reconcile_hash_in_flight_across_sighup_retry_hold_busy() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config(directory, None));
        let (first, mut socket) = peer(runtime);
        runtime
            .wait_for_credentials(first, alice(b"a1", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&first].connected
        });
        assert_eq!(read_frame(&mut socket).1.get(1), Some(&0), "CONNACK");
        assert_eq!(runtime.auth.pool_counts().0, 1);
        // The event cannot end while the check is under way.
        runtime.reload.test_deferrals = u32::MAX;
        let (second, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(second, alice(b"a2", codec::Version::V5))
            .unwrap();
        write_config(directory, Some("user alice\ntopic read nothing/#\n"));
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        turns_until(runtime, Instant::now, |r| r.reload_holds(second));
        assert_eq!(
            runtime.auth.pool_counts().0,
            3,
            "the verdict of the replaced table was not checked again"
        );
        // The event ends: the held CONNECT goes on.
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.session_requests.is_empty()
        });
        let (first_byte, body) = read_frame(&mut client);
        assert_eq!((first_byte, body.get(1)), (0x20, Some(&0)), "not released");
        // A stalled event: the held CONNECTs are answered busy at their
        // deadline, MQTT 5 and MQTT 3.1.1.
        runtime.reload.test_deferrals = u32::MAX;
        let clock = crate::mono::Frozen::at(Instant::now());
        let (v5, mut client5) = accepted_peer(runtime);
        runtime
            .wait_for_credentials(v5, alice(b"a3", codec::Version::V5))
            .unwrap();
        let (v311, mut client311) = accepted_peer(runtime);
        runtime
            .wait_for_credentials(v311, alice(b"a4", codec::Version::V311))
            .unwrap();
        write_config(
            directory,
            Some("user alice\ntopic read nothing/#\ntopic deny nothing/x\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(
            runtime.reload.event.is_some(),
            "the second reload did not begin"
        );
        turns_until(
            runtime,
            || clock.now(),
            |r| r.reload_holds(v5) && r.reload_holds(v311),
        );
        assert_eq!(runtime.auth.pool_counts().0, 7);
        let taken = runtime.peers[&v5].connect_since(runtime.started);
        clock.advance(taken + CONNECT_DEADLINE - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(runtime.reload_holds(v5), "answered before its deadline");
        clock.advance(Duration::from_millis(1));
        runtime.turn_at(clock.now()).unwrap();
        let (first_byte, body) = read_frame(&mut client5);
        assert_eq!((first_byte, body.get(1)), (0x20, Some(&0x89)), "MQTT 5");
        let (first_byte, body) = read_frame(&mut client311);
        assert_eq!((first_byte, body.get(1)), (0x20, Some(&3)), "MQTT 3.1.1");
        assert!(runtime.reload.event.is_some());
        assert!(
            runtime.peers[&first].connected,
            "an unchanged user was closed"
        );
    });
}

/// What the reload does to the owner of a Will whose page was read before
/// it began.
#[derive(Clone, Copy, Debug)]
enum WillOwner {
    /// Still writes its topic: the Will fires at the end.
    Writes,
    /// May no longer write its topic: the Will is consumed unpublished.
    NoLongerWrites,
    /// Admitted by no listener: the Will is consumed unpublished.
    AdmittedNowhere,
}

fn will_page_in_flight_at_sighup(case: WillOwner) {
    with_runtime(128, |runtime, directory| {
        let (watch, mut watcher) = connected(runtime, b"watcher");
        let mut filter = vec![0, 1, 0, 0, 9];
        filter.extend_from_slice(b"atelier/#");
        filter.push(1);
        runtime.packet(watch, 0x82, filter).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(served_frame(runtime, &mut watcher).0, 0x90);
        // The page of a lost connection's Will, read before the reload.
        let (page, _client) = super::reply_permits::held_will_page(runtime);
        let wills = |directory: &Path| {
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite"))
                .unwrap()
                .wills
                .len()
        };
        assert_eq!(wills(directory), 1);
        let rules = match case {
            WillOwner::Writes | WillOwner::AdmittedNowhere => rules(b"topic readwrite atelier/#\n"),
            WillOwner::NoLongerWrites => rules(b"topic read atelier/#\n"),
        };
        if matches!(case, WillOwner::AdmittedNowhere) {
            runtime.auth = crate::auth::gate::AuthState::new(
                vec![crate::auth::gate::ListenerAuth {
                    offered: true,
                    allow_anonymous: false,
                    passwords: None,
                }],
                CONNECT_DEADLINE,
            );
        }
        // The event stalls: its pages are deferred for a while.
        runtime.reload.test_deferrals = 3;
        runtime.reload_begin_rules(rules);
        // The page read before the event is answered now.
        runtime.queue(page).unwrap();
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            pump(runtime);
            if runtime.reload.event.is_some() {
                runtime.reload_progress(Instant::now()).unwrap();
            }
            assert!(
                runtime.reload.event.is_none() || wills(directory) == 1,
                "{case:?}: the Will was decided during the event"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            !records(directory, "policy_reload_deferred").is_empty(),
            "{case:?}: the event did not stall"
        );
        until_reconciled(runtime, |r| r.reload.event.is_none());
        // Once the event is done the Will is read again and decided.
        until(runtime, |_| wills(directory) == 0);
        match case {
            WillOwner::Writes => {
                let (first, body) = served_frame(runtime, &mut watcher);
                assert_eq!(first & 0xf0, 0x30, "{case:?}: the Will was not published");
                assert!(body.ends_with(b"offline-private"));
            }
            WillOwner::NoLongerWrites | WillOwner::AdmittedNowhere => {
                assert!(
                    silent_for(runtime, &mut watcher, Duration::from_millis(300)),
                    "{case:?}: the Will was published"
                );
            }
        }
    });
}

/// A Will page read before SIGHUP and answered during the event: no Will
/// is published before the event is done (stalls included), and none is
/// lost. Then it fires, or is consumed unpublished when its owner may no
/// longer write its topic or is admitted by no listener.
#[test]
fn reconcile_will_page_in_flight_at_sighup() {
    for case in [
        WillOwner::Writes,
        WillOwner::NoLongerWrites,
        WillOwner::AdmittedNowhere,
    ] {
        will_page_in_flight_at_sighup(case);
    }
}

/// A password-file line as that of [`ALICE`]: the made-up user `bob`,
/// password `b0b:pw$x`.
pub(super) const BOB: &str = "bob:$7$1000$unXuLqYg36Y6YA+bMxYmhIqbosLQzzeCc4fzlRJ8Exy3SwdGBjyliyIq2BoVgPoziA4UuFMJxLsJkhs5bHVuqQ==$dA3SydQ/j8C7uVvga2ERmAnFQKZJPM7Gs1vIpqYlGPyv8rO0lJEvcTZ2LI+kVeDIvRU5x49yHhOwZ8UBTLBUEg==";

/// The journal's records of `kind`, read as JSON.
pub(super) fn journal_of(directory: &Path, kind: &str) -> Vec<serde_json::Value> {
    records(directory, kind)
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// A connection whose CONNECT, with credentials, is checked by the pool
/// and answered; its CONNACK read.
fn verified(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime.wait_for_credentials(generation, connect).unwrap();
    turns_until(runtime, Instant::now, |r| {
        r.session_requests.is_empty() && r.peers.get(&generation).is_some_and(|p| p.connected)
    });
    let (first, body) = read_frame(&mut client);
    assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK");
    (generation, client)
}

/// A user closed by SIGHUP because the new password file removes it: its
/// Will is not published, and it is not handled a second time by the
/// check of a Will when it fires: one close, one detach and one end of its
/// session, no Will publication committed.
#[test]
fn reconcile_removed_users_will_is_handled_once() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let bob = codec::Connect {
            credentials: codec::Credentials {
                user_name: Some("bob".into()),
                password: Some(zeroize::Zeroizing::new(b"b0b:pw$x".to_vec()).into()),
                flagged: true,
            },
            ..connect_packet(b"watcher")
        };
        let (watch, mut watcher) = verified(runtime, bob);
        let mut filter = vec![0, 1, 0, 0, 9];
        filter.extend_from_slice(b"atelier/#");
        filter.push(1);
        runtime.packet(watch, 0x82, filter).unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.inflight.is_empty() && r.inputs.is_empty()
        });
        assert_eq!(read_frame(&mut watcher).0, 0x90);
        let with_will = codec::Connect {
            will: super::will_connect(b"a", SessionExpiry::Never).will,
            ..alice(b"a", codec::Version::V5)
        };
        let (removed, mut client) = verified(runtime, with_will);
        let session = runtime.sessions[b"a".as_slice()].id.get().to_string();
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && !r.peers.contains_key(&removed)
        });
        let mut byte = [0u8; 1];
        assert!(
            matches!(client.read(&mut byte), Ok(0) | Err(_)),
            "the removed user is still connected"
        );
        assert!(
            silent_for(runtime, &mut watcher, Duration::from_millis(500)),
            "the removed user's Will was published"
        );
        let store =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(store.wills.is_empty(), "the Will was kept");
        assert!(
            store.operations.values().all(|row| !matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
            )),
            "the Will was handled again when it fired"
        );
        let key = removed.get().to_string();
        let closes = journal_of(directory, "connection_closed")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .count();
        assert_eq!(closes, 1, "the removed user's connection was closed twice");
        let changes: Vec<String> = journal_of(directory, "session_changed")
            .into_iter()
            .filter(|r| r["details"]["session"] == session)
            .map(|r| r["details"]["action"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(changes, ["Opened", "Detached", "Closed"], "{changes:?}");
        let done = records(directory, "policy_reload_completed");
        assert!(done[0].contains("\"closed_sessions\":1"), "{done:?}");
        assert!(
            runtime.peers[&watch].connected,
            "an unaffected user was closed"
        );
    });
}

/// An Open waiting in the lifecycle queue for the session of a user the
/// reload then removes: it is refused (the connection is closed without a
/// session), the session ends by revocation, and no operation is left
/// waiting in the queue or in the core.
#[test]
fn reconcile_open_waiting_in_the_lifecycle_queue_of_a_removed_user() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let (first, _) = verified(runtime, alice(b"a", codec::Version::V5));
        runtime.close(first, "test_offline").unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.owner.session_owners().all(|(_, _, bound)| !bound)
        });
        // Alice's CONNECT again, its hooks passed: its Open is queued once
        // the store answers, and waits there.
        let (again, mut client) = peer(runtime);
        let connect = alice(b"a", codec::Version::V5);
        {
            let peer = runtime.peers.get_mut(&again).unwrap();
            peer.version = Some(codec::Version::V5);
            peer.auth =
                crate::security::PeerAuth::User(SharedBytes::copy_from(b"alice", 64).unwrap());
        }
        runtime.connect_admitted(again, connect).unwrap();
        settings_applied(runtime);
        let deadline = Instant::now() + PATIENCE;
        while runtime.lifecycle.is_empty() {
            assert!(
                Instant::now() < deadline,
                "the Open never reached the queue"
            );
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(runtime.owner.lifecycle_count(), 0, "the Open was planned");
        // SIGHUP: alice is removed.
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none()
                && r.lifecycle.is_empty()
                && r.owner.lifecycle_count() == 0
                && r.session_requests.is_empty()
                && !r.peers.contains_key(&again)
        });
        runtime.lifecycle.check_consistent();
        assert!(
            runtime.will_connects.is_empty(),
            "an open waits on a Will read"
        );
        client
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        if let Ok((first, body)) = try_read_frame(&mut client) {
            assert!(
                first != 0x20 || body.get(1) != Some(&0),
                "the removed user's Open was accepted"
            );
        }
        assert!(
            runtime
                .owner
                .session_owners()
                .all(|(_, owner, _)| owner.is_none_or(|o| o.as_slice() != b"alice")),
            "the removed user's session survived"
        );
        let done = records(directory, "policy_reload_completed");
        assert!(done[0].contains("\"closed_sessions\":1"), "{done:?}");
    });
}

/// A PUBLISH received before SIGHUP and still waiting behind earlier work
/// (not yet stepped) when the event swaps the policy, from a user whose
/// write right the reload removes: it is judged under the new rules —
/// answered 0x87 (Not authorized) in order after the publication before
/// it, and not routed — while the publication stepped before the swap is
/// delivered.
#[test]
fn reconcile_deferred_publish_is_judged_under_the_new_rules() {
    with_runtime(128, |runtime, _directory| {
        let (_, mut sub) = subscribed(runtime, b"reader");
        let (source, mut publisher) = connected(runtime, b"publisher");
        // Stepped under the old policy: its admission is drafted.
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.reload_begin_rules(rules(b"topic read t\n"));
        // Received, waiting behind the first.
        runtime.packet(source, 0x32, publish_body(2)).unwrap();
        assert!(!runtime.inputs.is_empty());
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.inputs.is_empty() && r.inflight.is_empty()
        });
        let (first, body) = served_frame(runtime, &mut publisher);
        assert_eq!((first, &body[..2]), (0x40, &[0, 1][..]));
        assert!(body.get(2).is_none_or(|&code| code == 0), "{body:?}");
        let (first, body) = served_frame(runtime, &mut publisher);
        assert_eq!(
            (first, &body[..2], body.get(2)),
            (0x40, &[0, 2][..], Some(&0x87)),
            "the waiting PUBLISH was not judged under the new rules"
        );
        let (first, body) = served_frame(runtime, &mut sub);
        assert_eq!(first & 0xf0, 0x30);
        assert_eq!(&body[body.len() - 1..], b"v");
        sub.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
        assert!(
            silent_for(runtime, &mut sub, Duration::from_millis(300)),
            "the refused PUBLISH was routed"
        );
    });
}

/// A client that stops reading, with frames queued for it, when SIGHUP
/// arrives: the event's swap waits for the owner's outbox to be empty.
/// The client negotiated no Keep Alive, so no deadline ever closes it.
/// The event must still end, and a CONNECT it holds must go on: what
/// waits for that client's output is the client's own deliveries, not the
/// owner's outbox.
#[test]
fn reconcile_completes_while_a_client_does_not_read() {
    reconcile_with_a_client_that_does_not_read(0);
}

/// The same client also writes on its socket while it does not read: a
/// PINGREQ owes it a PINGRESP its full output refuses, and that frame
/// stays in the owner's outbox (one: nothing more of it is read while it
/// waits). The event must still end.
#[test]
fn reconcile_completes_while_a_client_that_does_not_read_keeps_writing() {
    reconcile_with_a_client_that_does_not_read(64);
}

/// `reconcile_completes_while_a_client_does_not_read`, the client sending
/// `pings` PINGREQs once it stopped reading.
fn reconcile_with_a_client_that_does_not_read(pings: usize) {
    with_runtime(4096, |runtime, directory| {
        let (slow, mut reader) = peer(runtime);
        let mut connect = connect_packet(b"slow-reader");
        connect.keep_alive = 0;
        runtime.connect(slow, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut reader).0, 0x20);
        runtime
            .packet(slow, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut reader).0, 0x90);
        let (source, mut publisher) = connected(runtime, b"publisher");
        until(runtime, |r| {
            r.inflight.is_empty() && r.inputs.is_empty() && r.frames.is_empty()
        });
        // The client stops reading: nothing drains its output from now on.
        let (lane, _held) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        let _original = std::mem::replace(
            &mut runtime.peers.get_mut(&slow).unwrap().io.outgoing,
            lane.into(),
        );
        for index in 0..300u16 {
            let [high, low] = index.to_be_bytes();
            runtime
                .packet(source, 0x30, vec![0, 1, b't', 0, high, low])
                .unwrap();
            runtime.drain_inputs().unwrap();
        }
        for id in 1..=20u16 {
            runtime.packet(source, 0x32, publish_body(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        // When it still writes, on its socket, a PINGREQ owes it a
        // PINGRESP it never reads: that frame stays in the owner's outbox.
        reader.write_all(&[0xc0, 0].repeat(pings)).unwrap();
        for _ in 0..40 {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        let outbox_empty = runtime.owner.outbox_is_empty();
        assert!(
            runtime
                .peers
                .get(&slow)
                .is_some_and(|p| p.closing().is_none()),
            "the slow client was closed before the reload"
        );
        // SIGHUP; a CONNECT of the narrowed principal is held by it.
        runtime.reload_begin_rules(narrowing_rules());
        let (held, mut client) = peer(runtime);
        runtime.connect(held, connect_packet(b"held")).unwrap();
        assert!(runtime.reload_holds(held));
        let began = Instant::now();
        while runtime.reload.event.is_some() && began.elapsed() < Duration::from_secs(5) {
            runtime.turn_at(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.reload.event.is_none(),
            "pings {pings}: the event stalled behind a client that does not read (outbox empty before: {outbox_empty}, now: {}, slow client closing: {:?}, after {:?})",
            runtime.owner.outbox_is_empty(),
            runtime.peers.get(&slow).map(|p| p.closing()),
            began.elapsed()
        );
        turns_until(runtime, Instant::now, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)), "the held CONNECT");
        assert!(records(directory, "policy_reload_completed").len() == 1);
    });
}

/// A `$7$` password-file line of `user` with `password`, at `iterations`.
fn passwd_line(user: &str, password: &str, iterations: u32) -> String {
    fn base64(bytes: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n =
                chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }
    let salt: Vec<u8> = (0..64u8).map(|i| i.wrapping_mul(13)).collect();
    let digest = crate::auth::passwd::pbkdf2_sha512(password.as_bytes(), &salt, iterations);
    format!(
        "{user}:$7${iterations}${}${}",
        base64(&salt),
        base64(&digest[..])
    )
}

/// The iterations of the password lines of the reload cases: the workers
/// take a check only when the case lets them (a test hook), so a check
/// spans a reload by that order, whatever its cost and the machine's load.
const CHEAP: u32 = 1_000;

/// Lets the worker take the check just queued, then no other until the
/// case allows it (`allow_checks`).
fn hold_checks_after_the_first(runtime: &mut Runtime<'_>) {
    let patience = Instant::now() + PATIENCE;
    while runtime.auth.check_progress().0 == 0 {
        assert!(Instant::now() < patience, "the first check was not taken");
        thread::sleep(Duration::from_millis(1));
    }
    runtime.auth.allow_checks(Some(0));
}

/// Two reloads close together while a password check is in flight: the
/// first replaces the table (same lines), so the check is sent again; the
/// second changes the user's password while that second check runs. The
/// CONNECT is decided under the table in force when its verdict is read:
/// the old password no longer admits the user.
#[test]
fn reconcile_a_password_changed_by_a_second_reload_is_not_admitted_by_the_first_ones_check() {
    with_runtime(128, |runtime, directory| {
        let old = passwd_line("alice", "old-pw", CHEAP);
        configure(runtime, &write_config_of(directory, &[&old], None));
        let (connection, mut client) = peer(runtime);
        let connect = codec::Connect {
            credentials: codec::Credentials {
                user_name: Some("alice".into()),
                password: Some(zeroize::Zeroizing::new(b"old-pw".to_vec()).into()),
                flagged: true,
            },
            ..connect_packet(b"a")
        };
        runtime.wait_for_credentials(connection, connect).unwrap();
        hold_checks_after_the_first(runtime);
        // First SIGHUP: the same file, a new table.
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some());
        // The first verdict comes back and is checked again.
        turns_until(runtime, Instant::now, |r| r.auth.pool_counts().0 == 1);
        for _ in 0..20 {
            runtime.turn_at(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        assert!(
            runtime.auth.is_waiting(connection),
            "the check is not under way"
        );
        assert_eq!(
            runtime.auth.pool_counts().0,
            1,
            "the second check ended already"
        );
        // The second check runs; its verdict is read after the second
        // SIGHUP, which changes alice's password.
        runtime.auth.allow_checks(Some(1));
        let new = passwd_line("alice", "new-pw", CHEAP);
        write_config_of(directory, &[&new], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some());
        runtime.auth.allow_checks(None);
        turns_until(runtime, Instant::now, |r| !r.auth.is_waiting(connection));
        turns_until(runtime, Instant::now, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0x87)),
            "the old password admitted the user after the reload that changed it"
        );
    });
}

/// Three reloads in a row during one CONNECT's password check, the last
/// changing the user's password: each verdict computed against a replaced
/// table is checked again, as many times as reloads require, and the
/// CONNECT is decided under the table in force when its last verdict
/// returns: the old password no longer admits the user.
#[test]
fn reconcile_a_check_spanning_three_reloads_is_decided_under_the_last_table() {
    with_runtime(128, |runtime, directory| {
        let old = passwd_line("alice", "old-pw", CHEAP);
        configure(runtime, &write_config_of(directory, &[&old], None));
        let (connection, mut client) = peer(runtime);
        let connect = codec::Connect {
            credentials: codec::Credentials {
                user_name: Some("alice".into()),
                password: Some(zeroize::Zeroizing::new(b"old-pw".to_vec()).into()),
                flagged: true,
            },
            ..connect_packet(b"a")
        };
        runtime.wait_for_credentials(connection, connect).unwrap();
        hold_checks_after_the_first(runtime);
        for reload in 1..=3u64 {
            // Each reload arrives before the verdict of the check under way
            // is read; the third changes alice's password.
            if reload == 3 {
                let new = passwd_line("alice", "new-pw", CHEAP);
                write_config_of(directory, &[&new], None);
            }
            runtime.reload.request.raise();
            runtime.reload_if_asked().unwrap();
            assert!(runtime.reload.event.is_some(), "reload {reload}");
            // The verdict of the check this reload outdated comes back.
            turns_until(runtime, Instant::now, |r| r.auth.pool_counts().0 == reload);
            // ... and is read.
            for _ in 0..20 {
                runtime.turn_at(Instant::now()).unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
            assert!(
                runtime.auth.is_waiting(connection),
                "reload {reload}: a verdict of a replaced table decided the CONNECT"
            );
            assert_eq!(
                runtime.auth.pool_counts().0,
                reload,
                "reload {reload}: the next check ended already"
            );
            // The check sent again runs.
            runtime.auth.allow_checks(Some(1));
        }
        runtime.auth.allow_checks(None);
        turns_until(runtime, Instant::now, |r| !r.auth.is_waiting(connection));
        turns_until(runtime, Instant::now, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0x87)),
            "the old password admitted the user after the third reload changed it"
        );
        assert_eq!(runtime.auth.pool_counts().0, 4, "one check per table");
    });
}

/// Serves the run without the event's own step (`reload_progress`): a
/// reload under way stays before its swap.
fn served_before_swap(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(Instant::now() < deadline, "the run did not progress");
        runtime.drain_auth_results().unwrap();
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// A user with neither a connection nor a session when SIGHUP arrives,
/// whose read right on `t` the new file removes, connects between SIGHUP
/// and the swap. She is held until the event is done, so she cannot
/// subscribe under the old rules nor have a copy queued under them; no
/// copy she may no longer read is ever delivered to her. (Not held, she
/// subscribed, left, had a copy queued under the old rules, and was sent
/// it after the event: the branch kept below.)
#[test]
fn reconcile_a_user_with_nothing_at_sighup_gets_no_copy_she_may_no_longer_read() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let bob = |client: &[u8]| codec::Connect {
            credentials: codec::Credentials {
                user_name: Some("bob".into()),
                password: Some(zeroize::Zeroizing::new(b"b0b:pw$x".to_vec()).into()),
                flagged: true,
            },
            ..connect_packet(client)
        };
        let (source, mut publisher) = peer(runtime);
        runtime
            .wait_for_credentials(source, bob(b"publisher"))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&source].connected
        });
        assert_eq!(read_frame(&mut publisher).1.get(1), Some(&0), "CONNACK");
        // SIGHUP: alice may no longer read `t`; she holds nothing yet.
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic read nothing/#\nuser bob\ntopic readwrite t\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        // Before the swap: she connects, subscribes and leaves.
        let (reader, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(reader, alice(b"a", codec::Version::V5))
            .unwrap();
        served_before_swap(runtime, |r| {
            r.session_requests.is_empty()
                && (r.reload_holds(reader) || r.peers.get(&reader).is_some_and(|p| p.connected))
        });
        if runtime.reload_holds(reader) {
            // Held from SIGHUP to the end: she subscribes under the new
            // rules, which do not let her read `t`, and nothing reaches her.
            turns_until(runtime, Instant::now, |r| {
                r.reload.event.is_none() && r.session_requests.is_empty()
            });
            let (first, body) = read_frame(&mut client);
            assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK");
            runtime
                .packet(reader, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x90, "SUBACK");
            runtime.packet(source, 0x32, publish_body(1)).unwrap();
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40, "PUBACK");
            assert!(
                silent_for(runtime, &mut client, Duration::from_millis(300)),
                "a copy she may no longer read was delivered"
            );
            assert_eq!(obligations(directory), 0, "a copy was queued for her");
            return;
        }
        let (first, body) = read_frame(&mut client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK");
        runtime
            .packet(reader, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        served_before_swap(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            (first, body.last()),
            (0x90, Some(&1)),
            "SUBACK under the old rules"
        );
        runtime.close(reader, "test_offline").unwrap();
        served_before_swap(runtime, |r| !r.peers.contains_key(&reader));
        // A publication selects her offline session under the old rules.
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        served_before_swap(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x40, "PUBACK");
        assert_eq!(obligations(directory), 1, "no copy queued for her");
        // The event goes on to its end.
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        // She reconnects: the copy she may no longer read is not sent.
        let (again, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(again, alice(b"a", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers.get(&again).is_some_and(|p| p.connected)
        });
        let (first, body) = read_frame(&mut client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK again");
        assert!(
            silent_for(runtime, &mut client, Duration::from_millis(300)),
            "a copy she may no longer read was delivered after the event"
        );
        assert_eq!(obligations(directory), 0, "the copy was kept");
    });
}

/// The frames `client` is served within `wait`, the run served meanwhile:
/// their first bytes.
fn frames_within(runtime: &mut Runtime<'_>, client: &mut TcpStream, wait: Duration) -> Vec<u8> {
    let mut kinds = Vec::new();
    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        if !silent_for(runtime, client, Duration::from_millis(20)) {
            kinds.push(read_frame(client).0);
        }
    }
    kinds
}

/// The window between the swap and the page of the purge that reaches a
/// row: a user with nothing at SIGHUP, whose read right on `t` the new
/// file removes, has a copy queued for her offline session under the old
/// rules before the swap; she reconnects after the swap while the purge's
/// pages are deferred. She is held until the event is done, and then
/// gets nothing she may no longer read: the copy is never claimed.
#[test]
fn reconcile_a_user_connecting_between_swap_and_purge_is_held() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let bob = codec::Connect {
            credentials: codec::Credentials {
                user_name: Some("bob".into()),
                password: Some(zeroize::Zeroizing::new(b"b0b:pw$x".to_vec()).into()),
                flagged: true,
            },
            ..connect_packet(b"publisher")
        };
        let (source, mut publisher) = peer(runtime);
        runtime.wait_for_credentials(source, bob).unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&source].connected
        });
        assert_eq!(read_frame(&mut publisher).1.get(1), Some(&0), "CONNACK");
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic read nothing/#\nuser bob\ntopic readwrite t\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        // Before the swap: a session of hers with a copy queued.
        let (reader, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(reader, alice(b"a", codec::Version::V5))
            .unwrap();
        served_before_swap(runtime, |r| {
            r.session_requests.is_empty()
                && (r.reload_holds(reader) || r.peers.get(&reader).is_some_and(|p| p.connected))
        });
        if runtime.reload_holds(reader) {
            // Held from SIGHUP: nothing of hers is drafted under the old
            // rules. Her CONNECT goes on at the end, with nothing queued.
            turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
            turns_until(runtime, Instant::now, |r| r.session_requests.is_empty());
            let (first, body) = read_frame(&mut client);
            assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK");
            return;
        }
        assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
        runtime
            .packet(reader, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        served_before_swap(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90, "SUBACK");
        runtime.close(reader, "test_offline").unwrap();
        served_before_swap(runtime, |r| !r.peers.contains_key(&reader));
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        served_before_swap(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x40, "PUBACK");
        assert_eq!(obligations(directory), 1, "no copy queued for her");
        // The swap; the purge's pages are deferred.
        runtime.reload.test_deferrals = u32::MAX;
        turns_until(runtime, Instant::now, |r| {
            r.reload_pages().is_some_and(|(_, _, _, retry)| retry)
        });
        // She reconnects in the window.
        let (again, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(again, alice(b"a", codec::Version::V5))
            .unwrap();
        let mut served = Vec::new();
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            runtime.turn_at(Instant::now()).unwrap();
            served.extend(frames_within(
                runtime,
                &mut client,
                Duration::from_millis(20),
            ));
        }
        assert!(
            !served.iter().any(|first| first & 0xf0 == 0x30),
            "a copy the purge owed to remove was claimed and delivered in the window: {served:02x?}"
        );
        assert!(
            runtime.reload_holds(again),
            "her CONNECT was not held in the window: {served:02x?}"
        );
        // The purge goes on: she is answered, with nothing to read.
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.session_requests.is_empty()
        });
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0)),
            "CONNACK after the event"
        );
        assert!(
            silent_for(runtime, &mut client, Duration::from_millis(300)),
            "a copy she may no longer read was delivered after the event"
        );
        assert_eq!(obligations(directory), 0, "the copy was kept");
    });
}

/// A connection that refuses every frame from now on: its client does not
/// read, and its output queue, filled, keeps what it holds (its room is
/// known, and none is left, as in production).
fn stop_reading(runtime: &mut Runtime<'_>, connection: ConnectionGeneration) {
    let io = &runtime.peers[&connection].io;
    io.hold_output(true);
    while io
        .try_send_outgoing(net::Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from(vec![0xd0, 0]),
            payload: None,
            report: net::WriteReport::None,
            live: None,
        })
        .is_ok()
    {}
}

/// The PINGRESPs owed to `connection` that wait in the owner's outbox.
fn owed_pingresps(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> usize {
    runtime
        .owner
        .outbox()
        .pending()
        .filter(|pending| {
            matches!(
                pending.effect(),
                Effect::EmitFrame {
                    connection: key,
                    frame: OutboundFrame::Pingresp,
                    ..
                } if key.generation == connection
            )
        })
        .count()
}

/// A connection of `user` (password `pw`) as `client`, answered.
fn logged_in(
    runtime: &mut Runtime<'_>,
    client: &[u8],
    user: &str,
    edit: impl FnOnce(&mut codec::Connect),
) -> (ConnectionGeneration, TcpStream) {
    let (connection, mut socket) = peer(runtime);
    let mut connect = codec::Connect {
        credentials: codec::Credentials {
            user_name: Some(user.into()),
            password: Some(zeroize::Zeroizing::new(b"pw".to_vec()).into()),
            flagged: true,
        },
        ..connect_packet(client)
    };
    edit(&mut connect);
    runtime.wait_for_credentials(connection, connect).unwrap();
    turns_until(runtime, Instant::now, |r| {
        r.session_requests.is_empty() && r.peers.get(&connection).is_some_and(|p| p.connected)
    });
    let (first, body) = read_frame(&mut socket);
    assert_eq!((first, body.get(1)), (0x20, Some(&0)), "CONNACK of {user}");
    (connection, socket)
}

/// A client with no Keep Alive that does not read sends many more
/// PINGREQs than the owner's effect box has slots, on its socket, while
/// the event must revoke a removed user's detached session and a Will
/// waits on the event's gate: the event completes, the session is ended,
/// the Will is published after it, and the client is owed at most one
/// PINGRESP and is not closed.
#[test]
fn reconcile_completes_under_pingreq_flood_beyond_effect_box() {
    with_runtime(4096, |runtime, directory| {
        let lines: Vec<String> = ["alice", "bob", "carol", "dave"]
            .iter()
            .map(|user| passwd_line(user, "pw", 1_000))
            .collect();
        let all: Vec<&str> = lines.iter().map(String::as_str).collect();
        configure(runtime, &write_config_of(directory, &all, None));
        // alice's session, detached: the reload removes her.
        let (gone, _alice) = logged_in(runtime, b"alice-c", "alice", |_| {});
        runtime.close(gone, "test_offline").unwrap();
        turns_until(runtime, Instant::now, |r| !r.peers.contains_key(&gone));
        // bob reads `w`, where dave's Will goes.
        let (watcher, mut bob) = logged_in(runtime, b"bob-c", "bob", |_| {});
        runtime
            .packet(watcher, 0x82, vec![0, 1, 0, 0, 1, b'w', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut bob).0, 0x90);
        let (victim, dave) = logged_in(runtime, b"dave-c", "dave", |connect| {
            connect.will = Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"w", 1024).unwrap(),
                payload: SharedBytes::copy_from(b"gone", 1024).unwrap(),
                properties: Default::default(),
            });
        });
        // carol does not read and floods PINGREQs.
        let (slow, mut carol) = logged_in(runtime, b"carol-c", "carol", |connect| {
            connect.keep_alive = 0;
        });
        stop_reading(runtime, slow);
        let slots = runtime.owner.outbox().free_slots() + runtime.owner.outbox().len();
        carol.write_all(&[0xc0, 0].repeat(4 * slots)).unwrap();
        for _ in 0..200 {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(owed_pingresps(runtime, slow), 1, "PINGRESPs owed to carol");
        // SIGHUP: alice is removed; then dave's transport fails.
        let kept: Vec<&str> = all[1..].to_vec();
        write_config_of(directory, &kept, None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        let socket = socket2::Socket::from(dave);
        socket.set_linger(Some(Duration::ZERO)).unwrap();
        drop(socket);
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && !r.peers.contains_key(&victim)
        });
        let done = records(directory, "policy_reload_completed");
        assert!(done[0].contains("\"closed_sessions\":1"), "{done:?}");
        assert!(
            runtime
                .owner
                .session_owners()
                .all(|(_, owner, _)| owner.is_none_or(|o| o.as_slice() != b"alice")),
            "the removed user's session survived"
        );
        let (first, body) = served_frame(runtime, &mut bob);
        assert_eq!(first & 0xf0, 0x30, "the Will was not published");
        assert!(body.ends_with(b"gone"), "{body:?}");
        assert!(owed_pingresps(runtime, slow) <= 1);
        assert!(
            runtime
                .peers
                .get(&slow)
                .is_some_and(|p| p.closing().is_none()),
            "the client that does not read was closed"
        );
    });
}

/// A frame a full output refused waits in the owner's outbox when a
/// publication is drafted under the old policy: the drafted `Persist`
/// passes the frame in the dispatch, the flush does not wait for the frame,
/// and the admission commits before the request, whose purge then removes
/// its delivery to the narrowed reader. The refused frame is still owed
/// when the event ends.
#[test]
fn reconcile_flushes_drafted_persist_behind_refused_frame() {
    with_runtime(4096, |runtime, directory| {
        // An offline subscriber of `t`, anonymous: the rules narrow it.
        let (subscriber, mut sub) = connected(runtime, b"narrowed");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        runtime.close(subscriber, "test_offline").unwrap();
        runtime.drain_inputs().unwrap();
        // A client that does not read is owed a PINGRESP its output refused.
        let (slow, mut reader) = peer(runtime);
        let mut connect = connect_packet(b"slow-reader");
        connect.keep_alive = 0;
        runtime.connect(slow, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut reader).0, 0x20);
        stop_reading(runtime, slow);
        reader.write_all(&[0xc0, 0]).unwrap();
        until(runtime, |r| owed_pingresps(r, slow) == 1);
        // Behind it, a publication drafted under the old policy.
        let (source, mut publisher) = connected(runtime, b"publisher");
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        // It passed the refused frame: with the writer, or still in the box.
        assert_eq!(
            runtime.inflight.len() + runtime.owner.outbox().business_persists(),
            1,
            "the admission was not drafted"
        );
        assert_eq!(owed_pingresps(runtime, slow), 1, "the refused frame left");
        runtime.reload_begin_rules(narrowing_rules());
        until_reconciled(runtime, |r| r.reload.event.is_none());
        let (first, body) = read_frame(&mut publisher);
        assert_eq!(
            (first, body.get(2)),
            (0x40, None),
            "the old publication was refused"
        );
        assert_eq!(obligations(directory), 0, "the narrowed delivery was kept");
        let completed = records(directory, "policy_reload_completed");
        assert!(
            completed[0].contains("\"purged_obligations\":1"),
            "the drafted admission did not commit before the purge: {completed:?}"
        );
        assert_eq!(owed_pingresps(runtime, slow), 1, "the refused frame");
    });
}

/// Two publishers the event does not affect keep writing retained
/// publications, to a writer limited to one command in flight; when the
/// event begins, the admissions of a third wait for the writer, drafted. At
/// every turn each of the two has publications to read, and none is read
/// until the swap: the admissions of those already read drain, the event
/// completes while the stream goes on, and the stream is read again. The
/// writer commits only when the test lets it: the event is given a number
/// of commits, never a time.
#[test]
fn reconcile_swaps_under_steady_publish_stream() {
    /// The publications of each publisher left to read before every turn.
    const UNREAD: u64 = 4;
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_layout(4096, writer, Hooks::default(), |runtime, directory| {
        let (a, mut first) = connected(runtime, b"stream-a");
        let (b, mut second) = connected(runtime, b"stream-b");
        let (c, mut third) = connected(runtime, b"window");
        runtime.set_in_flight_limit(1);
        let read = |r: &Runtime<'_>| [a, b, c].map(|publisher| r.peers[&publisher].ingress);
        let start = read(runtime);
        let mut written = start;
        // One turn, each stream with publications to read before it.
        let mut turn = |runtime: &mut Runtime<'_>| {
            let read = read(runtime);
            for (n, client) in [&mut first, &mut second].into_iter().enumerate() {
                while written[n] < read[n] + UNREAD {
                    written[n] += 1;
                    let [high, low] = (written[n] as u16).to_be_bytes();
                    client
                        .write_all(&[0x31, 6, 0, 1, b'p', 0, high, low])
                        .unwrap();
                }
            }
            let deadline = Instant::now() + PATIENCE;
            while ![a, b]
                .iter()
                .all(|publisher| runtime.peers[publisher].io.has_pending_incoming())
            {
                assert!(Instant::now() < deadline, "the stream does not arrive");
                thread::sleep(Duration::from_millis(1));
            }
            runtime.turn_at(Instant::now()).unwrap();
        };
        gate.close();
        for id in 1..=crate::capacities::DEFAULT_INFLIGHT as u8 {
            third
                .write_all(&[0x33, 7, 0, 1, b'p', 0, id, 0, id])
                .unwrap();
        }
        until(runtime, |r| r.owner.outbox().business_persists() != 0);
        while read(runtime)[0] == start[0] || read(runtime)[1] == start[1] {
            turn(runtime);
        }
        assert_ne!(
            runtime.owner.outbox().business_persists(),
            0,
            "no drafted admission waits for the writer"
        );
        runtime.reload_begin_rules(rules(
            b"topic write t\ntopic write p\ntopic read nothing/#\n",
        ));
        turn(runtime);
        let taken = read(runtime);
        // At most one commit for each publication read before the swap, and
        // one for the page of the purge.
        let most = taken.iter().sum::<u64>() - start.iter().sum::<u64>() + 1;
        let mut commits = 0;
        while let Some((swapped, ..)) = runtime.reload_reached() {
            if !swapped {
                assert_eq!(read(runtime), taken, "read before the swap");
            }
            assert!(
                commits < most,
                "the event did not end in {commits} commits under a steady stream \
                 ({} drafted admissions in the outbox)",
                runtime.owner.outbox().business_persists()
            );
            gate.grant();
            commits += 1;
            turn(runtime);
        }
        assert_eq!(records(directory, "policy_reload_completed").len(), 1);
        gate.free();
        // The stream is read again: a QoS 1 publication behind it is
        // answered.
        first
            .write_all(&[0x32, 7, 0, 1, b't', 0, 1, 0, b'v'])
            .unwrap();
        let (kind, body) = served_frame(runtime, &mut first);
        assert_eq!((kind, &body[..2]), (0x40, &[0, 1][..]), "PUBACK");
    });
}

/// The window between the swap and the page of the purge that reaches a
/// row, for a session held at SIGHUP: alice's offline session has a copy
/// on `t` queued under the old rules; the new file removes her read right;
/// she reconnects after the swap while the purge's pages are deferred. She
/// is held until the event is done, and then gets nothing she may no
/// longer read.
#[test]
fn reconcile_a_session_owner_reconnecting_between_swap_and_purge_is_held() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let (reader, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(reader, alice(b"a", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers.get(&reader).is_some_and(|p| p.connected)
        });
        assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
        runtime
            .packet(reader, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x90, "SUBACK");
        runtime.close(reader, "test_offline").unwrap();
        until(runtime, |r| !r.peers.contains_key(&reader));
        let (source, mut publisher) = peer(runtime);
        runtime
            .wait_for_credentials(
                source,
                codec::Connect {
                    credentials: codec::Credentials {
                        user_name: Some("bob".into()),
                        password: Some(zeroize::Zeroizing::new(b"b0b:pw$x".to_vec()).into()),
                        flagged: true,
                    },
                    ..connect_packet(b"publisher")
                },
            )
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&source].connected
        });
        assert_eq!(read_frame(&mut publisher).1.get(1), Some(&0), "CONNACK");
        runtime.packet(source, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut publisher).0, 0x40, "PUBACK");
        assert_eq!(obligations(directory), 1, "no copy queued for her");
        // SIGHUP; the swap; the purge's pages are deferred.
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic read nothing/#\nuser bob\ntopic readwrite t\n"),
        );
        runtime.reload.test_deferrals = u32::MAX;
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.reload_pages().is_some_and(|(_, _, _, retry)| retry)
        });
        let (again, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(again, alice(b"a", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| r.reload_holds(again));
        let mut served = Vec::new();
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            runtime.turn_at(Instant::now()).unwrap();
            served.extend(frames_within(
                runtime,
                &mut client,
                Duration::from_millis(20),
            ));
        }
        assert!(served.is_empty(), "served in the window: {served:02x?}");
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.session_requests.is_empty()
        });
        let (first, body) = read_frame(&mut client);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0)),
            "CONNACK after the event"
        );
        assert!(
            silent_for(runtime, &mut client, Duration::from_millis(300)),
            "a copy she may no longer read was delivered after the event"
        );
        assert_eq!(obligations(directory), 0, "the copy was kept");
    });
}

/// Drives an event that replaces the rules in force by `rules` to its end.
fn reloaded(runtime: &mut Runtime<'_>, rules: Arc<crate::auth::acl::AclPolicy>) {
    runtime.reload_begin_rules(rules);
    until_reconciled(runtime, |r| r.reload.event.is_none());
}

/// The rules in force grant anonymous clients reading `t` and the user
/// `carol` reading `a`; the event's rules take reading `t` from anonymous
/// clients and give `carol` `b` as well. Many copies are queued for an
/// anonymous offline subscriber, and the purge runs one row per page:
/// while it runs, carol (whose rights only widened) connects without
/// waiting, an anonymous CONNECT is held, and the event's record gives
/// the pages and the purged copies.
#[test]
fn reconcile_a_widened_user_connects_without_waiting_during_a_many_page_purge() {
    with_runtime(128, |runtime, directory| {
        runtime.auth = claimed_names();
        reloaded(
            runtime,
            rules(b"topic readwrite t\nuser carol\ntopic read a\n"),
        );
        let (_, _publisher) = queued_for_offline(runtime, 12);
        assert_eq!(obligations(directory), 12);
        runtime.reload.test_page_rows = Some(1);
        runtime.reload_begin_rules(rules(
            b"topic write t\nuser carol\ntopic read a\ntopic read b\n",
        ));
        // A page is out or waiting: the purge is under way.
        turns_until(runtime, Instant::now, |r| {
            r.reload_pages().is_some_and(|(_, cursor, ..)| cursor)
        });
        // The purge is kept under way while they connect.
        runtime.reload.test_deferrals = u32::MAX;
        let (widened, mut carol) = peer(runtime);
        runtime
            .connect(widened, connect_as(b"carol-c", "carol"))
            .unwrap();
        assert!(!runtime.reload_holds(widened), "a widened user was held");
        let (narrowed, mut anonymous) = peer(runtime);
        runtime
            .connect(narrowed, connect_packet(b"anonymous-c"))
            .unwrap();
        assert!(runtime.reload_holds(narrowed), "a narrowed client went on");
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers.get(&widened).is_some_and(|p| p.connected)
        });
        assert!(
            runtime.reload.event.is_some(),
            "the purge ended before the widened user was answered"
        );
        let (first, body) = read_frame(&mut carol);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)), "carol's CONNACK");
        runtime.reload.test_deferrals = 0;
        until_reconciled(runtime, |r| r.reload.event.is_none());
        until(runtime, |r| r.session_requests.is_empty());
        let (first, body) = read_frame(&mut anonymous);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0)),
            "released at the end"
        );
        assert_eq!(obligations(directory), 0);
        let done = records(directory, "policy_reload_completed");
        let last = done.last().expect("a completed record");
        assert!(
            last.contains("\"purged_obligations\":12"),
            "the purge did not reach every row: {last}"
        );
        assert!(
            ["\"pages\":12", "\"pages\":13"]
                .iter()
                .any(|pages| last.contains(pages)),
            "one row per page: {last}"
        );
    });
}

/// A reload that changes only the password file, the access rules
/// identical, purges nothing and reads no row (its one request swaps the
/// writer's copy of the policy): no page is counted. While it lasts, a
/// user it keeps connects without being held.
#[test]
fn reconcile_a_password_only_reload_sends_no_page() {
    with_runtime(128, |runtime, directory| {
        let acl = "user alice\ntopic readwrite t\nuser bob\ntopic readwrite t\n";
        configure(
            runtime,
            &write_config_of(directory, &[ALICE, BOB], Some(acl)),
        );
        runtime.reload.rules = Some(rules(acl.as_bytes()));
        // bob's line goes; the rules stay as they are.
        write_config_of(directory, &[ALICE], Some(acl));
        runtime.reload.test_deferrals = 1;
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        let (kept, mut alice_client) = peer(runtime);
        runtime
            .wait_for_credentials(kept, alice(b"a", codec::Version::V5))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !(runtime.session_requests.is_empty()
            && runtime.peers.get(&kept).is_some_and(|p| p.connected))
        {
            assert!(Instant::now() < deadline, "alice was not answered");
            assert!(
                !runtime.reload_holds(kept),
                "a user the reload keeps was held"
            );
            runtime.turn_at(Instant::now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let (first, body) = read_frame(&mut alice_client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)), "alice's CONNACK");
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        let done = records(directory, "policy_reload_completed");
        let last = done.last().expect("a completed record");
        assert!(
            last.contains("\"pages\":0") && last.contains("\"purged_obligations\":0"),
            "{last}"
        );
    });
}

/// Under a pattern rule the event narrows (reading `r/#` becomes reading
/// `r/%c` only), an anonymous client and a claimed name, neither of which
/// held anything when the event began, are both held until its end.
#[test]
fn reconcile_holds_anonymous_and_claimed_names_under_a_narrowed_pattern() {
    with_runtime(128, |runtime, _directory| {
        runtime.auth = claimed_names();
        reloaded(runtime, rules(b"pattern read r/#\n"));
        runtime.reload.test_deferrals = u32::MAX;
        runtime.reload_begin_rules(rules(b"pattern read r/%c\n"));
        let (anonymous, mut first_client) = peer(runtime);
        runtime.connect(anonymous, connect_packet(b"anon")).unwrap();
        let (named, mut second_client) = peer(runtime);
        runtime.connect(named, connect_as(b"zed-c", "zed")).unwrap();
        pump(runtime);
        assert!(
            runtime.reload_holds(anonymous),
            "the anonymous client went on"
        );
        assert!(runtime.reload_holds(named), "the claimed name went on");
        runtime.reload.test_deferrals = 0;
        until_reconciled(runtime, |r| r.reload.event.is_none());
        until(runtime, |r| r.session_requests.is_empty());
        for client in [&mut first_client, &mut second_client] {
            let (first, body) = read_frame(client);
            assert_eq!(
                (first, body.get(1)),
                (0x20, Some(&0)),
                "released at the end"
            );
        }
    });
}

// --- Opens waiting at SIGHUP, claims during the purge, a second SIGHUP ---

/// Where the Open of a CONNECT already past its hooks waits when SIGHUP
/// arrives.
#[derive(Clone, Copy, Debug)]
enum OpenAt {
    /// Its Will barrier sent to the writer, its answer not read yet.
    WillBarrier,
    /// In the lifecycle queue, not yet planned.
    LifecycleQueue,
}

/// A detached anonymous subscriber with copies queued that it may no
/// longer read once the event begins: its CONNECT, past its hooks before
/// SIGHUP and waiting at `at`, does not resume its session while the purge
/// is under way (stalled here); at the end it goes on, and none of the
/// purged copies reaches it.
fn open_waiting_at_sighup_waits_for_the_purge(at: OpenAt) {
    with_runtime(128, |runtime, directory| {
        let _ = queued_for_offline(runtime, 3);
        assert_eq!(obligations(directory), 3);
        let (again, mut client) = peer(runtime);
        runtime.peers.get_mut(&again).unwrap().version = Some(codec::Version::V5);
        runtime
            .connect_admitted(again, connect_packet(b"narrowed"))
            .unwrap();
        if let OpenAt::LifecycleQueue = at {
            settings_applied(runtime);
            let deadline = Instant::now() + PATIENCE;
            while runtime.lifecycle.is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "the Open never reached the queue"
                );
                runtime.writer_results().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(runtime.owner.lifecycle_count(), 0, "the Open was planned");
        } else {
            assert!(
                runtime
                    .will_connects
                    .get(&again)
                    .is_some_and(|w| w.awaiting),
                "the Will barrier was not sent"
            );
        }
        // SIGHUP: the purge stalls for a while.
        runtime.reload.test_deferrals = 8;
        runtime.reload_begin_rules(narrowing_rules());
        assert!(
            silent_for(runtime, &mut client, Duration::from_millis(300)),
            "the session resumed before the purge ({at:?})"
        );
        until_reconciled(runtime, |r| r.reload.event.is_none());
        until(runtime, |r| r.session_requests.is_empty());
        let (first, body) = served_frame(runtime, &mut client);
        assert_eq!(
            (first, body.get(1)),
            (0x20, Some(&0)),
            "released at the end"
        );
        assert!(
            silent_for(runtime, &mut client, Duration::from_millis(300)),
            "a purged copy was sent ({at:?})"
        );
        assert_eq!(obligations(directory), 0);
    });
}

#[test]
fn reconcile_open_awaiting_its_will_barrier_at_sighup_waits_for_the_purge() {
    open_waiting_at_sighup_waits_for_the_purge(OpenAt::WillBarrier);
}

#[test]
fn reconcile_open_in_the_lifecycle_queue_at_sighup_waits_for_the_purge() {
    open_waiting_at_sighup_waits_for_the_purge(OpenAt::LifecycleQueue);
}

/// A live subscriber the event narrows, its outgoing window (8) full, with
/// twelve more copies queued unclaimed, and a purge of two rows a page.
/// Between two pages it acknowledges its window: no copy is claimed for it
/// after the event began (the rule: rows claimed BEFORE the event finish,
/// at most the window); every unclaimed copy is purged.
#[test]
fn reconcile_claims_nothing_new_for_a_narrowed_subscriber_during_the_purge() {
    with_runtime(128, |runtime, directory| {
        let (subscriber, mut sub) = peer(runtime);
        runtime
            .connect(
                subscriber,
                codec::Connect {
                    receive_maximum: 8,
                    ..connect_packet(b"narrowed")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x20);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut sub).0, 0x90);
        let (source, mut publisher) = connected(runtime, b"publisher");
        for id in 1..=20 {
            runtime.packet(source, 0x32, publish_body(id)).unwrap();
            until(runtime, |r| r.inputs.is_empty() && r.inflight.is_empty());
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        let mut sent = Vec::new();
        for _ in 0..8 {
            let (first, body) = served_frame(runtime, &mut sub);
            assert_eq!(first, 0x32);
            sent.push([body[3], body[4]]);
        }
        assert_eq!(obligations(directory), 20);
        // The event: its first page is answered, more remain.
        runtime.reload.test_page_rows = Some(2);
        runtime.reload_begin_rules(narrowing_rules());
        runtime.reload_progress(Instant::now()).unwrap();
        until(runtime, |r| {
            r.reload_pages()
                .is_some_and(|(out, cursor, ..)| !out && cursor)
        });
        // Between two pages, the window is acknowledged.
        for id in &sent {
            sub.write_all(&[0x40, 2, id[0], id[1]]).unwrap();
        }
        let mut claimed_after = 0;
        let deadline = Instant::now() + Duration::from_millis(300);
        sub.set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        while Instant::now() < deadline {
            pump(runtime);
            if let Ok((first, _)) = try_read_frame(&mut sub) {
                claimed_after += usize::from(first & 0xf0 == 0x30);
            }
        }
        until_reconciled(runtime, |r| r.reload.event.is_none());
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            pump(runtime);
            if let Ok((first, _)) = try_read_frame(&mut sub) {
                claimed_after += usize::from(first & 0xf0 == 0x30);
            }
        }
        assert_eq!(
            claimed_after, 0,
            "copies claimed after the event began were sent"
        );
        until(runtime, |_| obligations(directory) == 0);
    });
}

/// What the second file of two SIGHUPs does to `alice`.
#[derive(Clone, Copy, Debug)]
enum SecondFile {
    /// Her line is gone.
    Removes,
    /// She may read less again.
    Narrows,
}

/// A second SIGHUP during an event that holds `alice`'s CONNECT: the held
/// CONNECT is not admitted under the first event's file. Removed by the
/// second file, it is never accepted and no session of hers exists;
/// narrowed again, it is held by the second event until that one ends.
fn second_sighup_judges_the_connects_the_first_held(second: SecondFile) {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        let (held, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(held, alice(b"a", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| r.reload_holds(held));
        let lines: &[&str] = match second {
            SecondFile::Removes => &[BOB],
            SecondFile::Narrows => &[ALICE, BOB],
        };
        write_config_of(directory, lines, Some("user alice\ntopic read nothing/x\n"));
        runtime.reload.request.raise();
        runtime.turn_at(Instant::now()).unwrap();
        assert!(
            runtime.reload.pending.is_some(),
            "the second SIGHUP was not kept"
        );
        // The first event ends; the second stalls.
        runtime.reload.test_deferrals = 0;
        turns_until(runtime, Instant::now, |_| {
            !records(directory, "policy_reload_completed").is_empty()
        });
        runtime.reload.test_deferrals = u32::MAX;
        client
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        let deadline = Instant::now() + Duration::from_millis(300);
        let mut answer = None;
        while answer.is_none() && Instant::now() < deadline {
            runtime.turn_at(Instant::now()).unwrap();
            answer = try_read_frame(&mut client).ok();
        }
        if let Some((first, body)) = &answer {
            assert!(
                *first != 0x20 || body.get(1) != Some(&0),
                "admitted under the first event's file ({second:?})"
            );
        }
        if let SecondFile::Narrows = second {
            assert!(runtime.reload_holds(held), "not held by the second event");
            runtime.reload.test_deferrals = 0;
            turns_until(runtime, Instant::now, |r| {
                r.reload.event.is_none() && r.session_requests.is_empty()
            });
            client.set_read_timeout(Some(PATIENCE)).unwrap();
            let (first, body) = read_frame(&mut client);
            assert_eq!(
                (first, body.get(1)),
                (0x20, Some(&0)),
                "released at the end"
            );
        } else {
            runtime.reload.test_deferrals = 0;
            turns_until(runtime, Instant::now, |r| {
                r.reload.event.is_none() && r.session_requests.is_empty()
            });
            assert!(
                runtime
                    .owner
                    .session_owners()
                    .all(|(_, owner, _)| owner.is_none_or(|o| o.as_slice() != b"alice")),
                "a session of the removed user exists"
            );
        }
    });
}

#[test]
fn reconcile_second_sighup_refuses_a_held_connect_its_file_removes() {
    second_sighup_judges_the_connects_the_first_held(SecondFile::Removes);
}

#[test]
fn reconcile_second_sighup_holds_a_held_connect_its_file_narrows() {
    second_sighup_judges_the_connects_the_first_held(SecondFile::Narrows);
}

/// An identifier assigned while a reload holds a CONNECT of that
/// ClientID is drawn again: it never takes the held one's session.
#[test]
fn reconcile_assigned_client_id_never_takes_a_held_connects_identifier() {
    with_runtime(128, |runtime, _directory| {
        runtime.listeners[0].scope.allow_zero_length_clientid = Some(true);
        runtime.reload.test_deferrals = u32::MAX;
        runtime.reload_begin_rules(narrowing_rules());
        let held_id = "auto-05050505-0505-0505-0505-050505050505";
        let (holder, _holder_client) = peer(runtime);
        runtime
            .connect(holder, connect_packet(held_id.as_bytes()))
            .unwrap();
        assert!(runtime.reload_holds(holder));
        let mut next = 0u8;
        super::ASSIGNED_ID_BITS.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |bits: &mut [u8; 16]| {
                bits.fill(5 + next.min(1));
                next += 1;
            }));
        });
        let (newcomer, _client) = peer(runtime);
        runtime
            .connect(
                newcomer,
                codec::Connect {
                    clean_start: true,
                    expiry: SessionExpiry::OnDisconnect,
                    ..connect_packet(b"")
                },
            )
            .unwrap();
        super::ASSIGNED_ID_BITS.with(|seam| seam.borrow_mut().take());
        let assigned = runtime.peers[&newcomer]
            .cold
            .as_deref()
            .and_then(|c| c.assigned_client_id.clone())
            .expect("an assigned identifier");
        assert_ne!(
            assigned.as_slice(),
            held_id.as_bytes(),
            "the identifier of a held CONNECT was assigned"
        );
    });
}

/// The answer of the next session lifecycle operation the store gives,
/// taken from the writer's control lane and not applied: the run goes on
/// with that operation in flight in the core. The Will barrier before it
/// is applied.
fn withheld_lifecycle_answer(runtime: &mut Runtime<'_>) -> ControlResponse {
    let deadline = Instant::now() + PATIENCE;
    loop {
        assert!(
            Instant::now() < deadline,
            "no lifecycle operation was answered"
        );
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        match runtime
            .writer
            .threaded_mut()
            .control_receiver
            .recv_timeout(Duration::from_millis(10))
        {
            Ok(response @ ControlResponse::Lifecycle { .. }) => return response,
            Ok(response) => runtime.apply_control_response(response).unwrap(),
            Err(_) => {}
        }
    }
}

/// Whether `alice`, removed by the reload, owns a session open in flight.
fn alice_opening(runtime: &Runtime<'_>) -> bool {
    runtime
        .owner
        .opening_owners()
        .any(|owner| owner.is_some_and(|o| o.as_slice() == b"alice"))
}

/// Whether the core holds a session of `alice`.
fn alice_holds_a_session(runtime: &Runtime<'_>) -> bool {
    runtime
        .owner
        .session_owners()
        .any(|(_, owner, _)| owner.is_some_and(|o| o.as_slice() == b"alice"))
}

/// A CONNECT of `alice` admitted, its session open sent to the store and
/// its answer withheld; then SIGHUP with a file that removes `alice`. The
/// run's clock is frozen (`clock`, taken before the open): no deadline of
/// the open passes unless the test moves it. The connection and the
/// withheld answer are returned.
fn reload_removing_a_user_whose_open_is_in_flight(
    runtime: &mut Runtime<'_>,
    directory: &Path,
) -> (ConnectionGeneration, ControlResponse) {
    configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
    let (again, _client) = peer(runtime);
    {
        let peer = runtime.peers.get_mut(&again).unwrap();
        peer.version = Some(codec::Version::V5);
        peer.auth = crate::security::PeerAuth::User(SharedBytes::copy_from(b"alice", 64).unwrap());
    }
    runtime
        .connect_admitted(again, alice(b"fresh", codec::Version::V5))
        .unwrap();
    let answer = withheld_lifecycle_answer(runtime);
    assert_eq!(runtime.owner.lifecycle_count(), 1, "the open is in flight");
    // SIGHUP: alice is removed.
    write_config_of(directory, &[BOB], None);
    runtime.reload.request.raise();
    runtime.reload_if_asked().unwrap();
    (again, answer)
}

/// Turns of the run at the frozen instant until the event's own work is
/// done (its request answered to its last page), then a few more: the
/// event is still in force, the open of `alice` still in flight and
/// unresolved.
fn event_held_by_the_open(runtime: &mut Runtime<'_>, clock: &crate::mono::Frozen) {
    turns_until(
        runtime,
        || clock.now(),
        |r| {
            r.reload
                .event
                .as_deref()
                .is_none_or(|event| event.purge_done && !event.page_out)
        },
    );
    for _ in 0..8 {
        runtime.turn_at(clock.now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        alice_opening(runtime) && runtime.owner.lifecycle_count() == 1,
        "the open of the removed user is no longer in flight"
    );
    assert!(
        runtime.reload.event.is_some(),
        "the reload ended while an open of the removed user was in flight"
    );
}

/// The withheld answer applied, the run settles: the event has ended, the
/// connection is gone, and no session of the removed user remains.
fn settles_without_a_session_of_the_removed_user(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    again: ConnectionGeneration,
    answer: ControlResponse,
) {
    runtime.apply_control_response(answer).unwrap();
    turns_until(
        runtime,
        || clock.now(),
        |r| {
            r.reload.event.is_none()
                && r.lifecycle.is_empty()
                && r.owner.lifecycle_count() == 0
                && r.session_requests.is_empty()
                && !r.peers.contains_key(&again)
        },
    );
    assert!(
        !alice_holds_a_session(runtime),
        "a session of the removed user exists after the reload"
    );
}

/// An open of a session for a user the reload removes, sent to the store
/// before SIGHUP and answered only once the event's own work is done: the
/// event ends only after that open is answered and its session revoked.
/// No session of the removed user remains after the reload. The clock is
/// frozen: the open's prompt resolution never comes.
#[test]
fn reconcile_waits_for_an_open_in_flight_of_a_removed_user() {
    with_runtime(128, |runtime, directory| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (again, answer) = reload_removing_a_user_whose_open_is_in_flight(runtime, directory);
        event_held_by_the_open(runtime, &clock);
        settles_without_a_session_of_the_removed_user(runtime, &clock, again, answer);
    });
}

/// The same open, its answer lost: once the open resolution delay passes,
/// its prompt resolution finds the open committed, the core holds its
/// session, and the event revokes it. The event ends then, before the lost
/// answer arrives, and at no step with an open or a session of the removed
/// user left; the late answer leaves no session of that user.
#[test]
fn reconcile_ends_once_a_resolved_open_of_a_removed_user_is_revoked() {
    with_runtime(128, |runtime, directory| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (again, answer) = reload_removing_a_user_whose_open_is_in_flight(runtime, directory);
        event_held_by_the_open(runtime, &clock);
        clock.advance(crate::runtime::OPEN_RESOLUTION_DELAY);
        turns_until(
            runtime,
            || clock.now(),
            |r| {
                let ended = r.reload.event.is_none();
                assert!(
                    !ended || !(alice_opening(r) || alice_holds_a_session(r)),
                    "the reload ended with an open or a session of the removed user"
                );
                ended
            },
        );
        settles_without_a_session_of_the_removed_user(runtime, &clock, again, answer);
    });
}
