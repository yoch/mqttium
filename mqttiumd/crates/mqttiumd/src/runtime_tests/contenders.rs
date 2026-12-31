//! Contending CONNECTs of one Client Identifier: they are ordered by the
//! arrival of their CONNECTs, not by the order in which their sockets were
//! accepted. A CONNECT waits for every earlier CONNECT of its Client
//! Identifier whose open is outstanding, and takes over the connection
//! that open made only once that connection is closed and settled.
use super::business_room::round;
use super::release_close::connack;
use super::*;

/// Whether `connection`'s Will barrier was sent (or its pending connect
/// is gone, its open begun).
fn barrier_sent(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> bool {
    runtime
        .will_connects
        .get(&connection)
        .is_none_or(|pending| pending.awaiting)
}

/// Whether `connection`'s session request is outstanding.
fn requesting(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> bool {
    runtime
        .session_requests
        .values()
        .any(|request| request.connection == connection)
}

/// Sockets A then B; B's CONNECT arrives first, its open is submitted and
/// held (every effect stays in the owner's box). A's CONNECT, for the same
/// Client Identifier, arrives then: A's socket is older, its CONNECT
/// later. A waits for B: its barrier is not sent while B's open is
/// outstanding, so two opens of one session are never in flight. Once the
/// box is released, B opens and A takes it over: B reads its CONNACK then
/// DISCONNECT 0x8E, A opens only once B is gone, and A stays connected.
#[test]
fn a_later_connect_on_an_older_socket_waits_for_the_outstanding_open() {
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        assert!(a < b, "the sockets were accepted A then B");
        runtime.test_controls.hold_effects = true;
        runtime.connect(b, connect_packet(b"reversed")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !runtime
            .session_requests
            .values()
            .any(|request| request.connection == b && request.operation.is_some())
        {
            assert!(
                Instant::now() < deadline,
                "B's open was never submitted; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.connect(a, connect_packet(b"reversed")).unwrap();
        for _ in 0..50 {
            assert!(
                !(barrier_sent(runtime, a) && requesting(runtime, b)),
                "A's barrier was sent while B's earlier open was outstanding; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.test_controls.hold_effects = false;
        let mut frames = [Vec::new(), Vec::new()];
        let deadline = Instant::now() + Duration::from_secs(5);
        while connack(&frames[0]).is_none() && Instant::now() < deadline {
            assert!(
                !(barrier_sent(runtime, a) && requesting(runtime, b)),
                "A's barrier was sent while B's earlier open was outstanding; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            let new = super::page_admission::received(&mut a_client);
            if connack(&new).is_some() {
                assert!(
                    !runtime.peers.contains_key(&b),
                    "A opened while B was open: {frames:?}"
                );
            }
            frames[0].extend(new);
            frames[1].extend(super::page_admission::received(&mut b_client));
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..20 {
            round(runtime, Instant::now());
            frames[0].extend(super::page_admission::received(&mut a_client));
            frames[1].extend(super::page_admission::received(&mut b_client));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            connack(&frames[1]).is_some(),
            "B, the earlier CONNECT, never opened: {frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            frames[1]
                .iter()
                .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
            "B was not taken over by A, the later CONNECT: {frames:?}"
        );
        assert!(
            connack(&frames[0]).is_some(),
            "A never opened: {frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.peers.get(&a).is_some_and(|peer| peer.connected),
            "A, the later CONNECT, was not left connected: {frames:?}"
        );
    });
}

/// A and B connect with one Client Identifier, A's CONNECT first, and the
/// coordinator runs as its served loop does with no tick: a pass, then a
/// wait for a signal or the instant the pass named. B waits behind A's
/// open; A's open commits during a pass, and A is then the live incumbent
/// B takes over, which only the barrier pump closes, at the start of a
/// pass. After that pass, B's pump is due at once (`will_barrier_due`):
/// the wait does not rely on another cause to end (today, a productive
/// pass with a pending CONNECT is never settled), and every wait taken
/// in that state ends at once. Without it and without the tick, B would
/// wait until its CONNECT deadline. Then B opens and A reads DISCONNECT
/// 0x8E.
#[test]
fn a_successor_behind_an_open_that_commits_opens_from_the_wait() {
    with_runtime(128, |runtime, _| {
        let _uncapped = super::scalar_waits::Uncapped::on();
        let (a, mut a_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        runtime
            .connect(a, connect_packet(b"from-the-wait"))
            .unwrap();
        runtime
            .connect(b, connect_packet(b"from-the-wait"))
            .unwrap();
        let mut waits_behind_a = Vec::new();
        let mut checked = false;
        let deadline = Instant::now() + Duration::from_secs(2);
        while !runtime.peers.get(&b).is_some_and(|peer| peer.connected) {
            assert!(
                Instant::now() < deadline,
                "B did not open; waits behind A {waits_behind_a:?}; {}",
                runtime.rest_report()
            );
            let now = Instant::now();
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let behind_a = runtime.incumbents.values().any(|old| *old == a)
                && runtime
                    .peers
                    .get(&a)
                    .is_some_and(|peer| peer.closing().is_none())
                && runtime
                    .will_connects
                    .get(&b)
                    .is_some_and(|pending| !pending.awaiting);
            if behind_a {
                let due =
                    runtime.deadline_of(super::super::wait_bound::DeadlineSource::WillBarrier, now);
                assert!(
                    due.is_some_and(|due| due <= now),
                    "behind A, the live incumbent it takes over, B's pump is not due: \
                     {due:?}; {}",
                    runtime.rest_report()
                );
                checked = true;
            }
            let end = runtime.after_pass(runtime.progress == before, true, now);
            let Some(until) = end.wait_until() else {
                continue;
            };
            if behind_a {
                waits_behind_a.push(until.map(|until| until.saturating_duration_since(now)));
                assert!(
                    until.is_some_and(|until| until <= now),
                    "a wait behind A, the live incumbent B takes over, does not end at once: \
                     {end:?}; {}",
                    runtime.rest_report()
                );
            }
            runtime
                .wake
                .wait_until(Some(until.map_or(deadline, |until| until.min(deadline))));
        }
        assert!(checked, "A's open never committed with B waiting behind it");
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut a_frames = Vec::new();
        let mut b_frames = Vec::new();
        while connack(&b_frames).is_none() && Instant::now() < deadline {
            b_frames.extend(super::page_admission::received(&mut b_client));
            thread::sleep(Duration::from_millis(1));
        }
        a_frames.extend(super::page_admission::received(&mut a_client));
        assert!(connack(&b_frames).is_some(), "B: {b_frames:?}");
        assert!(
            a_frames
                .iter()
                .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
            "A was not taken over: {a_frames:?}"
        );
        assert!(!runtime.peers.contains_key(&a), "A still open");
    });
}

/// The work of the Will barriers per pass is linear in the pending
/// CONNECTs, not in their product with the outstanding requests: 64
/// pending CONNECTs of distinct Client Identifiers, each with its request,
/// and the writer's control lane held full. The barrier's next deadline
/// (`will_barrier_due`) visits one request per pending CONNECT; the pump,
/// which can send at most `LIFECYCLE_IN_FLIGHT` barriers, tests at most
/// that many for a blocked takeover.
#[test]
fn the_will_barriers_cost_one_lookup_per_pending_connect() {
    with_runtime(128, |runtime, _| {
        const PENDING: usize = 64;
        let lane = super::scalar_waits::HeldControlLane::full(runtime);
        let now = Instant::now();
        for index in 0..PENDING {
            let connection = ConnectionGeneration::new(10_000 + index as u64);
            let client = std::format!("storm-{index}");
            let connect = connect_packet(client.as_bytes());
            runtime.next_session_request += 1;
            runtime.session_requests.insert(
                runtime.next_session_request,
                PendingSession {
                    client_id: connect.client_id.clone(),
                    connection,
                    operation: None,
                    close_intent: None,
                    takes_back_before: None,
                },
            );
            runtime.will_connects.insert(
                connection,
                PendingWillConnect {
                    connect,
                    awaiting: false,
                    answered: false,
                    reported_pending: false,
                    retry_at: Some(now + Duration::from_secs(1)),
                },
            );
        }
        let before = runtime.session_requests.visits.get();
        assert!(
            runtime
                .deadline_of(super::super::wait_bound::DeadlineSource::WillBarrier, now)
                .is_some()
        );
        let due = runtime.session_requests.visits.get() - before;
        assert_eq!(due, PENDING as u64, "the barrier's deadline");
        for pending in runtime.will_connects.values_mut() {
            pending.retry_at = Some(now);
        }
        let before = runtime.session_requests.visits.get();
        runtime.pump_will_connects().unwrap();
        let pumped = runtime.session_requests.visits.get() - before;
        assert!(
            pumped <= LIFECYCLE_IN_FLIGHT as u64,
            "the pump tested {pumped} takeovers for {LIFECYCLE_IN_FLIGHT} places"
        );
        assert!(runtime.will_barrier_blocked, "the lane was not full");
        lane.release(runtime);
        runtime.will_connects.clear();
        for index in 0..PENDING {
            let connection = ConnectionGeneration::new(10_000 + index as u64);
            runtime.session_requests.remove_of(connection);
        }
    });
}
