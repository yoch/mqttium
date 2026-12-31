//! Lifecycle operations of distinct sessions share the live flights and a
//! store group (ADR 0069, section 3): a mass expiry leaves places to an
//! unrelated CONNECT and drains for a PUBLISH that waits for it. Replays of
//! `models/lifecycle-batch/MLifecycleBatch.tla`, progress configurations.
use super::*;
use crate::session_time::testing::FakeClock;

pub(super) fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [53; 32],
        tick,
        civil: 0,
    }
}

/// `count` sessions of one second's expiry, each detached by its
/// transport's loss, then due and queued for expiry.
fn queue_due_expiries(runtime: &mut Runtime<'_>, clock: &FakeClock, count: usize) {
    detach_expiring_sessions(runtime, count);
    make_due(runtime, clock, count);
}

/// `count` sessions of one second's expiry, each detached by its
/// transport's loss, not yet due.
pub(super) fn detach_expiring_sessions(runtime: &mut Runtime<'_>, count: usize) {
    for n in 0..count {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(format!("due-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(1);
        // Closed by the test once open: no Keep Alive runs out first.
        connect.keep_alive = 0;
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        let filter = vec![0, 1, 0, 0, 3, b'd', b'u', b'e', 1];
        runtime.packet(generation, 0x82, filter).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        detach(runtime, generation);
    }
}

/// The session clock passes the deadline of the `count` sessions detached
/// by `detach_expiring_sessions`: their expiries are queued.
pub(super) fn make_due(runtime: &mut Runtime<'_>, clock: &FakeClock, count: usize) {
    clock.set(sample(1_000_000_000));
    while runtime.lifecycle.expiries_waiting() < count {
        runtime.expire_sessions().unwrap();
    }
    assert_eq!(runtime.lifecycle.expiries_waiting(), count);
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
        settings_applied(runtime);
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
                && r.lifecycle.expiries_waiting() == 0
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        assert_eq!(runtime.sessions.len(), 1);
    });
}

/// `reach-mixed-group`: an expiry, the detachment of a client that is lost and
/// the open of another go to the store in one group.
#[test]
fn an_expiry_a_detachment_and_an_open_go_together() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (leaver, mut leaving) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            // Its deadline is stored: that of a session without one is not.
            expiry: SessionExpiry::After(u32::MAX - 1),
            ..connect_packet(b"leaver")
        };
        runtime.connect(leaver, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut leaving).0, 0x20);
        queue_due_expiries(runtime, &clock, 1);
        let (newcomer, mut client) = peer(runtime);
        runtime
            .connect(newcomer, connect_packet(b"newcomer"))
            .unwrap();
        settings_applied(runtime);
        let deadline = Instant::now() + PATIENCE;
        while !runtime.will_connects.is_empty() && Instant::now() < deadline {
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.will_connects.is_empty());
        // Nothing leaves for the store before the transport of the lost client
        // has ended.
        runtime.test_controls.hold_effects = true;
        runtime.close(leaver, "test_lost").unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.owner.lifecycle_count() < 3 && Instant::now() < deadline {
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let [opens, detaches] = [newcomer, leaver]
            .map(|connection| runtime.owner.lifecycle_op_for_connection(connection));
        assert!(opens.is_some(), "the open is not in the group");
        assert!(detaches.is_some(), "the detachment is not in the group");
        assert_eq!(runtime.owner.lifecycle_count(), 3, "with the expiry");
        runtime.test_controls.hold_effects = false;
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.lifecycle.expiries_waiting() == 0
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        assert_eq!(runtime.sessions.len(), 2);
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
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        // No Keep Alive: the publisher sends nothing while the set-up
        // detaches and expires its sessions, which a loaded disk stretches
        // past 15 s; closed, its PUBLISH would be dropped unheld.
        let (publisher, mut client) = peer(runtime);
        runtime
            .connect(
                publisher,
                codec::Connect {
                    keep_alive: 0,
                    ..connect_packet(b"publisher")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let places = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
        queue_due_expiries(runtime, &clock, 2 * places);
        runtime.drain_inputs().unwrap();
        let first_group = runtime.owner.lifecycle_count();
        assert!(first_group > 1, "the expiries are not batched");
        runtime.packet(publisher, 0x33, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            !runtime.deferred_inputs.is_empty(),
            "the PUBLISH was not held by the live lifecycle; closed on their own: {:?}",
            closed_on_their_own(directory)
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
            r.lifecycle.expiries_waiting() == 0
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        assert_eq!(served_frame(runtime, &mut client).0, 0x40);
        assert_eq!(runtime.sessions.len(), 1);
        println!("group sizes: first {first_group}, while a PUBLISH was held {held_group}");
    });
}

/// A client with a Will loses its transport as a mass expiry starts and
/// reconnects. Its Will is stored pending, and the store refuses its open
/// while it is. The read of the inventory starts beside the expiries in
/// flight; the Will it brings names the routes, which those may change: it
/// waits for them as a PUBLISH does, and no other joins them meanwhile. The
/// Will then leaves while expiries remain, and the reconnect is answered
/// with its CONNACK (not closed by its CONNECT deadline).
#[test]
fn a_reconnect_waiting_for_its_will_during_a_mass_expiry_is_answered_before_the_wave_ends() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (reconnect, mut client) =
            reconnect_waiting_behind_live_expiries(runtime, &clock, directory);
        let waiting = runtime.lifecycle.expiries_waiting();
        runtime.test_controls.hold_effects = false;
        let deadline = Instant::now() + PATIENCE;
        let mut before = Vec::new();
        let mut after = Vec::new();
        let mut page_waited = false;
        // The Will in flight, or already published.
        let left_now = |r: &Runtime<'_>| {
            r.owner.will_status().admission_pending || !r.owner.will_discovery_owed()
        };
        while !left_now(runtime) {
            assert!(
                Instant::now() < deadline,
                "the Will never left: {:?}, lifecycle {}; {}",
                runtime.owner.will_status(),
                runtime.owner.lifecycle_count(),
                runtime.rest_report()
            );
            let held = runtime.deferred_inputs.holds_will_page();
            page_waited |= held;
            before.clear();
            before.extend(runtime.owner.lifecycle_ops());
            pump(runtime);
            if held && runtime.deferred_inputs.holds_will_page() {
                after.clear();
                after.extend(runtime.owner.lifecycle_ops());
                assert!(
                    after.iter().all(|op| before.contains(op)),
                    "an operation joined the lifecycle ahead of a Will that waits for it: {before:?} then {after:?}"
                );
            }
        }
        let left = runtime.lifecycle.expiries_waiting();
        assert!(left > 0, "the Will waited for the whole expiry");
        until(runtime, |r| !awaits_its_will(r, reconnect));
        assert!(
            runtime.peers.contains_key(&reconnect),
            "the reconnect was closed while it waited for its Will"
        );
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        until(runtime, |r| {
            r.lifecycle.expiries_waiting() == 0
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        let due_left = runtime
            .sessions
            .keys()
            .filter(|id| id.as_slice().starts_with(b"due-"))
            .count();
        assert_eq!(due_left, 0);
        println!(
            "expiries waiting when the Will left: {left} of {waiting}; its page waited: {page_waited}"
        );
    });
}

/// The reconnect's CONNECT, without a Keep Alive: it waits for the Will
/// read, the Will's admission and its own open, durable commits a loaded
/// disk stretches past the 15 s a Keep Alive of 10 s allows, which runs
/// before the CONNACK too.
fn connect_packet_expiring(client: &[u8], seconds: u32) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.expiry = SessionExpiry::After(seconds);
    connect.keep_alive = 0;
    connect
}

/// The Will holder's CONNECT, without a Keep Alive: its client sends no
/// packet while the set-up detaches and expires dozens of sessions, each
/// with durable commits, which a loaded disk stretches past the 15 s a
/// Keep Alive of 10 s allows. The holder's end is the test's to make.
fn holder_connect() -> codec::Connect {
    codec::Connect {
        keep_alive: 0,
        ..will_connect(b"will-holder", SessionExpiry::After(600))
    }
}

/// The connections the journal records closed other than by the test.
fn closed_on_their_own(directory: &Path) -> Vec<String> {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains("\"connection_closed\"") && !line.contains("test_lost"))
        .map(str::to_owned)
        .collect()
}

/// The commit of an end that leaves a Will asks for the read of the
/// inventory, and the commit of the Will for the next: on a frozen clock
/// the throttle of the discovery never comes due, and the Will is
/// published.
#[test]
fn the_commit_of_an_end_asks_for_the_read_of_its_will_at_once() {
    with_runtime(128, |runtime, _| {
        let (holder, mut first) = peer(runtime);
        runtime.connect(holder, holder_connect()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut first).0, 0x20);
        let idle =
            |r: &Runtime<'_>| !r.owner.will_discovery_owed() && !r.owner.will_status().reading;
        until(runtime, idle);
        let frozen = crate::mono::Frozen::at(Instant::now());
        runtime.last_will_scan = crate::mono::now();
        runtime.close(holder, "test_lost").unwrap();
        drop(first);
        until(runtime, |r| r.owner.will_status().admission_pending);
        until(runtime, |r| {
            idle(r) && !r.owner.will_status().admission_pending
        });
        drop(frozen);
    });
}

/// Forty clients connect at once to a store that hands its answers over one
/// by one. The core reads the first and sends one open, which the store finds
/// at once and commits alone. The places serve this commit and the one that
/// forms behind it, so the crowd costs four commits.
#[test]
fn forty_clients_that_connect_at_once_cost_four_commits() {
    use crate::writer::{CONTROL_QUEUE, ControlRequest, owner_request_lanes};
    const CLIENTS: usize = 40;
    with_runtime(128, |runtime, _| {
        runtime.set_limits(Limits::new(2 * CLIENTS));
        // The test stands between the runtime and its store.
        let requests = crate::wake::Wake::new();
        let (_, (held, sent)) = owner_request_lanes(1, CONTROL_QUEUE, &requests, &runtime.wake);
        let (answer, answers) = crate::wake::bounded(CONTROL_QUEUE);
        let writer = runtime.writer.threaded_mut();
        let to_store = std::mem::replace(&mut writer.control_sender, held);
        let from_store = std::mem::replace(&mut writer.control_receiver, answers);
        let _clients: Vec<_> = (0..CLIENTS)
            .map(|n| {
                let (connection, client) = peer(runtime);
                let connect = connect_packet(format!("crowd-{n}").as_bytes());
                runtime.connect(connection, connect).unwrap();
                client
            })
            .collect();
        let mut commits = Vec::new();
        let mut unread = std::collections::VecDeque::new();
        let deadline = Instant::now() + PATIENCE;
        while commits.iter().sum::<usize>() < CLIENTS {
            assert!(
                Instant::now() < deadline,
                "{commits:?}; {}",
                runtime.rest_report()
            );
            if let Some(first) = unread.pop_front() {
                assert!(answer.send(first).is_ok());
            }
            pump(runtime);
            let taken: Vec<_> = sent.try_iter().collect();
            let asked = taken.len();
            let opens = (taken.iter())
                .filter(|request| matches!(request, ControlRequest::Lifecycle(..)))
                .count();
            for request in taken {
                assert!(to_store.try_send(request).is_ok());
            }
            // The core reads the other answers during this commit.
            for rest in unread.drain(..) {
                assert!(answer.send(rest).is_ok());
            }
            pump(runtime);
            for _ in 0..asked {
                unread.push_back(from_store.recv_timeout(PATIENCE).unwrap());
            }
            if opens > 0 {
                commits.push(opens);
            }
        }
        for rest in unread {
            assert!(answer.send(rest).is_ok());
            pump(runtime);
        }
        let writer = runtime.writer.threaded_mut();
        writer.control_sender = to_store;
        writer.control_receiver = from_store;
        until(runtime, |r| r.session_requests.is_empty());
        assert!(commits.len() <= 4, "the opens of each commit: {commits:?}");
    });
}

/// A client with a Will loses its transport while sessions are detached;
/// from the store's receipt of its end, the store's commands are held in
/// the box (`hold_effects`, left raised) and the sessions are due: their
/// expiries join the lifecycle, which cannot empty, and the read of the
/// Will stays in the box. The reconnect, its client, once it knows its Will
/// is pending, the lifecycle live.
fn reconnect_waiting_behind_live_expiries(
    runtime: &mut Runtime<'_>,
    clock: &FakeClock,
    directory: &Path,
) -> (ConnectionGeneration, TcpStream) {
    // A group in flight, the one that follows while the Will is read, and
    // others behind.
    let count = 3 * mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
    let (holder, mut first) = peer(runtime);
    runtime.connect(holder, holder_connect()).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut first).0, 0x20);
    detach_expiring_sessions(runtime, count);
    // The holder's end (its Will stored pending) goes to the store.
    runtime.close(holder, "test_lost").unwrap();
    drop(first);
    // The writer's answers are not read until the end is sent.
    let deadline = Instant::now() + PATIENCE;
    while runtime.lifecycle_inflight.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the holder's end was never sent; closed on their own: {:?}; {}",
            closed_on_their_own(directory),
            runtime.rest_report()
        );
        runtime.connections().unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    runtime.test_controls.hold_effects = true;
    make_due(runtime, clock, count);
    runtime.drain_inputs().unwrap();
    let stored = |r: &Runtime<'_>| {
        r.sessions
            .get(b"will-holder".as_slice())
            .is_some_and(|session| r.owner.connection_of(session.id).is_none())
            && r.owner.will_discovery_owed()
    };
    let deadline = Instant::now() + PATIENCE;
    while !stored(runtime) {
        assert!(
            Instant::now() < deadline,
            "the Will was never stored pending; {}",
            runtime.rest_report()
        );
        runtime.writer_results().unwrap();
        runtime.connections().unwrap();
        runtime.drain_inputs().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        runtime.owner.lifecycle_count() != 0,
        "the expiries did not join the lifecycle"
    );
    let (reconnect, client) = peer(runtime);
    runtime
        .connect(reconnect, connect_packet_expiring(b"will-holder", 600))
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    while !awaits_its_will(runtime, reconnect) {
        assert!(
            Instant::now() < deadline,
            "the reconnect never learnt that its Will is pending: owed {} status {:?} lifecycle {}; {}",
            runtime.owner.will_discovery_owed(),
            runtime.owner.will_status(),
            runtime.owner.lifecycle_count(),
            runtime.rest_report()
        );
        runtime.writer_results().unwrap();
        runtime.connections().unwrap();
        runtime.drain_inputs().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        runtime.owner.lifecycle_count() != 0,
        "the lifecycle emptied before the reconnect waited"
    );
    (reconnect, client)
}

/// A retained Will that comes due while a retained QoS 0 message is with the
/// store goes behind it, by the same lane (record 0071). It is not read again
/// meanwhile, though a CONNECT waits for it: over 50 passes on a frozen clock,
/// no read is asked. The store takes both, and the client is served.
#[test]
fn a_retained_will_goes_behind_the_retained_message_before_it() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (holder, mut first) = peer(runtime);
        let mut connect = will_connect(b"again-holder", SessionExpiry::After(600));
        if let Some(will) = connect.will.as_mut() {
            will.retain = true;
        }
        runtime.connect(holder, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut first).0, 0x20);
        let (publisher, _publishing) = connected(runtime, b"again-publisher");
        // The lanes of the writer are the test's: a Persist of the business
        // lane stays there, unanswered; any other request goes to the writer,
        // and the Will reads are counted.
        let requests = crate::wake::Wake::new();
        let ((held, lane), (controls, control_lane)) = crate::writer::owner_request_lanes(
            8,
            crate::writer::CONTROL_QUEUE,
            &requests,
            &runtime.wake,
        );
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        let original_controls =
            std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, controls);
        let forward = |request| {
            let mut request = Some(request);
            while let Some(sent) = request.take() {
                if let Err(TrySendError::Full(back)) = original.try_send(sent) {
                    request = Some(back);
                    thread::sleep(Duration::from_millis(1));
                }
            }
        };
        let mut held_persists = Vec::new();
        let mut reads = 0usize;
        let mut pass = |runtime: &mut Runtime<'_>, reads: &mut usize| -> usize {
            pump(runtime);
            while let Ok(request) = lane.try_recv() {
                match &request {
                    crate::writer::Request::Effect(effect)
                        if matches!(effect.effect(), Effect::Persist { .. }) =>
                    {
                        held_persists.push(request);
                    }
                    _ => forward(request),
                }
            }
            while let Ok(request) = control_lane.try_recv() {
                *reads += usize::from(matches!(request, ControlRequest::Wills { .. }));
                assert!(original_controls.try_send(request).is_ok(), "a full lane");
            }
            held_persists.len()
        };
        // A retained QoS 0 publication: its command stays held.
        runtime
            .packet(publisher, 0x31, vec![0, 1, b'r', 0, b'v'])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while pass(runtime, &mut reads) == 0 {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            thread::sleep(Duration::from_millis(1));
        }
        // The holder's transport is lost: its retained Will is stored
        // pending (its end goes to the control lane, not held), then read, and
        // its command stays held behind the first.
        runtime.close(holder, "test_lost").unwrap();
        drop(first);
        let deadline = Instant::now() + PATIENCE;
        while !(runtime
            .sessions
            .get(b"again-holder".as_slice())
            .is_some_and(|session| runtime.owner.connection_of(session.id).is_none())
            && runtime.owner.will_status().admission_pending)
        {
            let status = runtime.owner.will_status();
            assert!(
                Instant::now() < deadline,
                "{status:?}; {}",
                runtime.rest_report()
            );
            pass(runtime, &mut reads);
            thread::sleep(Duration::from_millis(1));
        }
        let (reconnect, mut client) = peer(runtime);
        runtime
            .connect(reconnect, connect_packet_expiring(b"again-holder", 600))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !awaits_its_will(runtime, reconnect) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            pass(runtime, &mut reads);
            thread::sleep(Duration::from_millis(1));
        }
        let frozen = crate::mono::Frozen::at(Instant::now());
        runtime.last_will_scan = crate::mono::now();
        reads = 0;
        for _ in 0..50 {
            pass(runtime, &mut reads);
            thread::sleep(Duration::from_millis(1));
        }
        drop(frozen);
        runtime.writer.threaded_mut().sender = original.clone();
        runtime.writer.threaded_mut().control_sender = original_controls.clone();
        let state = format!(
            "{:?}, owed {}; {}",
            runtime.owner.will_status(),
            runtime.owner.will_discovery_owed(),
            runtime.rest_report()
        );
        assert!(runtime.owner.will_status().admission_pending, "{state}");
        assert!(awaits_its_will(runtime, reconnect), "{state}");
        assert_eq!(held_persists.len(), 2, "{state}");
        assert_eq!(
            reads, 0,
            "the Will inventory was read while the Will was with the store"
        );
        // The store takes the message, then the Will.
        for request in held_persists.drain(..) {
            forward(request);
        }
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    });
}

/// Clients come back at once, each to start anew over the session it had, with
/// or without subscriptions: they go to the store together.
#[test]
fn clients_that_start_anew_go_to_the_store_together() {
    const CLIENTS: usize = 8;
    with_runtime(128, |runtime, _| {
        let anew = |n: usize| codec::Connect {
            clean_start: true,
            keep_alive: 0,
            ..connect_packet(format!("client-{n}").as_bytes())
        };
        for n in 0..CLIENTS {
            let (generation, mut client) = peer(runtime);
            runtime.connect(generation, anew(n)).unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x20);
            if n % 2 == 0 {
                will_beside_sessions::subscribe(runtime, generation);
                assert_eq!(served_frame(runtime, &mut client).0, 0x90);
            }
            detach(runtime, generation);
        }
        runtime.test_controls.hold_effects = true;
        let mut clients: Vec<_> = (0..CLIENTS)
            .map(|n| {
                let (generation, client) = peer(runtime);
                runtime.connect(generation, anew(n)).unwrap();
                client
            })
            .collect();
        until(runtime, |r| {
            r.will_connects.is_empty() && r.owner.lifecycle_count() != 0
        });
        pump(runtime);
        let together = runtime.owner.lifecycle_count();
        runtime.test_controls.hold_effects = false;
        for client in &mut clients {
            let (first, body) = served_frame(runtime, client);
            assert_eq!((first, &body[..2]), (0x20, [0, 0].as_slice()));
        }
        assert_eq!(together, CLIENTS, "clients with the store together");
        assert_eq!(runtime.sessions.len(), CLIENTS);
    });
}
