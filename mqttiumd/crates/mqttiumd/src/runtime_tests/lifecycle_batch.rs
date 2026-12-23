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
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
        });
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
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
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

/// `progress-batched-will-starved` and `progress-batched-rule-without-will-connect`:
/// a client with a Will loses its transport as a mass expiry starts and
/// reconnects. Its Will is stored pending, and the store refuses its open
/// while the Will is present: the CONNECT waits for the read of the Will
/// inventory, which needs an empty lifecycle. The set-up holds the store's
/// commands until the reconnect knows its Will is pending, so the
/// lifecycle is live and expiries wait at that point. While the reconnect
/// waits for its Will (ADR 0069), checked after every pass: until the
/// read starts no expiry is admitted, neither beside the live flights nor
/// into the lifecycle the drain empties (an expiry admitted ahead of the
/// read leaves it unstartable, so the pass that admits it ends with the
/// read not started); and nothing joins the lifecycle: an operation a
/// pass admitted and still live is alone in it. The read starts while expiries
/// remain, and the reconnect is then answered with its CONNACK (not closed
/// by its CONNECT deadline). How many expiries finish between the read and
/// the CONNACK is not a claim: the reconnect's barrier is retried after
/// its own delay, which the remaining expiries may outlast or not.
#[test]
fn a_reconnect_waiting_for_its_will_during_a_mass_expiry_is_answered_before_the_wave_ends() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (reconnect, mut client) =
            reconnect_waiting_behind_live_expiries(runtime, &clock, directory);
        let waiting = runtime.lifecycle.expiries_waiting();
        assert!(
            waiting > 1,
            "{waiting} expiries wait behind the live lifecycle"
        );
        runtime.hold_effects = false;
        let started =
            |r: &Runtime<'_>| r.owner.will_status().reading || !r.owner.will_discovery_owed();
        let deadline = Instant::now() + PATIENCE;
        let mut passes = 0usize;
        let mut left_at_read = None;
        let mut before = Vec::new();
        let mut after = Vec::new();
        while runtime.will_pending_connects.contains(&reconnect) {
            assert!(
                Instant::now() < deadline,
                "the reconnect still waits for its Will: read started {} lifecycle {} startable {}; {}",
                left_at_read.is_some(),
                runtime.owner.lifecycle_count(),
                runtime.will_discovery_startable(),
                runtime.rest_report()
            );
            runtime.owner.copy_lifecycle_ops(&mut before);
            pump(runtime);
            passes += 1;
            if !runtime.will_pending_connects.contains(&reconnect) {
                break;
            }
            runtime.owner.copy_lifecycle_ops(&mut after);
            assert!(
                left_at_read.is_some()
                    || started(runtime)
                    || runtime.lifecycle.expiries_waiting() == waiting,
                "pass {passes}: an expiry was admitted ahead of the Will read: {} of {waiting} wait, lifecycle {} then {}, startable {}",
                runtime.lifecycle.expiries_waiting(),
                before.len(),
                after.len(),
                runtime.will_discovery_startable()
            );
            if left_at_read.is_none() && started(runtime) {
                left_at_read = Some(runtime.lifecycle.expiries_waiting());
            }
            // An operation admitted in the pass and still live went into
            // an empty lifecycle, alone.
            let admitted = after.iter().filter(|op| !before.contains(op)).count();
            assert!(
                admitted == 0 || after.len() == 1,
                "pass {passes}: {admitted} operations admitted and {} live after the pass ({} before it) while the reconnect waits for its Will",
                after.len(),
                before.len()
            );
            thread::sleep(Duration::from_millis(1));
        }
        let left = left_at_read.expect("the reconnect's wait ended before the read was seen");
        assert!(
            left > 0,
            "the read of the Will inventory waited for the whole expiry"
        );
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
            "expiries waiting when the read of the Will inventory started: {left} of {waiting}, after {passes} passes"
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

/// As the reconnect above, with the coordinator's clock frozen once the
/// reconnect waits for its Will and the throttle of the Will discovery
/// just restarted: only the rule that asks for the read when an answer
/// empties the lifecycle can start the read. The expiries' answers are
/// committed ones: the read must be asked for at their commit, not after
/// the throttle.
#[test]
fn a_committed_answer_that_empties_the_lifecycle_asks_for_the_will_read_at_once() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        let (_reconnect, mut client) =
            reconnect_waiting_behind_live_expiries(runtime, &clock, directory);
        let frozen = crate::mono::Frozen::at(Instant::now());
        runtime.last_will_scan = frozen_now();
        runtime.hold_effects = false;
        let deadline = Instant::now() + PATIENCE;
        let read =
            |r: &Runtime<'_>| r.owner.will_status().reading || !r.owner.will_discovery_owed();
        let mut eligible = 0;
        while !read(runtime) && Instant::now() < deadline {
            // Whenever the read could start and none is queued, the
            // coordinator's own deadline for it is due now: its loop
            // would not sleep for the throttle.
            if runtime.will_discovery_startable() && !read_queued(runtime) {
                eligible += 1;
                let due = runtime.will_discovery_due();
                assert!(
                    due.is_some_and(|due| due <= frozen_now()),
                    "the Will discovery is not due while a CONNECT waits for its Will: {due:?} at {:?}",
                    frozen_now()
                );
            }
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            eligible > 0 || read(runtime),
            "the read never became eligible"
        );
        assert!(
            read(runtime),
            "the read of the Will inventory waited for the discovery's throttle: lifecycle {} startable {} waits {} control room {} owed {} status {:?}; {}",
            runtime.owner.lifecycle_count(),
            runtime.will_discovery_startable(),
            runtime.will_connect_waits(),
            runtime.control_room(),
            runtime.owner.will_discovery_owed(),
            runtime.owner.will_status(),
            runtime.rest_report()
        );
        // The reconnect's barrier is retried after its own delay, which
        // the frozen clock does not reach: the clock runs again.
        drop(frozen);
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    });
}

/// A client with a Will loses its transport while sessions are detached;
/// from the store's receipt of its end, the store's commands are held in
/// the box (`hold_effects`, left raised) and the sessions are due: their
/// expiries join the lifecycle, which cannot empty, so no read of the Will
/// inventory can start and publish the Will before the reconnect waits.
/// The reconnect, its client, once it knows its Will is pending, the
/// lifecycle live and no read asked for.
fn reconnect_waiting_behind_live_expiries(
    runtime: &mut Runtime<'_>,
    clock: &FakeClock,
    directory: &Path,
) -> (ConnectionGeneration, TcpStream) {
    let places = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
    let (holder, mut first) = peer(runtime);
    runtime.connect(holder, holder_connect()).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut first).0, 0x20);
    detach_expiring_sessions(runtime, 2 * places);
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
    runtime.hold_effects = true;
    make_due(runtime, clock, 2 * places);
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
    while !runtime.will_pending_connects.contains(&reconnect) {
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
    assert!(
        !read_queued(runtime) && !runtime.owner.will_status().reading,
        "a read of the Will inventory is already asked for"
    );
    (reconnect, client)
}

/// Whether a read of the Will inventory is asked for and not yet taken.
fn read_queued(runtime: &Runtime<'_>) -> bool {
    runtime
        .control_inputs
        .iter()
        .chain(runtime.inputs.all())
        .any(|input| matches!(input, Input::DiscoverWills))
}

/// The frozen clock's reading.
fn frozen_now() -> Instant {
    crate::mono::now()
}

/// While a CONNECT waits for its Will, a retained Will held behind a
/// retained QoS 0 command the owner holds (record 0071: retained mutations
/// stored in their order) gives pages that ask to be read again, the read
/// staying owed. The read is asked for at once only after an answer that
/// may have emptied the lifecycle; otherwise the discovery's throttle
/// holds: over 50 passes on a frozen clock, at most one read is asked.
#[test]
fn a_will_read_again_behind_a_retained_qos0_command_keeps_the_throttle() {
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
        // The business lane is the test's: a Persist stays there,
        // unanswered; any other request (a Will read) goes to the writer
        // and is counted.
        let requests = crate::wake::Wake::new();
        let ((held, lane), _control) =
            crate::writer::owner_request_lanes(8, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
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
                    crate::writer::Request::Effect(effect)
                        if matches!(effect.effect(), Effect::LoadWills { .. }) =>
                    {
                        *reads += 1;
                        forward(request);
                    }
                    _ => forward(request),
                }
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
        // pending (its end goes to the control lane, not held).
        runtime.close(holder, "test_lost").unwrap();
        drop(first);
        let deadline = Instant::now() + PATIENCE;
        while !(runtime
            .sessions
            .get(b"again-holder".as_slice())
            .is_some_and(|session| runtime.owner.connection_of(session.id).is_none())
            && runtime.owner.will_discovery_owed()
            && runtime.owner.lifecycle_count() == 0)
        {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            pass(runtime, &mut reads);
            thread::sleep(Duration::from_millis(1));
        }
        let (reconnect, _client) = peer(runtime);
        runtime
            .connect(reconnect, connect_packet_expiring(b"again-holder", 600))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.will_pending_connects.contains(&reconnect) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            pass(runtime, &mut reads);
            thread::sleep(Duration::from_millis(1));
        }
        let frozen = crate::mono::Frozen::at(Instant::now());
        runtime.last_will_scan = frozen_now();
        reads = 0;
        for _ in 0..50 {
            pass(runtime, &mut reads);
            thread::sleep(Duration::from_millis(1));
        }
        drop(frozen);
        runtime.writer.threaded_mut().sender = original.clone();
        assert!(
            runtime.owner.will_discovery_owed(),
            "the Will is no longer owed: the set-up did not hold it behind the retained command"
        );
        assert!(
            reads <= 1,
            "{reads} reads of the Will inventory were asked over 50 passes while one asked to be read again"
        );
    });
}
