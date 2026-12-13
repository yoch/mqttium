//! An open parked aside behind a lifecycle operation of its own session
//! (ADR 0069, section 3): a client loses its transport and reconnects,
//! its Will check reaches the writer before the command of the
//! detachment, the detachment is admitted and the reconnect's open,
//! colliding with it, is handed back and waits aside. These tests pin
//! the number of group commits between the commit of the detachment and
//! the submission of the reconnect's open, as a function of `K`
//! competing operations: the current behaviour, measured, not a bound
//! the record promises.
//!
//! A group is driven by the test: every effect admitted is handed on,
//! every answer of the lifecycle commands in flight is read, then one
//! drain applies those answers and admits the next operations. A pass
//! that commits nothing is not counted. The count does not depend on how
//! the writer split the commands among its transactions, nor on timing.
use super::*;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [71; 32],
        tick,
    }
}

const K: [usize; 4] = [1, 4, 16, 64];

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

/// Reads the Will check answers of the CONNECTs that wait for one: their
/// opens are queued among the ordinary inputs.
fn read_will_checks(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.will_connects.values().any(|w| w.awaiting) && Instant::now() < deadline {
        runtime.writer_results().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(runtime.will_connects.is_empty(), "a Will check is pending");
}

/// A CONNECT without Keep Alive: a slow run does not close the clients
/// that never ping.
fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

/// `count` sessions of one second's expiry, detached by their
/// transport's loss: due once the clock passes one second.
fn detached_expiring(runtime: &mut Runtime<'_>, count: usize) {
    for n in 0..count {
        let (generation, mut client) = peer(runtime);
        let mut connect = quiet_connect(format!("due-{n}").as_bytes());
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
}

fn queue_expiries(runtime: &mut Runtime<'_>, clock: &FakeClock, count: usize) {
    clock.set(sample(1_000_000_000));
    while runtime.expiry_inputs.len() < count {
        runtime.expire_sessions().unwrap();
    }
    assert_eq!(runtime.expiry_inputs.len(), count);
}

fn parked_aside(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> bool {
    runtime.inputs.aside().iter().any(|(input, _)| {
        matches!(input, Input::OpenSessionWillAt { connection: c, .. } if *c == connection)
    })
}

/// The CONNECT of `subject`, whose session outlives its connection by
/// ten minutes: the loss of its transport is a detachment, a lifecycle
/// operation.
fn subject_connect(clean_start: bool) -> codec::Connect {
    let mut connect = quiet_connect(b"subject");
    connect.expiry = SessionExpiry::After(600);
    connect.clean_start = clean_start;
    connect
}

/// The predecessor `subject` loses its transport and reconnects with
/// `clean_start`. The reconnect's Will check is sent before the
/// detachment is stepped, so its answer comes first: the detachment is
/// admitted and the reconnect's open, queued behind it in the same drain,
/// is parked aside. `before_drain` runs once that open is queued.
fn reconnect_behind_detach(
    runtime: &mut Runtime<'_>,
    clean_start: bool,
    before_drain: impl FnOnce(&mut Runtime<'_>),
) -> (ConnectionGeneration, TcpStream) {
    let (predecessor, mut first) = peer(runtime);
    runtime
        .connect(predecessor, subject_connect(false))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut first).0, 0x20);
    runtime.close(predecessor, "test_lost").unwrap();
    drop(first);
    assert!(!runtime.peers.contains_key(&predecessor));
    assert!(!runtime.closing_inputs.is_empty());
    let session = runtime.sessions.get(b"subject".as_slice()).unwrap().id;
    let (successor, client) = peer(runtime);
    runtime
        .connect(successor, subject_connect(clean_start))
        .unwrap();
    read_will_checks(runtime);
    before_drain(runtime);
    runtime.drain_inputs().unwrap();
    assert!(
        runtime.owner.connection_of(session).is_none() && runtime.owner.lifecycle_count() > 0,
        "the detachment is not in flight"
    );
    assert!(
        parked_aside(runtime, successor),
        "the reconnect's open is not parked aside"
    );
    (successor, client)
}

/// Groups until the successor's open is submitted; `between` runs before
/// each pass. The number of groups committed after the predecessor's
/// detachment and before that submission.
fn groups_until_submitted(
    runtime: &mut Runtime<'_>,
    successor: ConnectionGeneration,
    mut between: impl FnMut(&mut Runtime<'_>),
) -> usize {
    between(runtime);
    assert!(group(runtime), "the detachment was not committed");
    let mut groups = 0usize;
    for _ in 0..10_000 {
        if runtime
            .owner
            .lifecycle_op_for_connection(successor)
            .is_some()
        {
            return groups;
        }
        between(runtime);
        if group(runtime) {
            groups += 1;
        }
    }
    panic!("the reconnect was never submitted");
}

/// The reconnect is answered once the competing work is done: nothing
/// lost, a CONNACK late.
fn connack(runtime: &mut Runtime<'_>, client: &mut TcpStream) {
    until(runtime, |r| {
        r.session_requests.is_empty()
            && r.expiry_inputs.is_empty()
            && r.lifecycle_inflight.is_empty()
            && !r.owner.session_status().lifecycle_pending
    });
    assert_eq!(served_frame(runtime, client).0, 0x20);
}

/// A reconnect with Clean Start (an exclusive open) behind `k` due
/// expiries queued as the detachment is admitted.
fn clean_start_behind_expiries(k: usize) -> usize {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut counted = 0;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, k);
        let (successor, mut client) = reconnect_behind_detach(runtime, true, |r| {
            queue_expiries(r, &clock, k);
        });
        counted = groups_until_submitted(runtime, successor, |_| {});
        connack(runtime, &mut client);
    });
    counted
}

/// Property: an exclusive open parked behind its own detachment waits
/// for the whole wave of expiries queued with it. The expiry lane is
/// selected ahead of the ordinary inputs, so each group refills with
/// expiries (11 beside the detachment, then 12, the places left by those
/// kept for opens) before the open is tried, and an exclusive open joins
/// only an empty lifecycle: `ceil((K - 11) / 12)` groups, growing with K.
#[test]
fn an_exclusive_reconnect_parked_behind_its_detachment_waits_for_the_expiry_wave() {
    let counts: Vec<usize> = K.iter().map(|&k| clean_start_behind_expiries(k)).collect();
    assert_eq!(counts, [0, 0, 1, 5], "groups waited for K in {K:?}");
}

/// A reconnect without Clean Start behind `k` due expiries; a publisher
/// sends one PUBLISH before every pass when `steady`, before the first
/// only otherwise. A PUBLISH that meets a live lifecycle is deferred and
/// raises the drain barrier.
fn resume_behind_expiries_with_publisher(k: usize, steady: bool) -> usize {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut counted = 0;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        detached_expiring(runtime, k);
        let (successor, mut client) = reconnect_behind_detach(runtime, false, |r| {
            queue_expiries(r, &clock, k);
        });
        let mut sent = 0u16;
        counted = groups_until_submitted(runtime, successor, |r| {
            if steady || sent == 0 {
                sent += 1;
                r.packet(publisher, 0x32, publish_body(sent)).unwrap();
            }
        });
        connack(runtime, &mut client);
    });
    counted
}

/// Property: while route packets keep meeting a live lifecycle, an open
/// parked behind its own detachment waits for nearly the whole expiry
/// wave: each PUBLISH deferred raises the drain barrier, the lifecycle
/// then admits only the first operation offered when it is empty, an
/// expiry, whose lane is selected ahead of the ordinary inputs. One
/// PUBLISH alone delays the open by a bounded number of groups.
#[test]
fn a_reconnect_parked_behind_its_detachment_waits_for_the_wave_while_publications_are_deferred() {
    let steady: Vec<usize> = K
        .iter()
        .map(|&k| resume_behind_expiries_with_publisher(k, true))
        .collect();
    let once: Vec<usize> = K
        .iter()
        .map(|&k| resume_behind_expiries_with_publisher(k, false))
        .collect();
    assert_eq!(steady, [0, 0, 2, 7], "steady publisher, K in {K:?}");
    assert_eq!(once, [0, 0, 2, 2], "one PUBLISH, K in {K:?}");
}

/// A reconnect without Clean Start, no barrier, while unrelated clients
/// connect, `rate` before every pass, `k` in all.
fn resume_among_arriving_opens(k: usize, rate: usize) -> usize {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut counted = 0;
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            // Room for more CONNECTs in flight than a group has places.
            runtime.limits = Limits::new(128);
            let (successor, mut client) = reconnect_behind_detach(runtime, false, |_| {});
            let mut arrived = 0usize;
            let mut sockets = Vec::new();
            counted = groups_until_submitted(runtime, successor, |r| {
                for _ in 0..rate.min(k - arrived) {
                    let (generation, socket) = peer(r);
                    r.connect(
                        generation,
                        quiet_connect(format!("arrival-{arrived}").as_bytes()),
                    )
                    .unwrap();
                    sockets.push(socket);
                    arrived += 1;
                }
                read_will_checks(r);
            });
            connack(runtime, &mut client);
        },
    );
    counted
}

/// Property: an open parked behind its own detachment is released in the
/// drain that applies the answer it waited for, and goes back by the
/// arrival of its CONNECT, ahead of the opens that arrived after it: it
/// takes the first place the detachment's commit leaves, whatever the
/// number of new CONNECTs arriving before each group (16 or 32) and in
/// all (K). Before, released to the back, it waited one group per pass in
/// which a full width of newcomers arrived.
#[test]
fn a_reconnect_parked_behind_its_detachment_goes_ahead_of_the_opens_that_arrived_after_it() {
    let width = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
    let counts: Vec<usize> = K
        .iter()
        .map(|&k| resume_among_arriving_opens(k, width))
        .collect();
    let doubled: Vec<usize> = K
        .iter()
        .map(|&k| resume_among_arriving_opens(k, 2 * width))
        .collect();
    assert_eq!(counts, [0, 0, 0, 0], "16 per pass, K in {K:?}");
    assert_eq!(doubled, [0, 0, 0, 0], "32 per pass, K in {K:?}");
}

/// Property: the open released by the answer it waited for costs the
/// drain one step: with nothing else in the lane and no other growth, the
/// drain that applies the detachment's answer grows its budget by one,
/// the open's step, counted once.
#[test]
fn a_released_open_is_charged_once_against_the_drain_budget() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock, |runtime, _| {
        let (successor, mut client) = reconnect_behind_detach(runtime, false, |_| {});
        let deadline = Instant::now() + PATIENCE;
        loop {
            runtime.dispatch().unwrap();
            runtime.writer_results().unwrap();
            if runtime.lifecycle_inflight.is_empty() && runtime.owner.outbox_is_empty() {
                break;
            }
            assert!(Instant::now() < deadline, "the detachment was not answered");
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(runtime.inputs.len(), 0);
        runtime.drain_inputs().unwrap();
        assert!(
            runtime
                .owner
                .lifecycle_op_for_connection(successor)
                .is_some()
        );
        let (first, last) = DRAIN_BUDGET.with(std::cell::Cell::get);
        assert_eq!(last - first, 1, "budget {first} grew to {last}");
        connack(runtime, &mut client);
    });
}
