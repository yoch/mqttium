//! What the oldest eligible lifecycle operation waits for, measured as a
//! function of `K` competitors, in six set-ups (record 0069, section 3):
//! the groups that committed while it waited (one group: every effect
//! admitted handed on, every lifecycle answer and Will check read, one
//! drain), and the operations of the other class admitted after it
//! arrived and before the drain that admitted it. A group commits in the
//! store at least once; the writer may split it, which no count here
//! sees. Each table is checked against the claims of the choice
//! (`plan`): an interactive operation waits for at most two
//! groups and [`ENDS`] admissions of the background, a background one for
//! at most two groups and [`PLACES`] interactive admissions.
use super::*;
use crate::session_time::testing::FakeClock;

const K: [usize; 4] = [1, 4, 16, 64];
/// The places of the lifecycle, and those that operations other than opens
/// may take.
const PLACES: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
const ENDS: usize = PLACES - mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE;

pub(super) fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [71; 32],
        tick,
        civil: 0,
    }
}

/// The due expiries waiting.
fn expiries_waiting(runtime: &Runtime<'_>) -> usize {
    runtime.lifecycle.expiries_waiting()
}

/// No lifecycle operation waits.
fn lifecycle_idle(runtime: &Runtime<'_>) -> bool {
    runtime.lifecycle.is_empty() && runtime.closing_facts() == 0
}

/// The close intent of `generation` waits.
fn close_queued(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime.lifecycle.has_close_of(generation)
}

pub(super) fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

fn subject_connect(clean_start: bool, expiry: SessionExpiry) -> codec::Connect {
    let mut connect = quiet_connect(b"subject");
    connect.expiry = expiry;
    connect.clean_start = clean_start;
    connect
}

fn patient_peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (client, socket) = test_connection();
    peer_with_budget(runtime, client, socket, Duration::from_secs(3600))
}

pub(super) fn settle(runtime: &mut Runtime<'_>) {
    until(runtime, |r| {
        !r.owner.session_status().lifecycle_pending
            && lifecycle_idle(r)
            && r.lifecycle_inflight.is_empty()
    });
}

/// `count` sessions of one second's expiry, detached by their
/// transport's loss.
fn detached_expiring(runtime: &mut Runtime<'_>, count: usize) {
    for n in 0..count {
        let (generation, mut client) = peer(runtime);
        let mut connect = quiet_connect(format!("due-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(1);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        runtime.close(generation, "test_lost").unwrap();
        settle(runtime);
    }
}

pub(super) fn queue_expiries(runtime: &mut Runtime<'_>, clock: &FakeClock, count: usize) {
    // A transport may say its last word after `settle`: its session detaches then.
    until(runtime, |r| r.expiry_timers.len() >= count);
    clock.set(sample(1_000_000_000));
    while expiries_waiting(runtime) < count {
        runtime.expire_sessions().unwrap();
    }
}

fn detached_subject(runtime: &mut Runtime<'_>) {
    let (first, mut client) = peer(runtime);
    runtime
        .connect(first, subject_connect(false, SessionExpiry::After(600)))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    runtime.close(first, "test_lost").unwrap();
    settle(runtime);
}

fn read_will_checks(runtime: &mut Runtime<'_>) {
    settings_applied(runtime);
    let deadline = Instant::now() + PATIENCE;
    while runtime.will_connects.values().any(|w| w.awaiting) && Instant::now() < deadline {
        runtime.writer_results().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// One group; whether a lifecycle operation was live, hence committed.
pub(super) fn group(runtime: &mut Runtime<'_>) -> bool {
    let committed = runtime.owner.lifecycle_count() > 0;
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.connections().unwrap();
        settings_applied(runtime);
        runtime.dispatch().unwrap();
        runtime.writer_results().unwrap();
        if runtime.lifecycle_inflight.is_empty()
            && runtime.will_connects.values().all(|w| !w.awaiting)
        {
            if runtime.owner.outbox_is_empty() {
                break;
            }
            // What is left there may wait for the room of answers not applied.
            runtime.drain_inputs().unwrap();
        }
        assert!(Instant::now() < deadline, "an answer did not come");
        thread::sleep(Duration::from_millis(1));
    }
    runtime.drain_inputs().unwrap();
    committed
}

/// What the subject waited for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Waited {
    groups: usize,
    admissions: usize,
}

/// The live operations of the class `other` says (by their action).
fn live_of(runtime: &Runtime<'_>, other: fn(&SessionAction) -> bool) -> BTreeSet<OperationId> {
    let mut ops = Vec::new();
    runtime.owner.copy_lifecycle_ops(&mut ops);
    ops.into_iter()
        .filter(|op| runtime.owner.lifecycle_action_of(*op).is_some_and(other))
        .collect()
}

fn is_expiry(action: &SessionAction) -> bool {
    matches!(action, SessionAction::Expire { .. })
}

fn is_interactive(action: &SessionAction) -> bool {
    !is_expiry(action)
}

/// Groups until `admitted`, `between` run before each; the admissions of
/// the other class (`other`) in the drains before the one that admitted
/// the subject.
fn waited(
    runtime: &mut Runtime<'_>,
    admitted: impl Fn(&Runtime<'_>) -> bool,
    other: fn(&SessionAction) -> bool,
    mut between: impl FnMut(&mut Runtime<'_>),
) -> Waited {
    let mut found = Waited {
        groups: 0,
        admissions: 0,
    };
    let mut seen = live_of(runtime, other);
    if admitted(runtime) {
        return found;
    }
    for _ in 0..10_000 {
        between(runtime);
        if group(runtime) {
            found.groups += 1;
        }
        let now = live_of(runtime, other);
        if admitted(runtime) {
            return found;
        }
        found.admissions += now.difference(&seen).count();
        seen = now;
    }
    panic!("the subject was never admitted: {found:?}");
}

/// The subject's open is a live flight.
fn open_live(subject: ConnectionGeneration) -> impl Fn(&Runtime<'_>) -> bool {
    move |r| r.owner.lifecycle_op_for_connection(subject).is_some()
}

/// The subject's CONNECT once the wave's first group is admitted.
fn connect_into_the_wave(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
    before_subject: impl FnOnce(&mut Runtime<'_>),
) -> (ConnectionGeneration, TcpStream) {
    runtime.hold_effects = true;
    runtime.drain_inputs().unwrap();
    before_subject(runtime);
    let (subject, client) = patient_peer(runtime);
    runtime.connect(subject, connect).unwrap();
    read_will_checks(runtime);
    runtime.drain_inputs().unwrap();
    runtime.hold_effects = false;
    (subject, client)
}

/// (1) A Clean Start on a detached session during a wave of `k` due
/// expiries.
fn clean_start_during_expiries(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_subject(runtime);
        detached_expiring(runtime, k);
        queue_expiries(runtime, &clock, k);
        let (subject, _client) = connect_into_the_wave(
            runtime,
            subject_connect(true, SessionExpiry::After(600)),
            |_| {},
        );
        found = Some(waited(runtime, open_live(subject), is_expiry, |_| {}));
        settle(runtime);
    });
    found.unwrap()
}

/// (2) A resume during a wave of `k` due expiries, a PUBLISH deferred
/// before every group.
fn resume_under_the_route_barrier(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        detached_subject(runtime);
        detached_expiring(runtime, k);
        queue_expiries(runtime, &clock, k);
        let mut sent = 1u16;
        let (subject, _client) = connect_into_the_wave(
            runtime,
            subject_connect(false, SessionExpiry::After(600)),
            |r| {
                r.packet(publisher, 0x33, publish_body(sent)).unwrap();
                r.drain_inputs().unwrap();
            },
        );
        found = Some(waited(runtime, open_live(subject), is_expiry, |r| {
            sent += 1;
            r.packet(publisher, 0x33, publish_body(sent)).unwrap();
        }));
        settle(runtime);
    });
    found.unwrap()
}

/// (3) A resume during a wave of `k` due expiries while another client's
/// CONNECT waits for its pending Will (its check's retry put off).
fn resume_while_a_will_is_pending(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let mut holder_connect = will_connect(b"will-holder", SessionExpiry::After(600));
        holder_connect.keep_alive = 0;
        let (holder, mut holding) = peer(runtime);
        runtime.connect(holder, holder_connect.clone()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut holding).0, 0x20);
        detached_subject(runtime);
        detached_expiring(runtime, k);
        runtime.close(holder, "test_lost").unwrap();
        drop(holding);
        let deadline = Instant::now() + PATIENCE;
        while !(runtime.owner.will_discovery_owed()
            && lifecycle_idle(runtime)
            && runtime.owner.lifecycle_count() == 0)
        {
            group(runtime);
            assert!(Instant::now() < deadline, "the Will was not stored");
        }
        let (again, _again_socket) = patient_peer(runtime);
        runtime.connect(again, holder_connect).unwrap();
        read_will_checks(runtime);
        if let Some(waiting) = runtime.will_connects.get_mut(&again) {
            waiting.retry_at = None;
        }
        queue_expiries(runtime, &clock, k);
        runtime.discover_work();
        let (subject, _client) = connect_into_the_wave(
            runtime,
            subject_connect(false, SessionExpiry::After(600)),
            |_| {},
        );
        found = Some(waited(runtime, open_live(subject), is_expiry, |r| {
            r.discover_work();
        }));
        if let Some(waiting) = runtime.will_connects.get_mut(&again) {
            waiting.retry_at = Some(crate::mono::now());
        }
        settle(runtime);
    });
    found.unwrap()
}

/// (4) A resume during a wave of `k` due expiries while [`PLACES`] other
/// clients' CONNECTs arrive before every group, `k` of them in all.
fn resume_among_arriving_opens(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            runtime.set_limits(Limits::new(128));
            detached_subject(runtime);
            detached_expiring(runtime, k);
            queue_expiries(runtime, &clock, k);
            let (subject, _client) = connect_into_the_wave(
                runtime,
                subject_connect(false, SessionExpiry::After(600)),
                |_| {},
            );
            let mut arrived = 0usize;
            let mut sockets = Vec::new();
            found = Some(waited(runtime, open_live(subject), is_expiry, |r| {
                for _ in 0..PLACES.min(k - arrived) {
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
            }));
            settle(runtime);
        },
    );
    found.unwrap()
}

fn connected(
    runtime: &mut Runtime<'_>,
    prefix: &str,
    count: usize,
) -> Vec<(ConnectionGeneration, TcpStream)> {
    let mut out = Vec::new();
    for n in 0..count {
        let (generation, mut client) = patient_peer(runtime);
        let mut connect = quiet_connect(format!("{prefix}-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(600);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        out.push((generation, client));
    }
    out
}

/// (5) A close (a detachment on loss) queued after a wave of `k` due
/// expiries, the first group of the wave live.
fn close_after_an_expiry_wave(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let mut closers = connected(runtime, "closer", 1);
        detached_expiring(runtime, k);
        queue_expiries(runtime, &clock, k);
        runtime.hold_effects = true;
        runtime.drain_inputs().unwrap();
        let (closer, socket) = closers.pop().unwrap();
        runtime.close(closer, "test_lost").unwrap();
        drop(socket);
        runtime.drain_inputs().unwrap();
        runtime.hold_effects = false;
        // Admitted in that drain, beside the live group: it waited for
        // nothing.
        found = Some(waited(
            runtime,
            move |r| !close_queued(r, closer),
            is_expiry,
            |_| {},
        ));
        settle(runtime);
    });
    found.unwrap()
}

/// (6) A due expiry queued before a stream of closes, the first of them
/// live: [`PLACES`] close before every group, `k` in all.
fn expiry_behind_a_stream_of_closes(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            runtime.set_limits(Limits::new(128));
            let mut closers = connected(runtime, "closer", k + 1);
            detached_expiring(runtime, 1);
            runtime.hold_effects = true;
            let (first, socket) = closers.pop().unwrap();
            runtime.close(first, "test_lost").unwrap();
            drop(socket);
            runtime.drain_inputs().unwrap();
            queue_expiries(runtime, &clock, 1);
            runtime.drain_inputs().unwrap();
            runtime.hold_effects = false;
            // Admitted in that drain, beside the live close, it waited
            // for nothing.
            found = Some(waited(
                runtime,
                |r| expiries_waiting(r) == 0,
                is_interactive,
                |r| {
                    for _ in 0..PLACES {
                        if let Some((generation, socket)) = closers.pop() {
                            r.close(generation, "test_lost").unwrap();
                            drop(socket);
                        }
                    }
                },
            ));
            settle(runtime);
        },
    );
    found.unwrap()
}

/// The six tables, printed (`--nocapture`), each checked against the
/// claims of the choice.
#[test]
fn the_oldest_eligible_operation_waits_a_bounded_time_in_six_set_ups() {
    type SetUp = (&'static str, fn(usize) -> Waited, bool);
    let tables: [SetUp; 6] = [
        (
            "clean start during expiries",
            clean_start_during_expiries,
            true,
        ),
        (
            "resume under the route barrier",
            resume_under_the_route_barrier,
            true,
        ),
        (
            "resume while a Will is pending",
            resume_while_a_will_is_pending,
            true,
        ),
        (
            "resume among arriving opens",
            resume_among_arriving_opens,
            true,
        ),
        (
            "close after an expiry wave",
            close_after_an_expiry_wave,
            true,
        ),
        (
            "expiry behind a stream of closes",
            expiry_behind_a_stream_of_closes,
            false,
        ),
    ];
    let mut failures = Vec::new();
    for (name, measure, interactive) in tables {
        let found: Vec<Waited> = K.iter().map(|&k| measure(k)).collect();
        let groups: Vec<usize> = found.iter().map(|w| w.groups).collect();
        let admissions: Vec<usize> = found.iter().map(|w| w.admissions).collect();
        println!("TABLE {name}: K {K:?} groups {groups:?} other-class admissions {admissions:?}");
        let most_admitted = if interactive { ENDS } else { PLACES };
        if groups.iter().any(|g| *g > 2) || admissions.iter().any(|a| *a > most_admitted) {
            failures.push(format!(
                "{name}: groups {groups:?} admissions {admissions:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "beyond the claims: {failures:#?}");
}

/// Property: a deferred PUBLISH, whose admission needs an empty
/// lifecycle, is retried when the lifecycle can be empty, not after every
/// lifecycle answer while other flights of the group are still live: such
/// a retry is refused again and spends a step of the drain. Counted in
/// the set-up of the route barrier, K = 16, while the resume waits.
#[test]
fn a_deferred_publication_is_not_retried_while_the_lifecycle_stays_live() {
    DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
    let found = resume_under_the_route_barrier(16);
    let refused = DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get);
    assert_eq!(refused, 0, "retries refused again: {found:?}");
}

/// `count` sessions named `prefix-n` of `seconds` expiry, detached by
/// their transport's loss.
fn detached_named(runtime: &mut Runtime<'_>, prefix: &str, count: usize, seconds: u32) {
    for n in 0..count {
        let (generation, mut client) = peer(runtime);
        let mut connect = quiet_connect(format!("{prefix}-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(seconds);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        runtime.close(generation, "test_lost").unwrap();
        settle(runtime);
    }
}

/// Claim 2: the oldest eligible interactive operation (a Clean Start)
/// arrives while an interactive group is live and [`PLACES`] expiries wait:
/// it is admitted after that group and one background group.
fn clean_start_behind_its_class_with_expiries_waiting() -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_named(runtime, "due", PLACES, 1);
        detached_subject(runtime);
        runtime.hold_effects = true;
        let (lead, _lead_socket) = patient_peer(runtime);
        runtime.connect(lead, quiet_connect(b"lead")).unwrap();
        read_will_checks(runtime);
        runtime.drain_inputs().unwrap();
        assert!(runtime.owner.lifecycle_op_for_connection(lead).is_some());
        queue_expiries(runtime, &clock, PLACES);
        let (subject, _client) = patient_peer(runtime);
        runtime
            .connect(subject, subject_connect(true, SessionExpiry::After(600)))
            .unwrap();
        read_will_checks(runtime);
        runtime.drain_inputs().unwrap();
        runtime.hold_effects = false;
        found = Some(waited(runtime, open_live(subject), is_expiry, |_| {}));
        settle(runtime);
    });
    found.unwrap()
}

/// Claim 4: the oldest eligible expiry falls due while a background group
/// is live and [`PLACES`] opens wait: it is admitted after that group and
/// one interactive group.
fn expiry_behind_its_class_with_opens_waiting() -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            runtime.set_limits(Limits::new(128));
            detached_named(runtime, "lead", ENDS, 1);
            detached_named(runtime, "late", 1, 2);
            queue_expiries(runtime, &clock, ENDS);
            runtime.hold_effects = true;
            runtime.drain_inputs().unwrap();
            assert_eq!(runtime.owner.lifecycle_count(), ENDS);
            let mut sockets = Vec::new();
            for n in 0..PLACES {
                let (generation, socket) = patient_peer(runtime);
                runtime
                    .connect(generation, quiet_connect(format!("open-{n}").as_bytes()))
                    .unwrap();
                sockets.push(socket);
            }
            read_will_checks(runtime);
            runtime.drain_inputs().unwrap();
            clock.set(sample(2_000_000_000));
            while expiries_waiting(runtime) == 0 {
                runtime.expire_sessions().unwrap();
            }
            runtime.hold_effects = false;
            found = Some(waited(
                runtime,
                |r| expiries_waiting(r) == 0,
                is_interactive,
                |_| {},
            ));
            settle(runtime);
        },
    );
    found.unwrap()
}

/// Claims 2 and 4 at the runtime's sizes: two groups, and at most [`ENDS`]
/// expiries or [`PLACES`] interactive operations admitted after its arrival.
#[test]
fn the_oldest_eligible_operation_behind_its_own_class_waits_two_groups() {
    let interactive = clean_start_behind_its_class_with_expiries_waiting();
    let background = expiry_behind_its_class_with_opens_waiting();
    println!("TABLE claim 2 (clean start): {interactive:?}");
    println!("TABLE claim 4 (expiry): {background:?}");
    assert!(
        interactive.groups <= 2 && interactive.admissions <= ENDS,
        "claim 2: {interactive:?}"
    );
    assert!(
        background.groups <= 2 && background.admissions <= PLACES,
        "claim 4: {background:?}"
    );
}
