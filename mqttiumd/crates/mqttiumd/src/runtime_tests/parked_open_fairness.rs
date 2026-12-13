//! How long a session open refused by the lifecycle waits (ADR 0069,
//! section 3), as a function of `K` competing operations. Each test pins
//! the current behaviour, measured, not a bound the record promises, and
//! names where the open waits: parked aside in the ordinary lane, or held
//! before it as a pending CONNECT.
//!
//! A successor behind its own predecessor's finite detachment or end is
//! held as a pending CONNECT until that operation is in the lifecycle
//! order, and its open then follows the operation's answer on the
//! writer's control lane: it never parks behind that flight. The open is
//! refused, and waits, in the set-ups below: an exclusive open (Clean
//! Start) during a wave of due expiries; a resume refused while the drain
//! barrier is raised by a deferred PUBLISH or by another client's CONNECT
//! that waits for its pending Will; and a successor behind a detachment
//! from Never to Never, which gates nothing and behind whose flight the
//! open parks.
//!
//! A group is driven by the test: every effect admitted is handed on,
//! every answer of the lifecycle commands in flight and of the Will
//! checks sent is read, then one drain applies them and admits the next
//! operations. A group that commits nothing is not counted. The counts do
//! not depend on how the writer split the commands among its
//! transactions, nor on timing.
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
/// lifecycle command in flight and of every Will check sent are read,
/// and one drain applies them. Whether a lifecycle operation was live,
/// hence committed.
fn group(runtime: &mut Runtime<'_>) -> bool {
    let committed = runtime.owner.lifecycle_count() > 0;
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.connections().unwrap();
        runtime.dispatch().unwrap();
        runtime.writer_results().unwrap();
        if runtime.lifecycle_inflight.is_empty()
            && runtime.owner.outbox_is_empty()
            && runtime.will_connects.values().all(|w| !w.awaiting)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a lifecycle answer or a Will check did not come: in flight {} outbox {}",
            runtime.lifecycle_inflight.len(),
            runtime.owner.outbox().len()
        );
        thread::sleep(Duration::from_millis(1));
    }
    runtime.drain_inputs().unwrap();
    committed
}

/// Reads the answers of the Will checks sent.
fn read_will_checks(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.will_connects.values().any(|w| w.awaiting) && Instant::now() < deadline {
        runtime.writer_results().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        runtime.will_connects.values().all(|w| !w.awaiting),
        "a Will check is pending"
    );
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

/// The CONNECT of `subject`, keeping its session `expiry` after its
/// connection.
fn subject_connect(clean_start: bool, expiry: SessionExpiry) -> codec::Connect {
    let mut connect = quiet_connect(b"subject");
    connect.expiry = expiry;
    connect.clean_start = clean_start;
    connect
}

/// Where the open of `connection` is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// Held before the core as a pending CONNECT (`Runtime::will_connects`).
    PendingConnect,
    /// Queued among the ordinary inputs, not yet tried or released.
    Queued,
    /// Refused by the core and parked, waiting for its release, among the
    /// parked opens (`lane::Ordered::park_open`).
    Aside,
    /// Submitted: a lifecycle flight.
    Submitted,
}

fn place(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> Option<Place> {
    let is_ours = |input: &Input| {
        matches!(
            input,
            Input::OpenSessionWillAt { connection: c, .. } if *c == connection
        )
    };
    if runtime
        .owner
        .lifecycle_op_for_connection(connection)
        .is_some()
    {
        Some(Place::Submitted)
    } else if runtime
        .inputs
        .parked_opens()
        .any(|(_, input, _)| is_ours(input))
    {
        Some(Place::Aside)
    } else if runtime.inputs.iter().any(is_ours) {
        Some(Place::Queued)
    } else if runtime.will_connects.contains_key(&connection) {
        Some(Place::PendingConnect)
    } else {
        None
    }
}

/// What a measure found: the groups committed while the open waited, and
/// the places it waited in, each once, in order.
#[derive(Debug, PartialEq, Eq)]
struct Waited {
    groups: usize,
    places: Vec<Place>,
}

/// Groups until the open of `subject` is submitted, `between` run before
/// each. Every group that commits counts, the one in whose drain the
/// open is submitted included, except the first when `skip_first` (the
/// group that commits the flight the open collided with).
fn waited(
    runtime: &mut Runtime<'_>,
    subject: ConnectionGeneration,
    skip_first: bool,
    mut between: impl FnMut(&mut Runtime<'_>),
) -> Waited {
    let mut waited = Waited {
        groups: 0,
        places: Vec::new(),
    };
    let seen = |waited: &mut Waited, runtime: &Runtime<'_>| {
        let now = place(runtime, subject).expect("the open is somewhere");
        if waited.places.last() != Some(&now) && now != Place::Submitted {
            waited.places.push(now);
        }
        now
    };
    if seen(&mut waited, runtime) == Place::Submitted {
        return waited;
    }
    for pass in 0..10_000 {
        between(runtime);
        let committed = group(runtime);
        if committed && !(skip_first && pass == 0) {
            waited.groups += 1;
        }
        if seen(&mut waited, runtime) == Place::Submitted {
            return waited;
        }
    }
    panic!("the open was never submitted: {waited:?}");
}

/// Whether the open, when it waited at all, waited parked aside, or
/// released to the ordinary inputs between two refusals, and never as a
/// pending CONNECT.
fn waited_parked(found: &Waited) -> bool {
    found
        .places
        .first()
        .is_none_or(|first| *first == Place::Aside)
        && found
            .places
            .iter()
            .all(|place| matches!(place, Place::Aside | Place::Queued))
}

/// The subject is answered once the competing work is done: nothing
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

/// The subject's connection, whose CONNECT deadline is an hour away: a
/// slow run of a long wait does not close it before its open is
/// submitted.
fn patient_peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (client, socket) = test_connection();
    peer_with_budget(runtime, client, socket, Duration::from_secs(3600))
}

/// `subject`'s session, stored and detached: no connection holds it.
fn detached_subject(runtime: &mut Runtime<'_>) {
    let (first, mut client) = peer(runtime);
    runtime
        .connect(first, subject_connect(false, SessionExpiry::After(600)))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    runtime.close(first, "test_lost").unwrap();
    until(runtime, |r| {
        !r.owner.session_status().lifecycle_pending
            && r.closing_inputs.is_empty()
            && r.lifecycle_inflight.is_empty()
    });
}

/// `subject` connected with a session expiry of Never.
fn never_predecessor(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (predecessor, mut client) = peer(runtime);
    runtime
        .connect(predecessor, subject_connect(false, SessionExpiry::Never))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (predecessor, client)
}

/// The predecessor's DISCONNECT keeps its expiry of Never, then its
/// transport goes: its close intent, a detachment from Never to Never,
/// waits among the closing inputs and gates no successor.
fn disconnect_from_never_to_never(runtime: &mut Runtime<'_>, predecessor: ConnectionGeneration) {
    let observed_at = runtime.session_now().unwrap();
    runtime
        .latch_close_facts(
            predecessor,
            "client_disconnect",
            Some((Some(SessionExpiry::Never), None, observed_at)),
        )
        .unwrap();
    runtime.close(predecessor, "client_disconnect").unwrap();
    assert!(!runtime.peers.contains_key(&predecessor));
    assert!(
        runtime
            .closing_inputs
            .iter()
            .any(|input| matches!(input, Input::DetachSession { .. })),
        "the detachment is not queued"
    );
}

/// The predecessor detaches from Never to Never and the successor's
/// CONNECT follows at once, with `clean_start`: its Will check goes to
/// the writer before the detachment is stepped, its open is queued, and
/// the drain that admits the detachment (with what `before_drain`
/// queued) refuses the open, which collides with it.
fn successor_behind_never_to_never(
    runtime: &mut Runtime<'_>,
    clean_start: bool,
    before_drain: impl FnOnce(&mut Runtime<'_>),
) -> (ConnectionGeneration, TcpStream) {
    let (predecessor, first) = never_predecessor(runtime);
    disconnect_from_never_to_never(runtime, predecessor);
    drop(first);
    let (successor, client) = patient_peer(runtime);
    runtime
        .connect(
            successor,
            subject_connect(clean_start, SessionExpiry::Never),
        )
        .unwrap();
    read_will_checks(runtime);
    before_drain(runtime);
    runtime.drain_inputs().unwrap();
    (successor, client)
}

/// The subject's CONNECT against the wave's first group, the same for
/// every K: the effects are held while that group is admitted, then
/// `before_subject` runs (a PUBLISH that meets it, for instance), then
/// the subject's open is tried against the live group and refused. The
/// effects go once it is parked.
fn connect_into_the_wave(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
    before_subject: impl FnOnce(&mut Runtime<'_>),
) -> (ConnectionGeneration, TcpStream) {
    runtime.hold_effects = true;
    runtime.drain_inputs().unwrap();
    assert!(
        runtime.owner.lifecycle_count() > 0,
        "no group of the wave is live"
    );
    before_subject(runtime);
    let (subject, client) = patient_peer(runtime);
    runtime.connect(subject, connect).unwrap();
    read_will_checks(runtime);
    runtime.drain_inputs().unwrap();
    runtime.hold_effects = false;
    assert_eq!(
        place(runtime, subject),
        Some(Place::Aside),
        "the open was not refused"
    );
    (subject, client)
}

/// (i) An exclusive open with no gated predecessor during a wave of `k`
/// due expiries: a Clean Start on `subject`'s detached session, its
/// CONNECT once the wave's first group is admitted.
fn clean_start_on_a_detached_session(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_subject(runtime);
        detached_expiring(runtime, k);
        queue_expiries(runtime, &clock, k);
        let (subject, mut client) = connect_into_the_wave(
            runtime,
            subject_connect(true, SessionExpiry::After(600)),
            |_| {},
        );
        found = Some(waited(runtime, subject, false, |_| {}));
        connack(runtime, &mut client);
    });
    found.unwrap()
}

/// (i) The same exclusive open as a reconnect whose predecessor detached
/// from Never to Never, the `k` due expiries queued as the detachment is
/// admitted; the group committing the detachment is not counted.
fn clean_start_behind_never_to_never(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, k);
        let (subject, mut client) =
            successor_behind_never_to_never(runtime, true, |r| queue_expiries(r, &clock, k));
        found = Some(waited(runtime, subject, true, |_| {}));
        connack(runtime, &mut client);
    });
    found.unwrap()
}

/// Property: an exclusive open during a wave of due expiries waits for
/// the drain of the group live when it was refused and no more (record
/// 0069, parked opens): while it is the oldest eligible parked open and
/// no ends turn is owed, nothing joins the live lifecycle, and once it is
/// empty the parked opens are offered before the expiries. It waits
/// parked. In the record's units: 0 rounds, 1 residual drain.
///
/// On a detached session, refused against the wave's first group (the
/// same for every K): one group, that group, the residual drain. Behind
/// a detachment from Never to Never, the expiries queued as it is
/// admitted: none past the detachment's group, which is the residual
/// drain. Before the rule it waited for the whole wave: 0, 0, 1, 5 with
/// its CONNECT read as the first group committed, and 0, 0, 1, 5 past
/// the detachment.
#[test]
fn an_exclusive_open_waits_parked_for_one_drain_during_an_expiry_wave() {
    let detached: Vec<Waited> = K
        .iter()
        .map(|&k| clean_start_on_a_detached_session(k))
        .collect();
    let behind: Vec<Waited> = K
        .iter()
        .map(|&k| clean_start_behind_never_to_never(k))
        .collect();
    println!("(i) Clean Start on a detached session: {detached:?}");
    println!("(i) Clean Start behind Never to Never: {behind:?}");
    let groups = |found: &[Waited]| found.iter().map(|w| w.groups).collect::<Vec<_>>();
    assert_eq!(
        groups(&detached),
        [1, 1, 1, 1],
        "detached session, K in {K:?}"
    );
    assert_eq!(
        groups(&behind),
        [0, 0, 0, 0],
        "behind Never to Never, K in {K:?}"
    );
    for found in detached.iter().chain(&behind) {
        assert!(waited_parked(found), "where it waited: {found:?}");
    }
}

/// (ii) A resume of `subject`'s detached session during a wave of `k`
/// due expiries while a publisher's PUBLISH meets the live lifecycle:
/// one before every group when `steady`, one before the subject's
/// CONNECT only otherwise. A deferred PUBLISH raises the drain barrier.
fn resume_under_the_route_barrier(k: usize, steady: bool) -> Waited {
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
        let (subject, mut client) = connect_into_the_wave(
            runtime,
            subject_connect(false, SessionExpiry::After(600)),
            |r| {
                r.packet(publisher, 0x32, publish_body(sent)).unwrap();
                r.drain_inputs().unwrap();
                assert!(
                    !r.deferred_inputs.is_empty(),
                    "the PUBLISH was not deferred"
                );
            },
        );
        found = Some(waited(runtime, subject, false, |r| {
            if steady {
                sent += 1;
                r.packet(publisher, 0x32, publish_body(sent)).unwrap();
            }
        }));
        connack(runtime, &mut client);
    });
    found.unwrap()
}

/// Property: a resume refused while a deferred PUBLISH holds the drain
/// barrier waits, parked, for a bounded number of groups whether route
/// packets keep meeting a live lifecycle or one did: released to the
/// front of the ordinary inputs and offered, once the lifecycle is empty,
/// before the expiries (record 0069, parked opens). Refused against the
/// wave's first group (the same for every K), it waits for that group
/// and no more: in the record's units, 0 rounds, 1 residual drain. While
/// each lifecycle answer granted the deferred PUBLISH a retry, refused
/// again and spending a step the drain counted for the answers, part of
/// that group's answers was left for the next drain and it waited one
/// group more (1, 2, 2, 1). Before the queue of parked opens it waited
/// behind each new PUBLISH, for nearly the whole wave.
#[test]
fn a_resume_waits_parked_a_bounded_time_while_publications_are_deferred() {
    let steady: Vec<Waited> = K
        .iter()
        .map(|&k| resume_under_the_route_barrier(k, true))
        .collect();
    let once: Vec<Waited> = K
        .iter()
        .map(|&k| resume_under_the_route_barrier(k, false))
        .collect();
    println!("(ii) steady publisher: {steady:?}");
    println!("(ii) one PUBLISH: {once:?}");
    let groups = |found: &[Waited]| found.iter().map(|w| w.groups).collect::<Vec<_>>();
    assert_eq!(
        groups(&steady),
        [1, 1, 1, 1],
        "steady publisher, K in {K:?}"
    );
    assert_eq!(groups(&once), [1, 1, 1, 1], "one PUBLISH, K in {K:?}");
    for found in steady.iter().chain(&once) {
        assert!(waited_parked(found), "where it waited: {found:?}");
    }
}

/// (iii) A resume behind a detachment from Never to Never, no barrier,
/// while unrelated clients connect, `rate` before every group, `k` in
/// all; the group committing the detachment is not counted.
fn resume_among_arriving_opens(k: usize, rate: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            // Room for more CONNECTs in flight than a group has places.
            runtime.limits = Limits::new(128);
            let (subject, mut client) = successor_behind_never_to_never(runtime, false, |_| {});
            let mut arrived = 0usize;
            let mut sockets = Vec::new();
            found = Some(waited(runtime, subject, true, |r| {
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
            }));
            connack(runtime, &mut client);
        },
    );
    found.unwrap()
}

/// Property: an open parked behind the flight it collided with is
/// released in the drain that applies that flight's answer, and goes
/// back by the arrival of its CONNECT, ahead of the opens that arrived
/// after it: it takes the first place the commit leaves, whatever the
/// number of new CONNECTs arriving before each group (16 or 32) and in
/// all (K).
#[test]
fn a_parked_resume_goes_ahead_of_the_opens_that_arrived_after_it() {
    let width = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
    let counts: Vec<Waited> = K
        .iter()
        .map(|&k| resume_among_arriving_opens(k, width))
        .collect();
    let doubled: Vec<Waited> = K
        .iter()
        .map(|&k| resume_among_arriving_opens(k, 2 * width))
        .collect();
    println!("(iii) 16 per pass: {counts:?}");
    println!("(iii) 32 per pass: {doubled:?}");
    for found in counts.iter().chain(&doubled) {
        assert_eq!(
            *found,
            Waited {
                groups: 0,
                places: vec![Place::Aside]
            },
            "16 and 32 per pass, K in {K:?}"
        );
    }
}

/// (iv) A resume of `subject`'s detached session during a wave of `k`
/// due expiries while another client, `will-holder`, waits for its
/// pending Will: its transport was lost, its Will is stored pending, and
/// its CONNECT's Will check answers that the Will is still stored. Its
/// check is not retried while the count runs (its retry put off by the
/// test), so the barrier it raises stays up; the discovery of work runs
/// before each group, as in each pass.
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
        // The holder's transport is lost: its end stores the Will pending.
        runtime.close(holder, "test_lost").unwrap();
        drop(holding);
        let deadline = Instant::now() + PATIENCE;
        while !(runtime.owner.will_discovery_owed()
            && runtime.closing_inputs.is_empty()
            && runtime.owner.lifecycle_count() == 0)
        {
            group(runtime);
            assert!(
                Instant::now() < deadline,
                "the holder's Will was not stored"
            );
        }
        let (again, _again_socket) = patient_peer(runtime);
        runtime.connect(again, holder_connect).unwrap();
        read_will_checks(runtime);
        runtime
            .will_connects
            .get_mut(&again)
            .expect("the holder's CONNECT does not wait for its Will")
            .retry_at = crate::mono::now() + Duration::from_secs(3600);
        queue_expiries(runtime, &clock, k);
        // The read of the Will inventory goes first on the empty lifecycle.
        runtime.discover_work();
        let (subject, mut client) = connect_into_the_wave(
            runtime,
            subject_connect(false, SessionExpiry::After(600)),
            |_| {},
        );
        found = Some(waited(runtime, subject, false, |r| r.discover_work()));
        // The holder's check is retried again: its CONNECT is answered.
        if let Some(waiting) = runtime.will_connects.get_mut(&again) {
            waiting.retry_at = crate::mono::now();
        }
        connack(runtime, &mut client);
    });
    found.unwrap()
}

/// Property: while another client's CONNECT waits for its pending Will,
/// a resume refused under the barrier it raises waits, parked, for the
/// group it was refused against and no more, whatever K (record 0069,
/// parked opens): once the lifecycle is empty the parked opens are
/// offered before the expiries. In the record's units: 0 rounds, 1
/// residual drain. Before the rule, the empty lifecycle admitted first an
/// expiry, one per group, and it waited for the whole wave.
#[test]
fn a_resume_waits_parked_a_bounded_time_while_a_will_is_pending() {
    let found: Vec<Waited> = K
        .iter()
        .map(|&k| resume_while_a_will_is_pending(k))
        .collect();
    println!("(iv) pending Will: {found:?}");
    let groups: Vec<usize> = found.iter().map(|w| w.groups).collect();
    assert_eq!(groups, [1, 1, 1, 1], "K in {K:?}");
    for found in &found {
        assert!(waited_parked(found), "where it waited: {found:?}");
    }
}

/// (v) A resume behind a detachment from Never to Never during a wave of
/// `k` due expiries queued as the detachment is admitted, no barrier;
/// the group committing the detachment is not counted.
fn resume_behind_never_to_never(k: usize) -> Waited {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut found = None;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, k);
        let (subject, mut client) =
            successor_behind_never_to_never(runtime, false, |r| queue_expiries(r, &clock, k));
        found = Some(waited(runtime, subject, true, |_| {}));
        connack(runtime, &mut client);
    });
    found.unwrap()
}

/// Property: a resume behind a detachment from Never to Never, which
/// gates no successor, parks behind that flight and is submitted in the
/// drain that applies its answer, beside the expiries: the places kept
/// for opens leave it one.
#[test]
fn a_resume_behind_a_never_to_never_detachment_parks_for_one_group() {
    let found: Vec<Waited> = K.iter().map(|&k| resume_behind_never_to_never(k)).collect();
    println!("(v) behind Never to Never: {found:?}");
    for found in &found {
        assert_eq!(
            *found,
            Waited {
                groups: 0,
                places: vec![Place::Aside]
            },
            "K in {K:?}"
        );
    }
}

/// Property: the open released by the answer it waited for costs the
/// drain one step: with nothing else in the lane and no other growth, the
/// drain that applies the detachment's answer grows its budget by one,
/// the open's step, counted once. The open parks behind a detachment from
/// Never to Never.
#[test]
fn a_released_open_is_charged_once_against_the_drain_budget() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock, |runtime, _| {
        let (successor, mut client) = successor_behind_never_to_never(runtime, false, |_| {});
        assert_eq!(place(runtime, successor), Some(Place::Aside));
        let deadline = Instant::now() + PATIENCE;
        loop {
            runtime.dispatch().unwrap();
            runtime.writer_results().unwrap();
            // The read of the session's work the open's refusal left is
            // answered too: its page is queued before the drain, whatever
            // the writer's timing.
            if runtime.lifecycle_inflight.is_empty()
                && runtime.owner.outbox_is_empty()
                && runtime.work_reads.is_empty()
            {
                break;
            }
            assert!(Instant::now() < deadline, "the detachment was not answered");
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime
                .inputs
                .iter()
                .all(|input| matches!(input, Input::WorkPage { .. })),
            "{:?}",
            runtime.inputs
        );
        runtime.drain_inputs().unwrap();
        assert_eq!(place(runtime, successor), Some(Place::Submitted));
        let (first, last) = DRAIN_BUDGET.with(std::cell::Cell::get);
        assert_eq!(last - first, 1, "budget {first} grew to {last}");
        connack(runtime, &mut client);
    });
}

/// Property: the open of a connection that closes while it is parked
/// leaves the parked opens at once, in the close: it holds no place, no
/// count of inputs waiting and no barrier afterwards.
#[test]
fn a_parked_open_leaves_at_once_when_its_connection_closes() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock, |runtime, _| {
        let (successor, client) = successor_behind_never_to_never(runtime, false, |_| {});
        assert_eq!(place(runtime, successor), Some(Place::Aside));
        assert!(runtime.inputs.has_parked_opens());
        runtime.close(successor, "test_lost").unwrap();
        drop(client);
        assert!(!runtime.peers.contains_key(&successor));
        assert_eq!(place(runtime, successor), None);
        assert!(!runtime.inputs.has_parked_opens());
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
    });
}

/// Property: a transport's close with no store operation is no end the
/// ends turn waits for (record 0069, parked opens): a parked open
/// admitted while only such a close is queued owes the ends nothing.
#[test]
fn a_parked_open_admitted_beside_a_storeless_close_owes_no_ends_turn() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock, |runtime, _| {
        let (successor, mut client) = successor_behind_never_to_never(runtime, false, |_| {});
        assert_eq!(place(runtime, successor), Some(Place::Aside));
        runtime.retain_closing(|input| !matches!(input, Input::DetachSession { .. }));
        runtime.push_closing(Input::ConnectionClosed {
            connection: ConnectionGeneration::new(9_999),
        });
        group(runtime);
        assert_eq!(place(runtime, successor), Some(Place::Submitted));
        assert!(
            !runtime.inputs.ends_turn(),
            "a store-less close was owed a turn"
        );
        connack(runtime, &mut client);
    });
}

/// Property: an owed ends turn lapses in the same selection that finds no
/// end waiting (record 0069, parked opens, the correction to its text):
/// store-less closes keep none owed, and the drain for an exclusive
/// parked open rises at once. The turn is set by hand, with only a
/// store-less close queued and the wave's single expiry live.
#[test]
fn an_owed_ends_turn_lapses_when_no_end_waits() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_subject(runtime);
        detached_expiring(runtime, 1);
        queue_expiries(runtime, &clock, 1);
        let (subject, mut client) = connect_into_the_wave(
            runtime,
            subject_connect(true, SessionExpiry::After(600)),
            |_| {},
        );
        assert!(runtime.expiry_inputs.is_empty());
        runtime.push_closing(Input::ConnectionClosed {
            connection: ConnectionGeneration::new(9_999),
        });
        runtime.inputs.set_ends_turn(true);
        runtime.refresh_parked_barrier();
        assert!(!runtime.inputs.ends_turn(), "the turn did not lapse");
        // With an end waiting, the turn stays owed.
        runtime.inputs.set_ends_turn(true);
        runtime.push_closing(Input::DetachSession {
            connection: ConnectionKey {
                session: SessionId::new(9_999),
                generation: ConnectionGeneration::new(9_998),
            },
            opened_by: None,
            expiry: SessionExpiry::Never,
            observed_at: 0,
        });
        runtime.refresh_parked_barrier();
        assert!(
            runtime.inputs.ends_turn(),
            "the turn lapsed with an end waiting"
        );
        runtime.retain_closing(|input| !matches!(input, Input::DetachSession { .. }));
        runtime.refresh_parked_barrier();
        assert!(!runtime.inputs.ends_turn());
        let found = waited(runtime, subject, false, |_| {});
        assert_eq!(found.groups, 1, "{found:?}");
        connack(runtime, &mut client);
    });
}

/// Property: younger exclusive opens arriving without end do not starve
/// the expiries (record 0069, parked opens, the ends turn): each parked
/// open admitted while an end waits owes the ends the next cohort, so
/// the expiries are admitted while exclusive opens keep arriving, one
/// before every group.
#[test]
fn expiries_are_served_while_exclusive_opens_keep_arriving() {
    const ARRIVALS: usize = 12;
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        for n in 0..ARRIVALS {
            let (first, mut client) = peer(runtime);
            let mut connect = quiet_connect(format!("exclusive-{n}").as_bytes());
            connect.expiry = SessionExpiry::After(600);
            runtime.connect(first, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            read_frame(&mut client);
            runtime.close(first, "test_lost").unwrap();
            until(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.closing_inputs.is_empty()
                    && r.lifecycle_inflight.is_empty()
            });
        }
        detached_expiring(runtime, 4);
        queue_expiries(runtime, &clock, 4);
        let mut sockets = Vec::new();
        let mut groups = 0usize;
        let expiries_live = |r: &Runtime<'_>| {
            let mut ops = Vec::new();
            r.owner.copy_lifecycle_ops(&mut ops);
            ops.iter()
                .filter(|op| {
                    matches!(
                        r.owner.lifecycle_action_of(**op),
                        Some(SessionAction::Expire { .. })
                    )
                })
                .count()
        };
        for n in 0..ARRIVALS {
            if runtime.expiry_inputs.is_empty() && expiries_live(runtime) == 0 {
                break;
            }
            let (generation, socket) = patient_peer(runtime);
            let mut connect = quiet_connect(format!("exclusive-{n}").as_bytes());
            connect.expiry = SessionExpiry::After(600);
            connect.clean_start = true;
            runtime.connect(generation, connect).unwrap();
            sockets.push(socket);
            if group(runtime) {
                groups += 1;
            }
        }
        assert!(
            runtime.expiry_inputs.is_empty() && expiries_live(runtime) == 0,
            "the expiries starved: {} queued, {} live",
            runtime.expiry_inputs.len(),
            expiries_live(runtime)
        );
        assert_eq!(groups, 1, "expiries served within {groups} groups");
    });
}

/// Property: a deferred PUBLISH, whose admission needs an empty
/// lifecycle, is retried when the lifecycle can be empty, not after every
/// lifecycle answer while other flights of the group are still live: such
/// a retry is refused again and spends a step of the drain. Counted in
/// the set-up of the route barrier, K = 16, while the resume waits.
#[test]
fn a_deferred_publication_is_not_retried_while_the_lifecycle_stays_live() {
    DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
    let found = resume_under_the_route_barrier(16, false);
    let refused = DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get);
    assert_eq!(refused, 0, "retries refused again: {found:?}");
}

/// Property: a PUBLISH deferred behind a live lifecycle is admitted no
/// later than before its retries waited for an empty lifecycle: in the
/// drain that applies the answer emptying it or the next, by the
/// writer's timing (the next, measured before the change), no group
/// committing in between, and never refused again meanwhile. One due expiry is live
/// when it is deferred.
#[test]
fn a_deferred_publication_is_admitted_as_soon_as_before_once_the_lifecycle_empties() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        detached_expiring(runtime, 1);
        queue_expiries(runtime, &clock, 1);
        runtime.hold_effects = true;
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 1);
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.deferred_inputs.len(),
            1,
            "the PUBLISH was not deferred"
        );
        runtime.hold_effects = false;
        DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
        assert!(group(runtime), "the expiry was not committed");
        assert_eq!(runtime.owner.lifecycle_count(), 0);
        // The drains after the one that emptied the lifecycle before the
        // PUBLISH is admitted.
        let mut drains = 0;
        while !runtime.deferred_inputs.is_empty() {
            drains += 1;
            assert!(drains < 100, "the PUBLISH was never admitted");
            group(runtime);
        }
        assert!(
            drains <= 1,
            "{drains} drains after the one that emptied the lifecycle"
        );
        assert_eq!(DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get), 0);
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
    });
}

/// `count` connected clients, `closer-n`, whose sessions outlive their
/// connections by ten minutes: each loss is a detachment.
fn connected_closers(
    runtime: &mut Runtime<'_>,
    count: usize,
) -> Vec<(ConnectionGeneration, TcpStream)> {
    let mut closers = Vec::new();
    for n in 0..count {
        let (generation, mut client) = patient_peer(runtime);
        let mut connect = quiet_connect(format!("closer-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(600);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        closers.push((generation, client));
    }
    closers
}

/// Property: closes and expiries are taken in one arrival order (record
/// 0069, parked opens): a due expiry queued before a stream of closes is
/// admitted in the first group, although more closes arrive before each
/// group than a group has places for ends. Before, the closing lane was
/// taken first and the expiry waited while the closes kept coming.
#[test]
fn an_older_expiry_is_not_overtaken_by_a_stream_of_younger_closes() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            runtime.limits = Limits::new(128);
            let mut closers = connected_closers(runtime, 48);
            detached_expiring(runtime, 1);
            queue_expiries(runtime, &clock, 1);
            let mut groups = 0;
            for _ in 0..20 {
                for _ in 0..16 {
                    if let Some((generation, client)) = closers.pop() {
                        runtime.close(generation, "test_lost").unwrap();
                        drop(client);
                    }
                }
                group(runtime);
                if runtime.expiry_inputs.is_empty() {
                    break;
                }
                groups += 1;
            }
            assert_eq!(groups, 0, "groups the expiry waited");
            until(runtime, |r| {
                r.closing_inputs.is_empty()
                    && r.lifecycle_inflight.is_empty()
                    && !r.owner.session_status().lifecycle_pending
            });
        },
    );
}

/// Property: the close intent a waiting CONNECT depends on borrows that
/// CONNECT's number among the ends (record 0069, parked opens): a client
/// taking its session over from a live connection waits for that
/// connection's detachment, queued behind 48 closes that arrived after
/// the CONNECT, four groups' worth; the detachment is admitted in the
/// first drain that finds it queued, not behind those closes.
#[test]
fn a_prerequisite_borrows_the_number_of_the_connect_waiting_for_it() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock.clone()),
        Hooks::default(),
        |runtime, _| {
            runtime.limits = Limits::new(128);
            let (predecessor, mut first) = patient_peer(runtime);
            runtime
                .connect(
                    predecessor,
                    subject_connect(false, SessionExpiry::After(600)),
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut first).0, 0x20);
            let mut closers = connected_closers(runtime, 48);
            let (successor, mut client) = patient_peer(runtime);
            runtime
                .connect(successor, subject_connect(false, SessionExpiry::After(600)))
                .unwrap();
            for (generation, socket) in closers.drain(..) {
                runtime.close(generation, "test_lost").unwrap();
                drop(socket);
            }
            let queued = |r: &Runtime<'_>| {
                r.closing_inputs.iter().any(|input| {
                    matches!(input, Input::EndSession { connection, .. }
                        | Input::EndSessionWill { connection, .. }
                        | Input::DetachSession { connection, .. }
                        if connection.generation == predecessor)
                })
            };
            let mut waited = 0;
            for _ in 0..50 {
                group(runtime);
                if queued(runtime) {
                    waited += 1;
                }
                if !runtime.peers.contains_key(&predecessor)
                    && !queued(runtime)
                    && runtime
                        .owner
                        .lifecycle_op_for_connection(predecessor)
                        .is_none()
                    && runtime
                        .owner
                        .lifecycle_op_for_connection(successor)
                        .is_some()
                {
                    break;
                }
            }
            drop(first);
            assert_eq!(
                waited, 0,
                "drains the detachment waited after it was queued"
            );
            connack(runtime, &mut client);
        },
    );
}

/// Property: no younger operation of the same client starts a flight
/// ahead of a parked open (record 0069, parked opens): a later CONNECT of
/// the same Client Identifier waits as a pending CONNECT for the earlier
/// one's open (`Runtime::takeover_blocked_by`), and the parked open is
/// submitted first. The parked open is a Clean Start refused against the
/// wave's first group.
#[test]
fn a_younger_connect_of_the_same_client_waits_behind_a_parked_open() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_subject(runtime);
        detached_expiring(runtime, 16);
        queue_expiries(runtime, &clock, 16);
        let (older, mut older_client) = connect_into_the_wave(
            runtime,
            subject_connect(true, SessionExpiry::After(600)),
            |_| {},
        );
        let (younger, mut younger_client) = patient_peer(runtime);
        runtime
            .connect(younger, subject_connect(false, SessionExpiry::After(600)))
            .unwrap();
        assert_eq!(place(runtime, younger), Some(Place::PendingConnect));
        let deadline = Instant::now() + PATIENCE;
        while place(runtime, older) != Some(Place::Submitted) {
            assert!(
                Instant::now() < deadline,
                "the parked open was never submitted"
            );
            assert!(
                runtime.owner.lifecycle_op_for_connection(younger).is_none(),
                "the younger CONNECT's open started a flight first"
            );
            assert_eq!(place(runtime, younger), Some(Place::PendingConnect));
            group(runtime);
        }
        assert!(runtime.owner.lifecycle_op_for_connection(younger).is_none());
        connack(runtime, &mut older_client);
        // The younger then takes the session over.
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
        assert_eq!(served_frame(runtime, &mut younger_client).0, 0x20);
    });
}

/// `client`'s session, stored and detached: no connection holds it.
fn detached_session(runtime: &mut Runtime<'_>, client: &[u8]) {
    let (first, mut socket) = peer(runtime);
    let mut connect = quiet_connect(client);
    connect.expiry = SessionExpiry::After(600);
    runtime.connect(first, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    runtime.close(first, "test_lost").unwrap();
    until(runtime, |r| {
        !r.owner.session_status().lifecycle_pending
            && r.closing_inputs.is_empty()
            && r.lifecycle_inflight.is_empty()
    });
}

/// A Clean Start of `client`'s detached session: an exclusive open.
fn clean_start_of(client: &[u8]) -> codec::Connect {
    let mut connect = quiet_connect(client);
    connect.expiry = SessionExpiry::After(600);
    connect.clean_start = true;
    connect
}

/// The expiries live in the lifecycle.
fn expiries_live(runtime: &Runtime<'_>) -> usize {
    let mut ops = Vec::new();
    runtime.owner.copy_lifecycle_ops(&mut ops);
    ops.iter()
        .filter(|op| {
            matches!(
                runtime.owner.lifecycle_action_of(**op),
                Some(SessionAction::Expire { .. })
            )
        })
        .count()
}

/// Property: the ends turn a parked open's admission owes is kept until
/// the ends have had their cohort, whatever the number of parked opens
/// left (record 0069, parked opens): an exclusive open A admitted while an
/// expiry waits owes the expiry the next cohort, and an exclusive open B
/// that arrives during A's flight does not take it again. One arrival per
/// flight would otherwise keep the expiry out for as long as they come.
#[test]
fn the_ends_turn_survives_the_last_parked_open() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_session(runtime, b"exclusive-a");
        detached_session(runtime, b"exclusive-b");
        detached_expiring(runtime, 13);
        queue_expiries(runtime, &clock, 13);
        let (a, mut a_client) =
            connect_into_the_wave(runtime, clean_start_of(b"exclusive-a"), |_| {});
        // The wave's first group commits; A, parked first, takes the empty
        // lifecycle while the thirteenth expiry waits.
        group(runtime);
        assert_eq!(place(runtime, a), Some(Place::Submitted));
        assert!(!runtime.expiry_inputs.is_empty(), "no end waits");
        assert!(
            runtime.inputs.ends_turn(),
            "the debt was cleared as A started"
        );
        // B arrives during A's flight and parks.
        let (b, mut b_client) = patient_peer(runtime);
        runtime.connect(b, clean_start_of(b"exclusive-b")).unwrap();
        read_will_checks(runtime);
        runtime.drain_inputs().unwrap();
        assert_eq!(place(runtime, b), Some(Place::Aside));
        // A commits: the expiry takes the turn, not B. B is submitted only
        // once the expiry was admitted, whenever A's answer is read.
        let deadline = Instant::now() + PATIENCE;
        while place(runtime, b) != Some(Place::Submitted) {
            assert!(Instant::now() < deadline, "B was never submitted");
            group(runtime);
            if place(runtime, b) == Some(Place::Submitted) {
                assert!(
                    runtime.expiry_inputs.is_empty(),
                    "B took the ends turn ahead of the waiting expiry"
                );
            }
        }
        connack(runtime, &mut a_client);
        connack(runtime, &mut b_client);
    });
}

/// Property: an owed ends turn gives the ends a cohort, up to the places
/// the lifecycle leaves them, not one end (record 0069, parked opens): an
/// exclusive open X1 admitted while 14 expiries wait, an exclusive X2
/// parked behind it; once X1 commits, 12 expiries join, then X2.
#[test]
fn an_owed_ends_turn_gives_the_ends_a_full_cohort() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_session(runtime, b"exclusive-1");
        detached_session(runtime, b"exclusive-2");
        detached_expiring(runtime, 26);
        queue_expiries(runtime, &clock, 26);
        let (x1, mut x1_client) =
            connect_into_the_wave(runtime, clean_start_of(b"exclusive-1"), |_| {});
        let (x2, mut x2_client) = patient_peer(runtime);
        runtime.connect(x2, clean_start_of(b"exclusive-2")).unwrap();
        read_will_checks(runtime);
        runtime.drain_inputs().unwrap();
        assert_eq!(place(runtime, x2), Some(Place::Aside));
        group(runtime);
        assert_eq!(place(runtime, x1), Some(Place::Submitted));
        group(runtime);
        assert_eq!(expiries_live(runtime), 12, "the ends cohort");
        assert_ne!(place(runtime, x2), Some(Place::Submitted));
        connack(runtime, &mut x1_client);
        connack(runtime, &mut x2_client);
    });
}

/// Property: ends refused in a pass keep their arrival order (record
/// 0069, parked opens): 17 due expiries refused behind a live exclusive
/// open, 16 of them in one pass, are admitted oldest first once it
/// commits: the 12 first queued, not the seventeenth ahead of them.
#[test]
fn refused_ends_keep_their_arrival_order() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_session(runtime, b"exclusive");
        detached_expiring(runtime, 17);
        let (subject, mut client) = patient_peer(runtime);
        runtime
            .connect(subject, clean_start_of(b"exclusive"))
            .unwrap();
        read_will_checks(runtime);
        runtime.hold_effects = true;
        runtime.drain_inputs().unwrap();
        assert_eq!(place(runtime, subject), Some(Place::Submitted));
        queue_expiries(runtime, &clock, 17);
        let order: Vec<SessionId> = runtime
            .expiry_inputs
            .iter()
            .filter_map(|input| match input {
                Input::ExpireSession { guard, .. } => Some(guard.session),
                _ => None,
            })
            .collect();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            expiries_live(runtime),
            0,
            "an expiry joined the exclusive open"
        );
        runtime.hold_effects = false;
        group(runtime);
        let mut ops = Vec::new();
        runtime.owner.copy_lifecycle_ops(&mut ops);
        let mut admitted: Vec<SessionId> = ops
            .iter()
            .filter_map(|op| match runtime.owner.lifecycle_action_of(*op) {
                Some(SessionAction::Expire { guard, .. }) => Some(guard.session),
                _ => None,
            })
            .collect();
        admitted.sort();
        let mut oldest: Vec<SessionId> = order[..12].to_vec();
        oldest.sort();
        assert_eq!(admitted, oldest, "the expiries admitted are not the oldest");
        connack(runtime, &mut client);
    });
}

/// The groups until the detachment of `closer`'s session, queued after a
/// wave of `k` due expiries, is admitted; a PUBLISH meets the live
/// lifecycle before every group when `steady`.
fn close_behind_an_expiry_wave(k: usize, steady: bool) -> usize {
    let clock = Arc::new(FakeClock::new(sample(0)));
    let mut waited = 0;
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        let mut closers = connected_closers(runtime, 1);
        detached_expiring(runtime, k);
        queue_expiries(runtime, &clock, k);
        let (closer, socket) = closers.pop().unwrap();
        runtime.close(closer, "test_lost").unwrap();
        drop(socket);
        let queued = |r: &Runtime<'_>| {
            r.closing_inputs.iter().any(|input| {
                matches!(input, Input::DetachSession { connection, .. }
                    if connection.generation == closer)
            })
        };
        assert!(queued(runtime), "the detachment is not queued");
        let mut sent = 0u16;
        for _ in 0..10_000 {
            if steady {
                sent += 1;
                runtime.packet(publisher, 0x32, publish_body(sent)).unwrap();
            }
            if group(runtime) && queued(runtime) {
                waited += 1;
            }
            if !queued(runtime) {
                break;
            }
        }
        assert!(!queued(runtime), "the detachment was never admitted");
        until(runtime, |r| {
            r.expiry_inputs.is_empty()
                && r.lifecycle_inflight.is_empty()
                && !r.owner.session_status().lifecycle_pending
        });
    });
    waited
}

/// Property: a close queued after a wave of due expiries waits for at
/// most one expiry, not for the wave (record 0069, parked opens): while
/// both wait, closes and expiries take turns. It is admitted in the first
/// drain that offers the ends, whatever K, with full cohorts and under a
/// barrier raised by a PUBLISH every group.
#[test]
fn a_close_queued_after_an_expiry_wave_does_not_wait_for_the_wave() {
    let full: Vec<usize> = K
        .iter()
        .map(|&k| close_behind_an_expiry_wave(k, false))
        .collect();
    let barrier: Vec<usize> = K
        .iter()
        .map(|&k| close_behind_an_expiry_wave(k, true))
        .collect();
    assert_eq!(
        full,
        [0, 0, 0, 0],
        "groups waited with full cohorts, K in {K:?}"
    );
    assert_eq!(
        barrier,
        [0, 0, 0, 0],
        "groups waited under the barrier, K in {K:?}"
    );
}

/// Property: the drain for a parked open costs a walk of the parked opens
/// only up to the first eligible one, with no walk of the queued ends
/// (record 0069, parked opens): 4 096 parked opens beside 4 096 queued
/// detachments of other sessions, the flags set again after each of the
/// detachments queued and 4 096 times more. Counted: the parked opens
/// walked.
#[test]
fn the_drain_for_a_parked_open_costs_no_walk_of_the_waves() {
    const OPENS: u64 = 4_096;
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock, |runtime, _| {
        runtime.limits = Limits::new(4_096);
        for n in 0..OPENS {
            let open = Input::OpenSession {
                connection: ConnectionGeneration::new(1_000_000 + n),
                client_id: SharedBytes::copy_from(format!("wave-{n}").as_bytes(), 64).unwrap(),
                clean_start: false,
                expiry: SessionExpiry::After(600),
            };
            let park = runtime.park(mqttiumd_contract::capacity::CapacityNeed {
                resource: mqttiumd_contract::capacity::Resource::ResultSlots,
                amount: 1,
                wake: mqttiumd_contract::capacity::WakeCondition::ResultDelivered,
            });
            runtime.inputs.park_open(n + 1, open, park);
        }
        PARKED_WALK.with(|walk| walk.set(0));
        for n in 0..OPENS {
            runtime.push_closing(Input::DetachSession {
                connection: ConnectionKey {
                    session: SessionId::new(2_000_000 + n),
                    generation: ConnectionGeneration::new(3_000_000 + n),
                },
                opened_by: None,
                expiry: SessionExpiry::After(600),
                observed_at: 0,
            });
        }
        for _ in 0..OPENS {
            runtime.refresh_parked_barrier();
        }
        let walked = PARKED_WALK.with(std::cell::Cell::get);
        assert!(
            walked <= 2 * OPENS,
            "{walked} parked opens walked for {} evaluations",
            2 * OPENS
        );
        runtime.retain_closing(|_| false);
        runtime.inputs.retain(|_| false);
        runtime.refresh_parked_barrier();
    });
}
